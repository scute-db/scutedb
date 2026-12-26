package db

import (
	"testing"

	"github.com/scute-db/scutedb/internal/wal"
)

type logSeed struct {
	img  frozen
	late wal.LSN
	rows int
}

func killedSeed(t testing.TB) logSeed {
	t.Helper()
	k := newDisk(2048)
	d := k.seeded(t, 40)
	late := d.Log().Tail()
	plan := killPlan{before: 40, after: 30}
	if _, err := killLateWork(d, plan); err != nil {
		t.Fatal(err)
	}
	k.fs.Restart()
	if err := d.Close(); err == nil {
		t.Fatal("the killed database closed without an error")
	}
	var s logSeed
	s.img.data = k.cache(t)
	f, err := k.fs.FS.OpenExisting(LogPath(diskName))
	if err != nil {
		t.Fatal(err)
	}
	size, err := f.Size()
	if err != nil {
		t.Fatal(err)
	}
	s.img.log = make([]byte, size)
	if _, err := f.ReadAt(s.img.log, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	s.late, s.rows = late, len(killLateRows(plan))
	if int(late) >= len(s.img.log) {
		t.Fatal("the late work left nothing in the log")
	}
	return s
}

func openDamagedLog(t testing.TB, s logSeed, off uint32, mask []byte, cut uint32) (opened bool, late bool) {
	t.Helper()
	img := frozen{data: s.img.data, log: append([]byte(nil), s.img.log...)}
	end := len(img.log)
	if int(cut) < end {
		end = int(cut)
	}
	first := end
	for i, m := range mask {
		at := int(off)%len(img.log) + i
		if at < end && m != 0 {
			img.log[at] ^= m
			if at < first {
				first = at
			}
		}
	}
	late = first >= int(s.late) && end >= int(s.late)
	k := thaw(t, img, wal.LSN(end), 64)
	d, err := OpenWith(diskName, k.opts)
	if err != nil {
		if late {
			t.Fatalf("only log bytes after the last checkpoint were damaged (first at %d, log cut at %d), which is a torn tail, yet the database does not open: %v", first, end, err)
		}
		if n := k.fs.handles(); n != 0 {
			t.Fatalf("%d handles open after a refused open", n)
		}
		return false, late
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("log damaged at %d and cut at %d: the database opened, yet a structure does not validate: %v", first, end, err)
	}
	if p := d.Pool().Pinned(); p != 0 {
		t.Fatalf("%d frames left pinned", p)
	}
	n := 0
	it, err := mustTable(t, d, "users").Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	for it.Next() {
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if first == len(s.img.log) && n != s.rows {
		t.Fatalf("an undamaged log brought back %d rows, want %d", n, s.rows)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open at the end", n)
	}
	return true, late
}

func TestADamagedOrShortLogTailIsATornTailAndTheDatabaseStillOpens(t *testing.T) {
	s := killedSeed(t)
	size := uint32(len(s.img.log))
	if ok, _ := openDamagedLog(t, s, 0, nil, size); !ok {
		t.Fatal("the undamaged seed does not open")
	}
	opened, refused := 0, 0
	step := (size - uint32(s.late)) / 60
	for off := uint32(s.late); off < size; off += step {
		for _, cut := range []uint32{size, off + 1, off + step/2} {
			ok, late := openDamagedLog(t, s, off, []byte{0x40}, cut)
			if !ok || !late {
				t.Fatalf("damage at %d with the log cut at %d: opened %v, counted as a tail %v", off, cut, ok, late)
			}
			opened++
		}
	}
	for _, off := range []uint32{0, 3, 8, 20, uint32(wal.HeaderSize) + 5, uint32(s.late) - 30, uint32(s.late) - 1} {
		if ok, late := openDamagedLog(t, s, off, []byte{0xFF}, size); late {
			t.Fatalf("damage at %d is before the late work, yet it was counted as a tail", off)
		} else if ok {
			opened++
		} else {
			refused++
		}
	}
	if refused == 0 {
		t.Fatal("damage to the log's header or to the checkpoint restart begins at was never refused")
	}
	t.Logf("%d damaged or shortened logs opened and validated, %d with damage before the restart point were refused", opened, refused)
}

func FuzzOpenNeverPanicsOnADamagedLog(f *testing.F) {
	s := killedSeed(f)
	size := uint32(len(s.img.log))
	f.Add(uint32(0), []byte{0xFF}, size)
	f.Add(uint32(40), []byte{0x01, 0x00, 0x80}, size)
	f.Add(uint32(s.late)+7, []byte{0x10}, size)
	f.Add(uint32(s.late)+50, []byte{0xFF, 0xFF, 0xFF, 0xFF}, size-13)
	f.Add(size-9, []byte{0x02}, size)
	f.Add(uint32(s.late)-20, []byte{0x04, 0x04}, size)
	f.Add(uint32(0), []byte{}, uint32(s.late)+100)
	f.Add(uint32(0), []byte{}, uint32(20))
	f.Fuzz(func(t *testing.T, off uint32, mask []byte, cut uint32) {
		if len(mask) > 64 {
			return
		}
		openDamagedLog(t, s, off, mask, cut)
	})
}
