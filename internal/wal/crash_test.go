package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func sectorsSpanned(e entry) int {
	first := int64(e.lsn) / faultfs.SectorSize
	last := (int64(e.end()) - 1) / faultfs.SectorSize
	return int(last - first + 1)
}

func tearPlan(sectors int) faultfs.CrashPlan {
	return faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(string, int) int { return sectors },
	}
}

func crashMidFlush(t *testing.T, d *faultfs.FS, l *Log, plan faultfs.CrashPlan) {
	t.Helper()
	gate := d.GateSync(logName)
	defer gate.Release()
	done := flushAsync(l)
	heldFsync(t, gate, done)
	d.Crash(plan)
	gate.Release()
	if err := receive(t, done, "the flush"); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("a flush cut by a power failure gave %v", err)
	}
	if err := l.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close of a log whose fsync died gave %v", err)
	}
}

func TestATornLastRecordIsCutAtEverySectorBoundaryAndFlushedRecordsSurvive(t *testing.T) {
	for _, oldBytes := range []byte{0x00, 0xab} {
		for k := 0; ; k++ {
			d, l := newDisk(t)
			var flushed []entry
			for i := 0; i < 4; i++ {
				flushed = append(flushed, mustAppend(t, l, rec(uint8(i+1), 1, "flushed before the crash")))
			}
			mustFlushAll(t, l)
			if oldBytes != 0 {
				f, err := d.OpenExisting(logName)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteAt(bytes.Repeat([]byte{oldBytes}, 8192), int64(endOf(flushed))); err != nil {
					t.Fatal(err)
				}
				if err := f.Sync(); err != nil {
					t.Fatal(err)
				}
				f.Close()
			}
			last := mustAppend(t, l, randomRecord(rand.New(rand.NewSource(int64(k))), 3000))
			spanned := sectorsSpanned(last)
			if spanned < 6 || last.lsn%faultfs.SectorSize == 0 {
				t.Fatalf("the last record spans %d sectors from %d; the test wants a long unaligned one", spanned, last.lsn)
			}
			ops, err := d.Pending(logName)
			if err != nil || len(ops) != 0 {
				t.Fatalf("pending before the flush: %v %v", ops, err)
			}
			crashMidFlush(t, d, l, tearPlan(k))
			l2 := mustOpenLog(t, d)
			want := flushed
			if k >= spanned {
				want = append(want, last)
			}
			expectEntries(t, "after the torn write", readFrom(t, l2, 0), want)
			if l2.Tail() != endOf(want) || l2.FlushedLSN() != endOf(want) {
				t.Fatalf("old bytes %#x, %d sectors: tail %d, flushed %d, want %d", oldBytes, k, l2.Tail(), l2.FlushedLSN(), endOf(want))
			}
			if got := LSN(len(fileBytes(t, d))); got != endOf(want) {
				t.Fatalf("old bytes %#x, %d sectors: Open left a %d-byte file, want %d", oldBytes, k, got, endOf(want))
			}
			if got := LSN(len(durableImage(t, d))); got != endOf(want) {
				t.Fatalf("old bytes %#x, %d sectors: the cut is not durable: disk holds %d bytes", oldBytes, k, got)
			}
			next := mustAppend(t, l2, rec(9, 2, "after recovery"))
			if next.lsn != endOf(want) {
				t.Fatalf("the next record went to %d, want %d", next.lsn, endOf(want))
			}
			mustFlushAll(t, l2)
			if k > spanned {
				break
			}
		}
	}
}

func TestOpenCutsGarbageAndZeroedTails(t *testing.T) {
	good := chain(rec(1, 1, "alpha"), rec(2, 1, "beta"), rec(3, 2, "gamma"))
	base := buildLog(good)
	end := endOf(good)
	next := entry{lsn: end, rec: rec(4, 2, "the next record")}
	nextRaw := appendRecord(nil, next.lsn, good[2].lsn, next.rec)
	hugeLength := make([]byte, RecordHeaderSize+10)
	binary.BigEndian.PutUint32(hugeLength, 0x7fffffff)
	badCRC := flip(nextRaw, len(nextRaw)-1)
	typeZero := appendRecord(nil, next.lsn, good[2].lsn, Record{Type: 0, Payload: []byte("zero")})
	wrongLink := appendRecord(nil, next.lsn, good[1].lsn, next.rec)
	wrongLSN := appendRecord(nil, next.lsn+1, good[2].lsn, next.rec)
	firstLinks := appendRecord(nil, next.lsn, 0, next.rec)
	garbage := make([]byte, 1000)
	rand.New(rand.NewSource(5)).Read(garbage)
	cases := []struct {
		name string
		tail []byte
	}{
		{"nothing", nil},
		{"one zero byte", []byte{0}},
		{"a zeroed 4 KB block", make([]byte, 4096)},
		{"random garbage", garbage},
		{"a length far past the end", hugeLength},
		{"half of the next record", nextRaw[:len(nextRaw)/2]},
		{"all but one byte of the next record", nextRaw[:len(nextRaw)-1]},
		{"the next record with a bad checksum", badCRC},
		{"a type 0 record with a valid checksum", typeZero},
		{"a record linking to the wrong predecessor", wrongLink},
		{"a record claiming another lsn", wrongLSN},
		{"a record claiming to be the first", firstLinks},
		{"a bad record followed by a good-looking one", append(append([]byte(nil), badCRC...), nextRaw...)},
	}
	for _, c := range cases {
		d := faultfs.New()
		writeRaw(t, d, append(append([]byte(nil), base...), c.tail...))
		l, err := Open(d, logName)
		if err != nil {
			t.Fatalf("%s: Open: %v", c.name, err)
		}
		expectEntries(t, c.name, readFrom(t, l, 0), good)
		if l.Tail() != end || l.FlushedLSN() != end {
			t.Fatalf("%s: tail %d, flushed %d, want %d", c.name, l.Tail(), l.FlushedLSN(), end)
		}
		if got := fileBytes(t, d); !bytes.Equal(got, base) {
			t.Fatalf("%s: Open left %d bytes, want the %d good ones", c.name, len(got), len(base))
		}
		if got := durableImage(t, d); !bytes.Equal(got, base) {
			t.Fatalf("%s: the cut is not durable (%d bytes on disk)", c.name, len(got))
		}
		expectNothingPending(t, d, c.name)
		l.Close()
	}
	d := faultfs.New()
	writeRaw(t, d, append(append([]byte(nil), base...), nextRaw...))
	l := mustOpenLog(t, d)
	expectEntries(t, "a good next record is kept", readFrom(t, l, 0), append(append([]entry(nil), good...), next))
}

func TestOpenStopsAtTheFirstBadRecordAndDropsEverythingAfterIt(t *testing.T) {
	good := chain(rec(1, 1, "one"), rec(2, 1, "two"), rec(3, 1, "three"), rec(4, 1, "four"))
	file := buildLog(good)
	file[good[1].lsn+offType] ^= 0x40
	d := faultfs.New()
	writeRaw(t, d, file)
	l := mustOpenLog(t, d)
	expectEntries(t, "after a damaged second record", readFrom(t, l, 0), good[:1])
	if got := LSN(len(fileBytes(t, d))); got != good[0].end() {
		t.Fatalf("Open left %d bytes, want %d", got, good[0].end())
	}
}

func TestAStaleRecordFromALongerOldLogIsNotMistakenForANewOne(t *testing.T) {
	pad := func(n int) string { return string(bytes.Repeat([]byte{'p'}, n)) }
	old := chain(rec(1, 1, pad(9)), rec(2, 1, pad(19)), rec(3, 1, pad(5)), rec(4, 1, pad(30)))
	oldFile := buildLog(old)
	t.Run("at an offset its lsn does not name", func(t *testing.T) {
		fresh := chain(rec(5, 2, pad(9)), rec(6, 2, pad(21)))
		file := append(buildLog(fresh), oldFile[endOf(fresh):]...)
		if raw := file[endOf(fresh):]; LSN(binary.BigEndian.Uint64(raw[offLSN:])) == endOf(fresh) {
			t.Fatalf("the setup lines a stale record up with the new end")
		}
		d := faultfs.New()
		writeRaw(t, d, file)
		l := mustOpenLog(t, d)
		expectEntries(t, "stale bytes after a shorter rewrite", readFrom(t, l, 0), fresh)
	})
	t.Run("at the right offset but linked to a record that is gone", func(t *testing.T) {
		fresh := chain(rec(5, 2, pad(19)), rec(6, 2, pad(9)))
		if endOf(fresh) != old[2].lsn {
			t.Fatalf("the new log ends at %d, the stale record starts at %d", endOf(fresh), old[2].lsn)
		}
		file := append(buildLog(fresh), oldFile[endOf(fresh):]...)
		raw := file[endOf(fresh):]
		if _, _, err := decodeRecord(raw[:old[2].end()-old[2].lsn], old[2].lsn); err != nil {
			t.Fatalf("the stale record should pass every check but the link: %v", err)
		}
		d := faultfs.New()
		writeRaw(t, d, file)
		l := mustOpenLog(t, d)
		expectEntries(t, "a stale record with the right lsn", readFrom(t, l, 0), fresh)
		if got := LSN(len(fileBytes(t, d))); got != endOf(fresh) {
			t.Fatalf("Open left %d bytes, want %d", got, endOf(fresh))
		}
	})
}

func TestOpenAfterAKillMakesTheCachedTailDurableBeforeTrustingIt(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "flushed"))
	mustFlushAll(t, l)
	b := mustAppend(t, l, rec(2, 1, "written, fsync never finished"))
	gate := d.GateSync(logName)
	defer gate.Release()
	done := flushAsync(l)
	heldFsync(t, gate, done)
	d.Restart()
	gate.Release()
	if err := receive(t, done, "the flush"); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("a flush whose process died gave %v", err)
	}
	l.Close()
	ops, err := d.Pending(logName)
	if err != nil || len(ops) != 1 {
		t.Fatalf("before reopening the write should still be pending, got %v %v", ops, err)
	}
	l2 := mustOpenLog(t, d)
	expectEntries(t, "after the kill", readFrom(t, l2, 0), []entry{a, b})
	if l2.FlushedLSN() != b.end() {
		t.Fatalf("FlushedLSN %d, want %d", l2.FlushedLSN(), b.end())
	}
	expectNothingPending(t, d, "after Open")
	if got := LSN(len(durableImage(t, d))); got != b.end() {
		t.Fatalf("Open called the tail durable but the disk holds %d bytes, want %d", got, b.end())
	}
}

func TestBufferedRecordsThatWereNeverFlushedAreLostInACrashAndNothingElseIs(t *testing.T) {
	d, l := newDisk(t)
	var flushed []entry
	for i := 0; i < 10; i++ {
		flushed = append(flushed, mustAppend(t, l, rec(1, uint64(i), "kept")))
	}
	if err := l.Flush(flushed[9].lsn); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		mustAppend(t, l, rec(2, uint64(i), "only in memory"))
	}
	d.Crash(faultfs.KeepAll())
	l.Close()
	l2 := mustOpenLog(t, d)
	expectEntries(t, "after the power cut", readFrom(t, l2, 0), flushed)
}

type crashCounts struct {
	steps, appends, acked, crashes, kills, inflight, torn, failedSyncs, evictions, survivors, lost int
}

func TestRandomAppendsFlushesAndCrashesNeverLoseAnAcknowledgedRecord(t *testing.T) {
	runs := 120
	if testing.Short() {
		runs = 20
	}
	var total crashCounts
	for seed := int64(1); seed <= int64(runs); seed++ {
		runCrashModel(t, seed, 250, &total)
	}
	t.Logf("%d runs: %+v", runs, total)
	if total.torn == 0 || total.crashes == 0 || total.kills == 0 || total.failedSyncs == 0 || total.evictions == 0 || total.lost == 0 {
		t.Fatalf("the model never reached some event: %+v", total)
	}
}

func runCrashModel(t *testing.T, seed int64, steps int, n *crashCounts) {
	rng := rand.New(rand.NewSource(seed))
	d := faultfs.New()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	var ref []entry
	acked := LSN(HeaderSize)
	poisoned := false
	reopen := func(what string) {
		l.Close()
		l, err = Open(d, logName)
		if err != nil {
			t.Fatalf("seed %d, %s: Open: %v", seed, what, err)
		}
		got := readFrom(t, l, 0)
		if len(got) > len(ref) {
			t.Fatalf("seed %d, %s: %d records came back, only %d were appended", seed, what, len(got), len(ref))
		}
		expectEntries(t, what, got, ref[:len(got)])
		if endOf(got) < acked {
			t.Fatalf("seed %d, %s: the log ends at %d but a Flush returned nil up to %d", seed, what, endOf(got), acked)
		}
		if l.Tail() != endOf(got) || l.FlushedLSN() != endOf(got) {
			t.Fatalf("seed %d, %s: tail %d, flushed %d, want %d", seed, what, l.Tail(), l.FlushedLSN(), endOf(got))
		}
		if !bytes.Equal(durableImage(t, d), fileBytes(t, d)) || LSN(len(fileBytes(t, d))) != endOf(got) {
			t.Fatalf("seed %d, %s: after Open the disk and the cache differ or hold more than the log", seed, what)
		}
		n.survivors += len(got)
		n.lost += len(ref) - len(got)
		ref = got
		acked = endOf(got)
		poisoned = false
	}
	appendOne := func() {
		size := rng.Intn(120)
		if rng.Intn(8) == 0 {
			size = 500 + rng.Intn(3000)
		}
		r := randomRecord(rng, size)
		lsn, err := l.Append(r)
		if poisoned {
			if !errors.Is(err, ErrPoisoned) {
				t.Fatalf("seed %d: Append on a poisoned log gave %v", seed, err)
			}
			return
		}
		if err != nil {
			t.Fatalf("seed %d: Append: %v", seed, err)
		}
		if lsn != endOf(ref) {
			t.Fatalf("seed %d: Append gave lsn %d, want %d", seed, lsn, endOf(ref))
		}
		ref = append(ref, entry{lsn: lsn, rec: r})
		n.appends++
	}
	flushed := func(err error, upto LSN) {
		if poisoned {
			if !errors.Is(err, ErrPoisoned) {
				t.Fatalf("seed %d: a flush of a poisoned log gave %v", seed, err)
			}
			return
		}
		if err != nil {
			t.Fatalf("seed %d: flush: %v", seed, err)
		}
		if upto > acked {
			acked = upto
		}
		n.acked++
	}
	powerCut := func() {
		d.Crash(faultfs.RandomPlan(rng.Int63()))
		n.crashes++
		reopen("power cut")
	}
	for step := 0; step < steps; step++ {
		n.steps++
		switch r := rng.Intn(100); {
		case r < 45:
			appendOne()
		case r < 58:
			if len(ref) == 0 || endOf(ref) == acked && !poisoned {
				appendOne()
				continue
			}
			e := ref[rng.Intn(len(ref))]
			flushed(l.Flush(e.lsn), e.end())
		case r < 64:
			flushed(l.FlushAll(), endOf(ref))
		case r < 68:
			d.FailSyncs(logName, 1)
			for i := 0; i < 1+rng.Intn(3); i++ {
				appendOne()
			}
			err := l.FlushAll()
			if !poisoned && (!errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed)) {
				t.Fatalf("seed %d: a failed fsync gave %v", seed, err)
			}
			if !poisoned {
				n.failedSyncs++
			}
			poisoned = true
			d.FailSyncs(logName, 0)
		case r < 82:
			if poisoned {
				powerCut()
				continue
			}
			for i := 0; i < 1+rng.Intn(4); i++ {
				appendOne()
			}
			asked := endOf(ref)
			gate := d.GateSync(logName)
			done := flushAsync(l)
			heldFsync(t, gate, done)
			ops, err := d.Pending(logName)
			if err != nil || len(ops) != 1 {
				t.Fatalf("seed %d: one write should be waiting for its fsync, got %v %v", seed, ops, err)
			}
			spanned := int((ops[0].Off+int64(ops[0].Len)-1)/faultfs.SectorSize - ops[0].Off/faultfs.SectorSize + 1)
			for i := 0; i < rng.Intn(3); i++ {
				appendOne()
			}
			n.inflight++
			if rng.Intn(4) == 0 {
				if err := d.Evict(logName, 0); err != nil {
					t.Fatalf("seed %d: Evict: %v", seed, err)
				}
				n.evictions++
			}
			switch rng.Intn(5) {
			case 0:
				gate.Release()
				flushed(receive(t, done, "the flush"), asked)
				if err := l.FlushAll(); err != nil {
					t.Fatalf("seed %d: FlushAll: %v", seed, err)
				}
				acked = endOf(ref)
			case 1:
				d.Restart()
				gate.Release()
				receive(t, done, "the flush")
				n.kills++
				reopen("kill during an fsync")
			default:
				tear := rng.Intn(10)
				d.Crash(faultfs.CrashPlan{
					Keep: func(string, int) bool { return tear > 0 },
					Tear: func(string, int) int { return tear - 1 },
				})
				gate.Release()
				receive(t, done, "the flush")
				if tear > 1 && tear-1 < spanned {
					n.torn++
				}
				n.crashes++
				reopen("power cut during an fsync")
			}
		case r < 90:
			powerCut()
		case r < 95:
			if poisoned {
				powerCut()
				continue
			}
			d.Restart()
			n.kills++
			reopen("kill")
		default:
			if poisoned {
				continue
			}
			expectEntries(t, "reading the live log", readFrom(t, l, 0), ref)
		}
	}
	l.Close()
}
