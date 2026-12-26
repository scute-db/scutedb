package recovery

import (
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestACheckpointBeginWithTransactionsAndNoDirtyPagesRoundTrips(t *testing.T) {
	for _, n := range []int{1, 2, 300} {
		b := Begin{RedoLSN: 0x1000, NextTxnID: 9}
		for i := 0; i < n; i++ {
			b.ATT = append(b.ATT, TxnEntry{Txn: uint64(5 + i), LastLSN: wal.LSN(0x900 + i)})
		}
		raw, err := EncodeBegin(b)
		if err != nil {
			t.Fatalf("EncodeBegin with %d transactions: %v", n, err)
		}
		if len(raw) != beginFixed+n*attEntry {
			t.Fatalf("a CKPT_BEGIN with %d transactions and no dirty pages is %d bytes, want %d", n, len(raw), beginFixed+n*attEntry)
		}
		back, err := DecodeBegin(raw)
		if err != nil {
			t.Fatalf("DecodeBegin of %d transactions and no dirty pages: %v", n, err)
		}
		if fmt.Sprint(back) != fmt.Sprint(b) {
			t.Fatalf("round trip gave %+v, want %+v", back, b)
		}
	}
}

type afterDataSync struct {
	*faultfs.FS
	hook func()
}

func (a *afterDataSync) Create(name string) (fileio.File, error) {
	f, err := a.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &hookedFile{File: f, fs: a, name: name}, nil
}

type hookedFile struct {
	fileio.File
	fs   *afterDataSync
	name string
}

func (f *hookedFile) after(err error) error {
	if err == nil && f.name == dataName && f.fs.hook != nil {
		f.fs.hook()
	}
	return err
}

func (f *hookedFile) Sync() error     { return f.after(f.File.Sync()) }
func (f *hookedFile) Datasync() error { return f.after(f.File.Datasync()) }

func TestAPageWrittenAfterTheCheckpointsDataFsyncIsNotCountedCleanByThatCheckpoint(t *testing.T) {
	d := &afterDataSync{FS: faultfs.New()}
	f, err := d.Create(dataName)
	if err != nil {
		t.Fatal(err)
	}
	st, err := pagestore.CreateFile(f)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Discard()
	l, err := wal.Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	pool, err := bufpool.New(bufpool.NewMemSource(), opts(4))
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.AttachLog(l); err != nil {
		t.Fatal(err)
	}
	var id core.PageID
	change := func(b byte) error {
		m := pool.Begin()
		var fr *bufpool.Frame
		var err error
		if id == 0 {
			fr, err = m.NewPage(page.KindHeap)
		} else {
			fr, err = m.Fetch(id)
		}
		if err != nil {
			return err
		}
		if err := m.WLatch(fr); err != nil {
			return err
		}
		id = fr.ID()
		fr.Page()[page.HeaderSize] = b
		return m.Commit()
	}
	if err := change(1); err != nil {
		t.Fatal(err)
	}
	late := 0
	d.hook = func() {
		late++
		if err := change(byte(1 + late)); err != nil {
			t.Errorf("change the page after data fsync %d: %v", late, err)
		}
		if err := pool.Flush(id); err != nil {
			t.Errorf("write the page after data fsync %d: %v", late, err)
		}
	}
	res, err := Checkpoint(st, pool, l)
	d.hook = nil
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if late == 0 {
		t.Fatalf("the checkpoint never synced the data file")
	}
	if res.Dirty != 1 || res.Written != 1 || res.Cleaned != 0 {
		t.Fatalf("result %+v; want 1 dirty page written and none cleaned, because page %d was written again after the last data fsync", res, id)
	}
	if table := pool.DirtyPages(); len(table) != 1 || table[0].ID != id {
		t.Fatalf("dirty pages after the checkpoint: %+v, want page %d, whose newest write no fsync has followed", table, id)
	}
	res, err = Checkpoint(st, pool, l)
	if err != nil {
		t.Fatalf("a second Checkpoint: %v", err)
	}
	if res.Dirty != 1 || res.Written != 0 || res.Cleaned != 1 || len(pool.DirtyPages()) != 0 {
		t.Fatalf("second result %+v with dirty pages %+v; want the page counted clean once a data fsync followed its last write", res, pool.DirtyPages())
	}
}
