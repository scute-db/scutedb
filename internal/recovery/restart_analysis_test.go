package recovery

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestRestartReportsATransactionIDAboveTheCheckpointsOwnAndEveryLaterOne(t *testing.T) {
	cases := []struct {
		name       string
		checkpoint uint64
		later      uint64
		want       uint64
	}{
		{"a later transaction below the checkpoint's next id", 42, 41, 42},
		{"a later transaction that is the checkpoint's next id", 42, 42, 43},
		{"a later transaction above the checkpoint's next id", 42, 43, 44},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := faultfs.New()
			s := mustCreate(t, d, 8)
			at := s.Log.Tail()
			appendRaw(t, s, wal.Record{Type: wal.TypeCkptBegin, Payload: beginPayload(t, Begin{RedoLSN: at, NextTxnID: tc.checkpoint})})
			appendRaw(t, s, wal.Record{Type: wal.TypeCkptEnd, Payload: EncodeEnd(End{Begin: at})})
			m := s.Pool.Begin()
			if err := m.SetUndo(tc.later, 0, []byte("undo")); err != nil {
				t.Fatal(err)
			}
			if err := m.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := s.Commit(); err != nil {
				t.Fatal(err)
			}
			s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
			if rep.NextTxnID != tc.want {
				t.Fatalf("NextTxnID = %d after a checkpoint that said %d and a record of transaction %d, want %d", rep.NextTxnID, tc.checkpoint, tc.later, tc.want)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestALogThatEndsBeforeTheDataFilesRedoPointIsTooShortNotABadPositionInsideIt(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	if err := s.Pages.SetRedoLSN(uint64(s.Log.Tail()) + 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Pages.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepNone())
	s.Discard()
	_, _, err := Open(d, dataName, logName, opts(8))
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open with a redo point past the end of the log = %v, want ErrCorrupt", err)
	}
	if errors.Is(err, wal.ErrBadLSN) {
		t.Fatalf("Open with a redo point past the end of the log = %v; that is a log that is too short, not wal.ErrBadLSN", err)
	}
}

func TestAPageAllocatedBeforeTheCheckpointThatRedoStartsAtComesBackAsItsLoggedKind(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	p := s.Pages.Meta().NextPage
	appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{{Kind: bufpool.EntryAlloc, Page: p, PageKind: page.KindBTreeLeaf}}})
	at := s.Log.Tail()
	appendRaw(t, s, wal.Record{Type: wal.TypeCkptBegin, Payload: beginPayload(t, Begin{RedoLSN: at})})
	appendRaw(t, s, wal.Record{Type: wal.TypeCkptEnd, Payload: EncodeEnd(End{Begin: at})})
	s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
	if rep.RedoFrom != at || rep.Allocated != 1 || rep.Formats != 0 {
		t.Fatalf("report %+v; want redo from %d, 1 page allocated by analysis and none formatted by redo", rep, at)
	}
	if !s.Pages.Allocated(p) {
		t.Fatalf("page %d is not allocated after the restart", p)
	}
	if got := pageBytes(t, s, p); string(got) != string(page.New(p, page.KindBTreeLeaf)) {
		t.Fatalf("page %d came back as kind %s, want a fresh %s as its allocation record says", p, got.Kind(), page.KindBTreeLeaf)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

var errLogRead = errors.New("the log could not be read")

type failingLogReads struct {
	*faultfs.FS
	left atomic.Int32
}

func (r *failingLogReads) OpenExisting(name string) (fileio.File, error) {
	f, err := r.FS.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	return &failingReadFile{File: f, fs: r, name: name}, nil
}

type failingReadFile struct {
	fileio.File
	fs   *failingLogReads
	name string
}

func (f *failingReadFile) ReadAt(p []byte, off int64) (int, error) {
	if f.name == logName && f.fs.left.Load() > 0 {
		f.fs.left.Add(-1)
		return 0, errLogRead
	}
	return f.File.ReadAt(p, off)
}

func TestARestartWhoseFirstPassCannotReadTheLogFailsWithThatError(t *testing.T) {
	d := &failingLogReads{FS: faultfs.New()}
	s := mustCreate(t, d, 8)
	newPageWith(t, s, 0x61)
	newPageWith(t, s, 0x62)
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepNone())
	s.Discard()
	f, err := d.OpenExisting(dataName)
	if err != nil {
		t.Fatal(err)
	}
	st, err := pagestore.OpenFile(f)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Discard()
	l, err := wal.Open(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	pool, err := bufpool.New(st, opts(8))
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.AttachLog(l); err != nil {
		t.Fatal(err)
	}
	d.left.Store(1)
	rep, err := Recover(st, pool, l)
	if !errors.Is(err, errLogRead) {
		t.Fatalf("Recover with one failed read of the log = %v (report %+v), want the read error", err, rep)
	}
	if rep.Final.EndLSN != 0 {
		t.Fatalf("a restart that could not read the log still took its final checkpoint: %+v", rep.Final)
	}
}

func TestRedoStartsAtTheLastFinishedCheckpointNotAtTheOlderOneTheDataFileRemembers(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		name := "no page dirty at the last checkpoint"
		if dirty {
			name = "one page dirty at the last checkpoint"
		}
		t.Run(name, func(t *testing.T) {
			d := faultfs.New()
			s := mustCreate(t, d, 8)
			older, err := s.Checkpoint()
			if err != nil {
				t.Fatal(err)
			}
			if dirty {
				newPageWith(t, s, 0x31)
			}
			table := s.Pool.DirtyPages()
			last, err := s.Checkpoint()
			if err != nil {
				t.Fatal(err)
			}
			want := last.RedoLSN
			if dirty {
				if len(table) != 1 || table[0].RecLSN <= older.EndLSN || table[0].RecLSN >= last.RedoLSN {
					t.Fatalf("dirty pages %+v before the last checkpoint; want one, first changed between %d and %d", table, older.EndLSN, last.RedoLSN)
				}
				want = table[0].RecLSN
			}
			s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
			if rep.Start != older.RedoLSN || rep.Checkpoint != last.BeginLSN {
				t.Fatalf("report %+v; want analysis from the older checkpoint at %d and the last one found at %d", rep, older.RedoLSN, last.BeginLSN)
			}
			if rep.RedoFrom != want {
				t.Fatalf("redo started at %d, want %d", rep.RedoFrom, want)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
