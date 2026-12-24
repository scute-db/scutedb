package recovery

import (
	"errors"
	"io/fs"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

func beginPayload(t testing.TB, b Begin) []byte {
	t.Helper()
	p, err := EncodeBegin(b)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRecoveryRefusesALogThatDoesNotFitTheDataFile(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, s *Store)
		want  error
	}{
		{"an unknown record type", func(t *testing.T, s *Store) {
			appendRaw(t, s, wal.Record{Type: 9})
		}, ErrCorrupt},
		{"a malformed mini-transaction", func(t *testing.T, s *Store) {
			appendRaw(t, s, wal.Record{Type: wal.TypeMTR, Payload: []byte{0xff}})
		}, bufpool.ErrBadRecord},
		{"a malformed CKPT_BEGIN", func(t *testing.T, s *Store) {
			appendRaw(t, s, wal.Record{Type: wal.TypeCkptBegin, Payload: []byte{1}})
		}, ErrBadRecord},
		{"a CKPT_BEGIN that names another redo point", func(t *testing.T, s *Store) {
			appendRaw(t, s, wal.Record{Type: wal.TypeCkptBegin, Payload: beginPayload(t, Begin{RedoLSN: 33})})
		}, ErrCorrupt},
		{"a malformed CKPT_END", func(t *testing.T, s *Store) {
			appendRaw(t, s, wal.Record{Type: wal.TypeCkptEnd, Payload: []byte{1}})
		}, ErrBadRecord},
		{"a checkpoint that needs redo from before the durable redo point", func(t *testing.T, s *Store) {
			for i := 0; i < 2; i++ {
				if _, err := s.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
			at := s.Log.Tail()
			appendRaw(t, s, wal.Record{Type: wal.TypeCkptBegin, Payload: beginPayload(t, Begin{RedoLSN: at, DPT: []bufpool.DirtyPage{{ID: 1, RecLSN: firstRecord}}})})
			appendRaw(t, s, wal.Record{Type: wal.TypeCkptEnd, Payload: EncodeEnd(End{Begin: at})})
		}, ErrCorrupt},
		{"a data file whose redo point is past the end of the log", func(t *testing.T, s *Store) {
			if err := s.Pages.SetRedoLSN(1 << 40); err != nil {
				t.Fatal(err)
			}
			if err := s.Pages.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}, ErrCorrupt},
		{"a data file whose redo point is not a record", func(t *testing.T, s *Store) {
			if err := s.Pages.SetRedoLSN(uint64(s.Log.Tail()) - 3); err != nil {
				t.Fatal(err)
			}
			if err := s.Pages.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}, wal.ErrBadLSN},
		{"an allocation of a free-list page", func(t *testing.T, s *Store) {
			for i := 0; i < 3; i++ {
				id := newPageWith(t, s, 1)
				m := s.Pool.Begin()
				if err := m.Free(id); err != nil {
					t.Fatal(err)
				}
				if err := m.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < 3; i++ {
				if _, err := s.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
			lists := s.Pages.ListPages()
			if len(lists) == 0 {
				t.Fatalf("no free-list page to claim")
			}
			appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{{Kind: bufpool.EntryAlloc, Page: lists[0], PageKind: page.KindHeap}}})
		}, pagestore.ErrNotAllocated},
		{"a free of the root page", func(t *testing.T, s *Store) {
			id := newPageWith(t, s, 1)
			if err := s.Pages.SetRoot(id); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{{Kind: bufpool.EntryFree, Page: id}}})
		}, pagestore.ErrFreeRoot},
		{"a change to a page that was never allocated", func(t *testing.T, s *Store) {
			appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{{Kind: bufpool.EntryDiff, Page: 900, Ranges: []bufpool.Range{{Off: 100, Data: []byte{1}}}}}})
		}, pagestore.ErrBadPageID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := faultfs.New()
			s := mustCreate(t, d, 8)
			tc.setup(t, s)
			d.Crash(faultfs.KeepNone())
			s.Discard()
			if _, _, err := Open(d, dataName, logName, opts(8)); !errors.Is(err, tc.want) {
				t.Fatalf("Open = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCheckpointAndRecoverNeedThePoolToLogToTheSameLog(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	defer s.Close()
	other := faultfs.New()
	l, err := wal.Create(other, "other")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	bare, err := bufpool.New(s.Pages, opts(4))
	if err != nil {
		t.Fatal(err)
	}
	for name, pool := range map[string]*bufpool.Pool{"a pool with no log": bare, "a pool logging elsewhere": s.Pool} {
		if _, err := Checkpoint(s.Pages, pool, l); !errors.Is(err, ErrNotAttached) {
			t.Errorf("%s: Checkpoint = %v, want ErrNotAttached", name, err)
		}
		if _, err := Recover(s.Pages, pool, l); !errors.Is(err, ErrNotAttached) {
			t.Errorf("%s: Recover = %v, want ErrNotAttached", name, err)
		}
	}
	if _, err := Checkpoint(s.Pages, nil, nil); !errors.Is(err, ErrNotAttached) {
		t.Errorf("Checkpoint(nil) = %v", err)
	}
}

func TestACheckpointStopsAtTheFirstStepThatFails(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	newPageWith(t, s, 3)
	d.FailSyncs(dataName, 1)
	if _, err := s.Checkpoint(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("a checkpoint whose data fsync fails = %v", err)
	}
	if len(s.Pool.DirtyPages()) == 0 {
		t.Fatalf("a failed checkpoint marked pages clean")
	}
	if err := s.Close(); !errors.Is(err, pagestore.ErrPoisoned) {
		t.Fatalf("Close after a failed checkpoint = %v, want ErrPoisoned", err)
	}
	for name, fail := range map[string]func(d *faultfs.FS, s *Store){
		"a log that cannot take the CKPT_BEGIN": func(d *faultfs.FS, s *Store) {
			d.FailSyncs(logName, 1)
			s.Commit()
		},
		"a log flush that fails": func(d *faultfs.FS, s *Store) { d.FailSyncs(logName, 1) },
	} {
		d := faultfs.New()
		s := mustCreate(t, d, 8)
		newPageWith(t, s, 3)
		fail(d, s)
		if _, err := s.Checkpoint(); !errors.Is(err, wal.ErrPoisoned) {
			t.Fatalf("%s: Checkpoint = %v, want ErrPoisoned", name, err)
		}
		s.Discard()
	}
}

func TestTheStoreRefusesBadFilesAndUseAfterClose(t *testing.T) {
	d := faultfs.New()
	if _, err := Create(d, "", logName, opts(4)); err == nil {
		t.Fatalf("Create with no data file name succeeded")
	}
	if _, err := Create(d, dataName, logName, opts(0)); !errors.Is(err, bufpool.ErrBadOptions) {
		t.Fatalf("Create with no frames = %v", err)
	}
	if _, _, err := Open(d, "missing", logName, opts(4)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open of a missing data file = %v", err)
	}
	d = faultfs.New()
	s := mustCreate(t, d, 4)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(d, dataName, "wal2", opts(4)); err == nil {
		t.Fatalf("Create over an existing data file succeeded")
	}
	if _, err := Create(d, "data2.db", logName, opts(4)); !errors.Is(err, wal.ErrExists) {
		t.Fatalf("Create over an existing log = %v, want ErrExists", err)
	}
	if _, _, err := Open(d, dataName, "nolog", opts(4)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open without a log = %v", err)
	}
	if _, _, err := Open(d, dataName, logName, opts(0)); !errors.Is(err, bufpool.ErrBadOptions) {
		t.Fatalf("Open with no frames = %v", err)
	}
	if _, _, err := Open(d, logName, logName, opts(4)); err == nil {
		t.Fatalf("Open of a log as a data file succeeded")
	}
	if err := s.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("a second Close = %v", err)
	}
	if err := s.Commit(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Commit after Close = %v", err)
	}
	if _, err := s.Checkpoint(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Checkpoint after Close = %v", err)
	}
	if err := s.Discard(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Discard after Close = %v", err)
	}
	s, _ = mustOpen(t, d, 4)
	if err := s.Discard(); err != nil {
		t.Fatal(err)
	}
	s, _ = mustOpen(t, d, 4)
	d.FailSyncs(logName, 1)
	if err := s.Close(); !errors.Is(err, wal.ErrPoisoned) {
		t.Fatalf("Close whose log fsync fails = %v", err)
	}
	s, _ = mustOpen(t, d, 4)
	if err := s.Log.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); !errors.Is(err, wal.ErrClosed) {
		t.Fatalf("Close with the log already closed = %v", err)
	}
}
