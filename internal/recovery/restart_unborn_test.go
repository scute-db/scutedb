package recovery

import (
	"errors"
	"io/fs"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

func dataFileWithoutALog(t *testing.T, d *faultfs.FS, change func(st *pagestore.Store) error) {
	t.Helper()
	f, err := d.Create(dataName)
	if err != nil {
		t.Fatalf("create the data file: %v", err)
	}
	st, err := pagestore.CreateFile(f)
	if err != nil {
		t.Fatalf("pagestore.CreateFile: %v", err)
	}
	if change != nil {
		if err := change(st); err != nil {
			t.Fatalf("change the data file: %v", err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close the data file: %v", err)
	}
}

func TestOpenRefusesAMissingLogWhenTheDataFileHoldsAnyOneSignOfUse(t *testing.T) {
	cases := []struct {
		name   string
		change func(st *pagestore.Store) error
	}{
		{"a redo point", func(st *pagestore.Store) error { return st.SetRedoLSN(wal.HeaderSize) }},
		{"the position of a finished checkpoint", func(st *pagestore.Store) error { return st.SetCkptLSN(wal.HeaderSize + wal.RecordHeaderSize) }},
		{"one page", func(st *pagestore.Store) error {
			_, err := st.Allocate(page.KindHeap)
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := faultfs.New()
			dataFileWithoutALog(t, d, tc.change)
			s, _, err := Open(d, dataName, logName, opts(8))
			if err == nil {
				s.Discard()
			}
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("Open with no log next to a data file that holds %s = %v, want fs.ErrNotExist", tc.name, err)
			}
			if _, err := d.OpenExisting(logName); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("a refused Open left a log behind (opening it says %v)", err)
			}
		})
	}
}

func TestOpenOfADataFileThatNeverHeldAnythingStartsAtTheFirstRecordOfANewLog(t *testing.T) {
	d := faultfs.New()
	dataFileWithoutALog(t, d, nil)
	s, rep, err := Open(d, dataName, logName, opts(8))
	if err != nil {
		t.Fatalf("Open of a data file that never held anything, with no log: %v", err)
	}
	first := wal.LSN(wal.HeaderSize)
	if rep.Start != first || rep.RedoFrom != first || rep.End != first || rep.Records != 0 {
		t.Fatalf("report %+v; want an empty log read from its first record at %d", rep, first)
	}
	id := newPageWith(t, s, 0x3C)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s, rep = mustOpen(t, d, 8)
	if rep.Start <= first {
		t.Fatalf("after a clean close the restart reads from %d, want past the first record at %d", rep.Start, first)
	}
	if got := pageBytes(t, s, id); string(got) != string(filled(id, page.KindHeap, 0x3C)) {
		t.Fatalf("page %d did not come back from the log that Open created", id)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
