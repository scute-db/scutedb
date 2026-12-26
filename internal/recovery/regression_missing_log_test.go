package recovery

import (
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/heap"
)

func TestOpenWithAMistypedLogNameRefusesADatabaseWhoseCommitsAreOnlyInItsLog(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 20)
	h, head, err := heap.Create(s.Pool)
	if err != nil {
		t.Fatalf("heap.Create: %v", err)
	}
	fillHeap(t, h, 50, "a")
	if err := s.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	d.Crash(faultfs.KeepAll())
	s.Discard()
	typo, _, err := Open(d, dataName, "wal-typo", opts(20))
	if err == nil {
		newPageWith(t, typo, 0x77)
		cerr := typo.Close()
		got := "an error"
		s2, rep, rerr := Open(d, dataName, logName, opts(20))
		if rerr == nil {
			if h2, herr := heap.Open(s2.Pool, head); herr != nil {
				got = herr.Error()
			} else if st, serr := h2.Stats(); serr == nil {
				got = fmt.Sprintf("%d live rows, redo from %d over %d records", st.Live, rep.RedoFrom, rep.Records)
			}
			s2.Discard()
		} else {
			got = rerr.Error()
		}
		t.Fatalf("Open with a log name that does not exist succeeded (Close: %v); reopening with the right log then gives %s, want 50 rows", cerr, got)
	}
	s, _ = mustOpen(t, d, 20)
	defer s.Close()
	if n := liveRows(t, s, head); n != 50 {
		t.Fatalf("%d live rows after reopening with the right log, want 50", n)
	}
}
