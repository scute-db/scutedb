package recovery

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestACloseWhoseCheckpointFailsSavesNothingMoreInTheDataFile(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	before := s.Pages.Durable()
	id := newPageWith(t, s, 0x5A)
	d.FailSyncs(logName, 1)
	if err := s.Close(); !errors.Is(err, wal.ErrPoisoned) {
		t.Fatalf("Close whose log fsync fails = %v, want wal.ErrPoisoned", err)
	}
	d.Crash(faultfs.KeepNone())
	s, rep := mustOpen(t, d, 8)
	if rep.MTRs != 0 {
		t.Fatalf("the restart found %d mini-transactions in a log whose only fsync after Create failed", rep.MTRs)
	}
	if s.Pages.Allocated(id) {
		t.Fatalf("page %d is allocated after the restart, but the log record that made it never reached the disk", id)
	}
	if got := s.Pages.Durable(); got.NextPage != before.NextPage || got.FreeCount != before.FreeCount {
		t.Fatalf("the data file hands out pages up to %d with %d free, want %d and %d as before the lost change", got.NextPage, got.FreeCount, before.NextPage, before.FreeCount)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
