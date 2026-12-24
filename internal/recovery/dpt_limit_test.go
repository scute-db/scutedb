package recovery

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

const smallDPT = 16

func withASmallCheckpointRecord(t *testing.T) {
	t.Helper()
	t.Cleanup(LowerMaxDPT(smallDPT))
}

func scribble(t *testing.T, s *Store, n int, fill byte) []core.PageID {
	t.Helper()
	var ids []core.PageID
	for i := 0; i < n; i++ {
		m := s.Pool.Begin()
		f, err := m.NewPage(page.KindHeap)
		if err != nil {
			t.Fatalf("NewPage %d: %v", i, err)
		}
		if err := m.WLatch(f); err != nil {
			t.Fatalf("WLatch %d: %v", i, err)
		}
		f.Page()[page.HeaderSize] = fill
		f.Page()[page.Size-1] = byte(i)
		ids = append(ids, f.ID())
		if err := m.Commit(); err != nil {
			t.Fatalf("Commit %d: %v", i, err)
		}
	}
	return ids
}

func expectScribbles(t *testing.T, s *Store, ids []core.PageID, fill byte) {
	t.Helper()
	for i, id := range ids {
		f, err := s.Pool.Fetch(id)
		if err != nil {
			t.Fatalf("page %d: %v", id, err)
		}
		a, b := f.Page()[page.HeaderSize], f.Page()[page.Size-1]
		if err := s.Pool.Unpin(f, false); err != nil {
			t.Fatal(err)
		}
		if a != fill || b != byte(i) {
			t.Fatalf("page %d holds %#x and %#x, want %#x and %#x", id, a, b, fill, byte(i))
		}
	}
}

func TestACheckpointWorksWhenMorePagesChangedThanOneCheckpointRecordHolds(t *testing.T) {
	withASmallCheckpointRecord(t)
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	first := scribble(t, s, 3*smallDPT, 0x11)
	if got := len(s.Pool.DirtyPages()); got <= smallDPT {
		t.Fatalf("%d dirty pages, the test needs more than the %d one record holds", got, smallDPT)
	}
	if _, err := EncodeBegin(Begin{RedoLSN: s.Log.Tail(), DPT: s.Pool.DirtyPages()}); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("the dirty page table fits in one record after all: %v", err)
	}
	syncs := d.SyncCount(dataName)
	res, err := s.Checkpoint()
	if err != nil {
		t.Fatalf("Checkpoint with %d pages changed since the last one: %v", len(first), err)
	}
	if res.Dirty != 0 || res.Cleaned != len(first) || res.Written == 0 || len(s.Pool.DirtyPages()) != 0 {
		t.Fatalf("result %+v with %d pages still dirty; want every one of the %d pages written, synced and cleaned before CKPT_BEGIN was built", res, len(s.Pool.DirtyPages()), len(first))
	}
	if got := d.SyncCount(dataName) - syncs; got < 2 {
		t.Fatalf("the checkpoint made %d data fsyncs; it needs one of its own before it can drop pages from the table", got)
	}
	rec, _, err := s.Log.Reader(res.BeginLSN).Next()
	if err != nil {
		t.Fatal(err)
	}
	if b, err := DecodeBegin(rec.Payload); err != nil || len(b.DPT) != 0 || b.RedoLSN != res.RedoLSN {
		t.Fatalf("the CKPT_BEGIN on the log is %+v, %v", b, err)
	}
	if _, err := s.Checkpoint(); err != nil {
		t.Fatalf("a second Checkpoint: %v", err)
	}
	second := scribble(t, s, 2*smallDPT, 0x22)
	if err := s.Close(); err != nil {
		t.Fatalf("Close with %d pages changed since the last checkpoint: %v", len(second), err)
	}
	d.Crash(faultfs.KeepAll())
	back, rep := mustOpen(t, d, 8)
	defer back.Close()
	if rep.MTRs != 0 {
		t.Fatalf("after a clean Close, restart replayed %d mini-transactions", rep.MTRs)
	}
	expectScribbles(t, back, first, 0x11)
	expectScribbles(t, back, second, 0x22)
}

func TestRestartWorksWhenRedoChangesMorePagesThanOneCheckpointRecordHolds(t *testing.T) {
	withASmallCheckpointRecord(t)
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	ids := scribble(t, s, 4*smallDPT, 0x33)
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 2; round++ {
		d.Crash(faultfs.KeepAll())
		s.Discard()
		var rep Report
		var err error
		s, rep, err = Open(d, dataName, logName, opts(8))
		if err != nil {
			t.Fatalf("restart %d, with %d pages to redo and %d to a checkpoint record: %v", round, len(ids), smallDPT, err)
		}
		if round == 0 && (rep.Formats != len(ids) || rep.Final.Cleaned != len(ids) || rep.Final.Dirty != 0) {
			t.Fatalf("restart report %+v; want %d pages formatted by redo and all of them cleaned before the final CKPT_BEGIN", rep, len(ids))
		}
		expectScribbles(t, s, ids, 0x33)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestACheckpointThatMustSyncPagesFirstReportsAFailedFsyncOfEitherFile(t *testing.T) {
	withASmallCheckpointRecord(t)
	for _, c := range []struct {
		file string
		want error
	}{
		{dataName, pagestore.ErrPoisoned},
		{logName, wal.ErrPoisoned},
	} {
		d := faultfs.New()
		s := mustCreate(t, d, 256)
		ids := scribble(t, s, 2*smallDPT, 0x44)
		tail := s.Log.Tail()
		d.FailSyncs(c.file, 1)
		res, err := s.Checkpoint()
		if !errors.Is(err, c.want) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("a checkpoint whose first fsync of %s fails returned %v", c.file, err)
		}
		if s.Log.Tail() != tail || res.BeginLSN != 0 {
			t.Fatalf("the checkpoint wrote a CKPT_BEGIN at %d though it could not sync the pages first", res.BeginLSN)
		}
		if got := len(s.Pool.DirtyPages()); got != len(ids) {
			t.Fatalf("%d pages are still in the dirty page table, want all %d: no fsync covered them", got, len(ids))
		}
		s.Discard()
	}
}
