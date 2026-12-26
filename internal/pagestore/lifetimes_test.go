package pagestore

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
)

func lifetimesHas(ids []core.PageID, id core.PageID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func lifetimesCloseAndLosePower(t *testing.T, disk *faultfs.FS, s *Store) *Store {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	disk.Crash(faultfs.KeepNone())
	return faultReopen(t, disk)
}

func TestEnsureAllocatedOfTheNextPageLeavesTheStoreDirtySoCloseSavesIt(t *testing.T) {
	disk, s := faultCreate(t)
	if s.Dirty() {
		t.Fatalf("a fresh store is dirty")
	}
	id := s.Meta().NextPage
	if err := s.EnsureAllocated(id, page.KindBTreeLeaf); err != nil {
		t.Fatalf("EnsureAllocated(%d): %v", id, err)
	}
	if !s.Dirty() {
		t.Fatalf("the store is clean after it handed out page %d", id)
	}
	back := lifetimesCloseAndLosePower(t, disk, s)
	defer back.Discard()
	if got := back.Meta().NextPage; got != id+1 {
		t.Fatalf("next page is %d after a clean close, want %d", got, id+1)
	}
	p, err := back.Read(id)
	if err != nil || p.Kind() != page.KindBTreeLeaf {
		t.Fatalf("the claimed page after a clean close: kind %v, error %v", p.Kind(), err)
	}
}

func TestEnsureAllocatedOfAFreeOrWaitingPageLeavesTheStoreDirtySoCloseSavesIt(t *testing.T) {
	cases := []struct {
		name string
		lsn  uint64
	}{
		{"a free page", 0},
		{"a page that waits behind the redo point", 100},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			disk, s := faultCreate(t)
			id := faultAlloc(t, s, 7)
			if err := s.FreeAt(id, c.lsn); err != nil {
				t.Fatalf("FreeAt: %v", err)
			}
			redoCheckpoint(t, s)
			if s.Dirty() || s.Allocated(id) {
				t.Fatalf("after the checkpoint dirty is %v and allocated is %v, want false and false", s.Dirty(), s.Allocated(id))
			}
			if err := s.EnsureAllocated(id, page.KindBTreeLeaf); err != nil {
				t.Fatalf("EnsureAllocated(%d): %v", id, err)
			}
			if !s.Dirty() {
				t.Fatalf("the store is clean after it took page %d back", id)
			}
			back := lifetimesCloseAndLosePower(t, disk, s)
			defer back.Discard()
			if !back.Allocated(id) {
				t.Fatalf("page %d is not allocated after a clean close", id)
			}
			p, err := back.Read(id)
			if err != nil || p.Kind() != page.KindBTreeLeaf {
				t.Fatalf("the claimed page after a clean close: kind %v, error %v", p.Kind(), err)
			}
		})
	}
}

func TestAFailedWriteInEnsureAllocatedPastTheLastPageLeavesTheStoreUnchanged(t *testing.T) {
	disk, s := faultCreate(t)
	defer s.Discard()
	first := faultAlloc(t, s, 1)
	redoCheckpoint(t, s)
	meta, stats := s.Meta(), s.Stats()
	target := first + 3
	if uint32(target) >= meta.FilePages {
		t.Fatalf("page %d is outside the %d pages the file holds, so the file would have to grow first", target, meta.FilePages)
	}
	disk.Crash(faultfs.KeepAll())
	if err := s.EnsureAllocated(target, page.KindHeap); !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("claiming page %d on a dead file: %v, want ErrCrashed", target, err)
	}
	if got := s.Meta(); got != meta {
		t.Fatalf("a failed claim changed the store from %+v to %+v", meta, got)
	}
	if got := s.Stats(); got != stats {
		t.Fatalf("a failed claim changed the stats from %+v to %+v", stats, got)
	}
	if got := s.PendingPages(); len(got) != 0 {
		t.Fatalf("a failed claim parked the gap pages %v", got)
	}
	if s.Dirty() || s.Allocated(target) {
		t.Fatalf("after a failed claim dirty is %v and allocated is %v, want false and false", s.Dirty(), s.Allocated(target))
	}
}

func TestEnsureFreedAtBeyondTheEndHoldsThePageUntilTheRedoPointPassesItsLSN(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	first := faultAlloc(t, s, 1)
	far := first + 4
	if err := s.EnsureFreedAt(far, 100); err != nil {
		t.Fatalf("EnsureFreedAt(%d, 100): %v", far, err)
	}
	redoCheckpoint(t, s)
	if got := s.PendingPages(); !redoSame(got, []core.PageID{far}) {
		t.Fatalf("with the redo point at 0, pending is %v, want only page %d", got, far)
	}
	free := s.FreePages()
	if lifetimesHas(free, far) {
		t.Fatalf("page %d was freed at LSN 100 and is reusable before the redo point passed it: %v", far, free)
	}
	for g := first + 1; g < far; g++ {
		if !lifetimesHas(free, g) {
			t.Fatalf("gap page %d is not free after the checkpoint: %v", g, free)
		}
	}
	if err := s.SetRedoLSN(101); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if got := s.PendingPages(); len(got) != 0 {
		t.Fatalf("with the redo point at 101, pending is %v, want none", got)
	}
	if !lifetimesHas(s.FreePages(), far) || s.Allocated(far) {
		t.Fatalf("page %d is not free after the redo point passed it: free %v", far, s.FreePages())
	}
}

func TestReplayingAFreeAtTheLSNTheStoreAlreadyHoldsChangesNothing(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	a, b := faultAlloc(t, s, 1), faultAlloc(t, s, 2)
	if err := s.EnsureFreedAt(a, 100); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureFreedAt(b, 200); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	before := s.PendingPages()
	if len(before) != 2 || s.Dirty() {
		t.Fatalf("after the checkpoint pending is %v and dirty is %v, want both pages and false", before, s.Dirty())
	}
	if err := s.EnsureFreedAt(a, 100); err != nil {
		t.Fatalf("replaying the free: %v", err)
	}
	if s.Dirty() {
		t.Fatalf("replaying a free the store already holds made the store dirty")
	}
	after := s.PendingPages()
	if len(after) != len(before) || after[0] != before[0] || after[1] != before[1] {
		t.Fatalf("replaying a free the store already holds changed pending from %v to %v", before, after)
	}
}

func TestAPageFreedAgainWithoutAnLSNIsNotHeldBackByItsEarlierFree(t *testing.T) {
	cases := []struct {
		name    string
		reclaim func(s *Store, id core.PageID) error
	}{
		{"taken back by Allocate", func(s *Store, id core.PageID) error {
			p, err := s.Allocate(page.KindHeap)
			if err == nil && p.ID() != id {
				return errors.New("Allocate handed out a different page")
			}
			return err
		}},
		{"taken back by EnsureAllocated", func(s *Store, id core.PageID) error {
			return s.EnsureAllocated(id, page.KindHeap)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, s := faultCreate(t)
			defer s.Discard()
			a := faultAlloc(t, s, 1)
			if err := s.FreeAt(a, 10); err != nil {
				t.Fatal(err)
			}
			if err := s.SetRedoLSN(11); err != nil {
				t.Fatal(err)
			}
			redoCheckpoint(t, s)
			if got := s.FreePages(); len(got) != 1 || got[0] != a {
				t.Fatalf("free pages are %v once the redo point passed the free, want only page %d", got, a)
			}
			if err := c.reclaim(s, a); err != nil {
				t.Fatalf("taking page %d back: %v", a, err)
			}
			if err := s.EnsureFreed(a); err != nil {
				t.Fatalf("EnsureFreed(%d): %v", a, err)
			}
			if err := s.SetRedoLSN(5); err != nil {
				t.Fatal(err)
			}
			redoCheckpoint(t, s)
			if got := s.PendingPages(); len(got) != 0 {
				t.Fatalf("a free with no LSN is still waiting after a checkpoint: pending %v", got)
			}
			if !lifetimesHas(s.FreePages(), a) {
				t.Fatalf("page %d is not reusable after the checkpoint: free %v", a, s.FreePages())
			}
		})
	}
}

func TestEnsureFreedBeyondTheEndCountsOneFreedPageHoweverOftenItIsRepeated(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	first := faultAlloc(t, s, 1)
	far := first + 5
	for round := 0; round < 3; round++ {
		if err := s.EnsureFreed(far); err != nil {
			t.Fatalf("EnsureFreed(%d) round %d: %v", far, round, err)
		}
		if got := s.Stats().Freed; got != 1 {
			t.Fatalf("round %d: Freed counts %d, want 1 for the one page that was freed", round, got)
		}
	}
	if got := len(s.PendingPages()); got != int(far-first) {
		t.Fatalf("%d pages are pending, want the freed page and the %d gap pages before it", got, far-first-1)
	}
}

func TestALifetimeCallThatGrowsTheFileCountsEveryChunkItAdded(t *testing.T) {
	cases := []struct {
		name string
		call func(s *Store, id core.PageID) error
	}{
		{"EnsureAllocated", func(s *Store, id core.PageID) error { return s.EnsureAllocated(id, page.KindHeap) }},
		{"EnsureFreed", func(s *Store, id core.PageID) error { return s.EnsureFreed(id) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, s := faultCreate(t)
			defer s.Discard()
			pages, grown := s.Meta().FilePages, s.Stats().Grown
			target := core.PageID(pages + 2*ChunkPages + 5)
			if err := c.call(s, target); err != nil {
				t.Fatalf("%s(%d): %v", c.name, target, err)
			}
			if got := s.Meta().FilePages; got != pages+3*ChunkPages {
				t.Fatalf("the file holds %d pages, want %d", got, pages+3*ChunkPages)
			}
			if got := s.Stats().Grown - grown; got != 3 {
				t.Fatalf("Grown went up by %d, want 3 for the three chunks the file gained", got)
			}
		})
	}
}
