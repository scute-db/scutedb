package pagestore

import (
	"errors"
	"math/rand"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
)

func redoSorted(ids []core.PageID) []core.PageID {
	out := append([]core.PageID(nil), ids...)
	sort.Slice(out, func(a, b int) bool { return out[a] < out[b] })
	return out
}

func redoSame(a, b []core.PageID) bool {
	a, b = redoSorted(a), redoSorted(b)
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func redoCheckpoint(t *testing.T, s *Store) {
	t.Helper()
	if err := s.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := s.Verify(); err != nil {
		t.Fatalf("Verify after a checkpoint: %v", err)
	}
}

func TestEnsureAllocatedLeavesAPageThatIsAlreadyAllocatedExactlyAsItIs(t *testing.T) {
	disk, s := faultCreate(t)
	defer s.Discard()
	id := faultAlloc(t, s, 0x5a)
	before := faultRaw(t, disk, id)
	stats := s.Stats()
	for i := 0; i < 3; i++ {
		if err := s.EnsureAllocated(id, page.KindBTreeLeaf); err != nil {
			t.Fatalf("EnsureAllocated: %v", err)
		}
	}
	if after := faultRaw(t, disk, id); string(after) != string(before) {
		t.Fatalf("EnsureAllocated rewrote a page that was already allocated")
	}
	if got := s.Stats(); got != stats {
		t.Fatalf("stats changed from %+v to %+v for a page that was already allocated", stats, got)
	}
	if !s.Allocated(id) || s.Allocated(id+1) || s.Allocated(MetaPage) {
		t.Fatalf("Allocated reports %v %v %v, want true false false", s.Allocated(id), s.Allocated(id+1), s.Allocated(MetaPage))
	}
}

func TestEnsureAllocatedClaimsAPageBeyondTheEndAndParksTheGapAsPending(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	first := faultAlloc(t, s, 1)
	target := first + 40
	if err := s.EnsureAllocated(target, page.KindHeap); err != nil {
		t.Fatalf("EnsureAllocated(%d): %v", target, err)
	}
	m := s.Meta()
	if m.NextPage != target+1 {
		t.Fatalf("next page is %d, want %d", m.NextPage, target+1)
	}
	if m.FilePages <= uint32(target) || m.FilePages%ChunkPages != 0 {
		t.Fatalf("the file holds %d pages, want a whole number of chunks past page %d", m.FilePages, target)
	}
	var gap []core.PageID
	for g := first + 1; g < target; g++ {
		gap = append(gap, g)
	}
	if got := s.PendingPages(); !redoSame(got, gap) {
		t.Fatalf("pending pages are %v, want the gap %v", redoSorted(got), gap)
	}
	p, err := s.Read(target)
	if err != nil {
		t.Fatalf("Read(%d): %v", target, err)
	}
	if p.ID() != target || p.Kind() != page.KindHeap || p.FreeStart() != page.HeaderSize || p.FreeEnd() != page.Size {
		t.Fatalf("the claimed page is id %d kind %s free %d..%d", p.ID(), p.Kind(), p.FreeStart(), p.FreeEnd())
	}
	if _, err := s.Read(first + 1); !errors.Is(err, ErrNotAllocated) {
		t.Fatalf("reading a gap page: %v, want ErrNotAllocated", err)
	}
	if err := s.EnsureAllocated(first+3, page.KindBTreeInternal); err != nil {
		t.Fatalf("EnsureAllocated of a gap page: %v", err)
	}
	if p, err := s.Read(first + 3); err != nil || p.Kind() != page.KindBTreeInternal {
		t.Fatalf("the gap page after it was claimed: %v %v", p.Kind(), err)
	}
	redoCheckpoint(t, s)
	if got := len(s.FreePages()); got != len(gap)-1 {
		t.Fatalf("%d pages free after the checkpoint, the gap held %d besides the claimed one", got, len(gap)-1)
	}
	if st := s.Stats(); st.Allocated != 2 || st.Reused != 1 {
		t.Fatalf("stats %+v, want 2 fresh allocations and 1 reuse", st)
	}
}

func TestEnsureAllocatedTakesAFreePageOutOfTheFreeListAndFormatsIt(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	a, b, c := faultAlloc(t, s, 1), faultAlloc(t, s, 2), faultAlloc(t, s, 3)
	for _, id := range []core.PageID{a, b, c} {
		if err := s.Free(id); err != nil {
			t.Fatal(err)
		}
	}
	redoCheckpoint(t, s)
	free := s.FreePages()
	if len(free) != 3 || len(s.ListPages()) != 1 {
		t.Fatalf("free pages %v and list pages %v, want three and one", free, s.ListPages())
	}
	pick := free[0]
	if err := s.EnsureAllocated(pick, page.KindBTreeLeaf); err != nil {
		t.Fatalf("EnsureAllocated: %v", err)
	}
	if got := s.FreePages(); len(got) != 2 || got[0] == pick || got[1] == pick {
		t.Fatalf("free pages %v after claiming %d", got, pick)
	}
	p, err := s.Read(pick)
	if err != nil || p.Kind() != page.KindBTreeLeaf || p.ItemCount() != 0 {
		t.Fatalf("the claimed page: %v, %v", err, p)
	}
	list := s.ListPages()[0]
	if err := s.EnsureAllocated(list, page.KindHeap); !errors.Is(err, ErrNotAllocated) {
		t.Fatalf("claiming a free-list page: %v, want ErrNotAllocated", err)
	}
	if err := s.EnsureAllocated(MetaPage, page.KindHeap); !errors.Is(err, ErrBadPageID) {
		t.Fatalf("claiming the meta page: %v, want ErrBadPageID", err)
	}
	redoCheckpoint(t, s)
	if !s.Allocated(pick) {
		t.Fatalf("page %d is not allocated after the checkpoint", pick)
	}
}

func TestEnsureAllocatedBringsBackAPageThatIsWaitingToBeFreed(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	id := faultAlloc(t, s, 9)
	if err := s.FreeAt(id, 500); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureAllocated(id, page.KindHeap); err != nil {
		t.Fatalf("EnsureAllocated: %v", err)
	}
	if len(s.PendingPages()) != 0 || !s.Allocated(id) {
		t.Fatalf("pending %v, allocated %v", s.PendingPages(), s.Allocated(id))
	}
	if err := s.FreeAt(id, 0); err != nil {
		t.Fatalf("freeing it again: %v", err)
	}
	redoCheckpoint(t, s)
	if len(s.PendingPages()) != 0 {
		t.Fatalf("the old free's LSN outlived the page: pending %v", s.PendingPages())
	}
}

func TestEnsureFreedIsIdempotentInEveryStateOfAPage(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	root, a, b := faultAlloc(t, s, 1), faultAlloc(t, s, 2), faultAlloc(t, s, 3)
	if err := s.SetRoot(root); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureFreed(MetaPage); !errors.Is(err, ErrFreeMeta) {
		t.Fatalf("freeing the meta page: %v", err)
	}
	if err := s.EnsureFreed(root); !errors.Is(err, ErrFreeRoot) {
		t.Fatalf("freeing the root: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := s.EnsureFreed(a); err != nil {
			t.Fatalf("EnsureFreed round %d: %v", i, err)
		}
	}
	if got := s.PendingPages(); !redoSame(got, []core.PageID{a}) {
		t.Fatalf("pending %v, want only page %d once", got, a)
	}
	if st := s.Stats(); st.Freed != 1 {
		t.Fatalf("Freed counts %d, want 1 however often it is repeated", st.Freed)
	}
	redoCheckpoint(t, s)
	for i := 0; i < 2; i++ {
		if err := s.EnsureFreed(a); err != nil {
			t.Fatalf("EnsureFreed of a free page: %v", err)
		}
	}
	list := s.ListPages()
	if len(list) != 1 {
		t.Fatalf("list pages %v", list)
	}
	if err := s.EnsureFreed(list[0]); err != nil {
		t.Fatalf("EnsureFreed of a free-list page: %v", err)
	}
	if len(s.PendingPages()) != 0 {
		t.Fatalf("pending %v after no-op frees", s.PendingPages())
	}
	far := b + 20
	if err := s.EnsureFreed(far); err != nil {
		t.Fatalf("EnsureFreed beyond the end: %v", err)
	}
	if s.Meta().NextPage != far+1 || s.Allocated(far) {
		t.Fatalf("next page %d, allocated(%d)=%v", s.Meta().NextPage, far, s.Allocated(far))
	}
	redoCheckpoint(t, s)
	if !s.Allocated(b) || !s.Allocated(root) {
		t.Fatalf("pages that were never freed are gone")
	}
}

func TestALoggedFreeIsPromotedOnlyOnceTheRedoPointHasPassedIt(t *testing.T) {
	disk, s := faultCreate(t)
	a, b, c := faultAlloc(t, s, 1), faultAlloc(t, s, 2), faultAlloc(t, s, 3)
	redoCheckpoint(t, s)
	if err := s.FreeAt(a, 100); err != nil {
		t.Fatal(err)
	}
	if err := s.FreeAt(b, 200); err != nil {
		t.Fatal(err)
	}
	if err := s.Free(c); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if got := s.PendingPages(); !redoSame(got, []core.PageID{a, b}) {
		t.Fatalf("with the redo point at 0, pending is %v, want %v", got, []core.PageID{a, b})
	}
	if s.Dirty() {
		t.Fatalf("a checkpoint that holds frees back still leaves the store clean")
	}
	if err := s.SetRedoLSN(100); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if got := s.PendingPages(); !redoSame(got, []core.PageID{a, b}) {
		t.Fatalf("with the redo point at 100, a free logged at 100 must wait: pending %v", got)
	}
	if err := s.SetRedoLSN(101); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if got := s.PendingPages(); !redoSame(got, []core.PageID{b}) {
		t.Fatalf("with the redo point at 101, pending is %v, want only %d", got, b)
	}
	if s.Allocated(a) || s.Allocated(b) {
		t.Fatalf("a freed page reads as allocated")
	}
	if _, err := s.Read(b); !errors.Is(err, ErrNotAllocated) {
		t.Fatalf("reading a page that waits to be freed: %v", err)
	}
	if err := s.FreeAt(b, 300); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("freeing a waiting page again: %v, want ErrDoubleFree", err)
	}
	if err := s.CanFree(b); !errors.Is(err, ErrDoubleFree) {
		t.Fatalf("CanFree of a waiting page: %v", err)
	}

	if err := s.Discard(); err != nil {
		t.Fatal(err)
	}
	disk.Crash(faultfs.KeepNone())
	s = faultReopen(t, disk)
	defer s.Discard()
	if !s.Allocated(b) {
		t.Fatalf("page %d was held back, so the file must still call it allocated", b)
	}
	if s.Allocated(a) || s.Allocated(c) {
		t.Fatalf("pages %d and %d were promoted, so the file must call them free", a, c)
	}
	if err := s.EnsureFreedAt(b, 200); err != nil {
		t.Fatalf("redo of the free: %v", err)
	}
	if err := s.SetRedoLSN(201); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if len(s.PendingPages()) != 0 || s.Allocated(b) {
		t.Fatalf("pending %v after the redo point passed every free", s.PendingPages())
	}
}

func TestEnsureFreedAtKeepsTheLatestLSNOfAWaitingPage(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Discard()
	a := faultAlloc(t, s, 1)
	if err := s.EnsureFreedAt(a, 50); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureFreedAt(a, 300); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureFreedAt(a, 10); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRedoLSN(200); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if got := s.PendingPages(); !redoSame(got, []core.PageID{a}) {
		t.Fatalf("pending %v: the free at 300 must outlast a redo point of 200", got)
	}
	if err := s.SetRedoLSN(301); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if len(s.PendingPages()) != 0 {
		t.Fatalf("pending %v", s.PendingPages())
	}
}

func TestCanFreeSaysWhatFreeWouldSayAndChangesNothing(t *testing.T) {
	_, s := faultCreate(t)
	root, a := faultAlloc(t, s, 1), faultAlloc(t, s, 2)
	if err := s.SetRoot(root); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	cases := []struct {
		id   core.PageID
		want error
	}{{MetaPage, ErrFreeMeta}, {root, ErrFreeRoot}, {a + 5, ErrBadPageID}, {a, nil}}
	for _, c := range cases {
		if err := s.CanFree(c.id); !errors.Is(err, c.want) {
			t.Errorf("CanFree(%d) = %v, want %v", c.id, err, c.want)
		}
	}
	if s.Dirty() || len(s.PendingPages()) != 0 {
		t.Fatalf("CanFree changed the store")
	}
	if err := s.Free(a); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	if err := s.CanFree(s.ListPages()[0]); !errors.Is(err, ErrNotAllocated) {
		t.Fatalf("CanFree of a free-list page: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"CanFree":         s.CanFree(a),
		"FreeAt":          s.FreeAt(a, 1),
		"EnsureAllocated": s.EnsureAllocated(a, page.KindHeap),
		"EnsureFreed":     s.EnsureFreed(a),
	} {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("%s on a closed store: %v, want ErrClosed", name, err)
		}
	}
}

func TestEnsureAllocatedAndEnsureFreedReportAFullOrFailingFile(t *testing.T) {
	disk, s := faultCreate(t)
	defer s.Discard()
	top := core.PageID(MaxPages)
	if err := s.EnsureAllocated(top, page.KindHeap); !errors.Is(err, ErrFull) {
		t.Fatalf("claiming the last page id: %v, want ErrFull", err)
	}
	if err := s.EnsureFreed(top); !errors.Is(err, ErrFull) {
		t.Fatalf("freeing the last page id: %v, want ErrFull", err)
	}
	a := faultAlloc(t, s, 1)
	if err := s.Free(a); err != nil {
		t.Fatal(err)
	}
	redoCheckpoint(t, s)
	before := s.Meta()
	disk.Crash(faultfs.KeepAll())
	if err := s.EnsureAllocated(a, page.KindHeap); !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("claiming a free page on a dead file: %v", err)
	}
	if got := s.FreePages(); len(got) != 1 || got[0] != a || s.Allocated(a) {
		t.Fatalf("a failed claim took page %d off the free list: %v", a, got)
	}
	far := before.NextPage + ChunkPages*3
	if err := s.EnsureAllocated(far, page.KindHeap); !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("claiming past the end of a dead file: %v", err)
	}
	if err := s.EnsureFreed(far); !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("freeing past the end of a dead file: %v", err)
	}
	if got := s.Meta(); got != before {
		t.Fatalf("failed calls changed the store from %+v to %+v", before, got)
	}
}

func TestRandomRedoCallsKeepTheStoreConsistentAndAgreeWithAModel(t *testing.T) {
	for seed := int64(1); seed <= 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		disk, s := faultCreate(t)
		model := map[core.PageID]bool{}
		limit := core.PageID(1)
		redo := uint64(0)
		for step := 0; step < 200; step++ {
			id := core.PageID(1 + rng.Intn(int(limit)+6))
			switch r := rng.Intn(10); {
			case r < 4:
				err := s.EnsureAllocated(id, page.KindHeap)
				if err != nil {
					if !errors.Is(err, ErrNotAllocated) {
						t.Fatalf("seed %d step %d: EnsureAllocated(%d): %v", seed, step, id, err)
					}
					continue
				}
				model[id] = true
				if id >= limit {
					limit = id + 1
				}
			case r < 8:
				lsn := uint64(0)
				if rng.Intn(2) == 0 {
					lsn = redo + uint64(rng.Intn(50))
				}
				if err := s.EnsureFreedAt(id, lsn); err != nil {
					t.Fatalf("seed %d step %d: EnsureFreedAt(%d, %d): %v", seed, step, id, lsn, err)
				}
				delete(model, id)
				if id >= limit {
					limit = id + 1
				}
			case r < 9:
				redo += uint64(rng.Intn(40))
				if err := s.SetRedoLSN(redo); err != nil {
					t.Fatal(err)
				}
				redoCheckpoint(t, s)
				limit = s.Meta().NextPage
			default:
				if err := s.Verify(); err != nil {
					t.Fatalf("seed %d step %d: Verify: %v", seed, step, err)
				}
			}
			for id := core.PageID(1); id < limit; id++ {
				if got := s.Allocated(id); got != model[id] {
					t.Fatalf("seed %d step %d: page %d allocated=%v, the model says %v", seed, step, id, got, model[id])
				}
			}
		}
		redoCheckpoint(t, s)
		held := s.PendingPages()
		if err := s.Close(); err != nil {
			t.Fatalf("seed %d: Close: %v", seed, err)
		}
		s = faultReopen(t, disk)
		var back []core.PageID
		for id := core.PageID(1); id < s.Meta().NextPage; id++ {
			if model[id] && !s.Allocated(id) {
				t.Fatalf("seed %d: page %d was allocated and is not after a reopen", seed, id)
			}
			if !model[id] && s.Allocated(id) {
				back = append(back, id)
			}
		}
		if !redoSame(back, held) {
			t.Fatalf("seed %d: pages %v came back allocated, want exactly the frees still held back %v", seed, back, redoSorted(held))
		}
		if err := s.Verify(); err != nil {
			t.Fatalf("seed %d: Verify after reopen: %v", seed, err)
		}
		s.Discard()
	}
}
