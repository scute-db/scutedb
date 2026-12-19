package heap

import (
	"bytes"
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func TestMutatorsRefuseANilAForeignOrABusyMiniTransaction(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, []byte("x"))
	other := newPool(t, 4)
	ops := map[string]func(m *bufpool.MTR) error{
		"insert":  func(m *bufpool.MTR) error { _, err := h.InsertMTR(m, nil); return err },
		"update":  func(m *bufpool.MTR) error { _, err := h.UpdateMTR(m, rid, nil); return err },
		"delete":  func(m *bufpool.MTR) error { return h.DeleteMTR(m, rid) },
		"reclaim": func(m *bufpool.MTR) error { return h.ReclaimMTR(m, rid) },
	}
	for name, op := range ops {
		if err := op(nil); !errors.Is(err, ErrNoMTR) {
			t.Fatalf("%s with nil: %v", name, err)
		}
		if err := op(other.Begin()); !errors.Is(err, ErrOtherPool) {
			t.Fatalf("%s with another pool's MTR: %v", name, err)
		}
		m := pool.Begin()
		if _, err := h.InsertMTR(m, []byte("first")); err != nil {
			t.Fatal(err)
		}
		if err := op(m); !errors.Is(err, ErrMTRBusy) {
			t.Fatalf("%s in an MTR that already changed the heap: %v", name, err)
		}
		if err := m.Abort(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.InsertMTR(pool.Begin(), make([]byte, MaxRecordSize+1)); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("insertMTR too large: %v", err)
	}
	if _, err := h.UpdateMTR(pool.Begin(), rid, make([]byte, MaxRecordSize+1)); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("updateMTR too large: %v", err)
	}
	noPins(t, pool)
	mustRead(t, h, rid, []byte("x"))
}

func TestAnInsertMTRCarriesItsUndoRecordAndCommits(t *testing.T) {
	h, pool := testHeap(t, 8)
	m := pool.Begin()
	rid, err := h.InsertMTR(m, []byte("logged"))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SetUndo(7, 0, []byte{byte(rid.Slot)}); err != nil {
		t.Fatal(err)
	}
	if mod := m.Modified(); len(mod) != 1 || mod[0] != rid.Page {
		t.Fatalf("MTR modified %v, want only page %d", mod, rid.Page)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	mustRead(t, h, rid, []byte("logged"))
	noPins(t, pool)
}

func TestAnAbortedMiniTransactionLeavesThePageExactlyAsItWas(t *testing.T) {
	h, pool := testHeap(t, 8)
	keep := mustInsert(t, h, blob("keep", 100))
	dead := mustInsert(t, h, blob("dead", 100))
	if err := h.Delete(dead); err != nil {
		t.Fatal(err)
	}
	before, err := h.PageImage(keep.Page)
	if err != nil {
		t.Fatal(err)
	}
	steps := []func(m *bufpool.MTR) error{
		func(m *bufpool.MTR) error { _, err := h.InsertMTR(m, blob("new", 300)); return err },
		func(m *bufpool.MTR) error { _, err := h.UpdateMTR(m, keep, blob("grown", 900)); return err },
		func(m *bufpool.MTR) error { return h.DeleteMTR(m, keep) },
		func(m *bufpool.MTR) error { return h.ReclaimMTR(m, dead) },
	}
	for i, step := range steps {
		m := pool.Begin()
		if err := step(m); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if err := m.Abort(); err != nil {
			t.Fatal(err)
		}
		after, err := h.PageImage(keep.Page)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatalf("step %d: abort did not restore the page", i)
		}
		noPins(t, pool)
	}
	m := pool.Begin()
	if err := h.ReclaimMTR(m, dead); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	m = pool.Begin()
	if err := h.DeleteMTR(m, keep); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Read(keep); !errors.Is(err, ErrNoRow) {
		t.Fatalf("read after committed DeleteMTR: %v", err)
	}
	mustValidate(t, h)
}

func TestAnAbortedExtendLeavesTheChainAsItWasAndTheNextExtendRelinks(t *testing.T) {
	h, pool := testHeap(t, 8)
	fillPage(t, h, h.Head(), 300)
	m := pool.Begin()
	rid, err := h.InsertMTR(m, blob("on-a-new-page", 300))
	if err != nil {
		t.Fatal(err)
	}
	if rid.Page == h.Head() {
		t.Fatal("expected an extend")
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Pages != 1 {
		t.Fatalf("after the aborted extend the chain has %d pages", st.Pages)
	}
	img, err := h.PageImage(h.Head())
	if err != nil {
		t.Fatal(err)
	}
	if nextOf(img) != 0 {
		t.Fatalf("head still links to %d", nextOf(img))
	}
	for i := 0; i < 30; i++ {
		mustInsert(t, h, blob("after", 300))
	}
	if st, err = h.Stats(); err != nil {
		t.Fatal(err)
	}
	if len(h.FreeSpace()) != st.Pages {
		t.Fatalf("free space map knows %d pages, the chain has %d", len(h.FreeSpace()), st.Pages)
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestACommittedExtendInACallersMTRIsAdoptedByTheNextExtend(t *testing.T) {
	h, pool := testHeap(t, 8)
	fillPage(t, h, h.Head(), 300)
	m := pool.Begin()
	rid, err := h.InsertMTR(m, blob("mtr-row", 300))
	if err != nil {
		t.Fatal(err)
	}
	if !m.HasLock(&h.mu) {
		t.Fatal("an extend inside a caller's MTR must keep the heap mutex until the MTR ends")
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	next := mustInsert(t, h, blob("next", 300))
	if next.Page != rid.Page {
		t.Fatalf("the next insert went to page %d instead of the new tail %d", next.Page, rid.Page)
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Pages != 2 || len(h.FreeSpace()) != 2 {
		t.Fatalf("pages %d, map %v", st.Pages, h.FreeSpace())
	}
	mustRead(t, h, rid, blob("mtr-row", 300))
	noPins(t, pool)
	mustValidate(t, h)
}

func TestAnAbortedMoveInACallersMTRLeavesOnlyAnOrphanCopy(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	m := pool.Begin()
	if _, err := h.UpdateMTR(m, rid, blob("moved", 2000)); err != nil {
		t.Fatal(err)
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	mustRead(t, h, rid, blob("row", 100))
	if o := orphans(t, h); len(o) != 1 {
		t.Fatalf("orphans %v, want the one copy whose pointer was rolled back", o)
	}
	mustValidate(t, h)
	m = pool.Begin()
	if _, err := h.UpdateMTR(m, rid, blob("moved", 2000)); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	mustRead(t, h, rid, blob("moved", 2000))
	noPins(t, pool)
	mustValidate(t, h)
}

func TestTheHeapMutexIsTakenOnlyWithNoPageHeld(t *testing.T) {
	h, pool := testHeap(t, 6)
	extends := 0
	h.pause = func(stage string, m *bufpool.MTR) {
		if stage != "extend" {
			return
		}
		extends++
		if m.Held() != 0 {
			t.Errorf("extend took the heap mutex while its MTR held %d pages (rule C4)", m.Held())
		}
		if h.mu.TryLock() {
			t.Error("extend runs without the heap mutex")
			h.mu.Unlock()
		}
	}
	var rids []core.RowID
	for i := 0; i < 80; i++ {
		rids = append(rids, mustInsert(t, h, blob("row", 200)))
	}
	for i, rid := range rids[:20] {
		mustUpdate(t, h, rid, blob("grow", 1500+i))
	}
	m := pool.Begin()
	fillPage(t, h, h.FreeSpace()[len(h.FreeSpace())-1].Page, 200)
	if _, err := h.InsertMTR(m, blob("mtr", 3000)); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if extends < 10 {
		t.Fatalf("only %d extends ran", extends)
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestAMoveRevalidatesTheSourceAndDropsItsCopyWhenTheRowWasDeleted(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	before := slotInfo(t, h, rid)
	h.pause = func(stage string, m *bufpool.MTR) {
		if stage == "move" {
			h.pause = nil
			if err := h.Delete(rid); err != nil {
				t.Errorf("delete during move: %v", err)
			}
		}
	}
	if _, err := h.Update(rid, blob("moved", 2000)); !errors.Is(err, ErrNoRow) {
		t.Fatalf("update that lost to a delete: %v, want ErrNoRow", err)
	}
	ts := slotInfo(t, h, rid)
	if ts.State != Tombstone || !bytes.Equal(ts.Bytes, before.Bytes) || ts.Cap != before.Cap {
		t.Fatalf("tombstone %+v changed; want the bytes from before the update", ts)
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Copies != 0 {
		t.Fatalf("%d copies left behind", st.Copies)
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestAMoveThatLosesARaceRetriesAndLeavesOneHop(t *testing.T) {
	for _, secondMove := range []bool{false, true} {
		h, pool := testHeap(t, 8)
		rid := mustInsert(t, h, blob("row", 100))
		fillPage(t, h, rid.Page, 100)
		if secondMove {
			mustUpdate(t, h, rid, blob("first", 1000))
			fillPage(t, h, slotInfo(t, h, rid).Forward.Page, 100)
		}
		fired := false
		h.pause = func(stage string, m *bufpool.MTR) {
			if stage == "move" && !fired {
				fired = true
				mustUpdate(t, h, rid, blob("rival", 2500))
			}
		}
		mustUpdate(t, h, rid, blob("winner", 3500))
		h.pause = nil
		if !fired {
			t.Fatal("no move happened")
		}
		mustRead(t, h, rid, blob("winner", 3500))
		info := slotInfo(t, h, rid)
		if info.State != Moved {
			t.Fatalf("origin %s", info.State)
		}
		if cp := slotInfo(t, h, info.Forward); !cp.Copy || cp.Origin != rid {
			t.Fatalf("pointer leads to %+v", cp)
		}
		st, err := h.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.Copies != 1 || st.Moved != 1 {
			t.Fatalf("second move %v: stats %+v, want exactly one copy", secondMove, st)
		}
		noPins(t, pool)
		noOrphans(t, h)
		mustValidate(t, h)
	}
}

func TestExtendRefusesToTakeTheHeapMutexWhileItsMTRHoldsAPage(t *testing.T) {
	h, pool := testHeap(t, 8)
	m := pool.Begin()
	f, err := m.Fetch(h.Head())
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.extend(m, liveForm(TupleHeader{}, []byte("x")), 0); !errors.Is(err, ErrLockOrder) {
		t.Fatalf("extend with a latched page: %v, want ErrLockOrder", err)
	}
	if m.HasLock(&h.mu) || !h.mu.TryLock() {
		t.Fatal("extend took the heap mutex while a page latch was held")
	}
	h.mu.Unlock()
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	noPins(t, pool)
}

type allocFail struct {
	bufpool.Source
	fail bool
}

func (s *allocFail) Allocate(kind page.Kind) (page.Page, error) {
	if s.fail {
		return nil, errInjected
	}
	return s.Source.Allocate(kind)
}

func TestAFailedDeleteMTRLeavesNoPageInTheMTR(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 10))
	if err := h.Delete(rid); err != nil {
		t.Fatal(err)
	}
	m := pool.Begin()
	if err := h.DeleteMTR(m, rid); !errors.Is(err, ErrNoRow) {
		t.Fatalf("delete of a tombstone: %v, want ErrNoRow", err)
	}
	if m.Held() != 0 {
		t.Fatalf("a failed DeleteMTR left %d pages in the MTR", m.Held())
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	noPins(t, pool)
}

func TestAFailedExtendInACallersMTRStillRefusesASecondChange(t *testing.T) {
	src := &allocFail{Source: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	h, head, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	fillPage(t, h, head, 200)
	src.fail = true
	m := pool.Begin()
	if _, err := h.InsertMTR(m, blob("big", 3000)); !errors.Is(err, errInjected) {
		t.Fatalf("an insert that must extend: %v, want the injected failure", err)
	}
	if _, err := h.InsertMTR(m, nil); !errors.Is(err, ErrMTRBusy) {
		t.Fatalf("a second change in an MTR that holds the heap mutex: %v, want ErrMTRBusy", err)
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	noPins(t, pool)
}

func TestAFailedCandidateCheckReleasesThePageFromTheMTR(t *testing.T) {
	d := buildDamaged(t)
	d.edit(t, d.head, func(p page.Page) { p[slotPos(0)+7] = 0x80 })
	pool, err := bufpool.New(d.src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	h := newHeap(pool, d.head)
	h.publish(d.head, EmptyPageFree)
	m := pool.Begin()
	if _, err := h.InsertMTR(m, []byte("x")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("insert onto a damaged page: %v, want ErrCorrupt", err)
	}
	if m.Held() != 0 {
		t.Fatalf("a failed InsertMTR left %d pages in the MTR", m.Held())
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	noPins(t, pool)
}

func TestAMoveRacingASecondMoveFreesTheRightCopy(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	if spacer := mustInsert(t, h, blob("spacer", 100)); spacer.Page == rid.Page {
		t.Fatal("the spacer did not open a new page")
	}
	mustUpdate(t, h, rid, blob("first", 1000))
	first := slotInfo(t, h, rid).Forward
	if first.Slot == 0 {
		t.Fatal("the first copy is at slot 0; the setup needs it elsewhere")
	}
	fillPage(t, h, first.Page, 100)
	fired := false
	h.pause = func(stage string, m *bufpool.MTR) {
		if stage == "move" && !fired {
			fired = true
			mustUpdate(t, h, rid, blob("rival", 2500))
		}
	}
	mustUpdate(t, h, rid, blob("winner", 3500))
	h.pause = nil
	if !fired {
		t.Fatal("no move happened")
	}
	mustRead(t, h, rid, blob("winner", 3500))
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Copies != 1 || st.Moved != 1 {
		t.Fatalf("stats %+v, want exactly one copy", st)
	}
	noPins(t, pool)
	noOrphans(t, h)
	mustValidate(t, h)
}
