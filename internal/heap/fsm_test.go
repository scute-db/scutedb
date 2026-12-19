package heap

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
)

func hintsExact(t *testing.T, h *Heap) {
	t.Helper()
	for _, ps := range h.FreeSpace() {
		img, err := h.PageImage(ps.Page)
		if err != nil {
			t.Fatal(err)
		}
		if ps.Free != avail(img) {
			t.Fatalf("free space hint for page %d is %d, the page has %d", ps.Page, ps.Free, avail(img))
		}
	}
}

func fillThreePages(t *testing.T, h *Heap, size int) []core.RowID {
	t.Helper()
	firsts := []core.RowID{fillPage(t, h, h.Head(), size)[0]}
	for len(firsts) < 3 {
		rid := mustInsert(t, h, blob("open", size))
		if rid.Page == firsts[len(firsts)-1].Page {
			t.Fatal("expected the insert to open a new page")
		}
		fillPage(t, h, rid.Page, size)
		firsts = append(firsts, rid)
	}
	return firsts
}

func fetches(pool *bufpool.Pool) uint64 {
	st := pool.Stats()
	return st.Hits + st.Misses
}

func TestEveryMTRFormKeepsTheFreeSpaceMapExact(t *testing.T) {
	h, pool := testHeap(t, 8)
	a := mustInsert(t, h, blob("a", 100))
	m := pool.Begin()
	b, err := h.InsertMTR(m, blob("b", 300))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	hintsExact(t, h)
	m = pool.Begin()
	if _, err := h.UpdateMTR(m, a, blob("a", 900)); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	hintsExact(t, h)
	if err := h.Delete(b); err != nil {
		t.Fatal(err)
	}
	m = pool.Begin()
	if err := h.ReclaimMTR(m, b); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	hintsExact(t, h)
	noPins(t, pool)
}

func TestADroppedCopyGivesItsSpaceBackToTheFreeSpaceMap(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	h.pause = func(stage string, m *bufpool.MTR) {
		if stage == "move" {
			h.pause = nil
			if err := h.Delete(rid); err != nil {
				t.Errorf("delete during the move: %v", err)
			}
		}
	}
	if _, err := h.Update(rid, blob("moved", 2000)); !errors.Is(err, ErrNoRow) {
		t.Fatalf("update of a row deleted mid-move: %v, want ErrNoRow", err)
	}
	hintsExact(t, h)
	noPins(t, pool)
}

func TestAnInsertThatExtendPutsOnTheTailUpdatesTheTailsHint(t *testing.T) {
	h, pool := testHeap(t, 8)
	mustInsert(t, h, blob("a", 100))
	m := pool.Begin()
	if _, err := h.InsertMTR(m, blob("gone", 1000)); err != nil {
		t.Fatal(err)
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	rid := mustInsert(t, h, blob("big", 3000))
	if rid.Page != h.Head() || len(h.FreeSpace()) != 1 {
		t.Fatalf("insert landed on page %d with %d pages, want the head and one page", rid.Page, len(h.FreeSpace()))
	}
	hintsExact(t, h)
	noPins(t, pool)
}

func TestPickTakesAnOlderPageWhoseHintExactlyFits(t *testing.T) {
	h, pool := testHeap(t, 8)
	a := fillThreePages(t, h, 300)[0]
	if err := h.Delete(a); err != nil {
		t.Fatal(err)
	}
	if err := h.Reclaim(a); err != nil {
		t.Fatal(err)
	}
	n := h.FreeSpace()[0].Free - SlotSize - TupleHeaderSize
	pages := len(h.FreeSpace())
	rid := mustInsert(t, h, blob("exact", n))
	if rid.Page != a.Page || len(h.FreeSpace()) != pages {
		t.Fatalf("insert of %d bytes landed on page %d with %d pages, want page %d with %d", n, rid.Page, len(h.FreeSpace()), a.Page, pages)
	}
	noPins(t, pool)
}

func TestPutTriesAnOlderPageAfterAStaleCandidate(t *testing.T) {
	h, pool := testHeap(t, 8)
	firsts := fillThreePages(t, h, 300)
	a, b := firsts[0], firsts[1]
	if err := h.Delete(b); err != nil {
		t.Fatal(err)
	}
	m := pool.Begin()
	if err := h.ReclaimMTR(m, b); err != nil {
		t.Fatal(err)
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	if err := h.Delete(a); err != nil {
		t.Fatal(err)
	}
	if err := h.Reclaim(a); err != nil {
		t.Fatal(err)
	}
	pages := len(h.FreeSpace())
	rid := mustInsert(t, h, blob("new", 300))
	if rid.Page != a.Page || len(h.FreeSpace()) != pages {
		t.Fatalf("insert landed on page %d with %d pages, want page %d with %d", rid.Page, len(h.FreeSpace()), a.Page, pages)
	}
	noPins(t, pool)
}

func TestAPageThatRefusedAnInsertIsNotPickedAgainForTheSameInsert(t *testing.T) {
	h, pool := testHeap(t, 8)
	fillPage(t, h, h.Head(), 100)
	const n = 30
	c := capFor(TupleHeaderSize + n)
	img, err := h.PageImage(h.Head())
	if err != nil {
		t.Fatal(err)
	}
	filler := avail(img) - c - SlotSize - TupleHeaderSize
	if filler < 0 {
		t.Fatalf("setup left only %d free bytes", avail(img))
	}
	mustInsert(t, h, blob("filler", filler))
	if img, err = h.PageImage(h.Head()); err != nil {
		t.Fatal(err)
	}
	if avail(img) != c || firstFree(img) >= 0 {
		t.Fatalf("setup: head has %d free bytes and free slot %d, want exactly %d and none", avail(img), firstFree(img), c)
	}
	before := fetches(pool)
	rid := mustInsert(t, h, blob("small", n))
	used := fetches(pool) - before
	if rid.Page == h.Head() {
		t.Fatal("a row that needs a new slot fit in a page with no room for one")
	}
	if used >= pickTries {
		t.Fatalf("the insert fetched %d pages; a page that refused it was picked again", used)
	}
	hintsExact(t, h)
	noPins(t, pool)
}

func TestASecondMoveOffACopyOnTheOriginPageGivesThatSpaceBack(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillers := fillPage(t, h, rid.Page, 100)
	mustUpdate(t, h, rid, blob("first", 2000))
	away := slotInfo(t, h, rid).Forward
	if away.Page == rid.Page {
		t.Fatal("the first move stayed on the origin page")
	}
	fillPage(t, h, away.Page, 100)
	for _, f := range fillers[:21] {
		if err := h.Delete(f); err != nil {
			t.Fatal(err)
		}
		if err := h.Reclaim(f); err != nil {
			t.Fatal(err)
		}
	}
	mustUpdate(t, h, rid, blob("second", 2500))
	if home := slotInfo(t, h, rid).Forward; home.Page != rid.Page {
		t.Fatalf("the second copy landed on page %d, want the origin page %d", home.Page, rid.Page)
	}
	mustUpdate(t, h, rid, blob("third", 3500))
	if far := slotInfo(t, h, rid).Forward; far.Page == rid.Page || far.Page == away.Page {
		t.Fatalf("the third copy landed on page %d, want a new page", far.Page)
	}
	mustRead(t, h, rid, blob("third", 3500))
	hintsExact(t, h)
	noOrphans(t, h)
	mustValidate(t, h)
	noPins(t, pool)
}
