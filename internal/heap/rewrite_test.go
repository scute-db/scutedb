package heap

import (
	"bytes"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func zeros(b []byte) bool { return bytes.Count(b, []byte{0}) == len(b) }

func offsets(p page.Page) []int {
	var out []int
	for i := 0; i < count(p); i++ {
		out = append(out, slotAt(p, i).off)
	}
	return out
}

func setHeader(t *testing.T, pool *bufpool.Pool, at core.RowID, hdr TupleHeader) {
	t.Helper()
	editResident(t, pool, at.Page, func(p page.Page) { hdr.put(p[slotAt(p, int(at.Slot)).off:]) })
}

func TestUpdatesAndMovesKeepTheTupleHeader(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	hdr := TupleHeader{Xmin: 7, Xmax: 9, Prev: core.RowID{Page: 3, Slot: 4}, Head: core.RowID{Page: 5, Slot: 6}}
	setHeader(t, pool, rid, hdr)
	want := func(step string) {
		t.Helper()
		got, _, err := h.ReadTuple(rid)
		if err != nil {
			t.Fatal(err)
		}
		if got != hdr {
			t.Fatalf("%s: header %+v, want %+v", step, got, hdr)
		}
	}
	mustUpdate(t, h, rid, blob("same", 100))
	want("update in place")
	fillPage(t, h, rid.Page, 100)
	mustUpdate(t, h, rid, blob("moved", 2000))
	want("first move")
	mustUpdate(t, h, rid, blob("moved-again", 1900))
	want("update in place at the copy")
	mustValidate(t, h)
}

func TestFreedAndShrunkBytesAreZeroed(t *testing.T) {
	h, _ := testHeap(t, 8)
	a := mustInsert(t, h, blob("a", 100))
	b := mustInsert(t, h, blob("b", 100))
	c := mustInsert(t, h, blob("c", 100))
	mustUpdate(t, h, b, blob("b", 10))
	img, err := h.PageImage(b.Page)
	if err != nil {
		t.Fatal(err)
	}
	if s := slotInfo(t, h, b); !zeros(img[s.Offset+s.Len : s.Offset+s.Cap]) {
		t.Fatal("a shrink left the old bytes after the new length")
	}
	before := slotInfo(t, h, a)
	mustUpdate(t, h, a, blob("a", 300))
	if after := slotInfo(t, h, a); after.Offset == before.Offset {
		t.Fatal("the grow did not relocate inside the page")
	}
	if img, err = h.PageImage(a.Page); err != nil {
		t.Fatal(err)
	}
	if !zeros(img[before.Offset : before.Offset+before.Cap]) {
		t.Fatal("a grow inside the page left the old bytes in the hole")
	}
	old := slotInfo(t, h, c)
	if err := h.Delete(c); err != nil {
		t.Fatal(err)
	}
	if err := h.Reclaim(c); err != nil {
		t.Fatal(err)
	}
	if img, err = h.PageImage(c.Page); err != nil {
		t.Fatal(err)
	}
	if !zeros(img[old.Offset : old.Offset+old.Cap]) {
		t.Fatal("reclaim left the record bytes behind")
	}
}

func TestAGrowThatExactlyFitsItsPageStaysThere(t *testing.T) {
	h, _ := testHeap(t, 8)
	a := mustInsert(t, h, blob("a", 100))
	mustInsert(t, h, blob("b", 100))
	img, err := h.PageImage(a.Page)
	if err != nil {
		t.Fatal(err)
	}
	n := avail(img) + slotInfo(t, h, a).Cap - TupleHeaderSize
	mustUpdate(t, h, a, blob("a", n))
	if s := slotInfo(t, h, a); s.State != Live {
		t.Fatalf("a %d-byte grow that exactly fits left the slot %s", n, s.State)
	}
	mustValidate(t, h)
}

func TestStatsCountFreeSlots(t *testing.T) {
	h, _ := testHeap(t, 8)
	mustInsert(t, h, blob("a", 10))
	b := mustInsert(t, h, blob("b", 10))
	mustInsert(t, h, blob("c", 10))
	if err := h.Delete(b); err != nil {
		t.Fatal(err)
	}
	if err := h.Reclaim(b); err != nil {
		t.Fatal(err)
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.FreeSlots != 1 || st.Live != 2 || st.Tombstones != 0 {
		t.Fatalf("stats %+v, want 1 free slot and 2 live rows", st)
	}
}

func TestAnInsertThatExactlyFillsTheGapDoesNotCompact(t *testing.T) {
	p := emptyPage()
	a := mustPut(t, p, live("a", 100))
	b := mustPut(t, p, live("b", 100))
	c := mustPut(t, p, live("c", 100))
	rec := live("e", 100)
	fill := gap(p) - SlotSize - capFor(len(rec)) - TupleHeaderSize
	d := mustPut(t, p, live("d", fill))
	release(p, b)
	if gap(p) != capFor(len(rec)) {
		t.Fatalf("setup: gap %d, want exactly %d", gap(p), capFor(len(rec)))
	}
	before := offsets(p)
	if i := mustPut(t, p, rec); i != b {
		t.Fatalf("insert took slot %d, want the free slot %d", i, b)
	}
	after := offsets(p)
	for _, i := range []int{a, c, d} {
		if before[i] != after[i] {
			t.Fatalf("slot %d moved from %d to %d; an insert that fits the gap must not compact", i, before[i], after[i])
		}
	}
	if after[b] != before[d]-capFor(len(rec)) {
		t.Fatalf("new record at %d, want it right below the lowest record at %d", after[b], before[d])
	}
}

func TestCompactionKeepsRecordsInTheirPhysicalOrder(t *testing.T) {
	p := emptyPage()
	var idx []int
	for i := 0; i < 8; i++ {
		idx = append(idx, mustPut(t, p, live("r", 40+i*13)))
	}
	release(p, idx[2])
	release(p, idx[5])
	compact(p)
	if err := ValidatePage(p, testPage); err != nil {
		t.Fatal(err)
	}
	prev := page.Size
	for i := 0; i < count(p); i++ {
		s := slotAt(p, i)
		if s.state == Free {
			continue
		}
		if s.off+s.cap != prev {
			t.Fatalf("slot %d ends at %d, want it packed right below the record before it at %d", i, s.off+s.cap, prev)
		}
		prev = s.off
	}
}
