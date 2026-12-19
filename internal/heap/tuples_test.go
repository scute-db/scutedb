package heap

import (
	"testing"

	"github.com/scute-db/scutedb/internal/core"
)

func stampHeader(t *testing.T, h *Heap, rid core.RowID, skip int, hdr TupleHeader) {
	t.Helper()
	f, err := h.pool.Fetch(rid.Page)
	if err != nil {
		t.Fatal(err)
	}
	h.pool.WLatch(f)
	p := f.Page()
	hdr.put(stored(p, slotAt(p, int(rid.Slot)))[skip:])
	h.pool.WUnlatch(f)
	if err := h.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
}

func TestScanTuplesReportsEachRowsStoredHeaderIncludingAMovedRow(t *testing.T) {
	h, pool := testHeap(t, 8)
	plain := mustInsert(t, h, blob("plain", 100))
	moved := mustInsert(t, h, blob("moved", 100))
	fillPage(t, h, plain.Page, 100)
	mustUpdate(t, h, moved, blob("moved-big", 2000))
	fwd := slotInfo(t, h, moved).Forward
	a := TupleHeader{Xmin: 7, Xmax: 9, Prev: core.RowID{Page: 3, Slot: 4}, Head: plain}
	b := TupleHeader{Xmin: 11, Head: moved}
	stampHeader(t, h, plain, 0, a)
	stampHeader(t, h, fwd, CopyPrefixSize, b)
	it, err := h.ScanTuples()
	if err != nil {
		t.Fatal(err)
	}
	got := map[core.RowID]TupleHeader{}
	peak := 0
	for it.Next() {
		got[it.RowID()] = it.Header()
		if n := it.Buffered(); n > peak {
			peak = n
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if got[plain] != a || got[moved] != b {
		t.Fatalf("headers %+v and %+v, want %+v and %+v", got[plain], got[moved], a, b)
	}
	if len(got) < 3 || peak < 1 || peak >= len(got) {
		t.Fatalf("%d rows, peak buffer %d", len(got), peak)
	}
	if err := it.Close(); err != nil || it.Buffered() != 0 {
		t.Fatalf("close left %d buffered: %v", it.Buffered(), err)
	}
	noPins(t, pool)
	if _, err := h.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.ScanTuples(); err == nil {
		t.Fatal("a closed heap must refuse a scan")
	}
	if _, err := h.Scan(); err == nil {
		t.Fatal("a closed heap must refuse a scan")
	}
}
