package heap

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/storage"
)

func TestAHeapSatisfiesTheStorageEngineInterface(t *testing.T) {
	h, _ := testHeap(t, 8)
	var e storage.Engine = h
	rid, err := e.Insert([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Read(rid); err != nil {
		t.Fatal(err)
	}
	if err := e.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestInsertAndReadRoundTripWithAnAllZeroTupleHeader(t *testing.T) {
	h, pool := testHeap(t, 8)
	recs := [][]byte{nil, []byte("a"), blob("medium", 300), blob("big", MaxRecordSize)}
	var rids []core.RowID
	for _, r := range recs {
		rids = append(rids, mustInsert(t, h, r))
	}
	for i, rid := range rids {
		hdr, got, err := h.ReadTuple(rid)
		if err != nil {
			t.Fatal(err)
		}
		if hdr != (TupleHeader{}) {
			t.Fatalf("row %v has tuple header %+v, want all zeros until MVCC", rid, hdr)
		}
		if !bytes.Equal(got, recs[i]) {
			t.Fatalf("row %v: got %d bytes, want %d", rid, len(got), len(recs[i]))
		}
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestARecordOneByteOverMaxRecordSizeIsRefused(t *testing.T) {
	h, _ := testHeap(t, 8)
	_, err := h.Insert(make([]byte, MaxRecordSize+1))
	if !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("insert of %d bytes: %v, want ErrRecordTooLarge", MaxRecordSize+1, err)
	}
	rid := mustInsert(t, h, []byte("small"))
	if _, err := h.Update(rid, make([]byte, MaxRecordSize+1)); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("update to %d bytes: %v, want ErrRecordTooLarge", MaxRecordSize+1, err)
	}
	mustRead(t, h, rid, []byte("small"))
}

func TestARowOfMaxRecordSizeFillsAPageAndCanStillMove(t *testing.T) {
	h, pool := testHeap(t, 8)
	alone := mustInsert(t, h, []byte("alone"))
	big := blob("max", MaxRecordSize)
	mustUpdate(t, h, alone, big)
	if info := slotInfo(t, h, alone); info.State != Live {
		t.Fatalf("a row alone on its page grows to MaxRecordSize in place; state is %s", info.State)
	}
	small := mustInsert(t, h, []byte("small"))
	if small.Page == alone.Page {
		t.Fatal("a full page took another row")
	}
	mustInsert(t, h, []byte("neighbour"))
	mustUpdate(t, h, small, big)
	mustRead(t, h, small, big)
	info := slotInfo(t, h, small)
	if info.State != Moved {
		t.Fatalf("a row grown to MaxRecordSize next to a neighbour must move; state is %s", info.State)
	}
	cp := slotInfo(t, h, info.Forward)
	if cp.Len != CopyPrefixSize+TupleHeaderSize+MaxRecordSize {
		t.Fatalf("copy holds %d bytes, want %d", cp.Len, CopyPrefixSize+TupleHeaderSize+MaxRecordSize)
	}
	img, err := h.PageImage(info.Forward.Page)
	if err != nil {
		t.Fatal(err)
	}
	if avail(img) != 0 {
		t.Fatalf("a page holding one MaxRecordSize copy has %d bytes free, want 0", avail(img))
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestDeleteLeavesATombstoneThatKeepsItsBytesUntilReclaimFreesIt(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, []byte("victim"))
	before := slotInfo(t, h, rid)
	if err := h.Delete(rid); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Read(rid); !errors.Is(err, ErrNoRow) || !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("read of a deleted row: %v, want ErrNoRow", err)
	}
	if err := h.Delete(rid); !errors.Is(err, ErrNoRow) {
		t.Fatalf("second delete: %v, want ErrNoRow", err)
	}
	if _, err := h.Update(rid, []byte("zombie")); !errors.Is(err, ErrNoRow) {
		t.Fatalf("update of a tombstone: %v, want ErrNoRow", err)
	}
	ts := slotInfo(t, h, rid)
	if ts.State != Tombstone || !bytes.Equal(ts.Bytes, before.Bytes) || ts.Cap != before.Cap {
		t.Fatalf("tombstone is %+v, want the old bytes and capacity kept", ts)
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Tombstones != 1 || st.Live != 0 || st.FreeSlots != 0 {
		t.Fatalf("stats after delete %+v", st)
	}
	if err := h.Reclaim(rid); err != nil {
		t.Fatal(err)
	}
	fs := slotInfo(t, h, rid)
	if fs.State != Free || fs.Cap != 0 || fs.Len != 0 {
		t.Fatalf("reclaimed slot is %+v, want an empty free slot", fs)
	}
	if err := h.Reclaim(rid); !errors.Is(err, ErrNotTombstone) {
		t.Fatalf("second reclaim: %v, want ErrNotTombstone", err)
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestReclaimRefusesALiveRowAMissingSlotAndAMovedRow(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, []byte("alive"))
	if err := h.Reclaim(rid); !errors.Is(err, ErrNotTombstone) {
		t.Fatalf("reclaim of a live row: %v", err)
	}
	if err := h.Reclaim(core.RowID{Page: rid.Page, Slot: 40}); !errors.Is(err, ErrNotTombstone) {
		t.Fatalf("reclaim of a missing slot: %v", err)
	}
	fillPage(t, h, rid.Page, 200)
	mustUpdate(t, h, rid, blob("grown", 1000))
	if err := h.Reclaim(rid); !errors.Is(err, ErrNotTombstone) {
		t.Fatalf("reclaim of a moved row: %v", err)
	}
	mustRead(t, h, rid, blob("grown", 1000))
	noPins(t, pool)
}

func TestInsertPrefersAFreeSlotOverANewOne(t *testing.T) {
	h, _ := testHeap(t, 8)
	var rids []core.RowID
	for i := 0; i < 5; i++ {
		rids = append(rids, mustInsert(t, h, []byte{byte(i)}))
	}
	for _, i := range []int{3, 1} {
		if err := h.Delete(rids[i]); err != nil {
			t.Fatal(err)
		}
		if err := h.Reclaim(rids[i]); err != nil {
			t.Fatal(err)
		}
	}
	a := mustInsert(t, h, []byte("a"))
	b := mustInsert(t, h, []byte("b"))
	c := mustInsert(t, h, []byte("c"))
	if a != rids[1] || b != rids[3] || c.Slot != 5 {
		t.Fatalf("inserts went to %v %v %v, want slots 1, 3, then a new slot 5", a, b, c)
	}
}

func TestATombstoneIsNeverReusedBeforeReclaim(t *testing.T) {
	h, _ := testHeap(t, 8)
	rid := mustInsert(t, h, []byte("dead"))
	if err := h.Delete(rid); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if got := mustInsert(t, h, []byte("new")); got == rid {
			t.Fatalf("insert %d reused tombstone %v", i, rid)
		}
	}
	if ts := slotInfo(t, h, rid); ts.State != Tombstone {
		t.Fatalf("slot is %s", ts.State)
	}
}

func TestAnInPlaceShrinkKeepsTheOldCapacitySoTheOldValueFitsAgain(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("long", 500))
	capBefore := slotInfo(t, h, rid).Cap
	mustUpdate(t, h, rid, []byte("short"))
	mustRead(t, h, rid, []byte("short"))
	info := slotInfo(t, h, rid)
	if info.Cap != capBefore || info.Len != TupleHeaderSize+5 {
		t.Fatalf("after shrink cap=%d len=%d, want cap %d kept", info.Cap, info.Len, capBefore)
	}
	fillPage(t, h, rid.Page, 50)
	mustUpdate(t, h, rid, blob("long", 500))
	if after := slotInfo(t, h, rid); after.State != Live || after.Offset != info.Offset {
		t.Fatalf("growing back to the old size moved the row: %+v", after)
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestAnUpdateThatGrowsInsideItsPageKeepsSlotAndNeighbours(t *testing.T) {
	h, pool := testHeap(t, 8)
	a := mustInsert(t, h, blob("a", 100))
	b := mustInsert(t, h, blob("b", 100))
	c := mustInsert(t, h, blob("c", 100))
	mustUpdate(t, h, b, blob("b-grown", 900))
	info := slotInfo(t, h, b)
	if info.State != Live || info.Cap != TupleHeaderSize+900 {
		t.Fatalf("grown row %+v, want live with capacity %d", info, TupleHeaderSize+900)
	}
	mustRead(t, h, a, blob("a", 100))
	mustRead(t, h, b, blob("b-grown", 900))
	mustRead(t, h, c, blob("c", 100))
	noPins(t, pool)
	mustValidate(t, h)
}

func TestAMoveKeepsTheOriginalRowIDAndLeavesAOneHopForwardingSlot(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillers := fillPage(t, h, rid.Page, 100)
	origCap := slotInfo(t, h, rid).Cap
	grown := blob("row-moved", 2000)
	mustUpdate(t, h, rid, grown)
	mustRead(t, h, rid, grown)
	info := slotInfo(t, h, rid)
	if info.State != Moved || info.Cap != origCap || info.Len != StubSize {
		t.Fatalf("origin slot %+v, want moved with capacity %d kept", info, origCap)
	}
	if info.Forward.Page == rid.Page {
		t.Fatalf("copy landed on the full origin page %d", rid.Page)
	}
	cp := slotInfo(t, h, info.Forward)
	if !cp.Copy || cp.Origin != rid || cp.State != Live {
		t.Fatalf("copy slot %+v, want a live copy naming origin %v", cp, rid)
	}
	for i, f := range fillers {
		mustRead(t, h, f, blob(fmt.Sprintf("fill-%d-%d", rid.Page, i), 100))
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Moved != 1 || st.Copies != 1 || st.Rows() != len(fillers)+1 {
		t.Fatalf("stats %+v", st)
	}
	noPins(t, pool)
	noOrphans(t, h)
	mustValidate(t, h)
}

func TestASecondMoveRewritesThePointerInTheOriginalSlot(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	mustUpdate(t, h, rid, blob("first-move", 1500))
	first := slotInfo(t, h, rid).Forward
	fillPage(t, h, first.Page, 100)
	mustUpdate(t, h, rid, blob("second-move", 3000))
	info := slotInfo(t, h, rid)
	if info.State != Moved {
		t.Fatalf("origin is %s after two moves", info.State)
	}
	second := info.Forward
	if second == first || second.Page == first.Page {
		t.Fatalf("second move stayed at %v", second)
	}
	cp := slotInfo(t, h, second)
	if !cp.Copy || cp.Origin != rid {
		t.Fatalf("new copy %+v does not name origin %v", cp, rid)
	}
	if old := slotInfo(t, h, first); old.State != Free {
		t.Fatalf("old copy %v is %s; it must be freed, not left as a second hop", first, old.State)
	}
	mustRead(t, h, rid, blob("second-move", 3000))
	if cp.Cap < 1500+TupleHeaderSize+CopyPrefixSize {
		t.Fatalf("new home capacity %d is smaller than an earlier version", cp.Cap)
	}
	noPins(t, pool)
	noOrphans(t, h)
	mustValidate(t, h)
}

func TestAMovedRowUpdatedInPlaceStaysAtItsCopy(t *testing.T) {
	h, _ := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	mustUpdate(t, h, rid, blob("moved", 1500))
	at := slotInfo(t, h, rid).Forward
	mustUpdate(t, h, rid, []byte("tiny"))
	mustRead(t, h, rid, []byte("tiny"))
	if got := slotInfo(t, h, rid).Forward; got != at {
		t.Fatalf("a shrink moved the copy from %v to %v", at, got)
	}
	cp := slotInfo(t, h, at)
	if cp.Cap != CopyPrefixSize+TupleHeaderSize+1500 {
		t.Fatalf("copy capacity %d shrank", cp.Cap)
	}
	mustUpdate(t, h, rid, blob("moved-again-but-fits", 1500))
	if got := slotInfo(t, h, rid).Forward; got != at {
		t.Fatalf("regrowing within capacity moved the copy from %v to %v", at, got)
	}
	noOrphans(t, h)
	mustValidate(t, h)
}

func TestDeletingAMovedRowKeepsItsCopyUntilReclaimFreesBoth(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	mustUpdate(t, h, rid, blob("moved", 1500))
	to := slotInfo(t, h, rid).Forward
	copyBytes := slotInfo(t, h, to).Bytes
	if err := h.Delete(rid); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Read(rid); !errors.Is(err, ErrNoRow) {
		t.Fatalf("read of a deleted moved row: %v", err)
	}
	ts := slotInfo(t, h, rid)
	if ts.State != Tombstone || ts.Forward != to {
		t.Fatalf("tombstone %+v should keep its forwarding pointer to %v", ts, to)
	}
	if cp := slotInfo(t, h, to); !bytes.Equal(cp.Bytes, copyBytes) {
		t.Fatal("deleting the row changed the bytes of its copy")
	}
	mustValidate(t, h)
	if err := h.Reclaim(rid); err != nil {
		t.Fatal(err)
	}
	if s := slotInfo(t, h, rid); s.State != Free {
		t.Fatalf("origin after reclaim is %s", s.State)
	}
	if s := slotInfo(t, h, to); s.State != Free {
		t.Fatalf("copy after reclaim is %s", s.State)
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Copies != 0 || st.Moved != 0 || st.Tombstones != 0 {
		t.Fatalf("stats after reclaim %+v", st)
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestACopySlotIsNotARowOfItsOwn(t *testing.T) {
	h, _ := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	mustUpdate(t, h, rid, blob("moved", 1500))
	to := slotInfo(t, h, rid).Forward
	if _, err := h.Read(to); !errors.Is(err, ErrNoRow) {
		t.Fatalf("read of a copy slot: %v, want ErrNoRow", err)
	}
	if _, err := h.Update(to, []byte("x")); !errors.Is(err, ErrNoRow) {
		t.Fatalf("update of a copy slot: %v, want ErrNoRow", err)
	}
	if err := h.Delete(to); !errors.Is(err, ErrNoRow) {
		t.Fatalf("delete of a copy slot: %v, want ErrNoRow", err)
	}
	if err := h.Reclaim(to); !errors.Is(err, ErrNotTombstone) {
		t.Fatalf("reclaim of a copy slot: %v, want ErrNotTombstone", err)
	}
	mustRead(t, h, rid, blob("moved", 1500))
}

func TestAMoveToALowerPageIsReadThroughAscendingLatches(t *testing.T) {
	h, pool := testHeap(t, 8)
	first := fillPage(t, h, h.Head(), 200)
	row := mustInsert(t, h, blob("late", 200))
	if row.Page == h.Head() {
		t.Fatal("expected the row on a second page")
	}
	fillPage(t, h, row.Page, 200)
	for _, rid := range first[:8] {
		if err := h.Delete(rid); err != nil {
			t.Fatal(err)
		}
		if err := h.Reclaim(rid); err != nil {
			t.Fatal(err)
		}
	}
	mustUpdate(t, h, row, blob("moved-down", 1200))
	to := slotInfo(t, h, row).Forward
	if to.Page >= row.Page {
		t.Fatalf("copy went to page %d, want a lower page than %d", to.Page, row.Page)
	}
	mustRead(t, h, row, blob("moved-down", 1200))
	mustUpdate(t, h, row, blob("moved-down-2", 1100))
	mustRead(t, h, row, blob("moved-down-2", 1100))
	if err := h.Delete(row); err != nil {
		t.Fatal(err)
	}
	if err := h.Reclaim(row); err != nil {
		t.Fatal(err)
	}
	noPins(t, pool)
	noOrphans(t, h)
	mustValidate(t, h)
}

func TestReadOfASlotPastTheDirectoryIsNoRow(t *testing.T) {
	h, _ := testHeap(t, 8)
	rid := mustInsert(t, h, []byte("x"))
	if _, err := h.Read(core.RowID{Page: rid.Page, Slot: 99}); !errors.Is(err, ErrNoRow) {
		t.Fatalf("read past the directory: %v", err)
	}
	if err := h.Delete(core.RowID{Page: rid.Page, Slot: 99}); !errors.Is(err, ErrNoRow) {
		t.Fatalf("delete past the directory: %v", err)
	}
	if _, err := h.Update(core.RowID{Page: rid.Page, Slot: 99}, nil); !errors.Is(err, ErrNoRow) {
		t.Fatalf("update past the directory: %v", err)
	}
}

func TestNewPagesAreLinkedIntoTheChainInOrder(t *testing.T) {
	h, pool := testHeap(t, 4)
	var rids []core.RowID
	for i := 0; i < 200; i++ {
		rids = append(rids, mustInsert(t, h, blob(fmt.Sprintf("r%d", i), 150)))
	}
	space := h.FreeSpace()
	if len(space) < 5 {
		t.Fatalf("200 rows of 150 bytes fit in %d pages", len(space))
	}
	img, err := h.PageImage(h.Head())
	if err != nil {
		t.Fatal(err)
	}
	for i, ps := range space {
		if ps.Page != img.ID() {
			t.Fatalf("free space map page %d is %d, chain has %d", i, ps.Page, img.ID())
		}
		if next := nextOf(img); next != 0 {
			if img, err = h.PageImage(next); err != nil {
				t.Fatal(err)
			}
		} else if i != len(space)-1 {
			t.Fatalf("chain ends after %d pages, map has %d", i+1, len(space))
		}
	}
	order, _ := scanAll(t, h)
	if len(order) != len(rids) {
		t.Fatalf("scan returned %d rows", len(order))
	}
	for i := range order {
		if order[i] != rids[i] {
			t.Fatalf("scan position %d is %v, want %v", i, order[i], rids[i])
		}
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestScanReturnsMovedRowsUnderTheirOriginalRowIDInSlotOrder(t *testing.T) {
	h, _ := testHeap(t, 8)
	var rids []core.RowID
	model := map[core.RowID][]byte{}
	for i := 0; i < 30; i++ {
		r := blob(fmt.Sprintf("r%d", i), 120)
		rid := mustInsert(t, h, r)
		rids = append(rids, rid)
		model[rid] = r
	}
	for _, i := range []int{0, 7, 13} {
		r := blob(fmt.Sprintf("moved%d", i), 2500)
		mustUpdate(t, h, rids[i], r)
		model[rids[i]] = r
		if slotInfo(t, h, rids[i]).State != Moved {
			t.Fatalf("row %d did not move", i)
		}
	}
	if err := h.Delete(rids[20]); err != nil {
		t.Fatal(err)
	}
	delete(model, rids[20])
	order, _ := scanAll(t, h)
	var want []core.RowID
	for _, rid := range rids {
		if _, ok := model[rid]; ok {
			want = append(want, rid)
		}
	}
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Fatalf("scan order\n got %v\nwant %v", order, want)
	}
	sameRows(t, h, model)
}

func TestScanHoldsNoPinOrLatchBetweenNextCalls(t *testing.T) {
	h, pool := testHeap(t, 4)
	for i := 0; i < 60; i++ {
		mustInsert(t, h, blob(fmt.Sprintf("r%d", i), 200))
	}
	it, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.Next() {
		noPins(t, pool)
		if _, err := h.Update(it.RowID(), blob("changed", 10)); err != nil {
			t.Fatalf("an update between Next calls failed: %v", err)
		}
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 60 {
		t.Fatalf("scan saw %d rows", n)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if it.Next() {
		t.Fatal("Next after Close returned true")
	}
}

func TestScanSeesPagesAddedMidScanAndNeverRepeatsARow(t *testing.T) {
	h, _ := testHeap(t, 8)
	model := map[core.RowID][]byte{}
	for i := 0; i < 10; i++ {
		r := blob(fmt.Sprintf("old%d", i), 300)
		model[mustInsert(t, h, r)] = r
	}
	it, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[core.RowID]int{}
	if !it.Next() {
		t.Fatal("empty scan")
	}
	seen[it.RowID()]++
	pagesBefore := len(h.FreeSpace())
	for i := 0; i < 40; i++ {
		r := blob(fmt.Sprintf("new%d", i), 300)
		model[mustInsert(t, h, r)] = r
	}
	if len(h.FreeSpace()) <= pagesBefore {
		t.Fatal("inserts during the scan did not add pages")
	}
	for it.Next() {
		seen[it.RowID()]++
		if !bytes.Equal(it.Record(), model[it.RowID()]) {
			t.Fatalf("row %v has the wrong bytes", it.RowID())
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	for rid, n := range seen {
		if n != 1 {
			t.Fatalf("scan returned %v %d times", rid, n)
		}
	}
	if len(seen) != len(model) {
		t.Fatalf("scan saw %d rows, %d exist", len(seen), len(model))
	}
}

func TestScanReturnsEachMovingRowExactlyOnce(t *testing.T) {
	h, _ := testHeap(t, 8)
	var rids []core.RowID
	for i := 0; i < 40; i++ {
		rids = append(rids, mustInsert(t, h, blob(fmt.Sprintf("r%d", i), 250)))
	}
	it, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[core.RowID]int{}
	step := 0
	for it.Next() {
		seen[it.RowID()]++
		victim := rids[(step*7+3)%len(rids)]
		mustUpdate(t, h, victim, blob(fmt.Sprintf("grow%d", step), 900+step*40%2000))
		step++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	for _, rid := range rids {
		if seen[rid] != 1 {
			t.Fatalf("row %v was returned %d times while rows moved around it", rid, seen[rid])
		}
	}
	noOrphans(t, h)
	mustValidate(t, h)
}

func TestStatsCountEveryStateAndAllFreeBytes(t *testing.T) {
	h, _ := testHeap(t, 8)
	a := mustInsert(t, h, blob("a", 100))
	b := mustInsert(t, h, blob("b", 100))
	c := mustInsert(t, h, blob("c", 100))
	mustInsert(t, h, blob("d", 100))
	if err := h.Delete(a); err != nil {
		t.Fatal(err)
	}
	if err := h.Delete(b); err != nil {
		t.Fatal(err)
	}
	if err := h.Reclaim(b); err != nil {
		t.Fatal(err)
	}
	fillPage(t, h, c.Page, 100)
	mustUpdate(t, h, c, blob("c-moved", 2000))
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Tombstones != 1 || st.Moved != 1 || st.Copies != 1 || st.Pages != 2 {
		t.Fatalf("stats %+v", st)
	}
	free := 0
	for _, ps := range h.FreeSpace() {
		img, err := h.PageImage(ps.Page)
		if err != nil {
			t.Fatal(err)
		}
		free += avail(img)
		info, err := Inspect(img)
		if err != nil {
			t.Fatal(err)
		}
		if info.Free != avail(img) {
			t.Fatalf("inspect free %d, avail %d", info.Free, avail(img))
		}
	}
	if st.FreeBytes != free {
		t.Fatalf("stats free bytes %d, pages hold %d", st.FreeBytes, free)
	}
}

func TestTheFreeSpaceMapIsAHintRecheckedUnderTheLatch(t *testing.T) {
	h, pool := testHeap(t, 8)
	first := fillPage(t, h, h.Head(), 300)
	second := mustInsert(t, h, blob("second", 300))
	h.hint(h.Head(), EmptyPageFree)
	h.hint(second.Page, 0)
	rid := mustInsert(t, h, blob("lied-to", 300))
	if rid.Page == h.Head() {
		t.Fatalf("insert trusted the hint and landed on full page %d", h.Head())
	}
	img, err := h.PageImage(h.Head())
	if err != nil {
		t.Fatal(err)
	}
	if got := h.FreeSpace()[0].Free; got != avail(img) {
		t.Fatalf("after the recheck the hint is %d, the page has %d", got, avail(img))
	}
	if err := h.Delete(first[0]); err != nil {
		t.Fatal(err)
	}
	if err := h.Reclaim(first[0]); err != nil {
		t.Fatal(err)
	}
	if img, err = h.PageImage(h.Head()); err != nil {
		t.Fatal(err)
	}
	if got := h.FreeSpace()[0].Free; got != avail(img) {
		t.Fatalf("after reclaim the hint is %d, the page has %d", got, avail(img))
	}
	noPins(t, pool)
	mustValidate(t, h)
}

func TestOpenRebuildsTheFreeSpaceMapByScanningTheChain(t *testing.T) {
	h, pool := testHeap(t, 8)
	var rids []core.RowID
	for i := 0; i < 120; i++ {
		rids = append(rids, mustInsert(t, h, blob(fmt.Sprintf("r%d", i), 90+i*13%400)))
	}
	for i := 0; i < len(rids); i += 3 {
		if err := h.Delete(rids[i]); err != nil {
			t.Fatal(err)
		}
		if err := h.Reclaim(rids[i]); err != nil {
			t.Fatal(err)
		}
	}
	want := h.FreeSpace()
	h2, err := Open(pool, h.Head())
	if err != nil {
		t.Fatal(err)
	}
	got := h2.FreeSpace()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("rebuilt map\n got %v\nwant %v", got, want)
	}
	for _, ps := range got {
		img, err := h2.PageImage(ps.Page)
		if err != nil {
			t.Fatal(err)
		}
		if ps.Free != avail(img) {
			t.Fatalf("page %d: rebuilt hint %d, page has %d", ps.Page, ps.Free, avail(img))
		}
	}
	noPins(t, pool)
}

func TestCreateAndOpenRefuseBadInput(t *testing.T) {
	if _, _, err := Create(nil); !errors.Is(err, ErrNoPool) {
		t.Fatalf("create with no pool: %v", err)
	}
	if _, _, err := CreateMTR(nil); !errors.Is(err, ErrNoMTR) {
		t.Fatalf("create with no MTR: %v", err)
	}
	if _, err := Open(nil, 1); !errors.Is(err, ErrNoPool) {
		t.Fatalf("open with no pool: %v", err)
	}
	pool := newPool(t, 8)
	m := pool.Begin()
	f, err := m.NewPage(page.KindBTreeLeaf)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(pool, f.ID()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("open of a b-tree page: %v, want ErrCorrupt", err)
	}
	if _, err := Open(pool, 77); err == nil {
		t.Fatal("open of a missing page worked")
	}
	h, _ := testHeap(t, 8)
	if _, err := Open(h.Pool(), h.Head()+1); err == nil {
		t.Fatal("open of an unknown page worked")
	}
	noPins(t, pool)
}

func TestCreateFailsCleanlyWhenThePoolCannotAllocate(t *testing.T) {
	src := &faultSource{inner: bufpool.NewMemSource(), failAt: 1}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 4})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := Create(pool); !errors.Is(err, errInjected) {
		t.Fatalf("create: %v", err)
	}
	noPins(t, pool)
}

func TestCloseFlushesAndRefusesFurtherWork(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, []byte("x"))
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second close: %v", err)
	}
	checks := map[string]error{}
	_, checks["insert"] = h.Insert(nil)
	_, checks["read"] = h.Read(rid)
	_, checks["update"] = h.Update(rid, nil)
	checks["delete"] = h.Delete(rid)
	checks["reclaim"] = h.Reclaim(rid)
	_, checks["scan"] = h.Scan()
	_, checks["insertMTR"] = h.InsertMTR(pool.Begin(), nil)
	for op, err := range checks {
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("%s after close: %v, want ErrClosed", op, err)
		}
	}
	if pool.Stats().Writes == 0 {
		t.Fatal("close did not flush")
	}
}
