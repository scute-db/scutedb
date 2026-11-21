package table

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bitmap"
	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

func prefixOf(t testing.TB, ix *index, vals ...record.Value) string {
	t.Helper()
	k, err := ix.encode(vals)
	if err != nil {
		t.Fatal(err)
	}
	return string(k.prefix)
}

func TestDropOfATableWithABitmapIndexSucceedsAndFreesEveryPage(t *testing.T) {
	w := specsWorld(t, 16, bitmapIx("bm_code", "code"), nonUnique("nu_code", "code"))
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i%3))
	}
	pages, err := w.t.Pages()
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != w.src.inner.Len() || len(pages) < 3 {
		t.Fatalf("the table owns %d pages, the store holds %d", len(pages), w.src.inner.Len())
	}
	if err := w.t.Drop(); err != nil {
		t.Fatalf("Drop of a table with a bitmap index: %v", err)
	}
	if n := w.src.inner.Len(); n != 0 {
		t.Fatalf("%d of %d pages left after Drop", n, len(pages))
	}
	if _, err := w.t.Pages(); !errors.Is(err, ErrDropped) {
		t.Fatalf("Pages after Drop: %v", err)
	}
}

func TestCreateHandsBackABitmapIndexDefinitionThatOpenAccepts(t *testing.T) {
	src := &faultSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 32})
	if err != nil {
		t.Fatal(err)
	}
	def := specsDef(t, bitmapIx("bm", "code"), nonUnique("nu", "code"))
	def.Indexes[1].Root = 77
	def.Indexes[2].Root = 78
	tb, out, err := Create(pool, def)
	if err != nil {
		t.Fatal(err)
	}
	mustInsert(t, tb, user(1, "a@x", "n", 5))
	if out.Indexes[2].Root == 78 {
		t.Fatal("the tree root was not replaced")
	}
	if out.Indexes[1].Root != 0 || tb.Def().Indexes[1].Root != 0 {
		t.Fatalf("Create kept root %d on bitmap index %q", out.Indexes[1].Root, out.Indexes[1].Name)
	}
	for _, d := range []catalog.TableDef{out, tb.Def()} {
		again, err := Open(pool, d)
		if err != nil {
			t.Fatalf("Open on the definition Create gave back: %v", err)
		}
		if got := lookup(t, again, "bm", iv(5)); len(got) != 1 {
			t.Fatalf("the reopened bitmap index finds %d rows", len(got))
		}
	}
}

func TestAddIndexGivesABitmapIndexNoRootWhateverTheCallerPassed(t *testing.T) {
	ixd := specsDef(t, bitmapIx("bm", "code")).Indexes[1]
	ixd.Root = 9
	w := specsWorld(t, 32)
	mustInsert(t, w.t, user(1, "a@x", "n", 5))
	out, err := w.t.AddIndex(nil, ixd)
	if err != nil {
		t.Fatal(err)
	}
	if out.Root != 0 {
		t.Fatalf("AddIndex gave bitmap index %q root %d", out.Name, out.Root)
	}
	if _, err := Open(w.pool, w.t.Def()); err != nil {
		t.Fatalf("Open after adding a bitmap index: %v", err)
	}
}

func TestMatchRunsAlongsideWritersWithoutARace(t *testing.T) {
	w := specsWorld(t, 64, bitmapIx("bm", "code"), nonUnique("nu", "name"))
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 200; i++ {
			if _, err := w.t.MatchIDs(nil, And(Eq("bm", iv(int64(i%3))), Eq("nu", tv("n")))); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for i := int64(0); i < 200; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i%3))
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, err := w.t.MatchIDs(nil, And(Eq("bm", iv(1)), Eq("nu", tv("n"))))
	if err != nil || len(got) != 67 {
		t.Fatalf("%d rows match after the writers finished, want 67 (%v)", len(got), err)
	}
}

func TestDeletingARowWhoseBitIsMissingIsRefusedAndKeepsTheRow(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	rid := mustInsert(t, w.t, user(1, "a", "n", 7))
	mustInsert(t, w.t, user(2, "b", "n", 7))
	ix := mustIndex(t, w.t, "bm")
	ix.bits[prefixOf(t, ix, iv(7))].Remove(RowBit(rid))
	if err := w.t.Delete(nil, pk(1)); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("Delete of a row with no bit: %v", err)
	}
	if _, err := w.t.Get(nil, pk(1)); err != nil {
		t.Fatalf("the refused delete removed the row: %v", err)
	}
}

func TestUpdatingARowOntoAValueThatAlreadyHoldsItsBitIsRefusedAndRolledBack(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	rid := mustInsert(t, w.t, user(1, "a", "n", 7))
	ix := mustIndex(t, w.t, "bm")
	stray := bitmap.New()
	stray.Add(RowBit(rid))
	ix.bits[prefixOf(t, ix, iv(8))] = stray
	if err := w.t.Update(nil, pk(1), user(1, "a", "n", 8)); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("Update onto a value that already has the bit: %v", err)
	}
	if !ix.bits[prefixOf(t, ix, iv(7))].Contains(RowBit(rid)) {
		t.Fatal("the refused update took the row out of its old value")
	}
	row, err := w.t.Get(nil, pk(1))
	if err != nil || row.Values[colCode].Int() != 7 {
		t.Fatalf("the refused update changed the row: %v, %v", row.Values, err)
	}
}

func TestABitmapIndexRefusesASlotPastTheLastOne(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	ix := mustIndex(t, w.t, "bm")
	k := []byte(prefixOf(t, ix, iv(1)))
	applied, err := w.t.swapBits(ix, core.RowID{Page: 5, Slot: heap.MaxSlots}, nil, k)
	if applied || !errors.Is(err, ErrInconsistent) {
		t.Fatalf("swapBits with slot %d: applied %v, %v", heap.MaxSlots, applied, err)
	}
	if len(ix.bits) != 0 {
		t.Fatalf("the refused change left %d values in the index", len(ix.bits))
	}
	if _, err := bitOf(core.RowID{Page: 1, Slot: heap.MaxSlots}); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("bitOf with slot %d: %v", heap.MaxSlots, err)
	}
	v, err := bitOf(core.RowID{Page: 1, Slot: heap.MaxSlots - 1})
	if err != nil || v != 1<<heap.SlotBits|(heap.MaxSlots-1) {
		t.Fatalf("bitOf of the last slot of page 1 gave %d, %v", v, err)
	}
}

func TestRowAtAcceptsTheLastPageAndRefusesAnythingPastIt(t *testing.T) {
	cases := []struct {
		v    uint64
		want core.RowID
		ok   bool
	}{
		{uint64(math.MaxUint32)<<heap.SlotBits | 7, core.RowID{Page: math.MaxUint32, Slot: 7}, true},
		{uint64(math.MaxUint32)<<heap.SlotBits | (heap.MaxSlots - 1), core.RowID{Page: math.MaxUint32, Slot: heap.MaxSlots - 1}, true},
		{0, core.RowID{}, true},
		{(uint64(math.MaxUint32) + 1) << heap.SlotBits, core.RowID{}, false},
		{math.MaxUint64, core.RowID{}, false},
	}
	for _, c := range cases {
		got, err := RowAt(c.v)
		if c.ok && (err != nil || got != c.want) {
			t.Fatalf("RowAt(%d) = %v, %v; want %v", c.v, got, err, c.want)
		}
		if !c.ok && !errors.Is(err, ErrInconsistent) {
			t.Fatalf("RowAt(%d) = %v, %v; want ErrInconsistent", c.v, got, err)
		}
	}
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 1000; i++ {
		rid := core.RowID{Page: core.PageID(r.Uint32()), Slot: uint16(r.Intn(heap.MaxSlots))}
		if got, err := RowAt(RowBit(rid)); err != nil || got != rid {
			t.Fatalf("RowAt(RowBit(%v)) = %v, %v", rid, got, err)
		}
	}
}

func drainKeys(t testing.TB, it *Iterator, err error) ([]core.RowID, [][]byte) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	var ids []core.RowID
	var keys [][]byte
	for it.Next() {
		ids = append(ids, it.Row().ID)
		keys = append(keys, append([]byte(nil), it.Key()...))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return ids, keys
}

func TestABitmapScanHandsOutTheSameKeysAsATreeScan(t *testing.T) {
	w := specsWorld(t, 64, bitmapIx("bm", "code"), nonUnique("nu", "code"))
	for i := int64(0); i < 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i%7))
	}
	scans := []struct {
		name     string
		bm, tree func() (*Iterator, error)
	}{
		{"full scan",
			func() (*Iterator, error) { return w.t.IndexScan(nil, "bm", nil, nil) },
			func() (*Iterator, error) { return w.t.IndexScan(nil, "nu", nil, nil) }},
		{"range",
			func() (*Iterator, error) { return w.t.IndexScan(nil, "bm", key(iv(2)), key(iv(5))) },
			func() (*Iterator, error) { return w.t.IndexScan(nil, "nu", key(iv(2)), key(iv(5))) }},
		{"lookup",
			func() (*Iterator, error) { return w.t.Lookup(nil, "bm", key(iv(3))) },
			func() (*Iterator, error) { return w.t.Lookup(nil, "nu", key(iv(3))) }},
	}
	for _, s := range scans {
		bit, berr := s.bm()
		bids, bkeys := drainKeys(t, bit, berr)
		tit, terr := s.tree()
		tids, tkeys := drainKeys(t, tit, terr)
		if len(bids) == 0 || fmt.Sprint(bids) != fmt.Sprint(tids) {
			t.Fatalf("%s: the bitmap gave %d rows, the tree %d", s.name, len(bids), len(tids))
		}
		for i := range bkeys {
			if !bytes.Equal(bkeys[i], tkeys[i]) {
				t.Fatalf("%s: row %v has bitmap key %x and tree key %x", s.name, bids[i], bkeys[i], tkeys[i])
			}
			if _, err := splitEntry(bkeys[i], bids[i]); err != nil {
				t.Fatalf("%s: the bitmap key of row %v does not end in its RowID: %v", s.name, bids[i], err)
			}
		}
	}
}

func TestABitmapLookupSkipsABitFiledUnderAValueTheRowDoesNotHave(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	a := mustInsert(t, w.t, user(1, "a", "n", 1))
	b := mustInsert(t, w.t, user(2, "b", "n", 2))
	ix := mustIndex(t, w.t, "bm")
	ix.bits[prefixOf(t, ix, iv(2))].Add(RowBit(a))
	got := lookup(t, w.t, "bm", iv(2))
	if len(got) != 1 || got[0].ID != b {
		t.Fatalf("Lookup of code 2 gave %v, want only row %v", got, b)
	}
}

func TestABitmapLookupSkipsABitWhoseRowIsGone(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	gone := mustInsert(t, w.t, user(1, "a", "n", 4))
	live := mustInsert(t, w.t, user(2, "b", "n", 4))
	m := w.pool.Begin()
	if err := w.t.heap.DeleteMTR(m, gone); err != nil {
		t.Fatal(abort(m, err))
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	it, err := w.t.Lookup(nil, "bm", key(iv(4)))
	ids, _ := drainKeys(t, it, err)
	if len(ids) != 1 || ids[0] != live {
		t.Fatalf("Lookup gave %v, want only the live row %v", ids, live)
	}
}

func TestMatchRefusesATreeEntryWhoseKeyAndRowDisagree(t *testing.T) {
	w := specsWorld(t, 32, nonUnique("nu", "code"))
	a := mustInsert(t, w.t, user(1, "a", "n", 5))
	b := mustInsert(t, w.t, user(2, "b", "n", 6))
	ix := mustIndex(t, w.t, "nu")
	if err := ix.tree.Put(entry([]byte(prefixOf(t, ix, iv(5))), a), b); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Match(nil, Eq("nu", iv(5))); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("Match over an entry whose key ends in %v but stores %v: %v", a, b, err)
	}
}

func TestMatchIDsRefusesABitPastTheLastPage(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	mustInsert(t, w.t, user(1, "a", "n", 3))
	ix := mustIndex(t, w.t, "bm")
	ix.bits[prefixOf(t, ix, iv(3))].Add((uint64(math.MaxUint32) + 1) << heap.SlotBits)
	if got, err := w.t.MatchIDs(nil, Eq("bm", iv(3))); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("MatchIDs over a bit past the last page gave %v, %v", got, err)
	}
}

func TestAnEmptyAndStopsBeforeTouchingTheRemainingIndexes(t *testing.T) {
	w := specsWorld(t, 64, bitmapIx("bm", "code"), nonUnique("nu", "name"))
	for i := int64(0); i < 200; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i%3))
	}
	for _, e := range []Expr{
		And(Eq("bm", iv(999)), Eq("nu", tv("n"))),
		AndNot(Eq("bm", iv(999)), Eq("nu", tv("n"))),
		And(Eq("bm", iv(1)), Eq("bm", iv(2)), Eq("nu", tv("n"))),
	} {
		before := w.pool.Stats()
		w.src.arm(1, true)
		set, err := w.t.Match(nil, e)
		w.src.disarm()
		if err != nil || !set.IsEmpty() {
			t.Fatalf("%s: %v, %v", e, set, err)
		}
		after := w.pool.Stats()
		if after.Hits != before.Hits || after.Misses != before.Misses {
			t.Fatalf("%s fetched %d pages although its first part matched nothing", e, after.Hits+after.Misses-before.Hits-before.Misses)
		}
	}
}

func TestIndexInfoCountsTheBitmapContainersOfADenseValue(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	for i := int64(0); i < 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i%3))
	}
	ix := mustIndex(t, w.t, "bm")
	dense := ix.bits[prefixOf(t, ix, iv(0))]
	for j := uint64(0); j < 5000; j++ {
		dense.Add(1<<26 | j)
	}
	info, err := w.t.IndexInfo("bm")
	if err != nil {
		t.Fatal(err)
	}
	arrays, bitmaps, bytes := 0, 0, 0
	for _, b := range ix.bits {
		st := b.Stats()
		arrays, bitmaps, bytes = arrays+st.ArrayContainers, bitmaps+st.BitmapContainers, bytes+st.Bytes
	}
	if info.BitmapContainers != 1 || info.BitmapContainers != bitmaps || info.ArrayContainers != arrays || info.Bytes != bytes {
		t.Fatalf("IndexInfo says %d bitmap and %d array containers in %d bytes, the bitmaps hold %d, %d and %d", info.BitmapContainers, info.ArrayContainers, info.Bytes, bitmaps, arrays, bytes)
	}
	if info.Values != 3 || info.Entries != 5300 {
		t.Fatalf("IndexInfo says %d values and %d entries", info.Values, info.Entries)
	}
}

func TestTheCheckerReportsTheSameDamageFirstEveryTime(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "code"))
	for c := int64(0); c < 6; c++ {
		mustInsert(t, w.t, user(c+1, fmt.Sprintf("e%d", c), "n", c))
	}
	ix := mustIndex(t, w.t, "bm")
	for c := int64(0); c < 6; c++ {
		ix.bits[prefixOf(t, ix, iv(c))].Add(RowBit(core.RowID{Page: core.PageID(950 - c)}))
	}
	want := fmt.Sprint(core.RowID{Page: 950})
	var first string
	for i := 0; i < 30; i++ {
		_, err := w.t.Check()
		if !errors.Is(err, ErrInconsistent) {
			t.Fatalf("Check of a damaged index: %v", err)
		}
		if i == 0 {
			first = err.Error()
			if !strings.Contains(first, want) {
				t.Fatalf("the first report should name row %s of the smallest value: %s", want, first)
			}
		}
		if err.Error() != first {
			t.Fatalf("run %d reported %q, run 0 reported %q", i, err, first)
		}
	}
}
