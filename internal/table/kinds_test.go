package table

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bitmap"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

func TestANonUniqueIndexKeepsEveryDuplicateSortedByRowID(t *testing.T) {
	w := specsWorld(t, 32, nonUnique("by_code", "code"))
	var want []int64
	for i := int64(1); i <= 400; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d-%s", i, strings.Repeat("x", 150)), "n", i%3))
		if i%3 == 1 {
			want = append(want, i)
		}
	}
	rows := lookup(t, w.t, "by_code", iv(1))
	assertAscending(t, "Lookup", rows)
	if !sameInts(sortedIDs(rows), want) || len(rows) != len(want) {
		t.Fatalf("Lookup(code=1) gave %d rows, want %d", len(rows), len(want))
	}
	all := collect(t)(w.t.IndexScan(nil, "by_code", nil, nil))
	if len(all) != 400 {
		t.Fatalf("IndexScan gave %d rows", len(all))
	}
	for i := 1; i < len(all); i++ {
		a, b := all[i-1], all[i]
		ka, kb := a.Values[colCode].Int(), b.Values[colCode].Int()
		if ka > kb || (ka == kb && !ridLess(a.ID, b.ID)) {
			t.Fatalf("IndexScan out of (key, RowID) order at %d", i)
		}
	}
	rep := mustCheck(t, w.t)
	if rep.Entries[1] != 400 {
		t.Fatalf("by_code has %d entries, want 400", rep.Entries[1])
	}
	h, err := mustIndex(t, w.t, "by_code").tree.Height()
	if err != nil || h < 2 {
		t.Fatalf("height %d, %v: the duplicates should have split the tree", h, err)
	}
}

func TestALookupOnTheLeadingColumnsIsAPrefixRangeScan(t *testing.T) {
	for _, spec := range []catalog.IndexSpec{nonUnique("nc", "name", "code"), bitmapIx("nc", "name", "code")} {
		w := specsWorld(t, 32, spec)
		for i := int64(1); i <= 60; i++ {
			mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%4), i%5))
		}
		mustInsert(t, w.t, user(61, "e61", "n1x", 1))
		byName := lookup(t, w.t, "nc", tv("n1"))
		for i := 1; i < len(byName); i++ {
			a, b := byName[i-1], byName[i]
			ca, cb := a.Values[colCode].Int(), b.Values[colCode].Int()
			if ca > cb || (ca == cb && !ridLess(a.ID, b.ID)) {
				t.Fatalf("%s: a prefix lookup is not in (key, RowID) order at %d", spec.Kind, i)
			}
		}
		if len(byName) != 15 {
			t.Fatalf("%s: name=n1 gave %d rows, want 15", spec.Kind, len(byName))
		}
		both := lookup(t, w.t, "nc", tv("n1"), iv(1))
		assertAscending(t, spec.Kind.String(), both)
		if len(both) != 3 {
			t.Fatalf("%s: (n1, 1) gave %d rows, want 3", spec.Kind, len(both))
		}
		for _, r := range both {
			if r.Values[colName].Text() != "n1" || r.Values[colCode].Int() != 1 {
				t.Fatalf("%s: wrong row %v", spec.Kind, rowString(r.Values))
			}
		}
		if rows := lookup(t, w.t, "nc", tv("nope")); len(rows) != 0 {
			t.Fatalf("%s: a missing value gave %d rows", spec.Kind, len(rows))
		}
		for _, bad := range [][]record.Value{nil, {tv("n1"), iv(1), iv(2)}, {iv(1)}} {
			if _, err := w.t.Lookup(nil, "nc", bad); !errors.Is(err, ErrBadKey) {
				t.Fatalf("%s: Lookup(%v) = %v, want ErrBadKey", spec.Kind, bad, err)
			}
		}
		if _, err := w.t.Lookup(nil, "zzz", key(iv(1))); !errors.Is(err, ErrNoIndex) {
			t.Fatalf("unknown index: %v", err)
		}
	}
}

func TestGetByNeedsAUniqueIndex(t *testing.T) {
	w := specsWorld(t, 32, nonUnique("nu", "code"), bitmapIx("bm", "code"))
	mustInsert(t, w.t, user(1, "a", "n", 7))
	for _, name := range []string{"nu", "bm"} {
		if _, err := w.t.GetBy(nil, name, key(iv(7))); !errors.Is(err, ErrNotUnique) {
			t.Fatalf("GetBy on %s: %v", name, err)
		}
	}
	if r, err := w.t.GetBy(nil, "primary", key(iv(1))); err != nil || r.Values[colCode].Int() != 7 {
		t.Fatalf("GetBy on the primary: %v %v", r, err)
	}
}

func TestABitmapIndexMapsEachValueToTheRowsThatHaveIt(t *testing.T) {
	if got := RowBit(core.RowID{Page: 3, Slot: 7}); got != 3079 {
		t.Fatalf("RowBit(3, 7) = %d, want 3*1024+7", got)
	}
	if rid, err := RowAt(3079); err != nil || rid != (core.RowID{Page: 3, Slot: 7}) {
		t.Fatalf("RowAt(3079) = %v, %v", rid, err)
	}
	if _, err := RowAt(uint64(1) << 42); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("RowAt past the last page: %v", err)
	}
	w := specsWorld(t, 32, bitmapIx("bm", "flag"))
	rids := map[bool][]core.RowID{}
	for i := int64(1); i <= 50; i++ {
		rid := mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i))
		rids[i%2 == 0] = append(rids[i%2 == 0], rid)
	}
	ix := mustIndex(t, w.t, "bm")
	if len(ix.bits) != 2 {
		t.Fatalf("%d values, want 2", len(ix.bits))
	}
	for flag, want := range rids {
		k, err := ix.encode([]record.Value{bv(flag)})
		if err != nil {
			t.Fatal(err)
		}
		b := ix.bits[string(k.prefix)]
		if b.Cardinality() != uint64(len(want)) {
			t.Fatalf("flag=%v: %d rows, want %d", flag, b.Cardinality(), len(want))
		}
		for _, rid := range want {
			if !b.Contains(RowBit(rid)) {
				t.Fatalf("flag=%v lacks row %v", flag, rid)
			}
		}
	}
	plain := specsWorld(t, 32)
	for i := int64(1); i <= 50; i++ {
		mustInsert(t, plain.t, user(i, fmt.Sprintf("e%d", i), "n", i))
	}
	if got, want := w.t.Stats().IndexPages, plain.t.Stats().IndexPages; got != want {
		t.Fatalf("with a bitmap index %d index page changes, without it %d", got, want)
	}
}

func TestTheBitmapFollowsEveryInsertUpdateAndDelete(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "name"))
	ix := mustIndex(t, w.t, "bm")
	enc := func(s string) string {
		k, err := ix.encode([]record.Value{tv(s)})
		if err != nil {
			t.Fatal(err)
		}
		return string(k.prefix)
	}
	r1 := mustInsert(t, w.t, user(1, "a", "red", 1))
	r2 := mustInsert(t, w.t, user(2, "b", "red", 2))
	if ix.bits[enc("red")].Cardinality() != 2 {
		t.Fatal("two red rows expected")
	}
	if err := w.t.Update(nil, pk(1), user(1, "a", "blue", 1)); err != nil {
		t.Fatal(err)
	}
	if ix.bits[enc("red")].Contains(RowBit(r1)) || !ix.bits[enc("blue")].Contains(RowBit(r1)) {
		t.Fatal("update did not move the row from red to blue")
	}
	if err := w.t.Update(nil, pk(1), user(1, "zz", "blue", 9)); err != nil {
		t.Fatal(err)
	}
	if ix.bits[enc("blue")].Cardinality() != 1 {
		t.Fatal("an update that keeps the key changed the bitmap")
	}
	if err := w.t.Delete(nil, pk(1)); err != nil {
		t.Fatal(err)
	}
	if _, ok := ix.bits[enc("blue")]; ok {
		t.Fatal("the bitmap of a value with no rows left was kept")
	}
	if err := w.t.Delete(nil, pk(2)); err != nil {
		t.Fatal(err)
	}
	if len(ix.bits) != 0 {
		t.Fatalf("%d values left in an empty table", len(ix.bits))
	}
	r3 := mustInsert(t, w.t, user(3, "c", "red", 3))
	if !ix.bits[enc("red")].Contains(RowBit(r3)) || (r3 != r1 && r3 != r2) {
		t.Fatalf("a reused slot %v (old %v %v) is not indexed", r3, r1, r2)
	}
	mustCheck(t, w.t)
}

func TestNullIsAValueThatBothNewKindsIndex(t *testing.T) {
	w := specsWorld(t, 32, nonUnique("nu", "name"), bitmapIx("bm", "name"))
	mustInsert(t, w.t, blank(1))
	mustInsert(t, w.t, user(2, "b", "x", 2))
	mustInsert(t, w.t, blank(3))
	for _, name := range []string{"nu", "bm"} {
		rows := lookup(t, w.t, name, nullText())
		if !sameInts(ids(rows), []int64{1, 3}) {
			t.Fatalf("%s: name IS NULL gave %v", name, ids(rows))
		}
	}
	rep := mustCheck(t, w.t)
	if rep.Entries[1] != 3 || rep.Entries[2] != 3 {
		t.Fatalf("entries %v: NULL keys must be indexed", rep.Entries)
	}
}

func TestAnIndexScanOverABitmapIndexMatchesTheSameScanOverATree(t *testing.T) {
	w := specsWorld(t, 32, nonUnique("tree", "name", "code"), bitmapIx("bits", "name", "code"))
	for i := int64(1); i <= 300; i++ {
		row := user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%7), i%3)
		if i%11 == 0 {
			row[colName] = nullText()
		}
		mustInsert(t, w.t, row)
	}
	for i := int64(1); i <= 300; i += 4 {
		if err := w.t.Delete(nil, pk(i)); err != nil {
			t.Fatal(err)
		}
	}
	bounds := [][2][]record.Value{
		{nil, nil},
		{{tv("n2")}, nil},
		{nil, {tv("n4")}},
		{{tv("n1"), iv(1)}, {tv("n5")}},
		{{nullText()}, {tv("n0")}},
		{{tv("n3"), iv(2)}, {tv("n3"), iv(2)}},
	}
	for _, b := range bounds {
		a := collect(t)(w.t.IndexScan(nil, "tree", b[0], b[1]))
		c := collect(t)(w.t.IndexScan(nil, "bits", b[0], b[1]))
		if len(a) != len(c) {
			t.Fatalf("bounds %v: tree %d rows, bitmap %d", b, len(a), len(c))
		}
		for i := range a {
			if a[i].ID != c[i].ID || !sameRow(a[i].Values, c[i].Values) {
				t.Fatalf("bounds %v: row %d is %v in the tree scan, %v in the bitmap scan", b, i, a[i].ID, c[i].ID)
			}
		}
	}
}

func TestOpenRebuildsBitmapIndexesFromTheHeap(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm_name", "name"), nonUnique("nu", "code"), bitmapIx("bm_pair", "flag", "code"))
	for i := int64(1); i <= 500; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d-%s", i, strings.Repeat("y", 100)), fmt.Sprintf("n%d", i%9), i%13))
	}
	for i := int64(2); i <= 500; i += 3 {
		if err := w.t.Update(nil, pk(i), user(i, fmt.Sprintf("u%d", i), "moved", i%4)); err != nil {
			t.Fatal(err)
		}
	}
	before := snapshot(t, w)
	def := w.t.Def()
	if def.Indexes[1].Root != 0 || def.Indexes[3].Root != 0 || def.Indexes[2].Root == 0 {
		t.Fatalf("roots %d %d %d: bitmap indexes have no pages, trees do", def.Indexes[1].Root, def.Indexes[2].Root, def.Indexes[3].Root)
	}
	reopened, err := Open(w.pool, def)
	if err != nil {
		t.Fatal(err)
	}
	sameImage(t, "reopen", before, snapshot(t, &world{t: reopened, pool: w.pool, src: w.src}))
	mustCheck(t, reopened)
	if got := lookup(t, reopened, "bm_name", tv("moved")); len(got) != 167 {
		t.Fatalf("after the rebuild, name=moved has %d rows, want 167", len(got))
	}
}

func TestOpenRefusesABitmapIndexThatClaimsAPage(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "name"))
	def := w.t.Def()
	def.Indexes[1].Root = def.HeapHead
	if _, err := Open(w.pool, def); !errors.Is(err, ErrBadDef) {
		t.Fatalf("got %v, want ErrBadDef", err)
	}
}

func TestOpenReportsARowThatCannotBeIndexedDuringTheRebuild(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "name"))
	mustInsert(t, w.t, user(1, strings.Repeat("q", MaxKeySize+10), "n", 1))
	def := w.t.Def()
	email, _ := def.Column("email")
	def.Indexes[1].Columns = []uint16{email.ID}
	if _, err := Open(w.pool, def); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("got %v, want ErrKeyTooLarge from the rebuild", err)
	}
}

func TestAddIndexBackfillsBothNewKindsAndDropIndexForgetsThem(t *testing.T) {
	w := specsWorld(t, 32)
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d-%s", i, strings.Repeat("x", 100)), "n", i%5))
	}
	live := w.src.inner.Len()
	bm, err := w.t.AddIndex(nil, indexDef(t, w.t, "bm", false, catalog.Bitmap, "code"))
	if err != nil {
		t.Fatal(err)
	}
	if bm.Root != 0 || w.src.inner.Len() != live {
		t.Fatalf("a bitmap index got root %d and %d new pages", bm.Root, w.src.inner.Len()-live)
	}
	nu, err := w.t.AddIndex(nil, indexDef(t, w.t, "nu", false, catalog.BTree, "code"))
	if err != nil {
		t.Fatal(err)
	}
	if nu.Root == 0 {
		t.Fatal("a tree index has no root")
	}
	rep := mustCheck(t, w.t)
	if rep.Entries[1] != 300 || rep.Entries[2] != 300 {
		t.Fatalf("entries after backfill %v", rep.Entries)
	}
	if got := lookup(t, w.t, "bm", iv(3)); len(got) != 60 {
		t.Fatalf("code=3 has %d rows in the bitmap", len(got))
	}
	if pages, err := w.t.IndexPages("bm"); err != nil || len(pages) != 0 {
		t.Fatalf("IndexPages(bm) = %v, %v", pages, err)
	}
	grown := w.src.inner.Len()
	it, err := w.t.Lookup(nil, "bm", key(iv(3)))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.t.DropIndex(nil, "bm"); err != nil {
		t.Fatal(err)
	}
	if w.src.inner.Len() != grown {
		t.Fatal("dropping a bitmap index freed pages")
	}
	if it.Next() || !errors.Is(it.Err(), ErrNoIndex) {
		t.Fatalf("a scan of a dropped bitmap index: %v", it.Err())
	}
	if _, err := w.t.Lookup(nil, "bm", key(iv(3))); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("Lookup after drop: %v", err)
	}
	if err := w.t.DropIndex(nil, "nu"); err != nil {
		t.Fatal(err)
	}
	if w.src.inner.Len() >= grown {
		t.Fatal("dropping a tree index freed nothing")
	}
	mustCheck(t, w.t)
}

func TestAFailedIndexStepRollsTheBitmapBackToo(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "name"), nonUnique("nu", "code"), bitmapIx("bm2", "flag"))
	for i := int64(1); i <= 20; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%3), i))
	}
	for _, stage := range []string{"index bm", "index nu", "index bm2"} {
		before := snapshot(t, w)
		w.t.fault = func(s string) error {
			if s == stage {
				return errInjected
			}
			return nil
		}
		if _, err := w.t.Insert(nil, user(100, "x", "n9", 100)); !errors.Is(err, errInjected) {
			t.Fatalf("%s insert: %v", stage, err)
		}
		if err := w.t.Update(nil, pk(4), with(user(4, "e4", "n7", 55), colFlag, bv(false))); !errors.Is(err, errInjected) {
			t.Fatalf("%s update: %v", stage, err)
		}
		if err := w.t.Delete(nil, pk(5)); !errors.Is(err, errInjected) {
			t.Fatalf("%s delete: %v", stage, err)
		}
		w.t.fault = nil
		sameLogical(t, "failed "+stage, before, snapshot(t, w))
		mustCheck(t, w.t)
	}
	n := 0
	w.t.fault = func(s string) error {
		if s == "index late" {
			n++
			if n == 7 {
				return errInjected
			}
		}
		return nil
	}
	before := snapshot(t, w)
	if _, err := w.t.AddIndex(nil, indexDef(t, w.t, "late", false, catalog.Bitmap, "code")); !errors.Is(err, errInjected) {
		t.Fatalf("a failing backfill: %v", err)
	}
	w.t.fault = nil
	if _, err := w.t.find("late"); err == nil || len(w.t.Def().Indexes) != 4 {
		t.Fatal("a failed bitmap backfill left its index attached")
	}
	sameLogical(t, "failed backfill", before, snapshot(t, w))
	mustCheck(t, w.t)
}

func breakBits(t *testing.T, w *world, name string, edit func(ix *index, bits map[string]*bitmap.Bitmap)) error {
	t.Helper()
	ix := mustIndex(t, w.t, name)
	saved := map[string]*bitmap.Bitmap{}
	for k, b := range ix.bits {
		saved[k] = b.Clone()
	}
	edit(ix, ix.bits)
	_, err := w.t.Check()
	ix.bits = saved
	mustCheck(t, w.t)
	return err
}

func TestTheCheckerCatchesEveryKindOfBitmapDamage(t *testing.T) {
	w := specsWorld(t, 32, bitmapIx("bm", "name"))
	var rids []core.RowID
	for i := int64(1); i <= 10; i++ {
		rids = append(rids, mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%2), i)))
	}
	ix := mustIndex(t, w.t, "bm")
	n0, _ := ix.encode([]record.Value{tv("n0")})
	n1, _ := ix.encode([]record.Value{tv("n1")})
	cases := map[string]func(ix *index, bits map[string]*bitmap.Bitmap){
		"a missing bit": func(ix *index, bits map[string]*bitmap.Bitmap) { bits[string(n0.prefix)].Remove(RowBit(rids[1])) },
		"a bit under the wrong value": func(ix *index, bits map[string]*bitmap.Bitmap) {
			bits[string(n1.prefix)].Add(RowBit(rids[1]))
		},
		"a bit for a row that does not exist": func(ix *index, bits map[string]*bitmap.Bitmap) {
			bits[string(n0.prefix)].Add(RowBit(core.RowID{Page: rids[0].Page, Slot: 900}))
		},
		"an empty bitmap kept":       func(ix *index, bits map[string]*bitmap.Bitmap) { bits["\x01zz\x00\x00"] = bitmap.New() },
		"a value past the last page": func(ix *index, bits map[string]*bitmap.Bitmap) { bits[string(n0.prefix)].Add(1 << 43) },
		"a value that is not a key": func(ix *index, bits map[string]*bitmap.Bitmap) {
			bits["junk"] = bitmap.New()
			bits["junk"].Add(RowBit(rids[0]))
		},
		"a whole value missing": func(ix *index, bits map[string]*bitmap.Bitmap) { delete(bits, string(n1.prefix)) },
		"a bit moved to another row": func(ix *index, bits map[string]*bitmap.Bitmap) {
			b := bits[string(n0.prefix)]
			b.Remove(RowBit(rids[1]))
			b.Add(RowBit(rids[2]))
		},
		"two values sharing one bitmap": func(ix *index, bits map[string]*bitmap.Bitmap) { bits[string(n1.prefix)] = bits[string(n0.prefix)] },
	}
	for name, edit := range cases {
		if err := breakBits(t, w, "bm", edit); !errors.Is(err, ErrInconsistent) {
			t.Fatalf("%s: Check gave %v", name, err)
		}
	}
}

func TestTheCheckerCatchesADamagedNonUniqueTree(t *testing.T) {
	w := specsWorld(t, 32, nonUnique("nu", "code"))
	var rids []core.RowID
	for i := int64(1); i <= 10; i++ {
		rids = append(rids, mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i%2)))
	}
	ix := mustIndex(t, w.t, "nu")
	k, _ := ix.encode([]record.Value{iv(1)})
	if _, err := ix.tree.Delete(entry(k.prefix, rids[0])); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Check(); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("a missing duplicate: %v", err)
	}
	if err := ix.tree.Put(entry(k.prefix, rids[0]), rids[0]); err != nil {
		t.Fatal(err)
	}
	if err := ix.tree.Put(entry(k.prefix, rids[1]), rids[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Check(); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("an entry under the wrong key: %v", err)
	}
}

func TestIndexInfoDescribesEachKind(t *testing.T) {
	w := specsWorld(t, 64, nonUnique("nu", "code"), bitmapIx("bm", "code"), uniqueIx("u", "email"))
	for i := int64(1); i <= 3000; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i%4))
	}
	nu, err := w.t.IndexInfo("nu")
	if err != nil {
		t.Fatal(err)
	}
	bm, err := w.t.IndexInfo("bm")
	if err != nil {
		t.Fatal(err)
	}
	u, err := w.t.IndexInfo("u")
	if err != nil {
		t.Fatal(err)
	}
	if nu.Kind != catalog.BTree || nu.Values != 4 || nu.Entries != 3000 || nu.Pages < 2 || nu.Bytes != nu.Pages*4096 {
		t.Fatalf("non-unique tree: %+v", nu)
	}
	if bm.Kind != catalog.Bitmap || bm.Values != 4 || bm.Entries != 3000 || bm.Pages != 0 || bm.ArrayContainers == 0 {
		t.Fatalf("bitmap: %+v", bm)
	}
	if bm.Bytes >= nu.Bytes {
		t.Fatalf("the bitmap (%d bytes) should be smaller than the tree (%d bytes)", bm.Bytes, nu.Bytes)
	}
	if !u.Unique || u.Values != 3000 || u.Entries != 3000 {
		t.Fatalf("unique: %+v", u)
	}
	if _, err := w.t.IndexInfo("zzz"); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("unknown: %v", err)
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.IndexInfo("bm"); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}

func sameLogical(t testing.TB, what string, a, b image) {
	t.Helper()
	if fmt.Sprint(a.entries) != fmt.Sprint(b.entries) {
		t.Fatalf("%s: index entries changed:\n%v\n%v", what, a.entries, b.entries)
	}
	if fmt.Sprint(a.rows) != fmt.Sprint(b.rows) {
		t.Fatalf("%s: rows changed:\n%v\n%v", what, a.rows, b.rows)
	}
}
