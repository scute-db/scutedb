package table

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

func TestARowInsertedCanBeReadBackByPrimaryKeyAndByEveryUniqueIndex(t *testing.T) {
	w := newWorld(t, 32, []string{"email"}, []string{"name", "code"})
	row := user(7, "a@x.io", "ann", 3)
	rid := mustInsert(t, w.t, row)
	got, err := w.t.Get(nil, pk(7))
	if err != nil || got.ID != rid || !sameRow(got.Values, row) {
		t.Fatalf("Get = %v %v, %v; want %v %v", got.ID, got.Values, err, rid, row)
	}
	for _, c := range []struct {
		index string
		key   []record.Value
	}{{"primary", pk(7)}, {"u1", key(tv("a@x.io"))}, {"U2", key(tv("ann"), iv(3))}} {
		got, err := w.t.GetBy(nil, c.index, c.key)
		if err != nil || got.ID != rid || !sameRow(got.Values, row) {
			t.Fatalf("GetBy %s = %v, %v", c.index, got, err)
		}
	}
	rep := mustCheck(t, w.t)
	if rep.Rows != 1 || len(rep.Entries) != 3 || rep.Entries[0] != 1 || rep.Entries[1] != 1 || rep.Entries[2] != 1 {
		t.Fatalf("report %+v", rep)
	}
	if w.t.Name() != "users" || w.t.ID() == 0 || len(w.t.Def().Indexes) != 3 {
		t.Fatalf("def %+v", w.t.Def())
	}
	if w.pool.Pinned() != 0 {
		t.Fatalf("%d frames left pinned", w.pool.Pinned())
	}
}

func TestEveryIndexEntryIsTheEncodedKeyFollowedByTheSixByteRowID(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	var rids []core.RowID
	for i := int64(1); i <= 40; i++ {
		rids = append(rids, mustInsert(t, w.t, user(i, "e"+strings.Repeat("x", int(i)), "n", i)))
	}
	ix, err := w.t.find("u1")
	if err != nil {
		t.Fatal(err)
	}
	it := ix.tree.Scan(nil, nil)
	n := 0
	for it.Next() {
		k, rid := it.Key(), it.RowID()
		row, err := w.t.heap.Read(rid)
		if err != nil {
			t.Fatal(err)
		}
		vals, err := w.t.decode(row)
		if err != nil {
			t.Fatal(err)
		}
		want, err := record.EncodeKey([]record.Type{record.Text}, []record.Value{vals[colEmail]})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, byte(rid.Page>>24), byte(rid.Page>>16), byte(rid.Page>>8), byte(rid.Page), byte(rid.Slot>>8), byte(rid.Slot))
		if !bytes.Equal(k, want) {
			t.Fatalf("entry %x, want %x", k, want)
		}
		n++
	}
	if it.Err() != nil || n != len(rids) {
		t.Fatalf("%d entries, err %v", n, it.Err())
	}
}

func TestInsertRefusesADuplicatePrimaryKey(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	mustInsert(t, w.t, user(1, "a", "a", 1))
	before := snapshot(t, w)
	_, err := w.t.Insert(nil, user(1, "b", "b", 2))
	if !errors.Is(err, ErrDuplicate) || !strings.Contains(err.Error(), `"primary"`) {
		t.Fatalf("got %v, want ErrDuplicate on primary", err)
	}
	sameImage(t, "refused insert", before, snapshot(t, w))
	if st := w.t.Stats(); st.Inserts != 1 || st.Duplicates != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestARefusedInsertOnTheSecondUniqueIndexChangesNoPageAtAll(t *testing.T) {
	for clash := 1; clash <= 3; clash++ {
		w := newWorld(t, 64, []string{"email"}, []string{"name"}, []string{"code"})
		for i := int64(1); i <= 300; i++ {
			mustInsert(t, w.t, user(i, "e"+strings.Repeat("e", int(i%50))+string(rune('a'+i%26))+itoa(i), "n"+itoa(i), i))
		}
		victim := user(77, "", "", 0)
		row := user(1000, "fresh-email", "fresh-name", 1000)
		row[clash] = victim[clash]
		switch clash {
		case colEmail:
			row[colEmail] = tv("e" + strings.Repeat("e", 77%50) + string(rune('a'+77%26)) + itoa(77))
		case colName:
			row[colName] = tv("n" + itoa(77))
		case colCode:
			row[colCode] = iv(77)
		}
		before := snapshot(t, w)
		heapBefore, err := w.t.heap.Stats()
		if err != nil {
			t.Fatal(err)
		}
		_, err = w.t.Insert(nil, row)
		want := []string{"", `"u1"`, `"u2"`, `"u3"`}[clash]
		if !errors.Is(err, ErrDuplicate) || !strings.Contains(err.Error(), want) {
			t.Fatalf("clash on column %d: got %v, want ErrDuplicate naming %s", clash, err, want)
		}
		after := snapshot(t, w)
		sameImage(t, "insert refused by index "+want, before, after)
		heapAfter, err := w.t.heap.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if heapBefore != heapAfter {
			t.Fatalf("heap stats changed: %+v -> %+v", heapBefore, heapAfter)
		}
		rep := mustCheck(t, w.t)
		if rep.Rows != 300 {
			t.Fatalf("%d rows", rep.Rows)
		}
		for i, n := range rep.Entries {
			if n != 300 {
				t.Fatalf("index %d has %d entries", i, n)
			}
		}
		if _, err := w.t.Get(nil, pk(1000)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("the refused row is visible: %v", err)
		}
	}
}

func itoa(i int64) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	neg := i < 0
	if neg {
		i = -i
	}
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}

func TestNullsNeverCollideInAUniqueIndex(t *testing.T) {
	w := newWorld(t, 32, []string{"email"}, []string{"name", "code"})
	mustInsert(t, w.t, blank(1))
	mustInsert(t, w.t, blank(2))
	mustInsert(t, w.t, with(with(blank(3), colName, tv("x")), colCode, nullInt()))
	mustInsert(t, w.t, with(with(blank(4), colName, tv("x")), colCode, nullInt()))
	mustInsert(t, w.t, with(with(blank(5), colName, tv("x")), colCode, iv(1)))
	if _, err := w.t.Insert(nil, with(with(blank(6), colName, tv("x")), colCode, iv(1))); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("two rows with (x, 1): %v", err)
	}
	rep := mustCheck(t, w.t)
	if rep.Rows != 5 || rep.Entries[1] != 5 || rep.Entries[2] != 5 {
		t.Fatalf("report %+v: rows with NULL keys must still have entries", rep)
	}
	if _, err := w.t.GetBy(nil, "u1", key(nullText())); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a lookup of NULL found something: %v", err)
	}
	if err := w.t.Update(nil, pk(5), with(with(blank(5), colName, tv("x")), colCode, nullInt())); err != nil {
		t.Fatalf("an update to a NULL key: %v", err)
	}
	mustCheck(t, w.t)
}

func TestMinusZeroAndZeroAreTheSameKeyInAUniqueIndex(t *testing.T) {
	w := newWorld(t, 32, []string{"score"})
	mustInsert(t, w.t, with(blank(1), colScore, record.FloatValue(0)))
	_, err := w.t.Insert(nil, with(blank(2), colScore, record.FloatValue(math.Copysign(0, -1))))
	if !errors.Is(err, ErrDuplicate) {
		t.Fatalf("-0 next to 0: %v", err)
	}
	mustInsert(t, w.t, with(blank(3), colScore, record.FloatValue(math.NaN())))
	if _, err := w.t.Insert(nil, with(blank(4), colScore, record.FloatValue(math.NaN()))); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("two NaNs: %v", err)
	}
}

func TestTheProbeDoesNotMistakeALongerKeyForAnEqualOne(t *testing.T) {
	w := newWorld(t, 32, []string{"email"}, []string{"name", "code"})
	mustInsert(t, w.t, with(blank(1), colEmail, tv("ab\x00")))
	mustInsert(t, w.t, with(blank(2), colEmail, tv("abc")))
	mustInsert(t, w.t, with(blank(3), colEmail, tv("ab")))
	mustInsert(t, w.t, with(blank(4), colEmail, tv("a")))
	mustInsert(t, w.t, with(blank(5), colEmail, tv("")))
	mustInsert(t, w.t, with(with(blank(6), colName, tv("ab")), colCode, iv(math.MaxInt64)))
	mustInsert(t, w.t, with(with(blank(7), colName, tv("ab")), colCode, iv(-1)))
	mustInsert(t, w.t, with(with(blank(8), colName, tv("ab")), colCode, iv(math.MinInt64)))
	mustInsert(t, w.t, blank(math.MaxInt64))
	mustInsert(t, w.t, blank(math.MinInt64))
	mustInsert(t, w.t, blank(-1))
	for _, s := range []string{"ab\x00", "abc", "ab", "a", ""} {
		if _, err := w.t.Insert(nil, with(blank(100), colEmail, tv(s))); !errors.Is(err, ErrDuplicate) {
			t.Fatalf("email %q twice: %v", s, err)
		}
	}
	for _, c := range []int64{math.MaxInt64, -1, math.MinInt64} {
		if _, err := w.t.Insert(nil, with(with(blank(100), colName, tv("ab")), colCode, iv(c))); !errors.Is(err, ErrDuplicate) {
			t.Fatalf("(ab, %d) twice: %v", c, err)
		}
		if _, err := w.t.Insert(nil, blank(c)); !errors.Is(err, ErrDuplicate) {
			t.Fatalf("id %d twice: %v", c, err)
		}
		got, err := w.t.Get(nil, pk(c))
		if err != nil || got.Values[colID].Int() != c {
			t.Fatalf("Get(%d) = %v, %v", c, got, err)
		}
	}
	mustInsert(t, w.t, with(with(blank(9), colName, tv("ab")), colCode, iv(0)))
	mustInsert(t, w.t, with(blank(10), colEmail, tv("ab\x01")))
	mustCheck(t, w.t)
}

func TestSuccessorIsTheFirstKeyAfterEveryKeyWithThePrefix(t *testing.T) {
	cases := []struct{ in, want []byte }{
		{[]byte{1, 2, 3}, []byte{1, 2, 4}},
		{[]byte{1, 0xFF}, []byte{2}},
		{[]byte{0xFF, 0xFF}, nil},
		{[]byte{0x00}, []byte{0x01}},
		{[]byte{7, 0xFE, 0xFF, 0xFF}, []byte{7, 0xFF}},
	}
	for _, c := range cases {
		got := successor(c.in)
		if !bytes.Equal(got, c.want) || (c.want == nil) != (got == nil) {
			t.Fatalf("successor(%x) = %x, want %x", c.in, got, c.want)
		}
	}
	in := []byte{1, 0xFF}
	successor(in)
	if !bytes.Equal(in, []byte{1, 0xFF}) {
		t.Fatalf("successor changed its input: %x", in)
	}
}

func TestAnUpdateKeepsItsRowIDAndTouchesOnlyIndexesWhoseColumnsChanged(t *testing.T) {
	w := newWorld(t, 64, []string{"email"}, []string{"code"})
	for i := int64(1); i <= 200; i++ {
		mustInsert(t, w.t, user(i, "e"+itoa(i), "n", i))
	}
	before, err := w.t.Get(nil, pk(50))
	if err != nil {
		t.Fatal(err)
	}
	trees := map[string]map[core.PageID]string{}
	for _, n := range []string{"primary", "u1", "u2"} {
		trees[n] = treeImage(t, w, n)
	}
	row := with(with(user(50, "e50", "renamed", 50), colScore, record.FloatValue(9)), colFlag, record.BoolValue(false))
	if err := w.t.Update(nil, pk(50), row); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"primary", "u1", "u2"} {
		if fmtMap(treeImage(t, w, n)) != fmtMap(trees[n]) {
			t.Fatalf("index %s changed although no key column did", n)
		}
	}
	row = with(row, colEmail, tv("new@x"))
	if err := w.t.Update(nil, pk(50), row); err != nil {
		t.Fatal(err)
	}
	if fmtMap(treeImage(t, w, "u1")) == fmtMap(trees["u1"]) {
		t.Fatal("the email index did not change")
	}
	for _, n := range []string{"primary", "u2"} {
		if fmtMap(treeImage(t, w, n)) != fmtMap(trees[n]) {
			t.Fatalf("index %s changed although only email did", n)
		}
	}
	got, err := w.t.GetBy(nil, "u1", key(tv("new@x")))
	if err != nil || got.ID != before.ID || !sameRow(got.Values, row) {
		t.Fatalf("GetBy new email = %v, %v; want RowID %v", got, err, before.ID)
	}
	if _, err := w.t.GetBy(nil, "u1", key(tv("e50"))); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old email still found: %v", err)
	}
	mustCheck(t, w.t)
	if st := w.t.Stats(); st.Updates != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func fmtMap(m map[core.PageID]string) string {
	var b strings.Builder
	for id := core.PageID(0); id < 4096; id++ {
		if p, ok := m[id]; ok {
			b.WriteString(itoa(int64(id)))
			b.WriteString(p)
		}
	}
	return b.String()
}

func TestAnUpdateThatMovesTheRowInTheHeapKeepsEveryIndexEntry(t *testing.T) {
	w := newWorld(t, 64, []string{"email"})
	for i := int64(1); i <= 60; i++ {
		mustInsert(t, w.t, user(i, "e"+itoa(i), strings.Repeat("n", 40), i))
	}
	before, err := w.t.Get(nil, pk(3))
	if err != nil {
		t.Fatal(err)
	}
	primary, u1 := treeImage(t, w, "primary"), treeImage(t, w, "u1")
	row := with(before.Values, colBlob, record.BytesValue(bytes.Repeat([]byte{9}, 3000)))
	if err := w.t.Update(nil, pk(3), row); err != nil {
		t.Fatal(err)
	}
	st, err := w.t.heap.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Moved != 1 {
		t.Fatalf("heap stats %+v: the row did not move", st)
	}
	if fmtMap(treeImage(t, w, "primary")) != fmtMap(primary) || fmtMap(treeImage(t, w, "u1")) != fmtMap(u1) {
		t.Fatal("an index changed when the row moved")
	}
	got, err := w.t.GetBy(nil, "u1", key(tv("e3")))
	if err != nil || got.ID != before.ID || !sameRow(got.Values, row) {
		t.Fatalf("after the move: %v %v", got.ID, err)
	}
	mustCheck(t, w.t)
}

func TestAnUpdateRefusedAsADuplicateChangesNothing(t *testing.T) {
	w := newWorld(t, 32, []string{"email"}, []string{"code"})
	for i := int64(1); i <= 30; i++ {
		mustInsert(t, w.t, user(i, "e"+itoa(i), "n", i))
	}
	before := snapshot(t, w)
	err := w.t.Update(nil, pk(4), user(4, "e4", "n", 5))
	if !errors.Is(err, ErrDuplicate) || !strings.Contains(err.Error(), `"u2"`) {
		t.Fatalf("got %v", err)
	}
	err = w.t.Update(nil, pk(4), user(5, "e4", "n", 4))
	if !errors.Is(err, ErrDuplicate) || !strings.Contains(err.Error(), `"primary"`) {
		t.Fatalf("got %v", err)
	}
	sameImage(t, "refused update", before, snapshot(t, w))
}

func TestAnUpdateMayChangeThePrimaryKey(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	rid := mustInsert(t, w.t, user(1, "a", "a", 1))
	if err := w.t.Update(nil, pk(1), user(2, "a", "a", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Get(nil, pk(1)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old key: %v", err)
	}
	got, err := w.t.Get(nil, pk(2))
	if err != nil || got.ID != rid {
		t.Fatalf("new key: %v %v", got, err)
	}
	mustCheck(t, w.t)
}

func TestDeleteRemovesEveryEntryAndReclaimsTheSlot(t *testing.T) {
	w := newWorld(t, 32, []string{"email"}, []string{"code"})
	var rids []core.RowID
	for i := int64(1); i <= 10; i++ {
		rids = append(rids, mustInsert(t, w.t, user(i, "e"+itoa(i), "n", i)))
	}
	if err := w.t.Delete(nil, pk(4)); err != nil {
		t.Fatal(err)
	}
	st, err := w.t.heap.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Tombstones != 0 || st.FreeSlots != 1 || st.Live != 9 {
		t.Fatalf("heap stats %+v", st)
	}
	for _, c := range []struct {
		index string
		key   []record.Value
	}{{"primary", pk(4)}, {"u1", key(tv("e4"))}, {"u2", key(iv(4))}} {
		if _, err := w.t.GetBy(nil, c.index, c.key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s still finds the row: %v", c.index, err)
		}
	}
	rep := mustCheck(t, w.t)
	if rep.Rows != 9 || rep.Entries[0] != 9 || rep.Entries[1] != 9 || rep.Entries[2] != 9 {
		t.Fatalf("report %+v", rep)
	}
	if rid := mustInsert(t, w.t, user(4, "e4", "n", 4)); rid != rids[3] {
		t.Fatalf("the reclaimed slot %v was not reused, got %v", rids[3], rid)
	}
	if st := w.t.Stats(); st.Deletes != 1 || st.Inserts != 11 {
		t.Fatalf("stats %+v", st)
	}
}

func TestMissingKeysAndBadKeysAreReported(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	mustInsert(t, w.t, user(1, "a", "a", 1))
	if _, err := w.t.Get(nil, pk(2)); !errors.Is(err, ErrNotFound) || !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("Get missing: %v", err)
	}
	if err := w.t.Update(nil, pk(2), user(2, "b", "b", 2)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Update missing: %v", err)
	}
	if err := w.t.Delete(nil, pk(2)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete missing: %v", err)
	}
	if _, err := w.t.Get(nil, key(tv("1"))); !errors.Is(err, ErrBadKey) || !errors.Is(err, record.ErrTypeMismatch) {
		t.Fatalf("Get with a text key: %v", err)
	}
	if _, err := w.t.Get(nil, key(iv(1), iv(2))); !errors.Is(err, ErrBadKey) || !errors.Is(err, record.ErrArity) {
		t.Fatalf("Get with two values: %v", err)
	}
	if _, err := w.t.Get(nil, key(nullInt())); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get NULL: %v", err)
	}
	if err := w.t.Delete(nil, key(iv(1), iv(1))); !errors.Is(err, ErrBadKey) {
		t.Fatalf("Delete with a bad key: %v", err)
	}
	if err := w.t.Update(nil, key(tv("x")), user(1, "a", "a", 1)); !errors.Is(err, ErrBadKey) {
		t.Fatalf("Update with a bad key: %v", err)
	}
	if _, err := w.t.GetBy(nil, "nope", key(iv(1))); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("GetBy unknown index: %v", err)
	}
	if _, err := w.t.GetBy(nil, "u1", key(iv(1))); !errors.Is(err, ErrBadKey) {
		t.Fatalf("GetBy wrong type: %v", err)
	}
	if _, err := w.t.GetBy(nil, "u1", key(tv("zz"))); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetBy missing: %v", err)
	}
	if err := w.t.Update(nil, pk(1), user(1, "a", "a", 1)[:3]); !errors.Is(err, record.ErrArity) {
		t.Fatalf("Update with a short row: %v", err)
	}
}

func TestAKeyLongerThanMaxKeySizeIsRefusedBeforeAnythingIsWritten(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	mustInsert(t, w.t, user(1, "a", "a", 1))
	fits := strings.Repeat("k", MaxKeySize-3)
	mustInsert(t, w.t, user(2, fits, "b", 2))
	before := snapshot(t, w)
	_, err := w.t.Insert(nil, user(3, fits+"k", "c", 3))
	if !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("got %v", err)
	}
	if err := w.t.Update(nil, pk(1), user(1, fits+"k", "a", 1)); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("update got %v", err)
	}
	if _, err := w.t.GetBy(nil, "u1", key(tv(fits+"k"))); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("lookup got %v", err)
	}
	sameImage(t, "refused long key", before, snapshot(t, w))
	got, err := w.t.GetBy(nil, "u1", key(tv(fits)))
	if err != nil || got.Values[colID].Int() != 2 {
		t.Fatalf("the longest allowed key: %v %v", got, err)
	}
	mustCheck(t, w.t)
}

func TestRowsThatDoNotFitTheSchemaOrTheHeapAreRefused(t *testing.T) {
	w := newWorld(t, 32)
	before := snapshot(t, w)
	cases := []struct {
		row  []record.Value
		want error
	}{
		{user(1, "a", "a", 1)[:2], record.ErrArity},
		{with(user(1, "a", "a", 1), colCode, tv("x")), record.ErrTypeMismatch},
		{with(user(1, "a", "a", 1), colID, nullInt()), record.ErrNullNotAllowed},
		{with(user(1, "a", "a", 1), colBlob, record.BytesValue(make([]byte, heap.MaxRecordSize))), heap.ErrRecordTooLarge},
	}
	for _, c := range cases {
		if _, err := w.t.Insert(nil, c.row); !errors.Is(err, c.want) {
			t.Fatalf("insert: got %v, want %v", err, c.want)
		}
	}
	sameImage(t, "refused rows", before, snapshot(t, w))
}

func TestCreateAndOpenRefuseBadDefinitions(t *testing.T) {
	w := newWorld(t, 32)
	good := usersDef(t, []string{"email"})
	if _, _, err := Create(nil, good); !errors.Is(err, ErrNoPool) {
		t.Fatalf("nil pool: %v", err)
	}
	if _, err := Open(nil, good); !errors.Is(err, ErrNoPool) {
		t.Fatalf("nil pool: %v", err)
	}
	bad := func(edit func(*catalog.TableDef)) catalog.TableDef {
		d := good.Clone()
		edit(&d)
		return d
	}
	uniqueBitmap := bad(func(d *catalog.TableDef) { d.Indexes[1].Kind = catalog.Bitmap })
	bitmapPrimary := bad(func(d *catalog.TableDef) { d.Indexes[0].Kind = catalog.Bitmap; d.Indexes[0].Unique = false })
	nonUniquePrimary := bad(func(d *catalog.TableDef) { d.Indexes[0].Unique = false })
	noKind := bad(func(d *catalog.TableDef) { d.Indexes[1].Kind = 0 })
	noCols := bad(func(d *catalog.TableDef) { d.Indexes[1].Columns = nil })
	unknown := bad(func(d *catalog.TableDef) { d.Indexes[1].Columns = []uint16{99} })
	noPrimary := bad(func(d *catalog.TableDef) { d.Indexes = d.Indexes[1:] })
	noSchema := bad(func(d *catalog.TableDef) { d.Schemas = nil })
	for _, c := range []struct {
		def  catalog.TableDef
		want error
	}{{uniqueBitmap, ErrUnsupported}, {bitmapPrimary, ErrUnsupported}, {nonUniquePrimary, ErrUnsupported},
		{noKind, ErrUnsupported}, {noCols, ErrBadDef}, {unknown, ErrBadDef},
		{noPrimary, ErrBadDef}, {noSchema, ErrBadDef}} {
		live := w.src.inner.Len()
		if _, _, err := Create(w.pool, c.def); !errors.Is(err, c.want) {
			t.Fatalf("Create: got %v, want %v", err, c.want)
		}
		if w.src.inner.Len() != live {
			t.Fatal("a refused Create allocated pages")
		}
		if _, err := Open(w.pool, c.def); !errors.Is(err, c.want) {
			t.Fatalf("Open: got %v, want %v", err, c.want)
		}
	}
	tb, def, err := Create(w.pool, good)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(w.pool, bad(func(d *catalog.TableDef) { *d = def.Clone(); d.HeapHead = 0 })); !errors.Is(err, ErrBadDef) {
		t.Fatalf("no heap head: %v", err)
	}
	if _, err := Open(w.pool, bad(func(d *catalog.TableDef) { *d = def.Clone(); d.Indexes[1].Root = 0 })); !errors.Is(err, ErrBadDef) {
		t.Fatalf("no root: %v", err)
	}
	if _, err := Open(w.pool, bad(func(d *catalog.TableDef) { *d = def.Clone(); d.HeapHead = def.Indexes[0].Root })); !errors.Is(err, heap.ErrCorrupt) {
		t.Fatalf("heap head on a tree page: %v", err)
	}
	if _, err := Open(w.pool, bad(func(d *catalog.TableDef) { *d = def.Clone(); d.Indexes[1].Root = def.HeapHead })); err == nil {
		t.Fatal("an index root on a heap page was accepted")
	}
	mustInsert(t, tb, user(1, "a", "a", 1))
}
