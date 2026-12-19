package table

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

func collect(t testing.TB) func(*Iterator, error) []Row {
	return func(it *Iterator, err error) []Row { return drain(t, it, err) }
}

func drain(t testing.TB, it *Iterator, err error) []Row {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	var out []Row
	for it.Next() {
		out = append(out, it.Row())
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if it.Next() {
		t.Fatal("Next after the end returned true")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestIndexScanReturnsRowsInKeyOrderWithinItsBounds(t *testing.T) {
	w := newWorld(t, 16, []string{"code"}, []string{"name", "code"})
	r := rand.New(rand.NewSource(3))
	type kv struct {
		code int64
		name string
		id   int64
	}
	var model []kv
	used := map[int64]bool{}
	for id := int64(1); len(model) < 400; id++ {
		c := r.Int63n(5000) - 2500
		if used[c] {
			continue
		}
		used[c] = true
		n := fmt.Sprintf("n%d", r.Intn(7))
		mustInsert(t, w.t, user(id, fmt.Sprintf("e%d", id), n, c))
		model = append(model, kv{c, n, id})
	}
	sort.Slice(model, func(i, j int) bool { return model[i].code < model[j].code })
	for trial := 0; trial < 60; trial++ {
		lo, hi := r.Int63n(6000)-3000, r.Int63n(6000)-3000
		var from, to []record.Value
		if trial%5 != 0 {
			from = key(iv(lo))
		}
		if trial%7 != 0 {
			to = key(iv(hi))
		}
		var want []int64
		for _, m := range model {
			if (from == nil || m.code >= lo) && (to == nil || m.code < hi) {
				want = append(want, m.id)
			}
		}
		got := collect(t)(w.t.IndexScan(nil, "u1", from, to))
		if len(got) != len(want) {
			t.Fatalf("[%v, %v): %d rows, want %d", from, to, len(got), len(want))
		}
		for i := range got {
			if got[i].Values[colID].Int() != want[i] {
				t.Fatalf("[%v, %v) row %d: id %d, want %d", from, to, i, got[i].Values[colID].Int(), want[i])
			}
		}
	}
	sort.SliceStable(model, func(i, j int) bool { return model[i].name < model[j].name })
	for _, name := range []string{"n0", "n3", "n6"} {
		var want []int64
		for _, m := range model {
			if m.name == name {
				want = append(want, m.code)
			}
		}
		end := "n" + string(rune(name[1]+1))
		got := collect(t)(w.t.IndexScan(nil, "u2", key(tv(name)), key(tv(end))))
		if len(got) != len(want) {
			t.Fatalf("prefix %s: %d rows, want %d", name, len(got), len(want))
		}
		for i := range got {
			if got[i].Values[colName].Text() != name || got[i].Values[colCode].Int() != want[i] {
				t.Fatalf("prefix %s row %d: %v", name, i, got[i].Values)
			}
		}
		half := collect(t)(w.t.IndexScan(nil, "u2", key(tv(name), iv(0)), key(tv(name), iv(1000))))
		for _, row := range half {
			if c := row.Values[colCode].Int(); row.Values[colName].Text() != name || c < 0 || c >= 1000 {
				t.Fatalf("[(%s,0), (%s,1000)) returned %v", name, name, row.Values)
			}
		}
	}
	if w.pool.Pinned() != 0 {
		t.Fatal("frames left pinned")
	}
}

func TestNullsSortFirstInAnIndexScan(t *testing.T) {
	w := newWorld(t, 16, []string{"email"})
	mustInsert(t, w.t, user(1, "b", "x", 1))
	mustInsert(t, w.t, blank(2))
	mustInsert(t, w.t, user(3, "", "x", 3))
	mustInsert(t, w.t, blank(4))
	got := collect(t)(w.t.IndexScan(nil, "u1", nil, nil))
	var ids []int64
	for _, r := range got {
		ids = append(ids, r.Values[colID].Int())
	}
	if fmt.Sprint(ids) != "[2 4 3 1]" {
		t.Fatalf("order %v, want NULLs (by RowID) then \"\" then \"b\"", ids)
	}
	nulls := collect(t)(w.t.IndexScan(nil, "u1", nil, key(tv(""))))
	if len(nulls) != 2 {
		t.Fatalf("%d rows below the empty string", len(nulls))
	}
}

func TestIndexScanBoundsMustFitTheIndex(t *testing.T) {
	w := newWorld(t, 16, []string{"name", "code"})
	if _, err := w.t.IndexScan(nil, "u1", key(tv("a"), iv(1), iv(2)), nil); !errors.Is(err, ErrBadKey) {
		t.Fatalf("three values: %v", err)
	}
	if _, err := w.t.IndexScan(nil, "u1", nil, key(iv(1))); !errors.Is(err, ErrBadKey) {
		t.Fatalf("wrong type: %v", err)
	}
	if _, err := w.t.IndexScan(nil, "u1", key(iv(1)), nil); !errors.Is(err, ErrBadKey) {
		t.Fatalf("wrong type: %v", err)
	}
	if _, err := w.t.IndexScan(nil, "zz", nil, nil); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("unknown index: %v", err)
	}
	mustInsert(t, w.t, user(1, "a", "a", 1))
	if got := collect(t)(w.t.IndexScan(nil, "u1", []record.Value{}, []record.Value{})); len(got) != 1 {
		t.Fatalf("empty bounds mean no bound: %d rows", len(got))
	}
}

func TestScansHoldNothingBetweenNextCalls(t *testing.T) {
	w := newWorld(t, 16, []string{"email"})
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%04d", i), "n", i))
	}
	for _, mk := range []func() (*Iterator, error){
		func() (*Iterator, error) { return w.t.Scan(nil) },
		func() (*Iterator, error) { return w.t.IndexScan(nil, "u1", nil, nil) },
		func() (*Iterator, error) { return w.t.IndexScan(nil, "primary", key(iv(10)), nil) },
	} {
		it, err := mk()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for it.Next() {
			n++
			if !w.t.mu.TryLock() {
				t.Fatalf("the table mutex is held between Next calls (row %d)", n)
			}
			w.t.mu.Unlock()
			if p := w.pool.Pinned(); p != 0 {
				t.Fatalf("%d frames pinned between Next calls", p)
			}
		}
		if it.Err() != nil || n < 290 {
			t.Fatalf("%d rows, err %v", n, it.Err())
		}
	}
}

func TestAnIndexScanResumesStrictlyAfterItsLastEntryWhileTheTableChanges(t *testing.T) {
	w := newWorld(t, 24, []string{"code"})
	r := rand.New(rand.NewSource(11))
	live := map[int64]int64{}
	for id := int64(1); id <= 1500; id++ {
		mustInsert(t, w.t, user(id, fmt.Sprintf("e%d", id), "n", id*10))
		live[id] = id * 10
	}
	untouched := map[int64]bool{}
	for id := range live {
		untouched[id] = true
	}
	deleted, moved := map[int64]bool{}, map[int64]bool{}
	it, err := w.t.IndexScan(nil, "u1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var last []byte
	seen := map[int64]int{}
	next := int64(100000)
	for it.Next() {
		row := it.Row()
		id := row.Values[colID].Int()
		if bytes.Compare(it.Key(), last) <= 0 {
			t.Fatalf("entry %x after %x: not strictly after the last one", it.Key(), last)
		}
		last = append(last[:0], it.Key()...)
		if deleted[id] {
			t.Fatalf("row %d returned after it was deleted", id)
		}
		if row.Values[colCode].Int() != live[id] {
			t.Fatalf("row %d returned with code %d, its code is %d", id, row.Values[colCode].Int(), live[id])
		}
		seen[id]++
		for k := 0; k < 3; k++ {
			victim := int64(r.Intn(1500) + 1)
			switch r.Intn(3) {
			case 0:
				if !deleted[victim] {
					if err := w.t.Delete(nil, pk(victim)); err != nil {
						t.Fatal(err)
					}
					deleted[victim], untouched[victim] = true, false
					delete(live, victim)
				}
			case 1:
				if !deleted[victim] {
					code := next * 10
					next++
					if r.Intn(2) == 0 {
						code = -code
					}
					if err := w.t.Update(nil, pk(victim), user(victim, fmt.Sprintf("e%d", victim), "n", code)); err != nil {
						t.Fatal(err)
					}
					live[victim], untouched[victim], moved[victim] = code, false, true
				}
			default:
				code := next*10 + 5
				if r.Intn(2) == 0 {
					code = -code
				}
				mustInsert(t, w.t, user(next, "x", "n", code))
				live[next] = code
				next++
			}
		}
	}
	if it.Err() != nil {
		t.Fatal(it.Err())
	}
	for id, ok := range untouched {
		if ok && seen[id] != 1 {
			t.Fatalf("untouched row %d returned %d times", id, seen[id])
		}
	}
	twice := 0
	for id, n := range seen {
		if n != 1 && !moved[id] {
			t.Fatalf("row %d returned %d times, and its key never moved", id, n)
		}
		if n > 1 {
			twice++
		}
	}
	t.Logf("%d rows came back twice: their key moved ahead of the scan (the Halloween problem)", twice)
	mustCheck(t, w.t)
}

func TestATableScanReturnsEveryLiveRowOnceInHeapOrder(t *testing.T) {
	w := newWorld(t, 16, []string{"email"})
	want := map[int64]bool{}
	for i := int64(1); i <= 500; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i))
		want[i] = true
	}
	for i := int64(1); i <= 500; i += 7 {
		if err := w.t.Delete(nil, pk(i)); err != nil {
			t.Fatal(err)
		}
		delete(want, i)
	}
	got := collect(t)(w.t.Scan(nil))
	if len(got) != len(want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
	var prev core.RowID
	for i, r := range got {
		if !want[r.Values[colID].Int()] {
			t.Fatalf("row %v is not live", r.Values)
		}
		if i > 0 && (r.ID.Page < prev.Page || (r.ID.Page == prev.Page && r.ID.Slot <= prev.Slot)) {
			t.Fatalf("RowID %v after %v", r.ID, prev)
		}
		prev = r.ID
	}
}

func TestIteratorsStopWhenTheTableOrIndexGoesAway(t *testing.T) {
	w := newWorld(t, 16, []string{"email"})
	for i := int64(1); i <= 20; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i))
	}
	it, err := w.t.IndexScan(nil, "u1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !it.Next() {
		t.Fatal(it.Err())
	}
	if err := w.t.DropIndex(nil, "u1"); err != nil {
		t.Fatal(err)
	}
	if it.Next() || !errors.Is(it.Err(), ErrNoIndex) {
		t.Fatalf("after DropIndex: %v", it.Err())
	}
	if it.Next() {
		t.Fatal("a failed iterator moved on")
	}
	hs, err := w.t.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	ps, err := w.t.IndexScan(nil, "primary", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !hs.Next() || !ps.Next() {
		t.Fatal("no first row")
	}
	if err := w.t.Drop(); err != nil {
		t.Fatal(err)
	}
	if hs.Next() || !errors.Is(hs.Err(), ErrDropped) || ps.Next() || !errors.Is(ps.Err(), ErrDropped) {
		t.Fatalf("after Drop: %v, %v", hs.Err(), ps.Err())
	}
	if _, err := w.t.Scan(nil); !errors.Is(err, ErrDropped) {
		t.Fatalf("Scan after Drop: %v", err)
	}
	if _, err := w.t.IndexScan(nil, "primary", nil, nil); !errors.Is(err, ErrDropped) {
		t.Fatalf("IndexScan after Drop: %v", err)
	}
}

func TestANewDefinitionWithAnAddedColumnReadsOldRows(t *testing.T) {
	c := catalog.New()
	if _, err := c.CreateTable("users", userCols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	def, _ := c.Lookup("users")
	w := newWorld(t, 16)
	tb, def, err := Create(w.pool, def)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 30; i++ {
		mustInsert(t, tb, user(i, fmt.Sprintf("e%d", i), "n", i))
	}
	if err := c.SetHeapHead("users", def.HeapHead); err != nil {
		t.Fatal(err)
	}
	if err := c.SetIndexRoot("users", "primary", def.Primary().Root); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddColumn("users", catalog.ColumnSpec{Name: "nick", Type: record.Text, Nullable: true}); err != nil {
		t.Fatal(err)
	}
	ixd, err := c.CreateIndex("users", catalog.IndexSpec{Name: "by_nick", Columns: []string{"nick"}, Unique: true, Kind: catalog.BTree})
	if err != nil {
		t.Fatal(err)
	}
	def2, _ := c.Lookup("users")
	def2.Indexes = def2.Indexes[:1]
	tb2, err := Open(w.pool, def2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := tb2.Get(nil, pk(5))
	if err != nil || len(got.Values) != 8 || !got.Values[7].IsNull() {
		t.Fatalf("old row under the new schema: %v %v", got.Values, err)
	}
	if _, err := tb2.AddIndex(nil, ixd); err != nil {
		t.Fatalf("an index on the new column (all NULL): %v", err)
	}
	if err := tb2.Update(nil, pk(5), append(user(5, "e5", "n", 5), tv("five"))); err != nil {
		t.Fatal(err)
	}
	got, err = tb2.GetBy(nil, "by_nick", key(tv("five")))
	if err != nil || got.Values[colID].Int() != 5 {
		t.Fatalf("by nick: %v %v", got.Values, err)
	}
	rep := mustCheck(t, tb2)
	if rep.Rows != 30 || rep.Entries[1] != 30 {
		t.Fatalf("report %+v", rep)
	}
}
