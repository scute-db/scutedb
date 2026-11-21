package table

import (
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

func nonUnique(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Kind: catalog.BTree}
}

func bitmapIx(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Kind: catalog.Bitmap}
}

func uniqueIx(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Unique: true, Kind: catalog.BTree}
}

func specsDef(t testing.TB, specs ...catalog.IndexSpec) catalog.TableDef {
	t.Helper()
	c := catalog.New()
	if _, err := c.CreateTable("users", userCols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	for _, s := range specs {
		if _, err := c.CreateIndex("users", s); err != nil {
			t.Fatal(err)
		}
	}
	def, err := c.Lookup("users")
	if err != nil {
		t.Fatal(err)
	}
	return def
}

func specsWorld(t testing.TB, frames int, specs ...catalog.IndexSpec) *world {
	t.Helper()
	src := &faultSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: frames})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := Create(pool, specsDef(t, specs...))
	if err != nil {
		t.Fatal(err)
	}
	return &world{t: tb, pool: pool, src: src}
}

func mustIndex(t testing.TB, tb *Table, name string) *index {
	t.Helper()
	ix, err := tb.find(name)
	if err != nil {
		t.Fatal(err)
	}
	return ix
}

func ids(rows []Row) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.Values[colID].Int()
	}
	return out
}

func sortedIDs(rows []Row) []int64 {
	out := ids(rows)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func ridLess(a, b core.RowID) bool {
	if a.Page != b.Page {
		return a.Page < b.Page
	}
	return a.Slot < b.Slot
}

func assertAscending(t testing.TB, what string, rows []Row) {
	t.Helper()
	for i := 1; i < len(rows); i++ {
		if !ridLess(rows[i-1].ID, rows[i].ID) {
			t.Fatalf("%s: row %v comes after %v", what, rows[i].ID, rows[i-1].ID)
		}
	}
}

func lookup(t testing.TB, tb *Table, name string, key ...record.Value) []Row {
	t.Helper()
	return collect(t)(tb.Lookup(nil, name, key))
}

func sameInts(a, b []int64) bool {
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

func bv(b bool) record.Value { return record.BoolValue(b) }
