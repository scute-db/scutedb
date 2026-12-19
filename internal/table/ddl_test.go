package table

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/record"
)

func indexDef(t testing.TB, tb *Table, name string, unique bool, kind catalog.IndexKind, cols ...string) catalog.IndexDef {
	t.Helper()
	def := tb.Def()
	ixd := catalog.IndexDef{ID: 1000 + uint32(len(def.Indexes)), Name: name, Unique: unique, Kind: kind}
	for _, c := range cols {
		col, ok := def.Column(c)
		if !ok {
			t.Fatalf("no column %s", c)
		}
		ixd.Columns = append(ixd.Columns, col.ID)
	}
	return ixd
}

func TestAddIndexBackfillsEveryExistingRow(t *testing.T) {
	w := newWorld(t, 16)
	for i := int64(1); i <= 400; i++ {
		row := user(i, fmt.Sprintf("e%d-%s", i, strings.Repeat("x", 100)), "n", i)
		if i%9 == 0 {
			row[colEmail] = nullText()
		}
		mustInsert(t, w.t, row)
	}
	ixd, err := w.t.AddIndex(nil, indexDef(t, w.t, "by_email", true, catalog.BTree, "email"))
	if err != nil {
		t.Fatal(err)
	}
	if ixd.Root == 0 || len(w.t.Def().Indexes) != 2 || w.t.Def().Indexes[1].Root != ixd.Root {
		t.Fatalf("def after AddIndex: %+v", w.t.Def().Indexes)
	}
	rep := mustCheck(t, w.t)
	if rep.Entries[1] != 400 {
		t.Fatalf("%d entries", rep.Entries[1])
	}
	got, err := w.t.GetBy(nil, "BY_EMAIL", key(tv(fmt.Sprintf("e17-%s", strings.Repeat("x", 100)))))
	if err != nil || got.Values[colID].Int() != 17 {
		t.Fatalf("lookup through the new index: %v %v", got.Values, err)
	}
	if _, err := w.t.Insert(nil, user(500, fmt.Sprintf("e17-%s", strings.Repeat("x", 100)), "n", 500)); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("the new index does not enforce uniqueness: %v", err)
	}
}

func TestAddIndexRefusesDuplicatesAndGivesBackItsPages(t *testing.T) {
	w := newWorld(t, 16)
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d-%s", i, strings.Repeat("x", 300)), "n", i%299))
	}
	before := snapshot(t, w)
	_, err := w.t.AddIndex(nil, indexDef(t, w.t, "by_code", true, catalog.BTree, "code"))
	if !errors.Is(err, ErrDuplicate) {
		t.Fatalf("got %v", err)
	}
	sameImage(t, "refused AddIndex", before, snapshot(t, w))
	if len(w.t.Def().Indexes) != 1 {
		t.Fatal("the refused index stayed")
	}
	for _, c := range []struct {
		ixd  catalog.IndexDef
		want error
	}{
		{indexDef(t, w.t, "primary", true, catalog.BTree, "code"), catalog.ErrDuplicateName},
		{indexDef(t, w.t, "ubm", true, catalog.Bitmap, "code"), ErrUnsupported},
		{catalog.IndexDef{Name: "nokind", Kind: 0, Columns: []uint16{1}}, ErrUnsupported},
		{catalog.IndexDef{Name: "x", Unique: true, Kind: catalog.BTree, Columns: []uint16{77}}, ErrBadDef},
		{catalog.IndexDef{Name: "p2", Unique: true, Primary: true, Kind: catalog.BTree, Columns: []uint16{1}}, ErrBadDef},
	} {
		if _, err := w.t.AddIndex(nil, c.ixd); !errors.Is(err, c.want) {
			t.Fatalf("AddIndex %s: got %v, want %v", c.ixd.Name, err, c.want)
		}
	}
	sameImage(t, "refused AddIndex calls", before, snapshot(t, w))
}

func TestDropIndexGivesBackItsPagesAndKeepsThePrimary(t *testing.T) {
	w := newWorld(t, 16, []string{"email"})
	live := w.src.inner.Len()
	ixd, err := w.t.AddIndex(nil, indexDef(t, w.t, "by_code", true, catalog.BTree, "code"))
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), strings.Repeat("n", 200), i))
	}
	trees, err := treePages(w.pool, ixd.Root)
	if err != nil {
		t.Fatal(err)
	}
	if len(trees) < 2 {
		t.Fatalf("the index has %d pages", len(trees))
	}
	grown := w.src.inner.Len()
	if err := w.t.DropIndex(nil, "BY_code"); err != nil {
		t.Fatal(err)
	}
	if w.src.inner.Len() != grown-len(trees) {
		t.Fatalf("%d live pages after dropping a %d-page index, %d before", w.src.inner.Len(), len(trees), grown)
	}
	if err := w.t.DropIndex(nil, "primary"); !errors.Is(err, catalog.ErrPrimaryIndex) {
		t.Fatalf("drop primary: %v", err)
	}
	if err := w.t.DropIndex(nil, "by_code"); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("drop twice: %v", err)
	}
	mustInsert(t, w.t, user(1000, "e1000", "n", 1))
	rep := mustCheck(t, w.t)
	if len(rep.Entries) != 2 {
		t.Fatalf("report %+v", rep)
	}
	if err := w.t.Drop(); err != nil {
		t.Fatal(err)
	}
	if w.src.inner.Len() != 0 || live != 3 {
		t.Fatalf("%d live pages after Drop, %d at the start", w.src.inner.Len(), live)
	}
}

func TestDropGivesBackEveryPageAndStopsTheTable(t *testing.T) {
	w := newWorld(t, 16, []string{"email"}, []string{"code"})
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), strings.Repeat("n", 200), i))
	}
	pages, err := w.t.Pages()
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != w.src.inner.Len() {
		t.Fatalf("the table owns %d pages, the store holds %d", len(pages), w.src.inner.Len())
	}
	if err := w.t.Drop(); err != nil {
		t.Fatal(err)
	}
	if n := w.src.inner.Len(); n != 0 {
		t.Fatalf("%d pages left after Drop", n)
	}
	checks := []error{
		w.t.Drop(),
		w.t.Update(nil, pk(1), user(1, "a", "a", 1)),
		w.t.Delete(nil, pk(1)),
		w.t.DropIndex(nil, "u1"),
	}
	_, err = w.t.Insert(nil, user(1, "a", "a", 1))
	checks = append(checks, err)
	_, err = w.t.Get(nil, pk(1))
	checks = append(checks, err)
	_, err = w.t.GetBy(nil, "u1", key(tv("a")))
	checks = append(checks, err)
	_, err = w.t.Pages()
	checks = append(checks, err)
	_, err = w.t.Check()
	checks = append(checks, err)
	_, err = w.t.AddIndex(nil, catalog.IndexDef{Name: "x"})
	checks = append(checks, err)
	for i, err := range checks {
		if !errors.Is(err, ErrDropped) {
			t.Fatalf("call %d after Drop: %v", i, err)
		}
	}
}

func TestACloseMakesTheTableRefuseWork(t *testing.T) {
	w := newWorld(t, 16)
	mustInsert(t, w.t, user(1, "a", "a", 1))
	release := w.t.Quiesce()
	done := make(chan error)
	go func() { done <- w.t.Close() }()
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Get(nil, pk(1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close: %v", err)
	}
	if err := w.t.Drop(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Drop after Close: %v", err)
	}
}

func TestAFailedCreateGivesBackWhatItAllocated(t *testing.T) {
	def := usersDef(t, []string{"email"}, []string{"code"}, []string{"name"})
	for k := 1; ; k++ {
		src := &faultSource{inner: bufpool.NewMemSource()}
		pool, err := bufpool.New(src, bufpool.Options{Frames: 16})
		if err != nil {
			t.Fatal(err)
		}
		src.arm(k, false)
		tb, _, err := Create(pool, def)
		_, tripped := src.disarm()
		if !tripped {
			if err != nil {
				t.Fatal(err)
			}
			if src.inner.Len() != 5 {
				t.Fatalf("%d pages for a heap and four trees", src.inner.Len())
			}
			mustCheck(t, tb)
			break
		}
		if err == nil {
			mustCheck(t, tb)
			continue
		}
		if !errors.Is(err, errInjected) {
			t.Fatalf("fault at %d: %v", k, err)
		}
		if n := src.inner.Len(); n != 0 {
			t.Fatalf("fault at call %d: %d pages left behind", k, n)
		}
	}
}

func TestOpenFindsTheSameTableThroughAFreshPool(t *testing.T) {
	w := newWorld(t, 16, []string{"email"}, []string{"name", "code"})
	for i := int64(1); i <= 250; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%7), i))
	}
	if err := w.t.Delete(nil, pk(10)); err != nil {
		t.Fatal(err)
	}
	want := contentOf(t, w.t)
	def := w.t.Def()
	if err := w.pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(w.src.inner, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	tb, err := Open(pool, def)
	if err != nil {
		t.Fatal(err)
	}
	if !contentOf(t, tb).equal(want) {
		t.Fatal("the reopened table differs")
	}
	rep := mustCheck(t, tb)
	if rep.Rows != 249 {
		t.Fatalf("%d rows", rep.Rows)
	}
	got, err := tb.GetBy(nil, "u2", key(tv("n3"), iv(3)))
	if err != nil || got.Values[colID].Int() != 3 {
		t.Fatalf("lookup after reopen: %v %v", got.Values, err)
	}
	if _, err := tb.Insert(nil, user(500, "e3", "x", 0)); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("uniqueness after reopen: %v", err)
	}
	if _, err := tb.Insert(nil, user(10, "e10", "x", 10)); err != nil {
		t.Fatalf("reinsert a deleted key after reopen: %v", err)
	}
}

func TestADroppedIndexIsNotUsedByLaterWrites(t *testing.T) {
	w := newWorld(t, 16, []string{"email"})
	mustInsert(t, w.t, user(1, "a", "a", 1))
	if err := w.t.DropIndex(nil, "u1"); err != nil {
		t.Fatal(err)
	}
	mustInsert(t, w.t, user(2, "a", "a", 2))
	if _, err := w.t.GetBy(nil, "u1", key(tv("a"))); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("lookup through a dropped index: %v", err)
	}
	if err := w.t.Update(nil, pk(1), with(user(1, "a", "a", 1), colName, record.TextValue("b"))); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, w.t)
}

func TestADropWhoseFreesFailNamesEveryPageItCouldNotFree(t *testing.T) {
	w := newWorld(t, 64, []string{"email"})
	for i := int64(1); i <= 200; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), strings.Repeat("n", 100), i))
	}
	pages, err := w.t.Pages()
	if err != nil {
		t.Fatal(err)
	}
	ixPages, err := w.t.IndexPages("U1")
	if err != nil {
		t.Fatal(err)
	}
	if want, err := treePages(w.pool, w.t.Def().Indexes[1].Root); err != nil || fmt.Sprint(want) != fmt.Sprint(ixPages) {
		t.Fatalf("IndexPages %v, tree %v %v", ixPages, want, err)
	}
	if _, err := w.t.IndexPages("nope"); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("IndexPages of a missing index: %v", err)
	}
	w.src.arm(1, true)
	err = w.t.Drop()
	w.src.disarm()
	var fe *FreeError
	if !errors.As(err, &fe) || !errors.Is(err, errInjected) || len(fe.Pages) != len(pages) {
		t.Fatalf("got %v", err)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("%d pages could not be freed", len(pages))) {
		t.Fatalf("message %q", err.Error())
	}
	if err := freeAll(w.pool, fe.Pages); err != nil {
		t.Fatal(err)
	}
	if w.src.inner.Len() != 0 {
		t.Fatalf("%d pages left", w.src.inner.Len())
	}
	if _, err := w.t.IndexPages("u1"); !errors.Is(err, ErrDropped) {
		t.Fatalf("IndexPages after Drop: %v", err)
	}
}

func TestPagesAreSortedAndARefusedAddIndexCountsTheDuplicate(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	for i := int64(1); i <= 200; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%03d-%s", i, strings.Repeat("y", 100)), "same", i))
	}
	ids, err := w.t.Pages()
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) < 10 {
		t.Fatalf("only %d pages", len(ids))
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			t.Fatalf("Pages is not strictly ascending: %v", ids)
		}
	}
	before := w.t.Stats().Duplicates
	if _, err := w.t.AddIndex(nil, indexDef(t, w.t, "by_name", true, catalog.BTree, "name")); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("AddIndex over a column whose values repeat: %v", err)
	}
	if got := w.t.Stats().Duplicates; got != before+1 {
		t.Fatalf("duplicates %d, want %d", got, before+1)
	}
}

func TestCloseAfterDropKeepsTheDropError(t *testing.T) {
	w := newWorld(t, 32)
	mustInsert(t, w.t, user(1, "a", "n", 1))
	if err := w.t.Drop(); err != nil {
		t.Fatal(err)
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Get(nil, pk(1)); !errors.Is(err, ErrDropped) {
		t.Fatalf("Get after Drop and Close: %v", err)
	}
}

func TestIndexNamesMatchWholeNamesOnly(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	for _, name := range []string{"u", "u1x", "x1", "U1x", ""} {
		if _, err := w.t.IndexScan(nil, name, nil, nil); !errors.Is(err, ErrNoIndex) {
			t.Fatalf("IndexScan(%q) with only u1: %v", name, err)
		}
	}
	if _, err := w.t.IndexScan(nil, "U1", nil, nil); err != nil {
		t.Fatalf("IndexScan(U1): %v", err)
	}
}

func TestIndexNamesFoldEveryCapitalLetter(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	mustInsert(t, w.t, user(1, "a", "n", 1))
	if _, err := w.t.AddIndex(nil, indexDef(t, w.t, "AZ", true, catalog.BTree, "code")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"AZ", "az", "Az", "aZ"} {
		if _, err := w.t.IndexScan(nil, name, nil, nil); err != nil {
			t.Fatalf("IndexScan(%q): %v", name, err)
		}
	}
}
