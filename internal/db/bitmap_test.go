package db

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func bitmapSpec(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Kind: catalog.Bitmap}
}

func listSpec(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Kind: catalog.BTree}
}

func matchIDs(t testing.TB, tb *table.Table, e table.Expr) string {
	t.Helper()
	ids, err := tb.MatchIDs(nil, e)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprint(ids)
}

func TestBitmapIndexesAreRebuiltWhenTheDatabaseOpens(t *testing.T) {
	e := newEnv(t, 64)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	for _, s := range []catalog.IndexSpec{bitmapSpec("by_name", "name"), bitmapSpec("by_pair", "name", "code"), listSpec("by_code", "code")} {
		if err := d.CreateIndex("users", s); err != nil {
			t.Fatal(err)
		}
	}
	fill(t, tb, 0, 2000, 30)
	for i := int64(0); i < 2000; i += 5 {
		if err := tb.Delete(nil, pk(i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := int64(1); i < 2000; i += 5 {
		if err := tb.Update(nil, pk(i), user(i, fmt.Sprintf("u%d", i), "n1", 7)); err != nil {
			t.Fatal(err)
		}
	}
	mustCheck(t, d)
	q := table.And(table.Eq("by_name", record.TextValue("n1")), table.AndNot(table.Eq("by_code", record.IntValue(7)), table.Eq("by_pair", record.TextValue("n1"), record.IntValue(3))))
	before, beforeState := matchIDs(t, tb, q), state(t, d)
	info, err := tb.IndexInfo("by_name")
	if err != nil {
		t.Fatal(err)
	}
	def, err := d.Lookup("users")
	if err != nil {
		t.Fatal(err)
	}
	for _, ix := range def.Indexes {
		if (ix.Kind == catalog.Bitmap) != (ix.Root == 0) {
			t.Fatalf("index %s of kind %s has root %d", ix.Name, ix.Kind, ix.Root)
		}
	}
	d = e.reopen(t, d)
	tb = mustTable(t, d, "users")
	mustCheck(t, d)
	if got := state(t, d); got != beforeState {
		t.Fatal("the state changed across a reopen")
	}
	if got := matchIDs(t, tb, q); got != before || len(before) < 10 {
		t.Fatalf("the query gave %s before and %s after the reopen", before, got)
	}
	again, err := tb.IndexInfo("by_name")
	if err != nil || again != info {
		t.Fatalf("bitmap index info %+v before, %+v after (%v)", info, again, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDropIndexOfABitmapFreesNoPagesAndPersists(t *testing.T) {
	e := newEnv(t, 64)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	fill(t, tb, 0, 300, 10)
	if err := d.CreateIndex("users", bitmapSpec("by_name", "name")); err != nil {
		t.Fatal(err)
	}
	pages := d.store.Meta().NextPage
	if err := d.DropIndex("users", "by_name"); err != nil {
		t.Fatal(err)
	}
	if d.store.Meta().NextPage != pages || len(d.orphans) != 0 {
		t.Fatal("dropping a bitmap index touched pages")
	}
	mustCheck(t, d)
	d = e.reopen(t, d)
	if _, err := mustTable(t, d, "users").Lookup(nil, "by_name", []record.Value{record.TextValue("n1")}); !errors.Is(err, table.ErrNoIndex) {
		t.Fatalf("the dropped bitmap index came back: %v", err)
	}
	mustCheck(t, d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestADamagedCatalogThatGivesABitmapIndexAPageIsRefused(t *testing.T) {
	e := newEnv(t, 64)
	d := e.create(t)
	mustCreate(t, d, "users")
	if err := d.CreateIndex("users", bitmapSpec("by_name", "name")); err != nil {
		t.Fatal(err)
	}
	def, err := d.Lookup("users")
	if err != nil {
		t.Fatal(err)
	}
	if err := d.cat.SetIndexRoot("users", "by_name", def.HeapHead); err != nil {
		t.Fatal(err)
	}
	if err := d.persist(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWith(e.path, e.opts); !errors.Is(err, table.ErrBadDef) {
		t.Fatalf("got %v, want ErrBadDef", err)
	}
}

func bitmapSeed(f *testing.F) seedImage {
	path := filepath.Join(f.TempDir(), "seed.db")
	d, err := CreateWith(path, Options{Frames: 32})
	if err != nil {
		f.Fatal(err)
	}
	tb, err := d.CreateTable("users", userCols, []string{"id"})
	if err != nil {
		f.Fatal(err)
	}
	for _, s := range []catalog.IndexSpec{bitmapSpec("b1", "name"), bitmapSpec("b2", "code"), listSpec("l1", "name")} {
		if err := d.CreateIndex("users", s); err != nil {
			f.Fatal(err)
		}
	}
	fill(f, tb, 0, 120, 40)
	if err := d.Close(); err != nil {
		f.Fatal(err)
	}
	return readSeed(f, path)
}

func FuzzOpenWithBitmapIndexesNeverPanics(f *testing.F) {
	seed := bitmapSeed(f)
	pages := len(seed.data) / page.Size
	for p := 0; p < pages && p < 12; p++ {
		f.Add(uint16(p), uint16(20), []byte{0xFF})
		f.Add(uint16(p), uint16(page.Size-40), []byte{0x80, 0x01, 0x02})
	}
	f.Fuzz(func(t *testing.T, which uint16, off uint16, mask []byte) {
		b := append([]byte(nil), seed.data...)
		at := int(which)%pages*page.Size + int(off)%page.Size
		for i, m := range mask {
			if at+i < len(b) {
				b[at+i] ^= m
			}
		}
		path := filepath.Join(t.TempDir(), "x.db")
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(LogPath(path), seed.log, 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenWith(path, Options{Frames: 16})
		if err != nil {
			return
		}
		_ = d.Check()
		if tb, err := d.Table("users"); err == nil {
			for _, ix := range tb.Def().Indexes {
				if it, err := tb.IndexScan(nil, ix.Name, nil, nil); err == nil {
					for it.Next() {
					}
				}
				if it, err := tb.Lookup(nil, ix.Name, []record.Value{record.TextValue("n1")}); err == nil {
					for it.Next() {
					}
				}
			}
			_, _ = tb.MatchIDs(nil, table.Or(table.Eq("b1", record.TextValue("n3")), table.Eq("b2", record.IntValue(9))))
		}
		_ = d.s.Discard()
	})
}

func TestDropTableWithABitmapIndexGivesBackEveryPageThroughTheTable(t *testing.T) {
	e := newEnv(t, 64)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	for _, s := range []catalog.IndexSpec{bitmapSpec("by_name", "name"), listSpec("by_code", "code")} {
		if err := d.CreateIndex("users", s); err != nil {
			t.Fatal(err)
		}
	}
	fill(t, tb, 0, 1500, 20)
	pages, err := tb.Pages()
	if err != nil {
		t.Fatal(err)
	}
	if err := d.DropTable("users"); err != nil {
		t.Fatal(err)
	}
	if free := d.store.FreePages(); len(free) != len(pages) || len(d.orphans) != 0 {
		t.Fatalf("%d pages free and %d orphans after dropping a %d-page table", len(free), len(d.orphans), len(pages))
	}
	if err := tb.Drop(); !errors.Is(err, table.ErrDropped) {
		t.Fatalf("a second Drop: %v", err)
	}
	d = e.reopen(t, d)
	mustCheck(t, d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}
