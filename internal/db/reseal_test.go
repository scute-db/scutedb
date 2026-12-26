package db

import (
	"errors"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/hostile"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func ownedSeed(t testing.TB) (seedImage, map[core.PageID]string) {
	t.Helper()
	disk := hostile.New()
	d, err := CreateWith(disk.Name, Options{Frames: 64, FS: disk.FS})
	if err != nil {
		t.Fatal(err)
	}
	tb, err := d.CreateTable("users", userCols, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []catalog.IndexSpec{unique("by_email", "email"), listSpec("by_code", "code"), bitmapSpec("bm_name", "name")} {
		if err := d.CreateIndex("users", s); err != nil {
			t.Fatal(err)
		}
	}
	fill(t, tb, 0, 160, 60)
	owners := map[core.PageID]string{}
	cat, err := chainPages(d.cs.heap)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range cat {
		owners[id] = "catalog"
	}
	pages, err := tb.Pages()
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	img, ok := disk.FS.Durable(disk.Name)
	logImg, logOK := disk.FS.Durable(LogPath(disk.Name))
	if !ok || !logOK {
		t.Fatal("the seed database and its log are not on the fake disk")
	}
	for _, id := range pages {
		owners[id] = "tree"
		if page.Page(img[page.Offset(id):page.Offset(id+1)]).Kind() == page.KindHeap {
			owners[id] = "heap"
		}
	}
	return seedImage{data: img, log: logImg}, owners
}

func openDamaged(t testing.TB, img seedImage, id core.PageID, reseal bool, edit func(page.Page)) (*DB, error) {
	t.Helper()
	disk := hostile.New()
	f, err := disk.FS.Create(disk.Name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(img.data, 0); err != nil {
		t.Fatal(err)
	}
	if err := hostile.Patch(f, id, reseal, edit); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	l, err := disk.FS.Create(LogPath(disk.Name))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.WriteAt(img.log, 0); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return OpenWith(disk.Name, Options{Frames: 16, FS: disk.FS})
}

func pokeDamaged(d *DB) []error {
	errs := []error{d.Check()}
	for _, name := range d.Tables() {
		tb, err := d.Table(name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, ix := range tb.Def().Indexes {
			it, err := tb.IndexScan(nil, ix.Name, nil, nil)
			if err == nil {
				for it.Next() {
				}
				err = it.Err()
			}
			errs = append(errs, err)
			look, err := tb.Lookup(nil, ix.Name, []record.Value{record.TextValue("n1")})
			if err == nil {
				for look.Next() {
				}
			}
		}
		it, err := tb.Scan(nil)
		if err == nil {
			for it.Next() {
			}
			err = it.Err()
		}
		errs = append(errs, err)
		_, err = tb.Get(nil, pk(7))
		errs = append(errs, err)
		_, err = tb.MatchIDs(nil, table.Eq("bm_name", record.TextValue("n3")))
		errs = append(errs, err)
		tx := d.Begin()
		if op, err := tx.Select(name, exec.Query{Where: []exec.Pred{exec.Gte("id", iv(40)), exec.Lt("id", iv(90))}}); err == nil {
			_, err = exec.Drain(op)
			errs = append(errs, err)
		}
		_, err = tx.Update(name, []exec.Pred{exec.Lt("id", iv(30))}, exec.Set("code", iv(-5)))
		errs = append(errs, err)
		_, err = tx.Delete(name, exec.Gt("id", iv(140)))
		errs = append(errs, err)
		_, err = tx.Insert(name, user(100000, "fresh@scute.db", "fresh", 1))
		errs = append(errs, err)
	}
	return append(errs, d.Checkpoint())
}

func firstError(errs []error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func anyIs(errs []error, target error) bool {
	for _, err := range errs {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func TestDamageUnderAValidChecksumStillReachesTheCatalogHeapAndTreeParsers(t *testing.T) {
	img, owners := ownedSeed(t)
	ids := make([]core.PageID, 0, len(owners))
	for id := range owners {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	patches := []func(page.Page){
		hostile.Xor(4, 0x63),
		hostile.Xor(6, 0xFF, 0xFF),
		hostile.Xor(8, 0x0F, 0xF0),
		hostile.Xor(10, 0xFF, 0x0F),
		hostile.Xor(page.HeaderSize, 0xFF, 0xFF, 0xFF, 0xFF),
		hostile.Xor(page.HeaderSize+4, 0x80, 0x01, 0x40, 0x02),
		hostile.Xor(page.HeaderSize+9, 0x7F),
		hostile.Xor(page.HeaderSize+16, 0x01, 0x00, 0xFF),
		hostile.Xor(page.Size-40, 0x80, 0x01, 0x02),
		hostile.Xor(page.Size-1, 0xFF),
	}
	clean, err := openDamaged(t, img, 1, false, func(page.Page) {})
	if err != nil {
		t.Fatal(err)
	}
	if first := firstError(pokeDamaged(clean)); first != nil {
		t.Fatalf("the undamaged seed already fails: %v", first)
	}
	clean.s.Discard()
	type tally struct{ pages, caught, silent int }
	seen := map[string]*tally{"catalog": {}, "heap": {}, "tree": {}}
	reached := map[string]bool{}
	for _, id := range ids {
		owner := owners[id]
		seen[owner].pages++
		for n, patch := range patches {
			d, err := openDamaged(t, img, id, false, patch)
			errs := []error{err}
			if err == nil {
				errs = pokeDamaged(d)
				d.s.Discard()
			}
			if first := firstError(errs); !errors.Is(first, page.ErrChecksum) || !errors.Is(first, pagestore.ErrCorrupt) {
				t.Fatalf("%s page %d, patch %d, old checksum kept: the first error is %v, want the checksum error", owner, id, n, first)
			}

			d, err = openDamaged(t, img, id, true, patch)
			errs = []error{err}
			if err == nil {
				errs = pokeDamaged(d)
				if p := d.Pool().Pinned(); p != 0 {
					t.Fatalf("%s page %d, patch %d: %d frames left pinned", owner, id, n, p)
				}
				d.s.Discard()
			}
			if anyIs(errs, page.ErrChecksum) {
				t.Fatalf("%s page %d, patch %d: the checksum was restamped, yet a read still failed it: %v", owner, id, n, firstError(errs))
			}
			if firstError(errs) == nil {
				seen[owner].silent++
				continue
			}
			seen[owner].caught++
			for name, target := range map[string]error{
				"the catalog reader": ErrBadCatalog, "the heap page reader": heap.ErrBadPage, "the heap": heap.ErrCorrupt,
				"the table checker": table.ErrInconsistent, "any corrupt-data error": core.ErrCorrupt,
			} {
				if anyIs(errs, target) {
					reached[owner+": "+name] = true
				}
			}
		}
	}
	for _, want := range []string{
		"catalog: the catalog reader", "heap: the heap page reader", "heap: the heap", "tree: the table checker", "tree: any corrupt-data error",
	} {
		if !reached[want] {
			t.Errorf("no restamped damage reached %s (reached: %v)", want, reached)
		}
	}
	for _, owner := range []string{"catalog", "heap", "tree"} {
		s := seen[owner]
		if s.pages == 0 || s.caught == 0 {
			t.Fatalf("%s: %d pages, %d damages caught by a parser", owner, s.pages, s.caught)
		}
		t.Logf("%-7s %2d pages x %d patches: the old checksum caught %d of %d; restamped, the parsers caught %d and %d went unnoticed", owner, s.pages, len(patches), s.pages*len(patches), s.pages*len(patches), s.caught, s.silent)
	}
}

func fuzzResealed(f *testing.F, seed seedImage) {
	pages := len(seed.data) / page.Size
	for p := 0; p < pages && p < 12; p++ {
		f.Add(uint16(p), uint16(20), []byte{0xFF})
		f.Add(uint16(p), uint16(4), []byte{0x01})
		f.Add(uint16(p), uint16(6), []byte{0xFF, 0xFF})
		f.Add(uint16(p), uint16(page.Size-40), []byte{0x80, 0x01, 0x02})
	}
	f.Fuzz(func(t *testing.T, which uint16, off uint16, mask []byte) {
		id := core.PageID(int(which) % pages)
		d, err := openDamaged(t, seed, id, true, hostile.Xor(int(off)%page.Size, mask...))
		if err != nil {
			if errors.Is(err, page.ErrChecksum) {
				t.Fatalf("page %d was restamped, yet open failed its checksum: %v", id, err)
			}
			return
		}
		errs := pokeDamaged(d)
		if p := d.Pool().Pinned(); p != 0 {
			t.Fatalf("%d frames left pinned after working on a damaged file", p)
		}
		if anyIs(errs, page.ErrChecksum) {
			t.Fatalf("page %d was restamped, yet a read failed its checksum: %v", id, firstError(errs))
		}
		d.s.Discard()
	})
}

func FuzzOpenNeverPanicsOnADamagedFileWithAValidChecksum(f *testing.F) {
	fuzzResealed(f, damagedSeed(f))
}

func FuzzOpenWithBitmapIndexesNeverPanicsWithAValidChecksum(f *testing.F) {
	fuzzResealed(f, bitmapSeed(f))
}
