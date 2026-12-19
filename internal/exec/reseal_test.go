package exec

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/hostile"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

type fileWorld struct {
	disk  *hostile.Disk
	def   catalog.TableDef
	rids  map[int64]core.RowID
	pages []core.PageID
	byAge []core.PageID
}

func buildFileWorld(t *testing.T) fileWorld {
	t.Helper()
	c := catalog.New()
	if _, err := c.CreateTable("people", cols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	for _, s := range allSpecs {
		if _, err := c.CreateIndex("people", s); err != nil {
			t.Fatal(err)
		}
	}
	def, err := c.Lookup("people")
	if err != nil {
		t.Fatal(err)
	}
	disk := hostile.New()
	store, err := disk.Create()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(store, bufpool.Options{Frames: 48})
	if err != nil {
		t.Fatal(err)
	}
	tb, def, err := table.Create(pool, def)
	if err != nil {
		t.Fatal(err)
	}
	w := fileWorld{disk: disk, def: def, rids: map[int64]core.RowID{}}
	for i := int64(0); i < 500; i++ {
		row := []record.Value{iv(i), tv(cities[i%4]), iv(i % 60), fv(float64(i%9) / 2), bv(i%2 == 0), tv(fmt.Sprintf("n%d", i))}
		rid, err := tb.Insert(nil, row)
		if err != nil {
			t.Fatal(err)
		}
		w.rids[i] = rid
	}
	if w.pages, err = tb.Pages(); err != nil {
		t.Fatal(err)
	}
	if w.byAge, err = tb.IndexPages("by_age"); err != nil || len(w.byAge) < 2 {
		t.Fatal(w.byAge, err)
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return w
}

func (w fileWorld) probe(t *testing.T) error {
	t.Helper()
	store, err := w.disk.Open()
	if err != nil {
		t.Fatalf("the page store itself refused the file: %v", err)
	}
	defer store.Discard()
	pool, err := bufpool.New(store, bufpool.Options{Frames: 48})
	if err != nil {
		t.Fatal(err)
	}
	tb, err := table.Open(pool, w.def)
	if err != nil {
		if p := pool.Pinned(); p != 0 {
			t.Fatalf("a refused Open left %d frames pinned", p)
		}
		return err
	}
	ctx := &Ctx{}
	var errs []error
	for _, q := range []Query{
		{},
		{Where: []Pred{Eq("age", iv(30))}},
		{Where: []Pred{Eq("name", tv("n77"))}},
		{Where: []Pred{Eq("city", tv("ams")), Eq("flag", bv(true))}},
		{Where: []Pred{Gte("id", iv(100)), Lt("id", iv(200))}, Columns: []string{"id", "name"}},
		{Where: []Pred{Gte("age", iv(0))}, Limit: 1000},
		{Where: []Pred{Gte("score", fv(-10))}},
		{Where: []Pred{Eq("city", tv("ber")), Gt("age", iv(3))}},
	} {
		op, err := Plan(ctx, tb, q)
		if err == nil {
			_, err = Drain(op)
		}
		errs = append(errs, err)
	}
	for id := int64(5); id < 500; id += 61 {
		_, err = Get(ctx, tb, []record.Value{iv(id)})
		errs = append(errs, err)
	}
	_, err = Update(ctx, tb, []Pred{Eq("age", iv(31))}, []Assign{Set("score", fv(1))})
	errs = append(errs, err)
	_, err = Delete(ctx, tb, []Pred{Gt("id", iv(480))})
	errs = append(errs, err)
	_, err = tb.Check()
	errs = append(errs, err)
	if p := pool.Pinned(); p != 0 {
		t.Fatalf("%d frames left pinned after queries over a damaged table", p)
	}
	return errors.Join(errs...)
}

func TestQueriesOverDamageInARealFileGetTheChecksumErrorAndUnderARestampTheParsersError(t *testing.T) {
	if err := buildFileWorld(t).probe(t); err != nil {
		t.Fatalf("the undamaged table already fails: %v", err)
	}
	cases := []struct {
		name string
		page func(w fileWorld) core.PageID
		edit func(page.Page)
		want error
	}{
		{"a heap page says it is no heap page", func(w fileWorld) core.PageID { return w.rids[5].Page }, func(p page.Page) { p[4] = 99 }, core.ErrCorrupt},
		{"the root of by_age says it is no tree page", func(w fileWorld) core.PageID { return w.byAge[0] }, func(p page.Page) { p[4] = 99 }, nodepage.ErrBadKind},
		{"a leaf of by_age claims more keys than it holds", func(w fileWorld) core.PageID { return w.byAge[1] }, func(p page.Page) { p.SetItemCount(3000) }, disktree.ErrCorrupt},
		{"a heap page claims more slots than fit", func(w fileWorld) core.PageID { return w.rids[400].Page }, func(p page.Page) { p.SetItemCount(60000) }, core.ErrCorrupt},
	}
	for _, c := range cases {
		for _, reseal := range []bool{false, true} {
			w := buildFileWorld(t)
			if err := w.disk.Damage(c.page(w), reseal, c.edit); err != nil {
				t.Fatal(err)
			}
			err := w.probe(t)
			if !reseal {
				if !errors.Is(err, page.ErrChecksum) || !errors.Is(err, pagestore.ErrCorrupt) || errors.Is(err, nodepage.ErrBadKind) {
					t.Fatalf("%s, old checksum kept: got %v, want only the checksum error", c.name, err)
				}
				continue
			}
			if errors.Is(err, page.ErrChecksum) {
				t.Fatalf("%s, checksum restamped: a read still failed the checksum: %v", c.name, err)
			}
			if !errors.Is(err, c.want) {
				t.Fatalf("%s, checksum restamped: got %v, want %v", c.name, err, c.want)
			}
		}
	}
}

func TestQueriesOverRandomlyFlippedBytesNeverPanicAndNeverSlipPastAnHonestChecksum(t *testing.T) {
	r := rand.New(rand.NewSource(53))
	rounds := 100
	if testing.Short() {
		rounds = 20
	}
	caught, silent := 0, 0
	for i := 0; i < rounds; i++ {
		var id core.PageID
		var edit func(page.Page)
		for _, reseal := range []bool{false, true} {
			w := buildFileWorld(t)
			if edit == nil {
				id = w.pages[r.Intn(len(w.pages))]
				mask := make([]byte, 1+r.Intn(4))
				for j := range mask {
					mask[j] = byte(1 + r.Intn(255))
				}
				at := page.HeaderSize + r.Intn(page.Size-page.HeaderSize)
				if r.Intn(3) == 0 {
					at = r.Intn(12)
				}
				edit = hostile.Xor(at, mask...)
			}
			if err := w.disk.Damage(id, reseal, edit); err != nil {
				t.Fatal(err)
			}
			err := w.probe(t)
			switch {
			case !reseal && !errors.Is(err, page.ErrChecksum):
				t.Fatalf("round %d, page %d: a flip under the old checksum gave %v", i, id, err)
			case !reseal:
			case errors.Is(err, page.ErrChecksum):
				t.Fatalf("round %d, page %d: restamped, yet the checksum failed: %v", i, id, err)
			case err == nil:
				silent++
			default:
				caught++
			}
		}
	}
	if caught == 0 {
		t.Fatal("no restamped flip was caught by a query")
	}
	t.Logf("%d flips: the old checksum caught all %d; restamped, the queries and the table check caught %d and %d went unnoticed", rounds, rounds, caught, silent)
}
