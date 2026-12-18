package exec

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

var errRowpath = errors.New("injected read failure")

type rowpathSource struct {
	*bufpool.MemSource
	bad core.PageID
}

func (s *rowpathSource) Read(id core.PageID) (page.Page, error) {
	if id == s.bad {
		return nil, errRowpath
	}
	return s.MemSource.Read(id)
}

type rowpathWorld struct {
	t     *table.Table
	pool  *bufpool.Pool
	src   *rowpathSource
	pages []core.PageID
	moved core.RowID
	copy  core.PageID
	index core.PageID
}

func rowpathRow(id int64, name string) []record.Value {
	return []record.Value{iv(id), tv("ams"), iv(30), fv(1), bv(true), tv(name)}
}

func newRowpathWorld(t *testing.T) *rowpathWorld {
	t.Helper()
	c := catalog.New()
	if _, err := c.CreateTable("people", cols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	def, err := c.Lookup("people")
	if err != nil {
		t.Fatal(err)
	}
	w := &rowpathWorld{src: &rowpathSource{MemSource: bufpool.NewMemSource()}}
	if w.pool, err = bufpool.New(w.src, bufpool.Options{Frames: 4}); err != nil {
		t.Fatal(err)
	}
	if w.t, _, err = table.Create(w.pool, def); err != nil {
		t.Fatal(err)
	}
	for id := int64(1); id <= 60; id++ {
		rid, err := w.t.Insert(nil, rowpathRow(id, strings.Repeat("x", 300)))
		if err != nil {
			t.Fatal(err)
		}
		if id == 3 {
			w.moved = rid
		}
	}
	big := strings.Repeat("m", 2500)
	if n, err := Update(nil, w.t, []Pred{Eq("id", iv(3))}, []Assign{Set("name", tv(big))}); n != 1 || err != nil {
		t.Fatalf("growing row 3: %d %v", n, err)
	}
	if err := w.pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if w.pages, err = w.t.Pages(); err != nil {
		t.Fatal(err)
	}
	for _, id := range w.pages {
		p, err := w.src.Read(id)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(p, []byte(big)) {
			w.copy = id
		}
	}
	if w.copy == 0 || w.copy == w.moved.Page {
		t.Fatalf("row 3 lives on page %d and its grown copy on page %d; it had to move to another page", w.moved.Page, w.copy)
	}
	ixp, err := w.t.IndexPages(def.Primary().Name)
	if err != nil || len(ixp) == 0 {
		t.Fatalf("pages of the primary index: %v %v", ixp, err)
	}
	w.index = ixp[0]
	return w
}

func (w *rowpathWorld) lose(t *testing.T, id core.PageID) {
	t.Helper()
	for round := 0; w.pool.Contains(id); round++ {
		if round == 8 {
			t.Fatalf("page %d was never evicted", id)
		}
		for _, other := range w.pages {
			if other == id {
				continue
			}
			f, err := w.pool.Fetch(other)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.pool.Unpin(f, false); err != nil {
				t.Fatal(err)
			}
		}
	}
	w.src.bad = id
}

func TestDeleteStopsAtItsFirstFailingRowAndCountsTheRowsThatAreGone(t *testing.T) {
	for _, c := range []struct {
		name string
		bad  func(w *rowpathWorld) core.PageID
		want int
	}{
		{"the row's index entry cannot be read, so the row stays", func(w *rowpathWorld) core.PageID { return w.index }, 2},
		{"the row is deleted and only its cleanup fails", func(w *rowpathWorld) core.PageID { return w.copy }, 3},
	} {
		w := newRowpathWorld(t)
		asked := 0
		ctx := &Ctx{Visible: func(rid core.RowID, _ heap.TupleHeader) bool {
			if rid == w.moved {
				if asked++; asked == 2 {
					w.lose(t, c.bad(w))
				}
			}
			return true
		}}
		n, err := Delete(ctx, w.t, []Pred{Lte("id", iv(5))})
		w.src.bad = 0
		if !errors.Is(err, errRowpath) {
			t.Fatalf("%s: delete returned %d and %v, want the injected failure", c.name, n, err)
		}
		if n != c.want {
			t.Fatalf("%s: delete reported %d rows, want %d", c.name, n, c.want)
		}
		for id := int64(1); id <= 5; id++ {
			_, err := Get(nil, w.t, []record.Value{iv(id)})
			if gone := id <= int64(c.want); gone != errors.Is(err, table.ErrNotFound) || (!gone && err != nil) {
				t.Fatalf("%s: after the failed delete, get of row %d: %v", c.name, id, err)
			}
		}
	}
}
