package table

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/hostile"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

type fileWorld struct {
	disk    *hostile.Disk
	def     catalog.TableDef
	rids    map[int64]core.RowID
	heap    []core.PageID
	primary []core.PageID
	email   []core.PageID
}

func buildFileWorld(t *testing.T) fileWorld {
	t.Helper()
	disk := hostile.New()
	store, err := disk.Create()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(store, bufpool.Options{Frames: 32})
	if err != nil {
		t.Fatal(err)
	}
	tb, def, err := Create(pool, usersDef(t, []string{"email"}))
	if err != nil {
		t.Fatal(err)
	}
	w := fileWorld{disk: disk, def: def, rids: map[int64]core.RowID{}}
	for i := int64(1); i <= 300; i++ {
		w.rids[i] = mustInsert(t, tb, user(i, fmt.Sprintf("e%03d", i), "n", i))
	}
	if w.heap, err = heapPages(tb.heap); err != nil || len(w.heap) < 2 {
		t.Fatal(w.heap, err)
	}
	if w.primary, err = treePages(pool, tb.primary().def.Root); err != nil || len(w.primary) < 3 {
		t.Fatal(w.primary, err)
	}
	ix, err := tb.find("u1")
	if err != nil {
		t.Fatal(err)
	}
	if w.email, err = treePages(pool, ix.def.Root); err != nil || len(w.email) < 3 {
		t.Fatal(w.email, err)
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
	pool, err := bufpool.New(store, bufpool.Options{Frames: 32})
	if err != nil {
		t.Fatal(err)
	}
	tb, err := Open(pool, w.def)
	if err != nil {
		if p := pool.Pinned(); p != 0 {
			t.Fatalf("a refused Open left %d frames pinned", p)
		}
		return err
	}
	var errs []error
	_, err = tb.Pages()
	errs = append(errs, err)
	_, err = tb.Check()
	errs = append(errs, err)
	for id := int64(1); id <= 300; id += 23 {
		_, err = tb.Get(nil, pk(id))
		errs = append(errs, err)
	}
	it, err := tb.Scan(nil)
	if err == nil {
		for it.Next() {
		}
		err = it.Err()
	}
	errs = append(errs, err)
	for _, ix := range w.def.Indexes {
		it, err := tb.IndexScan(nil, ix.Name, nil, nil)
		if err == nil {
			for it.Next() {
			}
			err = it.Err()
		}
		errs = append(errs, err)
	}
	errs = append(errs, tb.Update(nil, pk(7), user(7, "changed", "n", 7)))
	errs = append(errs, tb.Delete(nil, pk(8)))
	_, err = tb.Insert(nil, user(900, "e900", "n", 900))
	errs = append(errs, err)
	if p := pool.Pinned(); p != 0 {
		t.Fatalf("%d frames left pinned after working on a damaged table", p)
	}
	return errors.Join(errs...)
}

func TestTableDamageInARealFileIsCaughtByTheChecksumAndUnderARestampByTheTableItself(t *testing.T) {
	cases := []struct {
		name string
		page func(w fileWorld) core.PageID
		edit func(t *testing.T, w fileWorld) func(page.Page)
		want error
	}{
		{"the root of the unique index says it is no tree page",
			func(w fileWorld) core.PageID { return w.email[0] },
			func(*testing.T, fileWorld) func(page.Page) { return func(p page.Page) { p[4] = 99 } },
			nodepage.ErrBadKind},
		{"a heap page says it is no heap page",
			func(w fileWorld) core.PageID { return w.rids[1].Page },
			func(*testing.T, fileWorld) func(page.Page) { return func(p page.Page) { p[4] = 99 } },
			core.ErrCorrupt},
		{"two children of the primary root are the same page",
			func(w fileWorld) core.PageID { return w.primary[0] },
			func(t *testing.T, _ fileWorld) func(page.Page) {
				return func(p page.Page) {
					n, err := nodepage.Load(p)
					if err != nil {
						t.Fatal(err)
					}
					if err := n.SetChild(1, n.Child(0)); err != nil {
						t.Fatal(err)
					}
				}
			},
			core.ErrCorrupt},
		{"the heap chain loops back to its first page",
			func(w fileWorld) core.PageID { return w.heap[len(w.heap)-1] },
			func(_ *testing.T, w fileWorld) func(page.Page) {
				return func(p page.Page) { binary.BigEndian.PutUint32(p[page.HeaderSize:], uint32(w.heap[0])) }
			},
			heap.ErrCorrupt},
		{"a row whose indexed column changed behind the index",
			func(w fileWorld) core.PageID { return w.rids[7].Page },
			func(t *testing.T, _ fileWorld) func(page.Page) {
				return func(p page.Page) {
					at := bytes.Index(p, []byte("e007"))
					if at < 0 {
						t.Fatal("row 7 is not on the page its RowID names")
					}
					p[at+3] = 'X'
				}
			},
			ErrInconsistent},
	}
	for _, c := range cases {
		for _, reseal := range []bool{false, true} {
			w := buildFileWorld(t)
			if err := w.disk.Damage(c.page(w), reseal, c.edit(t, w)); err != nil {
				t.Fatal(err)
			}
			err := w.probe(t)
			if !reseal {
				if !errors.Is(err, page.ErrChecksum) || !errors.Is(err, pagestore.ErrCorrupt) || errors.Is(err, nodepage.ErrBadKind) || errors.Is(err, ErrInconsistent) {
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

func TestRandomBytesFlippedInATableFileNeverPanicAndNeverSlipPastAnHonestChecksum(t *testing.T) {
	r := rand.New(rand.NewSource(41))
	rounds := 150
	if testing.Short() {
		rounds = 30
	}
	caught, silent := 0, 0
	for i := 0; i < rounds; i++ {
		var id core.PageID
		var edit func(page.Page)
		for _, reseal := range []bool{false, true} {
			w := buildFileWorld(t)
			if edit == nil {
				all := append(append(append([]core.PageID(nil), w.heap...), w.primary...), w.email...)
				id = all[r.Intn(len(all))]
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
		t.Fatal("no restamped flip was caught by the table's own checks")
	}
	t.Logf("%d flips: the old checksum caught all %d; restamped, the table, heap and tree checks caught %d and %d went unnoticed", rounds, rounds, caught, silent)
}
