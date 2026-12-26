package heap

import (
	"encoding/binary"
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/hostile"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

type fileHeap struct {
	disk  *hostile.Disk
	head  core.PageID
	moved core.RowID
	to    core.RowID
	plain core.RowID
	pages []core.PageID
}

func buildFileHeap(t *testing.T) fileHeap {
	t.Helper()
	disk := hostile.New()
	store, err := disk.Create()
	if err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(store, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	h, head, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetRoot(head); err != nil {
		t.Fatal(err)
	}
	plain := mustInsert(t, h, blob("plain", 100))
	moved := mustInsert(t, h, blob("moved", 100))
	fillPage(t, h, head, 100)
	mustUpdate(t, h, moved, blob("moved-far", 1500))
	d := fileHeap{disk: disk, head: head, moved: moved, to: slotInfo(t, h, moved).Forward, plain: plain}
	for _, ps := range h.FreeSpace() {
		d.pages = append(d.pages, ps.Page)
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return d
}

func (d fileHeap) probe(t *testing.T) (bool, error) {
	t.Helper()
	store, err := d.disk.Open()
	if err != nil {
		t.Fatalf("the page store itself refused the file: %v", err)
	}
	defer store.Discard()
	pool, err := bufpool.New(store, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	h, err := Open(pool, d.head)
	if err != nil {
		noPins(t, pool)
		return false, err
	}
	var errs []error
	_, err = h.Read(d.moved)
	errs = append(errs, err)
	_, err = h.Read(d.plain)
	errs = append(errs, err)
	errs = append(errs, h.Validate())
	it, err := h.Scan()
	if err == nil {
		for it.Next() {
		}
		err = it.Err()
	}
	errs = append(errs, err)
	_, err = h.Update(d.moved, []byte("x"))
	errs = append(errs, err)
	_, err = h.Insert(blob("late", 300))
	errs = append(errs, err)
	noPins(t, pool)
	return true, errors.Join(errs...)
}

func TestHeapDamageInARealFileIsCaughtByTheChecksumAndUnderARestampByTheHeapItself(t *testing.T) {
	cases := []struct {
		name  string
		edits func(d fileHeap) map[core.PageID]func(page.Page)
		want  []error
	}{
		{"a forwarding pointer to the wrong slot", func(d fileHeap) map[core.PageID]func(page.Page) {
			return map[core.PageID]func(page.Page){d.moved.Page: func(p page.Page) {
				putRID(pointerAt(p, d.moved.Slot), core.RowID{Page: d.to.Page, Slot: d.to.Slot + 1})
			}}
		}, []error{ErrCorrupt, core.ErrCorrupt}},
		{"a forwarding pointer below the heap", func(d fileHeap) map[core.PageID]func(page.Page) {
			return map[core.PageID]func(page.Page){d.moved.Page: func(p page.Page) {
				putRID(pointerAt(p, d.moved.Slot), core.RowID{Page: 0, Slot: 0})
			}}
		}, []error{ErrCorrupt}},
		{"a copy naming an origin outside the chain", func(d fileHeap) map[core.PageID]func(page.Page) {
			return map[core.PageID]func(page.Page){d.to.Page: func(p page.Page) {
				putRID(pointerAt(p, d.to.Slot), core.RowID{Page: 400, Slot: 1})
			}}
		}, []error{ErrCorrupt}},
		{"a chain that loops back to its head", func(d fileHeap) map[core.PageID]func(page.Page) {
			return map[core.PageID]func(page.Page){d.pages[len(d.pages)-1]: func(p page.Page) { setNext(p, d.head) }}
		}, []error{ErrCorrupt}},
		{"a slot whose offset points past the page", func(d fileHeap) map[core.PageID]func(page.Page) {
			return map[core.PageID]func(page.Page){d.head: func(p page.Page) {
				binary.BigEndian.PutUint16(p[slotPos(int(d.plain.Slot))+4:], 4000)
			}}
		}, []error{ErrCorrupt, ErrBadPage}},
		{"a b-tree page in the chain", func(d fileHeap) map[core.PageID]func(page.Page) {
			return map[core.PageID]func(page.Page){d.to.Page: func(p page.Page) { p.SetKind(page.KindBTreeLeaf) }}
		}, []error{ErrCorrupt}},
		{"a page whose header names another page", func(d fileHeap) map[core.PageID]func(page.Page) {
			return map[core.PageID]func(page.Page){d.to.Page: func(p page.Page) { p.SetID(d.to.Page + 1) }}
		}, []error{bufpool.ErrIDMismatch}},
	}
	for _, c := range cases {
		for _, reseal := range []bool{false, true} {
			d := buildFileHeap(t)
			for id, edit := range c.edits(d) {
				if err := d.disk.Damage(id, reseal, edit); err != nil {
					t.Fatal(err)
				}
			}
			_, err := d.probe(t)
			if !reseal {
				if !errors.Is(err, page.ErrChecksum) || !errors.Is(err, pagestore.ErrCorrupt) {
					t.Fatalf("%s, old checksum kept: got %v, want the checksum error", c.name, err)
				}
				for _, parser := range []error{ErrBadPage, bufpool.ErrIDMismatch} {
					if errors.Is(err, parser) {
						t.Fatalf("%s, old checksum kept: the damaged bytes reached a parser: %v", c.name, err)
					}
				}
				continue
			}
			if errors.Is(err, page.ErrChecksum) {
				t.Fatalf("%s, checksum restamped: a read still failed the checksum: %v", c.name, err)
			}
			for _, want := range c.want {
				if !errors.Is(err, want) {
					t.Fatalf("%s, checksum restamped: got %v, want %v", c.name, err, want)
				}
			}
		}
	}
}

func TestRandomBytesFlippedInAHeapFileNeverPanicAndNeverSlipPastAnHonestChecksum(t *testing.T) {
	r := rand.New(rand.NewSource(13))
	rounds := 300
	if testing.Short() {
		rounds = 60
	}
	caught, silent, atOpen := 0, 0, 0
	for i := 0; i < rounds; i++ {
		var id core.PageID
		var edit func(page.Page)
		for _, reseal := range []bool{false, true} {
			d := buildFileHeap(t)
			if edit == nil {
				id = d.pages[r.Intn(len(d.pages))]
				mask := make([]byte, 1+r.Intn(4))
				for j := range mask {
					mask[j] = byte(1 + r.Intn(255))
				}
				at := r.Intn(page.Size)
				if r.Intn(2) == 0 {
					at = r.Intn(PageHeaderSize + 4*SlotSize)
				}
				if at >= 12 && at < 16 {
					at = 16
				}
				edit = hostile.Xor(at, mask...)
			}
			if err := d.disk.Damage(id, reseal, edit); err != nil {
				t.Fatal(err)
			}
			opened, err := d.probe(t)
			if !reseal {
				if !errors.Is(err, page.ErrChecksum) {
					t.Fatalf("round %d, page %d: a flip under the old checksum gave %v", i, id, err)
				}
				continue
			}
			switch {
			case errors.Is(err, page.ErrChecksum):
				t.Fatalf("round %d, page %d: restamped, yet the checksum failed: %v", i, id, err)
			case err == nil:
				silent++
			default:
				caught++
				if !opened {
					atOpen++
				}
			}
		}
	}
	if caught == 0 || silent == 0 {
		t.Fatalf("%d restamped flips caught, %d unnoticed: the sweep did not reach both outcomes", caught, silent)
	}
	t.Logf("%d flips: the old checksum caught all %d; restamped, the heap caught %d (%d of them at open) and %d changed only row bytes nothing can check", rounds, rounds, caught, atOpen, silent)
}
