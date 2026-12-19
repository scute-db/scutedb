package heap

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

type damaged struct {
	src   *bufpool.MemSource
	head  core.PageID
	moved core.RowID
	to    core.RowID
	plain core.RowID
	pages []core.PageID
}

func buildDamaged(t *testing.T) damaged {
	t.Helper()
	src := bufpool.NewMemSource()
	pool, err := bufpool.New(src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	h, head, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	plain := mustInsert(t, h, blob("plain", 100))
	moved := mustInsert(t, h, blob("moved", 100))
	fillPage(t, h, head, 100)
	mustUpdate(t, h, moved, blob("moved-far", 1500))
	d := damaged{src: src, head: head, moved: moved, to: slotInfo(t, h, moved).Forward, plain: plain}
	for _, ps := range h.FreeSpace() {
		d.pages = append(d.pages, ps.Page)
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	return d
}

func (d damaged) edit(t *testing.T, id core.PageID, fn func(p page.Page)) {
	t.Helper()
	p, err := d.src.Read(id)
	if err != nil {
		t.Fatal(err)
	}
	fn(p)
	if err := d.src.Write(p); err != nil {
		t.Fatal(err)
	}
}

func (d damaged) open(t *testing.T) (*Heap, *bufpool.Pool, error) {
	t.Helper()
	pool, err := bufpool.New(d.src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	h, err := Open(pool, d.head)
	return h, pool, err
}

func pointerAt(p page.Page, slot uint16) []byte { return p[slotAt(p, int(slot)).off:] }

func TestAForwardingPointerToTheWrongSlotIsReportedAsCorrupt(t *testing.T) {
	d := buildDamaged(t)
	d.edit(t, d.moved.Page, func(p page.Page) {
		putRID(pointerAt(p, d.moved.Slot), core.RowID{Page: d.to.Page, Slot: d.to.Slot + 1})
	})
	h, pool, err := d.open(t)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Read(d.moved); !errors.Is(err, ErrCorrupt) || !errors.Is(err, core.ErrCorrupt) {
		t.Fatalf("read through a bad pointer: %v", err)
	}
	if _, err := h.Update(d.moved, []byte("x")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("update through a bad pointer: %v", err)
	}
	if err := h.Validate(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validate: %v", err)
	}
	it, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	for it.Next() {
	}
	if !errors.Is(it.Err(), ErrCorrupt) {
		t.Fatalf("scan: %v", it.Err())
	}
	noPins(t, pool)
	mustRead(t, h, d.plain, blob("plain", 100))
}

func TestAForwardingPointerIntoAnotherHeapOrBelowItIsReportedAsCorrupt(t *testing.T) {
	d := buildDamaged(t)
	pool, err := bufpool.New(d.src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	foreign := mustInsert(t, other, blob("foreign", 50))
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	for _, target := range []core.RowID{foreign, {Page: 1, Slot: 0}} {
		d.edit(t, d.moved.Page, func(p page.Page) { putRID(pointerAt(p, d.moved.Slot), target) })
		h, pool, err := d.open(t)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Read(d.moved); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("read through a pointer to %v: %v", target, err)
		}
		if err := h.Validate(); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("validate with a pointer to %v: %v", target, err)
		}
		noPins(t, pool)
	}
}

func TestACopyNamingAnOriginOutsideTheChainFailsValidate(t *testing.T) {
	d := buildDamaged(t)
	d.edit(t, d.moved.Page, func(p page.Page) {
		putRID(pointerAt(p, d.moved.Slot), core.RowID{Page: d.to.Page, Slot: d.to.Slot})
	})
	d.edit(t, d.to.Page, func(p page.Page) { putRID(pointerAt(p, d.to.Slot), core.RowID{Page: 400, Slot: 1}) })
	h, pool, err := d.open(t)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Validate(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validate: %v", err)
	}
	noPins(t, pool)
}

func TestALoopingChainIsRefusedEverywhere(t *testing.T) {
	d := buildDamaged(t)
	last := d.pages[len(d.pages)-1]
	d.edit(t, last, func(p page.Page) { setNext(p, d.head) })
	if _, _, err := d.open(t); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("open of a looping chain: %v", err)
	}
	pool, err := bufpool.New(d.src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	h := newHeap(pool, d.head)
	h.publish(d.head, 0)
	if _, err := h.Stats(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("stats: %v", err)
	}
	if err := h.Validate(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validate: %v", err)
	}
	it, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.Next() {
		n++
	}
	if !errors.Is(it.Err(), ErrCorrupt) {
		t.Fatalf("scan after %d rows: %v", n, it.Err())
	}
	noPins(t, pool)
}

func TestDamagedPageBytesAreCaughtWhenThePageIsLoaded(t *testing.T) {
	d := buildDamaged(t)
	d.edit(t, d.head, func(p page.Page) {
		binary.BigEndian.PutUint16(p[slotPos(int(d.plain.Slot))+4:], 4000)
	})
	if _, _, err := d.open(t); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrBadPage) {
		t.Fatalf("open with a damaged head: %v", err)
	}
	d = buildDamaged(t)
	d.edit(t, d.to.Page, func(p page.Page) { p.SetKind(page.KindBTreeLeaf) })
	if _, _, err := d.open(t); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("open with a b-tree page in the chain: %v", err)
	}
}

func TestAnExtendThatMeetsADamagedLinkFailsWithoutPins(t *testing.T) {
	h, pool := testHeap(t, 8)
	fillPage(t, h, h.Head(), 400)
	m := pool.Begin()
	f, err := m.Fetch(h.Head())
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	setNext(f.Page(), 300)
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Insert(blob("big", 400)); err == nil {
		t.Fatal("extend after a damaged tail worked")
	}
	noPins(t, pool)
}
