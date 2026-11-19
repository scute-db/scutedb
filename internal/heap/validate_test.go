package heap

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func TestValidatePageRejectsDamageRightAtEachBoundary(t *testing.T) {
	base := emptyPage()
	mustPut(t, base, live("first", 30))
	mustPut(t, base, live("second", 30))
	fwd := mustPut(t, base, live("third", 30))
	forward(base, fwd, core.RowID{Page: 9, Slot: 1})
	cp, _ := insertAt(base, copyForm(core.RowID{Page: 11, Slot: 2}, TupleHeader{}, []byte("c")), flagCopy)
	low := mustPut(t, base, live("low", 30))
	if err := ValidatePage(base, testPage); err != nil {
		t.Fatal(err)
	}
	at := func(i, field int) int { return slotPos(i) + field }
	u16 := func(p page.Page, pos int, v int) { binary.BigEndian.PutUint16(p[pos:], uint16(v)) }
	cases := []struct {
		name string
		edit func(p page.Page)
	}{
		{"free start one byte inside the slot directory", func(p page.Page) { p.SetFreeStart(p.FreeStart() - 1) }},
		{"records overlapping by one byte", func(p page.Page) { u16(p, at(1, 0), slotAt(p, 1).off+1) }},
		{"state one past moved", func(p page.Page) { p[at(0, 6)] = byte(Moved) + 1 }},
		{"the lowest unknown flag bit", func(p page.Page) { p[at(0, 7)] = 4 }},
		{"free slot that keeps only a capacity", func(p page.Page) { putSlot(p, 0, slot{cap: MinRecordSize}) }},
		{"forwarding slot shrunk to the stub", func(p page.Page) { u16(p, at(fwd, 2), StubSize) }},
		{"length one over capacity", func(p page.Page) { u16(p, at(0, 4), slotAt(p, 0).cap+1) }},
		{"record starting one byte inside the free gap", func(p page.Page) { u16(p, at(low, 0), int(p.FreeEnd())-1) }},
		{"moved slot with both flags", func(p page.Page) { p[at(fwd, 7)] = flagForward | flagCopy }},
		{"live slot holding a valid forwarding pointer", func(p page.Page) { p[at(fwd, 6)] = byte(Live) }},
		{"forwarding stub one byte short", func(p page.Page) { u16(p, at(fwd, 4), StubSize-1) }},
		{"copy one byte shorter than prefix and header", func(p page.Page) { u16(p, at(int(cp), 4), CopyPrefixSize+TupleHeaderSize-1) }},
	}
	for _, c := range cases {
		p := append(page.Page(nil), base...)
		c.edit(p)
		if err := ValidatePage(p, testPage); !errors.Is(err, ErrBadPage) {
			t.Fatalf("%s: validate said %v, want ErrBadPage", c.name, err)
		}
		if _, err := Inspect(p); !errors.Is(err, ErrBadPage) {
			t.Fatalf("%s: inspect said %v, want ErrBadPage", c.name, err)
		}
	}
	empty := emptyPage()
	empty.SetFreeEnd(page.Size + 1)
	if err := ValidatePage(empty, testPage); !errors.Is(err, ErrBadPage) {
		t.Fatalf("an empty page whose free space ends past the page: %v", err)
	}
	if _, err := Inspect(nil); !errors.Is(err, ErrBadPage) {
		t.Fatalf("inspect of no bytes: %v", err)
	}
}

func editResident(t *testing.T, pool *bufpool.Pool, id core.PageID, fn func(p page.Page)) {
	t.Helper()
	m := pool.Begin()
	f, err := m.Fetch(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	fn(f.Page())
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateCatchesACachedPageBrokenInMemory(t *testing.T) {
	h, pool := testHeap(t, 8)
	mustInsert(t, h, blob("row", 100))
	editResident(t, pool, h.Head(), func(p page.Page) { p[slotPos(0)+7] = 0x80 })
	if err := h.Validate(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validate: %v, want ErrCorrupt", err)
	}
	noPins(t, pool)
}

func TestACachedPageWhoseKindChangedIsNotTrustedAsAHeapPage(t *testing.T) {
	h, pool := testHeap(t, 8)
	rid := mustInsert(t, h, blob("row", 100))
	fillPage(t, h, rid.Page, 100)
	mustUpdate(t, h, rid, blob("moved", 2000))
	to := slotInfo(t, h, rid).Forward
	if to.Page == rid.Page {
		t.Fatal("the row did not move to another page")
	}
	editResident(t, pool, to.Page, func(p page.Page) { p.SetKind(page.KindBTreeLeaf) })
	if _, err := h.Read(rid); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("read through a page that is no longer a heap page: %v, want ErrCorrupt", err)
	}
	noPins(t, pool)
}

func TestAForwardIntoAFreeSlotIsCorruptNotAPanic(t *testing.T) {
	d := buildDamaged(t)
	d.edit(t, d.head, func(p page.Page) {
		release(p, int(d.plain.Slot))
		putRID(pointerAt(p, d.moved.Slot), d.plain)
	})
	h, pool, err := d.open(t)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Read(d.moved); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("read: %v, want ErrCorrupt", err)
	}
	noPins(t, pool)
}

func TestValidateChecksTheOriginPageOfAnOrphanCopy(t *testing.T) {
	d := buildDamaged(t)
	d.edit(t, d.moved.Page, func(p page.Page) { release(p, int(d.moved.Slot)) })
	d.edit(t, d.to.Page, func(p page.Page) { putRID(pointerAt(p, d.to.Slot), core.RowID{Page: 400, Slot: 1}) })
	h, pool, err := d.open(t)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Validate(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validate: %v, want ErrCorrupt", err)
	}
	noPins(t, pool)
}

func TestStaleBytesPastTheSlotDirectoryAreNeverReadAsASlot(t *testing.T) {
	h, pool := testHeap(t, 8)
	a := mustInsert(t, h, blob("a", 10))
	editResident(t, pool, h.Head(), func(p page.Page) { copy(p[slotPos(1):slotPos(2)], p[slotPos(0):slotPos(1)]) })
	if _, err := h.Read(core.RowID{Page: a.Page, Slot: 1}); !errors.Is(err, ErrNoRow) {
		t.Fatalf("read of the slot past the directory: %v, want ErrNoRow", err)
	}
	noPins(t, pool)
}
