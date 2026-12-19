package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

func expHeap() {
	fmt.Print("STEP 0x0F  Heap file and slotted pages\n\n")
	path := tmp("heap.db")
	store, err := pagestore.Create(path)
	check(err)
	pool, err := bufpool.New(store, bufpool.Options{Frames: 16})
	check(err)
	h, head, err := heap.Create(pool)
	check(err)
	rows := heapSlottedPage(h)
	heapTombstone(h, rows)
	heapMoves(h, rows[0])
	heapReopen(path, store, pool, h, head)
	heapDensity()
}

func heapSlottedPage(h *heap.Heap) []core.RowID {
	fmt.Print("1. A SLOTTED PAGE\n\n")
	var rids []core.RowID
	for _, r := range []string{"alice:engineer", "bob:designer", "carol:manager"} {
		rid, err := h.Insert([]byte(r))
		check(err)
		rids = append(rids, rid)
		fmt.Printf("   insert %-16q -> RowID %v\n", r, rid)
	}
	img, err := h.PageImage(h.Head())
	check(err)
	info, err := heap.Inspect(img)
	check(err)
	fmt.Printf("\n   page %d: %d slots, free space %d..%d, %d bytes free, next page %d, owner %d\n\n",
		info.ID, len(info.Slots), info.FreeStart, info.FreeEnd, info.Free, info.Next, info.Owner)
	fmt.Println("   header (16 bytes) + heap header (next, owner) + slot directory, growing forward:")
	heapDump(img[:info.FreeStart], 0)
	fmt.Println("\n   records, growing backward from the page end (28-byte tuple header + payload):")
	heapDump(img[info.FreeEnd:], info.FreeEnd)
	fmt.Println()
	heapSlots(info)
	return rids
}

func heapSlots(info heap.PageInfo) {
	fmt.Println("   slot  state      offset  cap  len  notes")
	for _, s := range info.Slots {
		note := ""
		switch {
		case s.State == heap.Moved:
			note = fmt.Sprintf("forwards to %v", s.Forward)
		case s.State == heap.Tombstone && s.Forward != (core.RowID{}):
			note = fmt.Sprintf("deleted, still forwards to %v", s.Forward)
		case s.Copy:
			note = fmt.Sprintf("moved-in copy of %v", s.Origin)
		case s.State == heap.Live || s.State == heap.Tombstone:
			note = fmt.Sprintf("%q", s.Bytes[heap.TupleHeaderSize:])
		}
		fmt.Printf("   %4d  %-9s  %6d  %4d  %4d  %s\n", s.Slot, s.State, s.Offset, s.Cap, s.Len, note)
	}
}

func heapTombstone(h *heap.Heap, rids []core.RowID) {
	fmt.Print("\n2. A TOMBSTONE IS NOT A FREE SLOT\n\n")
	bob := rids[1]
	check(h.Delete(bob))
	img, err := h.PageImage(bob.Page)
	check(err)
	info, err := heap.Inspect(img)
	check(err)
	s := info.Slots[bob.Slot]
	_, rerr := h.Read(bob)
	fmt.Printf("   delete %v: slot %d is a %s; read gives ErrNoRow: %v\n", bob, bob.Slot, s.State, errors.Is(rerr, heap.ErrNoRow))
	fmt.Printf("   its %d bytes stay where they were, so an undo could flip it back:\n", s.Len)
	heapDump(img[s.Offset:s.Offset+s.Len], s.Offset)
	rid, err := h.Insert([]byte("dave:analyst"))
	check(err)
	fmt.Printf("   insert \"dave:analyst\" now -> RowID %v (a tombstone is never reused)\n", rid)
	check(h.Reclaim(bob))
	img, err = h.PageImage(bob.Page)
	check(err)
	info, err = heap.Inspect(img)
	check(err)
	s = info.Slots[bob.Slot]
	fmt.Printf("   reclaim %v: slot %d is %s, offset %d, cap %d, %d bytes free on the page\n",
		bob, bob.Slot, s.State, s.Offset, s.Cap, info.Free)
	rid, err = h.Insert([]byte("erin:writer"))
	check(err)
	fmt.Printf("   insert \"erin:writer\" -> RowID %v: the free slot is reused first\n\n", rid)
	heapSlots(info)
}

func heapMoves(h *heap.Heap, alice core.RowID) {
	fmt.Print("\n3. A ROW THAT OUTGROWS ITS PAGE MOVES, BUT KEEPS ITS RowID\n\n")
	fillers := 0
	for {
		rid, err := h.Insert([]byte(strings.Repeat("f", 100)))
		check(err)
		if rid.Page != alice.Page {
			break
		}
		fillers++
	}
	fmt.Printf("   %d filler rows of 100 bytes fill page %d\n", fillers, alice.Page)
	before := heapSlot(h, alice)
	got, err := h.Update(alice, []byte("alice:"+strings.Repeat("x", 1500)))
	check(err)
	origin := heapSlot(h, alice)
	fmt.Printf("   update alice to 1506 bytes -> returns %v (the same RowID)\n", got)
	fmt.Printf("   slot %v is now %s, cap %d kept (was %d), %d-byte pointer:\n",
		alice, origin.State, origin.Cap, before.Cap, origin.Len)
	heapDump(origin.Bytes, origin.Offset)
	copy1 := heapSlot(h, origin.Forward)
	fmt.Printf("   pointer = page %d, slot %d. there the copy starts with its origin %v:\n",
		origin.Forward.Page, origin.Forward.Slot, copy1.Origin)
	heapDump(copy1.Bytes[:heap.CopyPrefixSize+heap.TupleHeaderSize+8], copy1.Offset)
	first := origin.Forward
	for {
		rid, err := h.Insert([]byte(strings.Repeat("g", 100)))
		check(err)
		if rid.Page != first.Page {
			break
		}
	}
	_, err = h.Update(alice, []byte("alice:"+strings.Repeat("y", 3000)))
	check(err)
	origin = heapSlot(h, alice)
	old := heapSlot(h, first)
	fmt.Printf("\n   page %d filled up too; update alice to 3006 bytes -> a second move\n", first.Page)
	fmt.Printf("   slot %v now points at %v; the old copy at %v is %s (cap %d)\n",
		alice, origin.Forward, first, old.State, old.Cap)
	rec, err := h.Read(alice)
	check(err)
	fmt.Printf("   read %v -> %d bytes after exactly one hop; no chain of pointers builds up\n", alice, len(rec))
	st, err := h.Stats()
	check(err)
	fmt.Printf("   stats: %+v\n", st)
}

func heapSlot(h *heap.Heap, rid core.RowID) heap.SlotInfo {
	img, err := h.PageImage(rid.Page)
	check(err)
	info, err := heap.Inspect(img)
	check(err)
	return info.Slots[rid.Slot]
}

func heapReopen(path string, store *pagestore.Store, pool *bufpool.Pool, h *heap.Heap, head core.PageID) {
	fmt.Print("\n4. THE FREE SPACE MAP IS REBUILT ON OPEN\n\n")
	before := h.FreeSpace()
	fmt.Printf("   in memory before close: %v\n", heapSpace(before))
	check(h.Close())
	check(store.SetRoot(head))
	check(store.Checkpoint())
	check(store.Close())
	store, err := pagestore.Open(path)
	check(err)
	defer store.Close()
	pool, err = bufpool.New(store, bufpool.Options{Frames: 16})
	check(err)
	h, err = heap.Open(pool, store.Root())
	check(err)
	after := h.FreeSpace()
	fmt.Printf("   rebuilt by one scan:     %v\n", heapSpace(after))
	fmt.Printf("   same: %v, pages read to rebuild it: %d\n", heapSpace(before) == heapSpace(after), pool.Stats().Reads)
	check(h.Validate())
}

func heapSpace(s []heap.PageSpace) string {
	var parts []string
	for _, ps := range s {
		parts = append(parts, fmt.Sprintf("page %d: %d B", ps.Page, ps.Free))
	}
	return strings.Join(parts, ", ")
}

func heapDensity() {
	fmt.Print("\n5. HOW MANY ROWS FIT IN ONE 4 KB PAGE\n\n")
	fmt.Printf("   largest record: MaxRecordSize = %d bytes (bigger -> ErrRecordTooLarge)\n", heap.MaxRecordSize)
	fmt.Printf("   at most %d slots fit in a page; the cap is %d (page<<%d|slot)\n",
		(page.Size-heap.PageHeaderSize)/heap.SlotSize, heap.MaxSlots, heap.SlotBits)
	fmt.Println("   payload  rows/page  bytes per row (slot + header + payload)")
	for _, n := range []int{0, 10, 50, 100, 500, 1000} {
		pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: 8})
		check(err)
		h, head, err := heap.Create(pool)
		check(err)
		rows := 0
		for {
			rid, err := h.Insert(make([]byte, n))
			check(err)
			if rid.Page != head {
				break
			}
			rows++
		}
		fmt.Printf("   %7d  %9d  %d\n", n, rows, heap.SlotSize+heap.TupleHeaderSize+n)
	}
}

func heapDump(b []byte, base int) {
	for i := 0; i < len(b); i += 16 {
		end := i + 16
		if end > len(b) {
			end = len(b)
		}
		var hex, txt strings.Builder
		for j := i; j < i+16; j++ {
			if j < end {
				fmt.Fprintf(&hex, "%02x ", b[j])
				c := b[j]
				if c < 32 || c > 126 {
					c = '.'
				}
				txt.WriteByte(c)
			} else {
				hex.WriteString("   ")
			}
			if j == i+7 {
				hex.WriteString(" ")
			}
		}
		fmt.Printf("   %04x  %s |%s|\n", base+i, hex.String(), txt.String())
	}
}
