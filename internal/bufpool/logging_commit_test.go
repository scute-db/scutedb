package bufpool

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func sourceAt(t *testing.T, src Source, id core.PageID, at int) byte {
	t.Helper()
	pg, err := src.Read(id)
	if err != nil {
		t.Fatalf("the source cannot read page %d: %v", id, err)
	}
	return pg[at]
}

func TestACommitAcceptsAnUndoPayloadOfExactlyTheLimit(t *testing.T) {
	p, l := loggedPool(t, NewMemSource(), 2)
	payload := bytes.Repeat([]byte{0x5c}, MaxUndoSize)
	m := p.Begin()
	must(t, m.SetUndo(7, 0, payload))
	if err := m.Commit(); err != nil {
		t.Fatalf("Commit with a %d-byte undo payload = %v, want it logged: the limit is %d", len(payload), err, MaxUndoSize)
	}
	lr, rec, lsn := l.last(t)
	if l.count() != 1 || rec.Txn != 7 || !lr.HasUndo || !bytes.Equal(lr.Undo, payload) || m.LSN() != lsn {
		t.Fatalf("logged %d records, txn %d, undo %v with %d bytes, at %d (MTR.LSN %d)", l.count(), rec.Txn, lr.HasUndo, len(lr.Undo), lsn, m.LSN())
	}
}

func TestACommitAcceptsExactlyAsManyEntriesAsARecordHolds(t *testing.T) {
	src, ids := seeded(t, MaxLogEntries)
	p, l := loggedPool(t, src, 2)
	m := p.Begin()
	for _, id := range ids {
		must(t, m.Free(id))
	}
	if err := m.Commit(); err != nil {
		t.Fatalf("Commit with %d entries = %v, want it logged: the limit is %d", len(ids), err, MaxLogEntries)
	}
	lr, _, _ := l.last(t)
	if l.count() != 1 || len(lr.Entries) != MaxLogEntries {
		t.Fatalf("logged %d records, the last with %d entries; want one with %d", l.count(), len(lr.Entries), MaxLogEntries)
	}
	for i, e := range lr.Entries {
		if e.Kind != EntryFree || e.Page != ids[i] {
			t.Fatalf("entry %d is %s of page %d, want FREE of page %d", i, e.Kind, e.Page, ids[i])
		}
	}
	if src.Len() != 0 {
		t.Fatalf("the source still holds %d pages after every one was freed", src.Len())
	}
}

func TestEachNewPageIsDiffedAgainstAFreshPageOfItsOwnKind(t *testing.T) {
	p, l := loggedPool(t, NewMemSource(), 4)
	m := p.Begin()
	heap, err := m.NewPage(page.KindHeap)
	must(t, err)
	leaf, err := m.NewPage(page.KindBTreeLeaf)
	must(t, err)
	must(t, m.WLatch(heap))
	must(t, m.WLatch(leaf))
	heap.Page()[2000] = 8
	leaf.Page()[1000] = 9
	must(t, m.Commit())
	lr, _, _ := l.last(t)
	want := []Entry{
		{Kind: EntryAlloc, Page: heap.ID(), PageKind: page.KindHeap},
		{Kind: EntryAlloc, Page: leaf.ID(), PageKind: page.KindBTreeLeaf},
		{Kind: EntryDiff, Page: heap.ID(), Ranges: []Range{{Off: 2000, Data: []byte{8}}}},
		{Kind: EntryDiff, Page: leaf.ID(), Ranges: []Range{{Off: 1000, Data: []byte{9}}}},
	}
	if fmt.Sprint(lr.Entries) != fmt.Sprint(want) {
		t.Fatalf("logged %+v\nwant   %+v", lr.Entries, want)
	}
}

func TestAPageWrittenButNotYetSyncedStillLogsADiff(t *testing.T) {
	steps := []struct {
		name  string
		write func(t *testing.T, p *Pool, ids []core.PageID)
	}{
		{"flushed and still cached", func(t *testing.T, p *Pool, ids []core.PageID) {
			must(t, p.Flush(ids[0]))
		}},
		{"evicted and read back", func(t *testing.T, p *Pool, ids []core.PageID) {
			mustUnpin(t, p, mustFetch(t, p, ids[1]), false)
			if p.Contains(ids[0]) {
				t.Fatalf("page %d was not evicted", ids[0])
			}
		}},
	}
	for _, s := range steps {
		t.Run(s.name, func(t *testing.T) {
			src, ids := seeded(t, 2)
			p, l := loggedPool(t, src, 1)
			first := change(t, p, ids[0], 200, 0x11)
			s.write(t, p, ids)
			if got := sourceAt(t, src, ids[0], 200); got != 0x11 {
				t.Fatalf("the source holds %#x, want the first change written", got)
			}
			change(t, p, ids[0], 300, 0x22)
			lr, _, _ := l.last(t)
			want := []Entry{{Kind: EntryDiff, Page: ids[0], Ranges: []Range{{Off: 300, Data: []byte{0x22}}}}}
			if fmt.Sprint(lr.Entries) != fmt.Sprint(want) {
				t.Fatalf("a change to a written but unsynced page logged %+v\nwant %+v: the page is still in the dirty page table", lr.Entries, want)
			}
			if got := p.DirtyPages(); len(got) != 1 || got[0] != (DirtyPage{ID: ids[0], RecLSN: first.LSN()}) {
				t.Fatalf("DirtyPages = %+v, want page %d with the recLSN %d of its image", got, ids[0], first.LSN())
			}
		})
	}
}

func TestCommitRefusesToFreeAPageSomeoneElseHasPinnedOnce(t *testing.T) {
	src, ids := seeded(t, 2)
	p, l := loggedPool(t, src, 4)
	other := mustFetch(t, p, ids[0])
	m := p.Begin()
	f := mtrFetch(t, m, ids[1])
	must(t, m.WLatch(f))
	f.Page()[70] = 0x70
	must(t, m.Free(ids[0]))
	if m.Holds(ids[0]) {
		t.Fatalf("the mini-transaction holds page %d although it never fetched it", ids[0])
	}
	if err := m.Commit(); !errors.Is(err, ErrPinned) {
		t.Fatalf("Commit = %v, want ErrPinned: the one pin is not this mini-transaction's", err)
	}
	if l.count() != 0 || m.LSN() != 0 {
		t.Fatalf("the refused commit logged %d records and has LSN %d; want nothing logged", l.count(), m.LSN())
	}
	if f.Page()[70] != 0 || f.Dirty() || len(p.DirtyPages()) != 0 {
		t.Fatalf("the refused commit was not rolled back: byte %#x, dirty %v, dirty pages %+v", f.Page()[70], f.Dirty(), p.DirtyPages())
	}
	if _, err := src.Read(ids[0]); err != nil {
		t.Fatalf("the pinned page was freed in the source: %v", err)
	}
	if other.Pins() != 1 {
		t.Fatalf("the other holder has %d pins, want its 1 kept", other.Pins())
	}
	mustUnpin(t, p, other, false)
	if p.Pinned() != 0 {
		t.Fatalf("%d frames pinned", p.Pinned())
	}
}

func TestACommitInWriteThroughModeWritesTheChangedPageBeforeItReturns(t *testing.T) {
	mem, ids := seeded(t, 1)
	src := newFaultSource(mem)
	p := mustPool(t, src, Options{Frames: 2, Mode: WriteThrough})
	l := newMemLog()
	must(t, p.AttachLog(l))
	m := change(t, p, ids[0], 500, 0x42)
	if got := sourceAt(t, mem, ids[0], 500); got != 0x42 {
		t.Fatalf("after Commit the source holds %#x, want the change written through", got)
	}
	if len(src.writes) != 1 || src.writes[0] != ids[0] {
		t.Fatalf("pages written %v, want only page %d once", src.writes, ids[0])
	}
	if l.FlushedLSN() <= m.LSN() {
		t.Fatalf("the page was written with the log flushed to %d, its record is at %d", l.FlushedLSN(), m.LSN())
	}
	f, ok := p.peek(ids[0])
	if !ok || f.Dirty() || f.PageLSN() != m.LSN() {
		t.Fatalf("after the write-through: cached %v, dirty %v, pageLSN %d; want clean at %d", ok, f.Dirty(), f.PageLSN(), m.LSN())
	}
	if got := p.DirtyPages(); len(got) != 1 || got[0] != (DirtyPage{ID: ids[0], RecLSN: m.LSN()}) {
		t.Fatalf("DirtyPages = %+v, want the page kept until a sync", got)
	}
	if n := p.MarkSynced(p.WriteMark()); n != 1 {
		t.Fatalf("MarkSynced cleaned %d pages, want the 1 written through", n)
	}
}
