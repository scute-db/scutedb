package bufpool

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

type memLog struct {
	mu         sync.Mutex
	recs       []wal.Record
	lsns       []wal.LSN
	next       wal.LSN
	flushed    wal.LSN
	flushCalls int
	failAppend error
	failFlush  error
	events     *[]string
}

func newMemLog() *memLog { return &memLog{next: wal.HeaderSize, flushed: wal.HeaderSize} }

func (l *memLog) Append(r wal.Record) (wal.LSN, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failAppend != nil {
		return 0, l.failAppend
	}
	r.Payload = append([]byte(nil), r.Payload...)
	lsn := l.next
	l.recs = append(l.recs, r)
	l.lsns = append(l.lsns, lsn)
	l.next += wal.LSN(wal.RecordHeaderSize + len(r.Payload))
	return lsn, nil
}

func (l *memLog) Flush(lsn wal.LSN) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.flushCalls++
	if l.failFlush != nil {
		return l.failFlush
	}
	if lsn >= l.next {
		return fmt.Errorf("%w: flush %d past the tail %d", wal.ErrBadLSN, lsn, l.next)
	}
	l.flushed = l.next
	if l.events != nil {
		*l.events = append(*l.events, fmt.Sprintf("log %d", l.flushed))
	}
	return nil
}

func (l *memLog) FlushedLSN() wal.LSN {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.flushed
}

func (l *memLog) last(t *testing.T) (LogRecord, wal.Record, wal.LSN) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.recs) == 0 {
		t.Fatalf("nothing was logged")
	}
	r := l.recs[len(l.recs)-1]
	lr, err := DecodeLogRecord(r.Payload)
	if err != nil {
		t.Fatalf("the logged payload does not decode: %v", err)
	}
	return lr, r, l.lsns[len(l.lsns)-1]
}

func (l *memLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.recs)
}

type lsnSource struct {
	*MemSource
	freedAt map[core.PageID]uint64
	refuse  map[core.PageID]error
}

func newLSNSource() *lsnSource {
	return &lsnSource{MemSource: NewMemSource(), freedAt: map[core.PageID]uint64{}, refuse: map[core.PageID]error{}}
}

func (s *lsnSource) FreeAt(id core.PageID, lsn uint64) error {
	if err := s.MemSource.Free(id); err != nil {
		return err
	}
	s.freedAt[id] = lsn
	return nil
}

func (s *lsnSource) CanFree(id core.PageID) error { return s.refuse[id] }

func loggedPool(t *testing.T, src Source, frames int) (*Pool, *memLog) {
	t.Helper()
	p := mustPool(t, src, Options{Frames: frames})
	l := newMemLog()
	if err := p.AttachLog(l); err != nil {
		t.Fatalf("AttachLog: %v", err)
	}
	return p, l
}

func change(t *testing.T, p *Pool, id core.PageID, at int, b byte) *MTR {
	t.Helper()
	m := p.Begin()
	f, err := m.Fetch(id)
	if err != nil {
		t.Fatalf("Fetch(%d): %v", id, err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatalf("WLatch: %v", err)
	}
	f.Page()[at] = b
	if err := m.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return m
}

func TestAttachLogRefusesNoLogASecondLogAndAPoolWithUnloggedChanges(t *testing.T) {
	src, ids := seeded(t, 2)
	p := mustPool(t, src, Options{Frames: 4})
	if err := p.AttachLog(nil); !errors.Is(err, ErrBadOptions) {
		t.Fatalf("AttachLog(nil) = %v, want ErrBadOptions", err)
	}
	f := mustFetch(t, p, ids[0])
	mustUnpin(t, p, f, true)
	if err := p.AttachLog(newMemLog()); !errors.Is(err, ErrBadOptions) {
		t.Fatalf("AttachLog with an unlogged dirty page = %v, want ErrBadOptions", err)
	}
	if p.Log() != nil {
		t.Fatalf("a refused log is attached anyway")
	}
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	l := newMemLog()
	if err := p.AttachLog(l); err != nil {
		t.Fatalf("AttachLog on a clean pool: %v", err)
	}
	if p.Log() != Log(l) {
		t.Fatalf("Log() does not return the attached log")
	}
	if err := p.AttachLog(newMemLog()); !errors.Is(err, ErrBadOptions) {
		t.Fatalf("a second AttachLog = %v, want ErrBadOptions", err)
	}
}

func TestAPoolWithALogRefusesADirtyUnpinButStillUnpins(t *testing.T) {
	src, ids := seeded(t, 1)
	p, l := loggedPool(t, src, 4)
	f := mustFetch(t, p, ids[0])
	f.Page()[100] = 7
	if err := p.Unpin(f, true); !errors.Is(err, ErrUnlogged) {
		t.Fatalf("Unpin(dirty) with a log = %v, want ErrUnlogged", err)
	}
	if f.Pins() != 0 || f.Dirty() {
		t.Fatalf("after the refused Unpin: %d pins, dirty %v; want 0 pins and clean", f.Pins(), f.Dirty())
	}
	if l.count() != 0 {
		t.Fatalf("a refused unpin logged %d records", l.count())
	}
}

func TestTheFirstChangeAfterAPageIsCleanLogsAFullImageAndLaterOnesLogDiffs(t *testing.T) {
	src, ids := seeded(t, 1)
	id := ids[0]
	p, l := loggedPool(t, src, 4)
	m1 := change(t, p, id, 200, 0x11)
	lr, rec, lsn := l.last(t)
	if rec.Type != wal.TypeMTR || lsn != m1.LSN() || lsn == 0 {
		t.Fatalf("record type %d at %d, MTR.LSN %d; want an MTR record at the MTR's LSN", rec.Type, lsn, m1.LSN())
	}
	if len(lr.Entries) != 1 || lr.Entries[0].Kind != EntryImage || lr.Entries[0].Page != id {
		t.Fatalf("first change logged %+v, want one IMAGE of page %d", lr.Entries, id)
	}
	if lr.Entries[0].Image[200] != 0x11 {
		t.Fatalf("the image does not hold the change")
	}
	f := mustFetch(t, p, id)
	before := append(page.Page(nil), f.Page()...)
	if f.PageLSN() != lsn || !f.Dirty() {
		t.Fatalf("pageLSN %d dirty %v, want %d and dirty", f.PageLSN(), f.Dirty(), lsn)
	}
	mustUnpin(t, p, f, false)
	m2 := p.Begin()
	f2, _ := m2.Fetch(id)
	if err := m2.WLatch(f2); err != nil {
		t.Fatal(err)
	}
	f2.Page()[300] = 1
	f2.Page()[302] = 2
	f2.Page()[4000] = 3
	if err := m2.Commit(); err != nil {
		t.Fatal(err)
	}
	lr, _, lsn2 := l.last(t)
	if len(lr.Entries) != 1 || lr.Entries[0].Kind != EntryDiff {
		t.Fatalf("second change logged %+v, want one DIFF", lr.Entries)
	}
	want := []Range{{Off: 300, Data: []byte{1, 0, 2}}, {Off: 4000, Data: []byte{3}}}
	if fmt.Sprint(lr.Entries[0].Ranges) != fmt.Sprint(want) {
		t.Fatalf("diff ranges %v, want %v", lr.Entries[0].Ranges, want)
	}
	if err := ApplyRanges(before, lr.Entries[0].Ranges); err != nil || !bytes.Equal(before, f2.Page()) {
		t.Fatalf("the diff applied to the before-image does not give the page (%v)", err)
	}
	if got := p.DirtyPages(); len(got) != 1 || got[0] != (DirtyPage{ID: id, RecLSN: lsn}) {
		t.Fatalf("DirtyPages = %+v, want page %d with recLSN %d (the first change)", got, id, lsn)
	}
	if f2.PageLSN() != lsn2 {
		t.Fatalf("pageLSN %d, want the latest record %d", f2.PageLSN(), lsn2)
	}
}

func TestAnAllocationIsLoggedWithItsKindAndADiffFromAFreshPage(t *testing.T) {
	p, l := loggedPool(t, NewMemSource(), 4)
	m := p.Begin()
	f, err := m.NewPage(page.KindBTreeLeaf)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	f.Page()[1000] = 9
	bare, err := m.Alloc(page.KindHeap)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	lr, _, lsn := l.last(t)
	want := []Entry{
		{Kind: EntryAlloc, Page: f.ID(), PageKind: page.KindBTreeLeaf},
		{Kind: EntryAlloc, Page: bare, PageKind: page.KindHeap},
		{Kind: EntryDiff, Page: f.ID(), Ranges: []Range{{Off: 1000, Data: []byte{9}}}},
	}
	if fmt.Sprint(lr.Entries) != fmt.Sprint(want) {
		t.Fatalf("logged %+v\nwant   %+v", lr.Entries, want)
	}
	got := p.DirtyPages()
	if len(got) != 1 || got[0] != (DirtyPage{ID: f.ID(), RecLSN: lsn}) {
		t.Fatalf("DirtyPages = %+v, want only the changed new page at %d", got, lsn)
	}
}

func TestANewPageWhoseBytesMatchAFreshPageLogsOnlyItsAllocation(t *testing.T) {
	src := newFaultSource(NewMemSource())
	src.allocHook = func(p page.Page) page.Page {
		p[50] = 0xEE
		return p
	}
	p, l := loggedPool(t, src, 4)
	m := p.Begin()
	f, err := m.NewPage(page.KindHeap)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	f.Page()[50] = 0
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	lr, _, _ := l.last(t)
	if len(lr.Entries) != 1 || lr.Entries[0].Kind != EntryAlloc {
		t.Fatalf("logged %+v, want only the ALLOC: redo formats the page to exactly these bytes", lr.Entries)
	}
	if !f.Dirty() {
		t.Fatalf("the changed frame is not dirty")
	}
}

func TestAMiniTransactionThatChangesNothingAppendsNothing(t *testing.T) {
	src, ids := seeded(t, 2)
	p, l := loggedPool(t, src, 4)
	m := p.Begin()
	f, _ := m.Fetch(ids[0])
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	g, _ := m.Fetch(ids[1])
	if err := m.RLatch(g); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if l.count() != 0 || m.LSN() != 0 || f.Dirty() || p.Pinned() != 0 {
		t.Fatalf("a read-only MTR logged %d records, LSN %d, dirty %v, %d pinned", l.count(), m.LSN(), f.Dirty(), p.Pinned())
	}
	if len(p.DirtyPages()) != 0 {
		t.Fatalf("a read-only MTR made a page dirty")
	}
}

func TestTheUndoPayloadTxnAndPrevLSNTravelInTheRecord(t *testing.T) {
	src, ids := seeded(t, 1)
	p, l := loggedPool(t, src, 4)
	m := p.Begin()
	if err := m.SetUndo(42, 1234, []byte("undo me")); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	lr, rec, _ := l.last(t)
	if rec.Txn != 42 || rec.TxnPrevLSN != 1234 || !lr.HasUndo || string(lr.Undo) != "undo me" || len(lr.Entries) != 0 {
		t.Fatalf("record txn %d prev %d undo %v %q entries %d", rec.Txn, rec.TxnPrevLSN, lr.HasUndo, lr.Undo, len(lr.Entries))
	}
	change(t, p, ids[0], 99, 1)
	lr, rec, _ = l.last(t)
	if rec.Txn != 0 || rec.TxnPrevLSN != 0 || lr.HasUndo {
		t.Fatalf("an MTR without undo logged txn %d prev %d undo %v", rec.Txn, rec.TxnPrevLSN, lr.HasUndo)
	}
}

func TestAFreeIsLoggedLastAndTheSourceLearnsItsLSN(t *testing.T) {
	src := newLSNSource()
	a, _ := src.Allocate(page.KindHeap)
	b, _ := src.Allocate(page.KindHeap)
	p, l := loggedPool(t, src, 4)
	change(t, p, b.ID(), 64, 5)
	m := p.Begin()
	f, _ := m.Fetch(a.ID())
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	f.Page()[64] = 1
	if err := m.Free(a.ID()); err != nil {
		t.Fatal(err)
	}
	if err := m.Free(b.ID()); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	lr, _, lsn := l.last(t)
	kinds := ""
	for _, e := range lr.Entries {
		kinds += fmt.Sprintf("%s:%d ", e.Kind, e.Page)
	}
	if want := fmt.Sprintf("IMAGE:%d FREE:%d FREE:%d ", a.ID(), a.ID(), b.ID()); kinds != want {
		t.Fatalf("entries %q, want %q", kinds, want)
	}
	if src.freedAt[a.ID()] != uint64(lsn) || src.freedAt[b.ID()] != uint64(lsn) {
		t.Fatalf("the source saw frees at %v, want both at %d", src.freedAt, lsn)
	}
	if p.Contains(a.ID()) || p.Contains(b.ID()) || len(p.DirtyPages()) != 0 {
		t.Fatalf("freed pages are still cached or still dirty: %+v", p.DirtyPages())
	}
}

func TestCommitRefusesAFreeTheSourceOrThePoolWouldRefuseAndChangesNothing(t *testing.T) {
	src := newLSNSource()
	a, _ := src.Allocate(page.KindHeap)
	b, _ := src.Allocate(page.KindHeap)
	p, l := loggedPool(t, src, 4)
	src.refuse[b.ID()] = errInjected
	for _, tc := range []struct {
		name string
		free core.PageID
		want error
		pin  bool
	}{
		{"the source refuses", b.ID(), errInjected, false},
		{"another holder pins it", a.ID(), ErrPinned, true},
	} {
		var other *Frame
		if tc.pin {
			other = mustFetch(t, p, a.ID())
		}
		m := p.Begin()
		f, _ := m.Fetch(a.ID())
		if err := m.WLatch(f); err != nil {
			t.Fatal(err)
		}
		f.Page()[70] = 0x70
		nf, err := m.NewPage(page.KindHeap)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Free(tc.free); err != nil {
			t.Fatal(err)
		}
		if err := m.Commit(); !errors.Is(err, tc.want) {
			t.Fatalf("%s: Commit = %v, want %v", tc.name, err, tc.want)
		}
		if f.Page()[70] != 0 || f.Dirty() || l.count() != 0 {
			t.Fatalf("%s: the refused MTR left byte %#x, dirty %v, %d records", tc.name, f.Page()[70], f.Dirty(), l.count())
		}
		if _, err := src.Read(nf.ID()); err == nil {
			t.Fatalf("%s: the page allocated by the refused MTR was not given back", tc.name)
		}
		if other != nil {
			mustUnpin(t, p, other, false)
		}
		if p.Pinned() != 0 {
			t.Fatalf("%s: %d frames pinned", tc.name, p.Pinned())
		}
	}
}

func TestAFreeOfAPageTheMiniTransactionHoldsIsAllowed(t *testing.T) {
	src := newLSNSource()
	a, _ := src.Allocate(page.KindHeap)
	p, l := loggedPool(t, src, 4)
	m := p.Begin()
	if _, err := m.Fetch(a.ID()); err != nil {
		t.Fatal(err)
	}
	if err := m.Free(a.ID()); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if l.count() != 1 || p.Contains(a.ID()) {
		t.Fatalf("records %d, still cached %v", l.count(), p.Contains(a.ID()))
	}
}

func TestCommitRefusesARecordItCannotWriteAndRollsBack(t *testing.T) {
	src, ids := seeded(t, 1)
	p, l := loggedPool(t, src, 4)
	cases := []struct {
		name  string
		setup func(m *MTR, f *Frame)
		want  error
	}{
		{"an undo payload over the limit", func(m *MTR, f *Frame) {
			if err := m.SetUndo(1, 0, make([]byte, MaxUndoSize+1)); err != nil {
				t.Fatal(err)
			}
		}, ErrBadRecord},
		{"a header that names another page", func(m *MTR, f *Frame) {
			f.Page().SetID(f.ID() + 100)
		}, ErrIDMismatch},
		{"more entries than a record holds", func(m *MTR, f *Frame) {
			for i := 0; i < MaxLogEntries; i++ {
				if err := m.Free(f.ID()); err != nil {
					t.Fatal(err)
				}
			}
		}, ErrBadRecord},
		{"a log that refuses the append", func(m *MTR, f *Frame) { l.failAppend = errInjected }, errInjected},
	}
	for _, tc := range cases {
		m := p.Begin()
		f, _ := m.Fetch(ids[0])
		if err := m.WLatch(f); err != nil {
			t.Fatal(err)
		}
		f.Page()[123] = 0x7b
		tc.setup(m, f)
		if err := m.Commit(); !errors.Is(err, tc.want) {
			t.Fatalf("%s: Commit = %v, want %v", tc.name, err, tc.want)
		}
		if f.Page()[123] != 0 || f.Page().ID() != ids[0] || f.Dirty() || p.Pinned() != 0 {
			t.Fatalf("%s: not rolled back: byte %#x, id %d, dirty %v, pinned %d", tc.name, f.Page()[123], f.Page().ID(), f.Dirty(), p.Pinned())
		}
		if err := m.Commit(); !errors.Is(err, ErrMTRDone) {
			t.Fatalf("%s: a second Commit = %v, want ErrMTRDone", tc.name, err)
		}
		l.failAppend = nil
	}
	if l.count() != 0 {
		t.Fatalf("%d records logged by refused commits", l.count())
	}
}

type orderSource struct {
	*MemSource
	log    *memLog
	events *[]string
	pool   *Pool
	bad    []string
}

func (s *orderSource) Write(p page.Page) error {
	*s.events = append(*s.events, fmt.Sprintf("page %d", p.ID()))
	if f, ok := s.pool.peek(p.ID()); ok {
		if lsn := f.lsn; lsn != 0 && s.log.FlushedLSN() <= lsn {
			s.bad = append(s.bad, fmt.Sprintf("page %d written with pageLSN %d, log flushed to %d", p.ID(), lsn, s.log.FlushedLSN()))
		}
	}
	return s.MemSource.Write(p)
}

func TestThePoolNeverWritesAPageBeforeTheLogCoversItsLastChange(t *testing.T) {
	for _, mode := range []Mode{WriteBack, WriteThrough} {
		var events []string
		mem := NewMemSource()
		var ids []core.PageID
		for i := 0; i < 6; i++ {
			pg, _ := mem.Allocate(page.KindHeap)
			ids = append(ids, pg.ID())
		}
		l := newMemLog()
		l.events = &events
		src := &orderSource{MemSource: mem, log: l, events: &events}
		p := mustPool(t, src, Options{Frames: 2, Mode: mode})
		src.pool = p
		if err := p.AttachLog(l); err != nil {
			t.Fatal(err)
		}
		for round := 0; round < 3; round++ {
			for i, id := range ids {
				change(t, p, id, 16+round, byte(i+1))
			}
		}
		if err := p.Flush(ids[len(ids)-1]); err != nil {
			t.Fatal(err)
		}
		change(t, p, ids[0], 40, 1)
		if err := p.FlushAll(); err != nil {
			t.Fatal(err)
		}
		if len(src.bad) != 0 {
			t.Fatalf("%s: the write-ahead rule was broken:\n%v\nevents %v", mode, src.bad, events)
		}
		writes, flushes := 0, 0
		for _, e := range events {
			if e[:3] == "log" {
				flushes++
			} else {
				writes++
			}
		}
		if writes < 6 || flushes == 0 || events[0][:3] != "log" {
			t.Fatalf("%s: %d page writes and %d log flushes, first event %q", mode, writes, flushes, events[0])
		}
		for _, id := range ids {
			pg, _ := mem.Read(id)
			if pg[18] == 0 {
				t.Fatalf("%s: page %d lost its last change", mode, id)
			}
		}
	}
}

func TestAFailedLogFlushStopsThePageWriteAndKeepsThePageDirty(t *testing.T) {
	src, ids := seeded(t, 2)
	fs := newFaultSource(src)
	p, l := loggedPool(t, fs, 1)
	change(t, p, ids[0], 77, 7)
	l.failFlush = errInjected
	if err := p.Flush(ids[0]); !errors.Is(err, errInjected) {
		t.Fatalf("Flush with a failing log = %v, want the log's error", err)
	}
	if err := p.FlushAll(); !errors.Is(err, errInjected) {
		t.Fatalf("FlushAll with a failing log = %v, want the log's error", err)
	}
	if _, err := p.Fetch(ids[1]); !errors.Is(err, errInjected) {
		t.Fatalf("an eviction that needs the failing log = %v, want the log's error", err)
	}
	if len(fs.writes) != 0 {
		t.Fatalf("pages %v were written although the log could not be flushed", fs.writes)
	}
	f, ok := p.peek(ids[0])
	if !ok || !f.Dirty() {
		t.Fatalf("the page is gone or clean after a failed flush")
	}
	l.failFlush = nil
	if err := p.FlushAll(); err != nil || len(fs.writes) != 1 {
		t.Fatalf("FlushAll after the log recovered: %v, writes %v", err, fs.writes)
	}
}

func TestFlushAllFlushesTheLogOnceForEveryDirtyPage(t *testing.T) {
	src, ids := seeded(t, 5)
	p, l := loggedPool(t, src, 8)
	for i, id := range ids {
		change(t, p, id, 90, byte(i+1))
	}
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if l.flushCalls != 1 {
		t.Fatalf("FlushAll flushed the log %d times for %d pages, want once", l.flushCalls, len(ids))
	}
	if err := p.FlushAll(); err != nil || l.flushCalls != 1 {
		t.Fatalf("a FlushAll with nothing dirty: %v, log flushes %d", err, l.flushCalls)
	}
}

func TestMarkSyncedCleansOnlyPagesWrittenBeforeTheMarkAndUnchangedSince(t *testing.T) {
	src, ids := seeded(t, 4)
	p, _ := loggedPool(t, src, 2)
	for i, id := range ids {
		change(t, p, id, 90, byte(i+1))
	}
	if n := len(p.DirtyPages()); n != 4 {
		t.Fatalf("%d dirty pages, want 4 (two were evicted but not yet synced)", n)
	}
	if n := p.MarkSynced(p.WriteMark()); n != 2 {
		t.Fatalf("MarkSynced cleaned %d, want the 2 pages already written", n)
	}
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	mark := p.WriteMark()
	change(t, p, ids[3], 91, 1)
	if n := p.MarkSynced(mark); n != 1 {
		t.Fatalf("MarkSynced cleaned %d, want 1: page %d changed after its write", n, ids[3])
	}
	got := p.DirtyPages()
	if len(got) != 1 || got[0].ID != ids[3] {
		t.Fatalf("DirtyPages = %+v, want only page %d", got, ids[3])
	}
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if n := p.MarkSynced(mark); n != 0 {
		t.Fatalf("MarkSynced with an old mark cleaned %d pages written after it", n)
	}
	if n := p.MarkSynced(p.WriteMark()); n != 1 || len(p.DirtyPages()) != 0 {
		t.Fatalf("MarkSynced cleaned %d, %d still dirty", n, len(p.DirtyPages()))
	}
	change(t, p, ids[3], 92, 1)
	lr := p.log.(*memLog)
	last, _, _ := lr.last(t)
	if last.Entries[0].Kind != EntryImage {
		t.Fatalf("the first change after a page became clean logged %s, want IMAGE", last.Entries[0].Kind)
	}
}

func TestInstallPutsAnImageInAFrameWithoutReadingTheSource(t *testing.T) {
	mem, ids := seeded(t, 3)
	src := newFaultSource(mem)
	p, l := loggedPool(t, src, 2)
	l.next, l.flushed = 1<<20, 1<<20
	img := page.New(ids[0], page.KindHeap)
	img[500] = 0x55
	if err := p.Install(img, 1000); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if len(src.reads) != 0 {
		t.Fatalf("Install read %v from the source", src.reads)
	}
	f := mustFetch(t, p, ids[0])
	if !bytes.Equal(f.Page(), img) || f.PageLSN() != 1000 || !f.Dirty() || f.Verified() {
		t.Fatalf("installed frame: same %v lsn %d dirty %v verified %v", bytes.Equal(f.Page(), img), f.PageLSN(), f.Dirty(), f.Verified())
	}
	mustUnpin(t, p, f, false)
	img[501] = 0x56
	if err := p.Install(img, 1100); err != nil {
		t.Fatalf("Install over a cached page: %v", err)
	}
	if got := p.DirtyPages(); len(got) != 1 || got[0].RecLSN != 1000 {
		t.Fatalf("DirtyPages %+v, want recLSN 1000 kept", got)
	}
	for _, id := range ids[1:] {
		other := page.New(id, page.KindHeap)
		if err := p.Install(other, 1200); err != nil {
			t.Fatalf("Install that evicts: %v", err)
		}
	}
	got, _ := mem.Read(ids[0])
	if got[501] != 0x56 {
		t.Fatalf("the evicted installed page did not reach the source")
	}
	if err := p.Install(img[:10], 1); !errors.Is(err, ErrShortPage) {
		t.Fatalf("a short image = %v, want ErrShortPage", err)
	}
	all := mustFetch(t, p, ids[1])
	other := mustFetch(t, p, ids[2])
	if err := p.Install(img, 1); !errors.Is(err, ErrNoFreeFrame) {
		t.Fatalf("Install into a full pool = %v, want ErrNoFreeFrame", err)
	}
	mustUnpin(t, p, all, false)
	mustUnpin(t, p, other, false)
	bare := mustPool(t, mem, Options{Frames: 2})
	if err := bare.Install(img, 1); !errors.Is(err, ErrNoLog) {
		t.Fatalf("Install without a log = %v, want ErrNoLog", err)
	}
	if err := bare.Redo(ids[0], 1, func(page.Page) error { return nil }); !errors.Is(err, ErrNoLog) {
		t.Fatalf("Redo without a log = %v, want ErrNoLog", err)
	}
}

func TestRedoAppliesAChangeToAPageReadFromTheSource(t *testing.T) {
	mem, ids := seeded(t, 2)
	p, l := loggedPool(t, mem, 2)
	l.next, l.flushed = 1<<20, 1<<20
	if err := p.Redo(ids[0], 500, func(pg page.Page) error { return ApplyRanges(pg, []Range{{Off: 600, Data: []byte{1, 2}}}) }); err != nil {
		t.Fatalf("Redo: %v", err)
	}
	f := mustFetch(t, p, ids[0])
	if f.Page()[600] != 1 || f.Page()[601] != 2 || f.PageLSN() != 500 || !f.Dirty() {
		t.Fatalf("redo did not apply: %v %v lsn %d dirty %v", f.Page()[600], f.Page()[601], f.PageLSN(), f.Dirty())
	}
	mustUnpin(t, p, f, false)
	if err := p.Redo(ids[1], 600, func(pg page.Page) error { return errInjected }); !errors.Is(err, errInjected) {
		t.Fatalf("a failing redo = %v", err)
	}
	if err := p.Redo(ids[1], 600, func(pg page.Page) error { pg.SetID(77); return nil }); !errors.Is(err, ErrIDMismatch) {
		t.Fatalf("a redo that rewrites the page id = %v, want ErrIDMismatch", err)
	}
	if err := p.Redo(999, 600, func(pg page.Page) error { return nil }); !errors.Is(err, ErrNoSuchPage) {
		t.Fatalf("redo of a missing page = %v", err)
	}
	if p.Pinned() != 0 {
		t.Fatalf("%d frames pinned after redo errors", p.Pinned())
	}
}

func TestANewPageDropsTheDirtyEntryOfAnEarlierUseOfItsID(t *testing.T) {
	src := newLSNSource()
	a, _ := src.Allocate(page.KindHeap)
	p, _ := loggedPool(t, src, 4)
	change(t, p, a.ID(), 64, 5)
	if err := p.Flush(a.ID()); err != nil {
		t.Fatal(err)
	}
	f := mustFetch(t, p, a.ID())
	mustUnpin(t, p, f, false)
	if err := p.Free(a.ID()); err != nil {
		t.Fatal(err)
	}
	if len(p.DirtyPages()) != 0 {
		t.Fatalf("a freed page kept its dirty entry: %+v", p.DirtyPages())
	}
	p.mu.Lock()
	p.dpt[a.ID()] = &dirtyEntry{recLSN: 1}
	p.mu.Unlock()
	nf, err := p.NewPage(page.KindHeap)
	if err != nil {
		t.Fatal(err)
	}
	if nf.ID() != a.ID() {
		t.Fatalf("the source handed out page %d, want the freed page %d back", nf.ID(), a.ID())
	}
	mustUnpin(t, p, nf, false)
	for _, d := range p.DirtyPages() {
		if d.ID == a.ID() {
			t.Fatalf("NewPage kept a stale dirty entry for page %d", a.ID())
		}
	}
}

func TestManyGoroutinesCommitLoggedMiniTransactionsAndEveryPageEndsAtItsLastRecord(t *testing.T) {
	src, ids := seeded(t, 16)
	p, l := loggedPool(t, src, 10)
	const workers, rounds = 8, 60
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				id := ids[(w*3+r)%len(ids)]
				m := p.Begin()
				f, err := m.Fetch(id)
				if err != nil {
					errs <- errors.Join(err, m.Abort())
					return
				}
				if err := m.WLatch(f); err != nil {
					errs <- err
					return
				}
				f.Page()[100+w] = byte(r + 1)
				if err := m.Commit(); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if l.count() != workers*rounds {
		t.Fatalf("%d records for %d commits", l.count(), workers*rounds)
	}
	replayed := map[core.PageID]page.Page{}
	for i, rec := range l.recs {
		lr, err := DecodeLogRecord(rec.Payload)
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		for _, e := range lr.Entries {
			switch e.Kind {
			case EntryImage:
				replayed[e.Page] = append(page.Page(nil), e.Image...)
			case EntryDiff:
				pg, ok := replayed[e.Page]
				if !ok {
					t.Fatalf("record %d has a diff for page %d before any image", i, e.Page)
				}
				if err := ApplyRanges(pg, e.Ranges); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for id, pg := range replayed {
		disk, _ := src.Read(id)
		if !bytes.Equal(disk, pg) {
			t.Fatalf("replaying the log for page %d does not give the page on disk", id)
		}
	}
}

func TestInstallWaitsForAPageThatIsStillLoadingAndThenOverwritesIt(t *testing.T) {
	p, gs, g, id, loader, waits := loadingBehindAGate(t)
	l := newMemLog()
	l.next, l.flushed = 1<<20, 1<<20
	if err := p.AttachLog(l); err != nil {
		t.Fatal(err)
	}
	img := page.New(id, page.KindHeap)
	img[700] = 0x77
	done := make(chan error, 1)
	go func() { done <- p.Install(img, 900) }()
	waitFor(t, waits, "Install to wait for the load")
	close(g.open)
	ld := <-loader
	if ld.err != nil {
		t.Fatal(ld.err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Install: %v", err)
	}
	if !bytes.Equal(ld.f.Page(), img) || gs.count(gs.reads, id) != 1 {
		t.Fatalf("the frame does not hold the installed image, or the page was read %d times", gs.count(gs.reads, id))
	}
	mustUnpin(t, p, ld.f, false)
}

func TestADiffOfPagesOfDifferentLengthsCoversOnlyTheShorterOne(t *testing.T) {
	a := page.Page(make([]byte, 10))
	b := page.Page(make([]byte, 20))
	b[5], b[15] = 1, 1
	got := DiffPages(a, b)
	if len(got) != 1 || got[0].Off != 5 {
		t.Fatalf("DiffPages = %v, want one range at 5", got)
	}
	if got := DiffPages(b, a); len(got) != 1 || got[0].Off != 5 {
		t.Fatalf("DiffPages the other way = %v", got)
	}
}
