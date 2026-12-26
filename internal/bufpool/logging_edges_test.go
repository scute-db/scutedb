package bufpool

import (
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestAPoolNeverAsksTheLogToFlushLSNZero(t *testing.T) {
	src, ids := seeded(t, 1)
	p, l := loggedPool(t, src, 2)
	l.flushed = 0
	l.failFlush = errInjected
	if err := p.FlushAll(); err != nil || l.flushCalls != 0 {
		t.Fatalf("FlushAll with nothing dirty: %v, %d log flushes; want nil and none", err, l.flushCalls)
	}
	img := page.New(ids[0], page.KindHeap)
	img[page.HeaderSize] = 0x5a
	if err := p.Install(img, 0); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if err := p.FlushAll(); err != nil || l.flushCalls != 0 {
		t.Fatalf("FlushAll of a page with no LSN: %v, %d log flushes; want nil and none", err, l.flushCalls)
	}
	if got := sourceByte(t, src, ids[0]); got != 0x5a {
		t.Fatalf("the source holds %#x, want the page written without a log flush", got)
	}
}

func TestMarkSyncedKeepsAPageThatWasNeverWritten(t *testing.T) {
	src, ids := seeded(t, 1)
	p, _ := loggedPool(t, src, 2)
	if err := p.Install(page.New(ids[0], page.KindHeap), 0); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if n := p.MarkSynced(p.WriteMark()); n != 0 {
		t.Fatalf("MarkSynced cleaned %d pages before any write, want 0", n)
	}
	if got := p.DirtyPages(); len(got) != 1 || got[0].ID != ids[0] {
		t.Fatalf("DirtyPages = %+v, want page %d still listed", got, ids[0])
	}
	if err := p.Flush(ids[0]); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if n := p.MarkSynced(p.WriteMark()); n != 1 || len(p.DirtyPages()) != 0 {
		t.Fatalf("after the write MarkSynced cleaned %d and left %d dirty, want 1 and 0", n, len(p.DirtyPages()))
	}
}

func TestRedoAndInstallLeaveThePageUnverified(t *testing.T) {
	cases := []struct {
		name string
		run  func(*Pool, core.PageID) error
		want error
	}{
		{"a redo that works", func(p *Pool, id core.PageID) error {
			return p.Redo(id, 500, func(pg page.Page) error { pg[600] = 1; return nil })
		}, nil},
		{"a redo that fails halfway", func(p *Pool, id core.PageID) error {
			return p.Redo(id, 500, func(pg page.Page) error { pg[600] = 1; return errInjected })
		}, errInjected},
		{"an install over a cached page", func(p *Pool, id core.PageID) error {
			return p.Install(page.New(id, page.KindHeap), 500)
		}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src, ids := seeded(t, 1)
			p, _ := loggedPool(t, src, 2)
			f := mustFetch(t, p, ids[0])
			f.MarkVerified()
			mustUnpin(t, p, f, false)
			if err := c.run(p, ids[0]); !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
			f = mustFetch(t, p, ids[0])
			defer mustUnpin(t, p, f, false)
			if f.Verified() {
				t.Fatalf("the page still counts as verified after its bytes were rewritten")
			}
		})
	}
}

func TestAFailedRedoDoesNotMarkThePageChanged(t *testing.T) {
	cases := []struct {
		name  string
		apply func(page.Page) error
		want  error
	}{
		{"the change fails", func(page.Page) error { return errInjected }, errInjected},
		{"the change rewrites the page id", func(pg page.Page) error { pg.SetID(77); return nil }, ErrIDMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src, ids := seeded(t, 2)
			p, l := loggedPool(t, src, 4)
			l.next, l.flushed = 1<<20, 1<<20
			if err := p.Redo(ids[0], 600, c.apply); !errors.Is(err, c.want) {
				t.Fatalf("Redo on a clean page = %v, want %v", err, c.want)
			}
			f := mustFetch(t, p, ids[0])
			if f.Dirty() || f.PageLSN() != 0 {
				t.Fatalf("after a failed redo: dirty %v, pageLSN %d; want clean and 0", f.Dirty(), f.PageLSN())
			}
			mustUnpin(t, p, f, false)
			if got := p.DirtyPages(); len(got) != 0 {
				t.Fatalf("DirtyPages = %+v after a failed redo, want none", got)
			}
			if err := p.Redo(ids[1], 500, func(pg page.Page) error { pg[600] = 1; return nil }); err != nil {
				t.Fatalf("Redo: %v", err)
			}
			if err := p.Redo(ids[1], 700, c.apply); !errors.Is(err, c.want) {
				t.Fatalf("Redo on a changed page = %v, want %v", err, c.want)
			}
			f = mustFetch(t, p, ids[1])
			if got := f.PageLSN(); got != 500 {
				t.Fatalf("pageLSN %d after a failed redo at 700, want the 500 of the last change that worked", got)
			}
			mustUnpin(t, p, f, false)
		})
	}
}

func TestAMiniTransactionThatOnlyAllocatesIsLogged(t *testing.T) {
	cases := []struct {
		name  string
		alloc func(*MTR) (core.PageID, error)
	}{
		{"Alloc", func(m *MTR) (core.PageID, error) { return m.Alloc(page.KindBTreeLeaf) }},
		{"NewPage", func(m *MTR) (core.PageID, error) {
			f, err := m.NewPage(page.KindBTreeLeaf)
			if err != nil {
				return 0, err
			}
			return f.ID(), nil
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p, l := loggedPool(t, NewMemSource(), 4)
			m := p.Begin()
			id, err := c.alloc(m)
			must(t, err)
			must(t, m.Commit())
			if l.count() != 1 {
				t.Fatalf("%d records logged, want 1", l.count())
			}
			lr, rec, lsn := l.last(t)
			want := []Entry{{Kind: EntryAlloc, Page: id, PageKind: page.KindBTreeLeaf}}
			if rec.Type != wal.TypeMTR || fmt.Sprint(lr.Entries) != fmt.Sprint(want) {
				t.Fatalf("logged type %d %+v\nwant an MTR record with %+v", rec.Type, lr.Entries, want)
			}
			if m.LSN() != lsn || lsn == 0 {
				t.Fatalf("MTR.LSN %d, the record is at %d", m.LSN(), lsn)
			}
			if p.Pinned() != 0 {
				t.Fatalf("%d frames pinned after Commit", p.Pinned())
			}
		})
	}
}

func TestCommitReportsAFreeTheSourceFailsAfterTheRecordIsLogged(t *testing.T) {
	mem, ids := seeded(t, 2)
	src := newFaultSource(mem)
	p, l := loggedPool(t, src, 4)
	m := p.Begin()
	lock := &probeLock{}
	must(t, m.TakeLock(lock))
	must(t, m.Free(ids[0]))
	src.failFree = true
	err := m.Commit()
	if !errors.Is(err, errInjected) {
		t.Fatalf("Commit = %v, want the failure of the free", err)
	}
	lr, _, lsn := l.last(t)
	want := []Entry{{Kind: EntryFree, Page: ids[0]}}
	if l.count() != 1 || fmt.Sprint(lr.Entries) != fmt.Sprint(want) || m.LSN() != lsn {
		t.Fatalf("logged %d records, last %+v at %d, MTR.LSN %d; want one FREE at the MTR's LSN", l.count(), lr.Entries, lsn, m.LSN())
	}
	if _, err := mem.Read(ids[0]); err != nil {
		t.Fatalf("the page the source refused to free is gone: %v", err)
	}
	if !lock.TryLock() {
		t.Fatalf("Commit kept the lock after the free failed")
	}
	lock.Unlock()
}

func TestACommitThatLogsNothingStillLetsGoOfItsLocks(t *testing.T) {
	src, ids := seeded(t, 1)
	p, l := loggedPool(t, src, 2)
	m := p.Begin()
	lock := &probeLock{}
	must(t, m.TakeLock(lock))
	f := mtrFetch(t, m, ids[0])
	must(t, m.WLatch(f))
	must(t, m.Commit())
	if l.count() != 0 {
		t.Fatalf("%d records logged for no change", l.count())
	}
	if m.HasLock(lock) {
		t.Fatalf("the finished mini-transaction still lists the lock")
	}
	if !lock.TryLock() {
		t.Fatalf("Commit kept the lock")
	}
	lock.Unlock()
	if !latchFree(f) || p.Pinned() != 0 {
		t.Fatalf("latch free %v, %d frames pinned; want the page let go", latchFree(f), p.Pinned())
	}
}
