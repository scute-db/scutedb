package bufpool

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

type askedLog struct {
	*memLog
	asked []wal.LSN
}

func (l *askedLog) Flush(lsn wal.LSN) error {
	l.asked = append(l.asked, lsn)
	return l.memLog.Flush(lsn)
}

func TestDirtyPagesListsPagesInAscendingPageOrder(t *testing.T) {
	src, ids := seeded(t, 5)
	p, _ := loggedPool(t, src, 8)
	lsns := map[core.PageID]wal.LSN{}
	for _, i := range []int{3, 0, 4, 1, 2} {
		lsns[ids[i]] = change(t, p, ids[i], 90, 1).LSN()
	}
	got := p.DirtyPages()
	if len(got) != len(ids) {
		t.Fatalf("DirtyPages = %+v, want %d pages", got, len(ids))
	}
	for i, d := range got {
		if d.ID != ids[i] || d.RecLSN != lsns[ids[i]] {
			t.Fatalf("DirtyPages = %+v, want pages %v in that order, each with the LSN of its change", got, ids)
		}
	}
}

func TestAFrameReusedForAnotherPageDoesNotKeepTheOldPagesLSN(t *testing.T) {
	cases := []struct {
		name  string
		reuse func(t *testing.T, p *Pool, next core.PageID) *Frame
	}{
		{"a fetch of another page", func(t *testing.T, p *Pool, next core.PageID) *Frame {
			return mustFetch(t, p, next)
		}},
		{"a new page", func(t *testing.T, p *Pool, next core.PageID) *Frame {
			f, err := p.NewPage(page.KindHeap)
			must(t, err)
			return f
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src, ids := seeded(t, 2)
			p, _ := loggedPool(t, src, 1)
			m := change(t, p, ids[0], 90, 1)
			old, ok := p.peek(ids[0])
			if !ok || old.PageLSN() != m.LSN() || m.LSN() == 0 {
				t.Fatalf("the changed page has pageLSN %d, its record is at %d", old.PageLSN(), m.LSN())
			}
			f := c.reuse(t, p, ids[1])
			defer mustUnpin(t, p, f, false)
			if f != old || f.ID() == ids[0] {
				t.Fatalf("the one frame was not reused for another page")
			}
			if f.PageLSN() != 0 || f.Dirty() {
				t.Fatalf("a page no record has changed has pageLSN %d and dirty %v in a reused frame; want 0 and clean", f.PageLSN(), f.Dirty())
			}
		})
	}
}

func TestAFreeTheSourceRefusesKeepsThePageInTheDirtyPageTable(t *testing.T) {
	mem, ids := seeded(t, 1)
	src := newFaultSource(mem)
	p, _ := loggedPool(t, src, 2)
	m := change(t, p, ids[0], 500, 0x33)
	src.failFree = true
	if err := p.Free(ids[0]); !errors.Is(err, errInjected) {
		t.Fatalf("Free = %v, want the failure of the source", err)
	}
	want := []DirtyPage{{ID: ids[0], RecLSN: m.LSN()}}
	if got := p.DirtyPages(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("DirtyPages = %+v after a failed free, want %+v: the page is still cached and unwritten", got, want)
	}
	f, ok := p.peek(ids[0])
	if !ok || !f.Dirty() {
		t.Fatalf("the page is gone or clean after a failed free")
	}
	src.failFree = false
	must(t, p.FlushAll())
	if got := sourceAt(t, mem, ids[0], 500); got != 0x33 {
		t.Fatalf("the source holds %#x, want the change of the page that was not freed", got)
	}
	if n := p.MarkSynced(p.WriteMark()); n != 1 || len(p.DirtyPages()) != 0 {
		t.Fatalf("MarkSynced cleaned %d and left %+v, want the one page cleaned", n, p.DirtyPages())
	}
}

func TestFlushAllAsksTheLogOnceForTheNewestChangeOfAnyDirtyPage(t *testing.T) {
	src, ids := seeded(t, 3)
	p := mustPool(t, src, Options{Frames: 4})
	l := &askedLog{memLog: newMemLog()}
	must(t, p.AttachLog(l))
	change(t, p, ids[2], 90, 1)
	change(t, p, ids[0], 90, 2)
	top := change(t, p, ids[1], 90, 3).LSN()
	must(t, p.FlushAll())
	if fmt.Sprint(l.asked) != fmt.Sprint([]wal.LSN{top}) {
		t.Fatalf("FlushAll asked the log to flush %v, want one flush through %d, the highest pageLSN", l.asked, top)
	}
	for i, id := range ids {
		if got := sourceAt(t, src, id, 90); got == 0 {
			t.Fatalf("page %d (number %d) was not written", id, i)
		}
	}
}

func TestAPageBeingInstalledShowsABlankFrameUntilItsImageLands(t *testing.T) {
	src, ids := seeded(t, 2)
	p, l := loggedPool(t, src, 1)
	l.next, l.flushed = 1<<20, 1<<20
	old := mustFetch(t, p, ids[1])
	if bytes.Equal(old.Page(), make([]byte, page.Size)) {
		t.Fatalf("the page that fills the frame first is blank; the test needs bytes to tell apart")
	}
	p.RLatch(old)
	mustUnpin(t, p, old, false)
	img := page.New(ids[0], page.KindHeap)
	img[700] = 0x77
	done := make(chan error, 1)
	go func() { done <- p.Install(img, 900) }()
	for !p.Contains(ids[0]) {
		select {
		case err := <-done:
			p.RUnlatch(old)
			t.Fatalf("Install returned %v before the page was in the table", err)
		default:
			runtime.Gosched()
		}
	}
	f := mustFetch(t, p, ids[0])
	seen := append(page.Page(nil), f.Page()...)
	p.RUnlatch(old)
	must(t, <-done)
	if f != old {
		t.Fatalf("the install did not reuse the one frame")
	}
	if !bytes.Equal(seen, make([]byte, page.Size)) {
		t.Fatalf("a reader that got in before the image saw page %d's old bytes under page %d; want a blank frame", seen.ID(), ids[0])
	}
	if !bytes.Equal(f.Page(), img) || f.PageLSN() != 900 {
		t.Fatalf("after Install the frame does not hold the image at LSN 900 (pageLSN %d)", f.PageLSN())
	}
	mustUnpin(t, p, f, false)
}

func TestRedoChangesThePageOnlyUnderItsWriteLatch(t *testing.T) {
	src, ids := seeded(t, 1)
	p, l := loggedPool(t, src, 2)
	l.next, l.flushed = 1<<20, 1<<20
	f := mustFetch(t, p, ids[0])
	mustUnpin(t, p, f, false)
	free := true
	must(t, p.Redo(ids[0], 500, func(pg page.Page) error {
		free = latchFree(f)
		pg[600] = 1
		return nil
	}))
	if free {
		t.Fatalf("Redo ran its change with the page's latch free; a reader could see half of it")
	}
	if !latchFree(f) || p.Pinned() != 0 {
		t.Fatalf("after Redo: latch free %v, %d frames pinned; want the page let go", latchFree(f), p.Pinned())
	}
	if f.Page()[600] != 1 || f.PageLSN() != 500 {
		t.Fatalf("after Redo: byte %d, pageLSN %d; want 1 and 500", f.Page()[600], f.PageLSN())
	}
}
