package bufpool

import (
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/wal"
)

type canFreeSignalSource struct {
	*MemSource
	asked chan core.PageID
}

func (s canFreeSignalSource) CanFree(id core.PageID) error {
	s.asked <- id
	return nil
}

type parkedLog struct {
	*memLog
	release chan struct{}
}

func (l *parkedLog) Append(r wal.Record) (wal.LSN, error) {
	if l.release != nil {
		<-l.release
	}
	return l.memLog.Append(r)
}

func TestMarkSyncedIsSafeWhileACommitIsBetweenBuildingItsRecordAndAppendingIt(t *testing.T) {
	mem, ids := seeded(t, 3)
	src := canFreeSignalSource{mem, make(chan core.PageID, 4)}
	p := mustPool(t, src, Options{Frames: 4})
	l := &parkedLog{memLog: newMemLog()}
	must(t, p.AttachLog(l))
	change(t, p, ids[1], 90, 1)
	must(t, p.Flush(ids[1]))
	mark := p.WriteMark()
	l.release = make(chan struct{})
	done := make(chan error, 1)
	var lsn wal.LSN
	go func() {
		m := p.Begin()
		f, err := m.Fetch(ids[0])
		if err == nil {
			err = m.WLatch(f)
		}
		if err == nil {
			f.Page()[90] = 2
			err = m.Free(ids[2])
		}
		if err != nil {
			done <- errors.Join(err, m.Abort())
			return
		}
		err = m.Commit()
		lsn = m.LSN()
		done <- err
	}()
	waitFor(t, src.asked, "the commit to ask the source about its free")
	cleaned := p.MarkSynced(mark)
	close(l.release)
	must(t, <-done)
	if cleaned != 1 {
		t.Fatalf("MarkSynced cleaned %d pages during the commit, want the 1 written before the mark", cleaned)
	}
	lr, _, at := l.last(t)
	kinds := ""
	for _, e := range lr.Entries {
		kinds += fmt.Sprintf("%s:%d ", e.Kind, e.Page)
	}
	if want := fmt.Sprintf("IMAGE:%d FREE:%d ", ids[0], ids[2]); kinds != want || at != lsn {
		t.Fatalf("the commit logged %q at %d (MTR.LSN %d), want %q", kinds, at, lsn, want)
	}
	want := []DirtyPage{{ID: ids[0], RecLSN: lsn}}
	if got := p.DirtyPages(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("DirtyPages = %+v, want %+v", got, want)
	}
	if _, err := mem.Read(ids[2]); !errors.Is(err, ErrNoSuchPage) {
		t.Fatalf("the freed page is still in the source: %v", err)
	}
}

func TestDirtyAndWriteMarkAreSafeToReadWhileAnEvictionFinishesItsWrite(t *testing.T) {
	mem, ids := seeded(t, 3)
	gs := newGatedSource(mem)
	freeGate := newGate()
	p := mustPool(t, freeGatedSource{gs, freeGate}, Options{Frames: 1, Stripes: 1})
	l := newMemLog()
	must(t, p.AttachLog(l))
	m := change(t, p, ids[0], 90, 1)
	f, ok := p.peek(ids[0])
	if !ok || !f.Dirty() {
		t.Fatalf("the changed page is not cached and dirty")
	}
	writeGate := newGate()
	gs.writeGate[ids[0]] = writeGate
	fetch := fetchAsync(p, ids[1])
	waitFor(t, writeGate.entered, "the eviction to write the page")
	freed := make(chan error, 1)
	go func() { freed <- p.Free(ids[2]) }()
	waitFor(t, freeGate.entered, "the source Free that holds the page table stripe")
	close(writeGate.open)
	during, dirty := p.WriteMark(), f.Dirty()
	close(freeGate.open)
	must(t, <-freed)
	r := <-fetch
	must(t, r.err)
	defer mustUnpin(t, p, r.f, false)
	if during > 1 || (during == 1 && dirty) || p.WriteMark() != 1 {
		t.Fatalf("write mark %d with dirty %v during the write and mark %d after it; a page counted as written is clean, and one write is mark 1", during, dirty, p.WriteMark())
	}
	if r.f != f || r.f.ID() != ids[1] || r.f.Dirty() {
		t.Fatalf("the one frame holds page %d, dirty %v; want page %d clean", r.f.ID(), r.f.Dirty(), ids[1])
	}
	if got := sourceAt(t, mem, ids[0], 90); got != 1 {
		t.Fatalf("the source holds %#x, want the evicted page's change", got)
	}
	want := []DirtyPage{{ID: ids[0], RecLSN: m.LSN()}}
	if got := p.DirtyPages(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("DirtyPages = %+v, want %+v until a sync", got, want)
	}
	if n := p.MarkSynced(1); n != 1 {
		t.Fatalf("MarkSynced cleaned %d pages, want the 1 the eviction wrote", n)
	}
}
