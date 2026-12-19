package bufpool

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/page"
)

func TestUnlatchLetsGoOfTheLatchButKeepsThePinAndTheSameFrame(t *testing.T) {
	src, ids := seeded(t, 3)
	p := mustPool(t, src, Options{Frames: 3})
	m := p.Begin()
	a, b, c := mtrFetch(t, m, ids[0]), mtrFetch(t, m, ids[1]), mtrFetch(t, m, ids[2])
	must(t, m.WLatch(a))
	must(t, m.RLatch(b))
	if m.Latches() != 2 || m.Held() != 3 {
		t.Fatalf("a write latch, a read latch and a pin: Latches() = %d, Held() = %d, want 2 and 3", m.Latches(), m.Held())
	}
	for _, f := range []*Frame{a, b, c} {
		must(t, m.Unlatch(f))
	}
	if m.Latches() != 0 || m.Held() != 3 || m.Latched(ids[0]) || m.Latched(ids[1]) || !m.Holds(ids[0]) {
		t.Fatalf("after Unlatch: Latches() = %d, Held() = %d, latched %v %v", m.Latches(), m.Held(), m.Latched(ids[0]), m.Latched(ids[1]))
	}
	for _, f := range []*Frame{a, b, c} {
		if !latchFree(f) || f.Pins() != 1 {
			t.Fatalf("page %d after Unlatch: latch free %v, pins %d; want free and still pinned once", f.ID(), latchFree(f), f.Pins())
		}
	}
	if f := mtrFetch(t, m, ids[0]); f != a {
		t.Fatal("after Unlatch the MTR handed out a different frame for the page")
	}
	must(t, m.WLatch(b))
	b.Page()[page.HeaderSize] = 0xB2
	must(t, m.Commit())
	if a.Dirty() || !b.Dirty() || c.Dirty() || p.Pinned() != 0 {
		t.Fatalf("after commit: dirty %v %v %v, pinned %d; want only the page changed after its read latch was let go",
			a.Dirty(), b.Dirty(), c.Dirty(), p.Pinned())
	}
}

func TestUnlatchRefusesAChangedPageAndKeepsItsLatch(t *testing.T) {
	src, ids := seeded(t, 1)
	p := mustPool(t, src, Options{Frames: 1})
	m := p.Begin()
	a := mtrFetch(t, m, ids[0])
	must(t, m.WLatch(a))
	a.Page()[page.HeaderSize] = 0xAA
	if err := m.Unlatch(a); !errors.Is(err, ErrModified) {
		t.Fatalf("Unlatch of a changed page gave %v, want ErrModified", err)
	}
	if !m.Latched(ids[0]) || latchFree(a) || m.Latches() != 1 {
		t.Fatal("a refused Unlatch let go of the latch")
	}
	must(t, m.Abort())
	if a.Page()[page.HeaderSize] != 0 || p.Pinned() != 0 {
		t.Fatalf("the abort left byte %#x and %d pins, want the old byte and none", a.Page()[page.HeaderSize], p.Pinned())
	}
}

func TestUnlatchRefusesAFrameTheMTRDoesNotHoldAndAFinishedMTR(t *testing.T) {
	src, ids := seeded(t, 1)
	p := mustPool(t, src, Options{Frames: 1})
	f := mustFetch(t, p, ids[0])
	m := p.Begin()
	if err := m.Unlatch(f); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("Unlatch of a frame the MTR never fetched gave %v, want ErrNotHeld", err)
	}
	if err := m.Unlatch(nil); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("Unlatch(nil) gave %v, want ErrNotHeld", err)
	}
	must(t, m.Commit())
	if err := m.Unlatch(f); !errors.Is(err, ErrMTRDone) {
		t.Fatalf("Unlatch on a committed MTR gave %v, want ErrMTRDone", err)
	}
	mustUnpin(t, p, f, false)
	if p.Pinned() != 0 || m.Latches() != 0 {
		t.Fatalf("%d pins and %d latches left", p.Pinned(), m.Latches())
	}
}

func TestAnAbortAfterUnlatchRestoresOnlyWhatTheMTRChangedSinceItsLastWriteLatch(t *testing.T) {
	src, ids := seeded(t, 1)
	p := mustPool(t, src, Options{Frames: 1})
	m := p.Begin()
	a := mtrFetch(t, m, ids[0])
	must(t, m.WLatch(a))
	must(t, m.Unlatch(a))
	if !latchFree(a) {
		t.Fatal("Unlatch kept the write latch")
	}
	p.WLatch(a)
	a.Page()[page.HeaderSize] = 0x77
	p.WUnlatch(a)
	must(t, m.WLatch(a))
	a.Page()[page.HeaderSize+1] = 0x88
	must(t, m.Abort())
	if a.Page()[page.HeaderSize] != 0x77 || a.Page()[page.HeaderSize+1] != 0 {
		t.Fatalf("after the abort the page holds %#x %#x, want 0x77 written by another latch holder and 0 restored",
			a.Page()[page.HeaderSize], a.Page()[page.HeaderSize+1])
	}
	if p.Pinned() != 0 || !latchFree(a) {
		t.Fatal("the abort left the page pinned or latched")
	}
}
