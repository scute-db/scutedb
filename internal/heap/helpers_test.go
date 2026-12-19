package heap

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

var errInjected = errors.New("injected failure")

type faultSource struct {
	inner    bufpool.Source
	calls    int
	failAt   int
	failRead bool
}

func (s *faultSource) trip() bool {
	s.calls++
	return s.failAt > 0 && s.calls == s.failAt
}

func (s *faultSource) Read(id core.PageID) (page.Page, error) {
	if s.trip() || s.failRead {
		return nil, errInjected
	}
	return s.inner.Read(id)
}

func (s *faultSource) Write(p page.Page) error {
	if s.trip() {
		return errInjected
	}
	return s.inner.Write(p)
}

func (s *faultSource) Allocate(kind page.Kind) (page.Page, error) {
	if s.trip() {
		return nil, errInjected
	}
	return s.inner.Allocate(kind)
}

func (s *faultSource) Free(id core.PageID) error { return s.inner.Free(id) }

func newPool(t testing.TB, frames int) *bufpool.Pool {
	t.Helper()
	pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: frames})
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func testHeap(t testing.TB, frames int) (*Heap, *bufpool.Pool) {
	t.Helper()
	pool := newPool(t, frames)
	h, _, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	return h, pool
}

func blob(tag string, n int) []byte {
	b := bytes.Repeat([]byte{'.'}, n)
	copy(b, tag)
	return b
}

func mustInsert(t testing.TB, h *Heap, rec []byte) core.RowID {
	t.Helper()
	rid, err := h.Insert(rec)
	if err != nil {
		t.Fatalf("insert %d bytes: %v", len(rec), err)
	}
	return rid
}

func mustUpdate(t testing.TB, h *Heap, rid core.RowID, rec []byte) {
	t.Helper()
	got, err := h.Update(rid, rec)
	if err != nil {
		t.Fatalf("update %v to %d bytes: %v", rid, len(rec), err)
	}
	if got != rid {
		t.Fatalf("update of %v returned RowID %v; RowIDs must never change", rid, got)
	}
}

func mustRead(t testing.TB, h *Heap, rid core.RowID, want []byte) {
	t.Helper()
	got, err := h.Read(rid)
	if err != nil {
		t.Fatalf("read %v: %v", rid, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("read %v: got %d bytes %q..., want %d bytes %q...", rid, len(got), head(got), len(want), head(want))
	}
}

func head(b []byte) []byte {
	if len(b) > 12 {
		return b[:12]
	}
	return b
}

func mustValidate(t testing.TB, h *Heap) {
	t.Helper()
	if err := h.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
}

func noPins(t testing.TB, pool *bufpool.Pool) {
	t.Helper()
	if n := pool.Pinned(); n != 0 {
		t.Fatalf("%d frames still pinned after the operation", n)
	}
}

func slotInfo(t testing.TB, h *Heap, rid core.RowID) SlotInfo {
	t.Helper()
	img, err := h.PageImage(rid.Page)
	if err != nil {
		t.Fatal(err)
	}
	info, err := Inspect(img)
	if err != nil {
		t.Fatal(err)
	}
	if int(rid.Slot) >= len(info.Slots) {
		t.Fatalf("page %d has %d slots, no slot %d", rid.Page, len(info.Slots), rid.Slot)
	}
	return info.Slots[rid.Slot]
}

func orphans(t testing.TB, h *Heap) []core.RowID {
	t.Helper()
	var out []core.RowID
	err := h.walk(func(id core.PageID, p page.Page) error {
		for i := 0; i < count(p); i++ {
			if s := slotAt(p, i); s.copy() {
				out = append(out, core.RowID{Page: id, Slot: uint16(i)})
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var lost []core.RowID
	for _, c := range out {
		img, err := h.PageImage(c.Page)
		if err != nil {
			t.Fatal(err)
		}
		origin := getRID(stored(img, slotAt(img, int(c.Slot))))
		oi, err := h.PageImage(origin.Page)
		if err != nil {
			t.Fatal(err)
		}
		s, ok := slotOf(oi, origin.Slot)
		if !ok || !s.forward() || getRID(stored(oi, s)) != c {
			lost = append(lost, c)
		}
	}
	return lost
}

func noOrphans(t testing.TB, h *Heap) {
	t.Helper()
	if o := orphans(t, h); len(o) != 0 {
		t.Fatalf("orphan copies that no row points at: %v", o)
	}
}

func scanAll(t testing.TB, h *Heap) ([]core.RowID, map[core.RowID][]byte) {
	t.Helper()
	it, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	var order []core.RowID
	got := map[core.RowID][]byte{}
	for it.Next() {
		if _, dup := got[it.RowID()]; dup {
			t.Fatalf("scan returned %v twice", it.RowID())
		}
		order = append(order, it.RowID())
		got[it.RowID()] = append([]byte(nil), it.Record()...)
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return order, got
}

func sameRows(t testing.TB, h *Heap, model map[core.RowID][]byte) {
	t.Helper()
	_, got := scanAll(t, h)
	if len(got) != len(model) {
		t.Fatalf("scan returned %d rows, model has %d", len(got), len(model))
	}
	keys := make([]core.RowID, 0, len(model))
	for rid := range model {
		keys = append(keys, rid)
	}
	sort.Slice(keys, func(a, b int) bool { return less(keys[a], keys[b]) })
	for _, rid := range keys {
		g, ok := got[rid]
		if !ok {
			t.Fatalf("scan missed %v", rid)
		}
		if !bytes.Equal(g, model[rid]) {
			t.Fatalf("scan %v: got %q..., want %q...", rid, head(g), head(model[rid]))
		}
	}
}

func less(a, b core.RowID) bool {
	if a.Page != b.Page {
		return a.Page < b.Page
	}
	return a.Slot < b.Slot
}

func fillPage(t testing.TB, h *Heap, pageID core.PageID, size int) []core.RowID {
	t.Helper()
	var rids []core.RowID
	for i := 0; ; i++ {
		img, err := h.PageImage(pageID)
		if err != nil {
			t.Fatal(err)
		}
		if !fits(img, size) {
			return rids
		}
		rid := mustInsert(t, h, blob(fmt.Sprintf("fill-%d-%d", pageID, i), size))
		if rid.Page != pageID {
			t.Fatalf("filler landed on page %d, want %d", rid.Page, pageID)
		}
		rids = append(rids, rid)
	}
}

func fits(img page.Page, size int) bool {
	_, ok := insertAt(append(page.Page(nil), img...), liveForm(TupleHeader{}, make([]byte, size)), 0)
	return ok
}
