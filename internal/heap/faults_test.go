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

type faultWorld struct {
	h    *Heap
	pool *bufpool.Pool
	src  *faultSource
	rows map[string]core.RowID
}

func buildFaultWorld(t *testing.T) *faultWorld {
	t.Helper()
	src := &faultSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 4})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	w := &faultWorld{h: h, pool: pool, src: src, rows: map[string]core.RowID{}}
	w.rows["live"] = mustInsert(t, h, blob("live", 120))
	w.rows["dead"] = mustInsert(t, h, blob("dead", 120))
	w.rows["movedDead"] = mustInsert(t, h, blob("movedDead", 120))
	w.rows["moved"] = mustInsert(t, h, blob("moved", 120))
	fillPage(t, h, h.Head(), 120)
	mustUpdate(t, h, w.rows["moved"], blob("moved-1", 1500))
	mustUpdate(t, h, w.rows["movedDead"], blob("movedDead-1", 1400))
	fillPage(t, h, slotInfo(t, h, w.rows["moved"]).Forward.Page, 120)
	if err := h.Delete(w.rows["dead"]); err != nil {
		t.Fatal(err)
	}
	if err := h.Delete(w.rows["movedDead"]); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		mustInsert(t, h, blob(fmt.Sprintf("extra%d", i), 600))
	}
	return w
}

func (w *faultWorld) cold(t *testing.T) snapshot {
	t.Helper()
	before := snap(t, w.h)
	if err := w.pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(w.src, bufpool.Options{Frames: 3})
	if err != nil {
		t.Fatal(err)
	}
	h, err := Open(pool, w.h.Head())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < pool.Frames(); i++ {
		f, err := pool.NewPage(page.KindFree)
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Unpin(f, false); err != nil {
			t.Fatal(err)
		}
	}
	w.h, w.pool = h, pool
	return before
}

type snapshot struct {
	rows  map[core.RowID][]byte
	stats Stats
}

func snap(t *testing.T, h *Heap) snapshot {
	t.Helper()
	_, rows := scanAll(t, h)
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	return snapshot{rows: rows, stats: st}
}

func values(rows map[core.RowID][]byte) []string {
	var out []string
	for _, rec := range rows {
		out = append(out, string(rec))
	}
	sort.Strings(out)
	return out
}

func (s snapshot) same(o snapshot) bool {
	if fmt.Sprint(values(s.rows)) != fmt.Sprint(values(o.rows)) {
		return false
	}
	for rid, rec := range s.rows {
		if other, ok := o.rows[rid]; ok && !bytes.Equal(rec, other) {
			return false
		}
	}
	a, b := s.stats, o.stats
	return a.Live == b.Live && a.Moved == b.Moved && a.Tombstones == b.Tombstones && a.Copies == b.Copies
}

func TestEveryOperationCutShortAtAnyDiskCallLeavesTheHeapAsItWas(t *testing.T) {
	ops := map[string]func(w *faultWorld) error{
		"insert that fits": func(w *faultWorld) error { _, err := w.h.Insert(blob("new", 40)); return err },
		"insert that extends": func(w *faultWorld) error {
			_, err := w.h.Insert(blob("huge", 3800))
			return err
		},
		"update in place":    func(w *faultWorld) error { _, err := w.h.Update(w.rows["live"], blob("live-2", 60)); return err },
		"update first move":  func(w *faultWorld) error { _, err := w.h.Update(w.rows["live"], blob("live-3", 2500)); return err },
		"update second move": func(w *faultWorld) error { _, err := w.h.Update(w.rows["moved"], blob("moved-2", 3000)); return err },
		"update at the copy": func(w *faultWorld) error { _, err := w.h.Update(w.rows["moved"], blob("moved-3", 1450)); return err },
		"delete":             func(w *faultWorld) error { return w.h.Delete(w.rows["live"]) },
		"reclaim":            func(w *faultWorld) error { return w.h.Reclaim(w.rows["dead"]) },
		"reclaim moved":      func(w *faultWorld) error { return w.h.Reclaim(w.rows["movedDead"]) },
		"read moved": func(w *faultWorld) error {
			_, err := w.h.Read(w.rows["moved"])
			return err
		},
		"scan": func(w *faultWorld) error {
			it, err := w.h.Scan()
			if err != nil {
				return err
			}
			for it.Next() {
			}
			return it.Err()
		},
	}
	for name, op := range ops {
		ref := buildFaultWorld(t)
		ref.cold(t)
		if err := op(ref); err != nil {
			t.Fatalf("%s without faults: %v", name, err)
		}
		want := snap(t, ref.h)
		cuts := 0
		for k := 1; ; k++ {
			w := buildFaultWorld(t)
			before := w.cold(t)
			w.src.calls, w.src.failAt = 0, k
			err := op(w)
			w.src.failAt = 0
			reached := w.src.calls >= k
			noPins(t, w.pool)
			if err != nil {
				if !errors.Is(err, errInjected) {
					t.Fatalf("%s cut at call %d: %v", name, k, err)
				}
				cuts++
				if got := snap(t, w.h); !got.same(before) {
					t.Fatalf("%s cut at call %d changed the heap: %+v -> %+v", name, k, before.stats, got.stats)
				}
				noOrphans(t, w.h)
				mustValidate(t, w.h)
				if err := op(w); err != nil {
					t.Fatalf("%s retried after the cut at call %d: %v", name, k, err)
				}
			}
			if got := snap(t, w.h); !got.same(want) {
				t.Fatalf("%s (cut at %d, err %v): final state differs from a clean run", name, k, err)
			}
			noOrphans(t, w.h)
			mustValidate(t, w.h)
			if !reached {
				break
			}
			if k > 200 {
				t.Fatalf("%s never finished", name)
			}
		}
		t.Logf("%s: cut at %d different disk calls", name, cuts)
		if cuts == 0 {
			t.Fatalf("%s: no disk call could fail, so the test proved nothing", name)
		}
	}
}

func TestAnUnreadableCandidatePageFailsTheInsertAndLeavesNoPin(t *testing.T) {
	src := &faultSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 3})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	h.publish(500, EmptyPageFree)
	if _, err := h.Insert(blob("x", 100)); err == nil {
		t.Fatal("insert hid a candidate page it could not read")
	}
	noPins(t, pool)
	other, _, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	h.hint(500, 0)
	h.publish(other.Head(), EmptyPageFree)
	if _, err := h.Insert(blob("x", 100)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("insert into another heap's page: %v, want ErrCorrupt", err)
	}
	noPins(t, pool)
}
