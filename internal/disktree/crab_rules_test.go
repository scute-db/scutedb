package disktree

import (
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/nodepage"
)

func TestACrabbingRefillStartsAtTheLeafTheLastRefillEndedOn(t *testing.T) {
	tr, _ := newTreeIn(t, crab, 8)
	for i := 0; i < 3000; i++ {
		mustPut(t, tr, k8(i), ridOf(i))
	}
	if h, err := tr.Height(); h != 2 || err != nil {
		t.Fatalf("height %d %v, want 2", h, err)
	}
	probe := tr.Scan(nil, nil)
	for probe.Next() && probe.pos < len(probe.keys) {
	}
	if !probe.Next() {
		t.Fatal(probe.Err())
	}
	second := append([][]byte(nil), probe.keys...)
	if len(second) < 3 {
		t.Fatalf("the second leaf holds %d keys", len(second))
	}
	for _, k := range second[1:] {
		if ok, err := tr.Delete(k); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	it := tr.Scan(nil, nil)
	for it.Next() && it.pos < len(it.keys) {
	}
	refill := func() (uint64, int) {
		t.Helper()
		before := fetches(tr)
		if !it.Next() {
			t.Fatalf("the scan ended early: %v", it.Err())
		}
		return fetches(tr) - before, len(it.keys)
	}
	if got, keys := refill(); got != 2 || keys != 1 {
		t.Fatalf("the refill into the one-key leaf fetched %d pages and buffered %d keys, want 2 pages (the leaf the last refill "+
			"ended on, then its right sibling) and 1 key", got, keys)
	}
	if one := leafOf(t, tr, second[0]); it.cur != one {
		t.Fatalf("after the refill into the one-key leaf %d the scan remembers page %d", one, it.cur)
	}
	if got, keys := refill(); got != 2 || keys == 0 {
		t.Fatalf("the refill after the one-key leaf fetched %d pages and buffered %d keys, want 2 pages (the one-key leaf, "+
			"then the next) and some keys", got, keys)
	}
	for it.Next() {
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	noPins(t, tr, "the scan")
}

func TestALoopingScanThatResumesAtItsLastLeafReadsEachLeafOnceBeforeReportingTheLoop(t *testing.T) {
	d := buildOnDiskIn(t, crab, 2000, false)
	l := d.leaves()
	n := d.node(l[len(l)-1])
	n.SetNext(l[0])
	d.put(n)
	tr, err := d.open()
	if err != nil {
		t.Fatal(err)
	}
	it := tr.Scan(nil, nil)
	keys := 0
	for {
		before := fetches(tr)
		if !it.Next() {
			if got := fetches(tr) - before; got != uint64(len(l)) {
				t.Fatalf("the refill that found the loop fetched %d pages, want %d: the remembered leaf, then every other leaf once", got, len(l))
			}
			break
		}
		keys++
	}
	if !errors.Is(it.Err(), ErrCorrupt) || keys != 2000 {
		t.Fatalf("after %d keys the scan ended with %v, want all 2000 and then ErrCorrupt", keys, it.Err())
	}
	noPins(t, tr, "the looping scan")
}

func TestACrabbingDescentThroughASelfLoopNeverLatchesTheSamePageTwice(t *testing.T) {
	for _, loopAt := range []string{"root", "level-1"} {
		d := buildOnDiskIn(t, crab, 2000, false)
		target := d.node(d.root)
		if loopAt == "level-1" {
			target = d.node(target.Child(0))
		}
		if err := target.SetChild(0, target.ID()); err != nil {
			t.Fatal(err)
		}
		d.put(target)
		tr, err := d.open()
		if err != nil {
			t.Fatal(err)
		}
		c := newLatchChecker(tr)
		tr.trace = c.record
		ops := []struct {
			name string
			run  func() error
		}{
			{"Get", func() error { _, _, err := tr.Get(wideKey(0)); return err }},
			{"Put", func() error { return tr.Put(wideKey(0), ridOf(1)) }},
			{"Delete", func() error { _, err := tr.Delete(wideKey(0)); return err }},
			{"Scan", func() error { it := tr.Scan(nil, nil); it.Next(); return it.Err() }},
		}
		for _, op := range ops {
			c.op = loopAt + " " + op.name
			if err := hangs(t, c.op, op.run); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s through a self-loop gave %v, want ErrCorrupt", c.op, err)
			}
			c.end(t)
			noPins(t, tr, c.op)
		}
	}
}

func TestASplitPlanThatMustClimbAboveItsPathIsRefusedInsteadOfPanicking(t *testing.T) {
	tr, _ := newTreeIn(t, crab, 16)
	for i := 0; i < 600; i++ {
		mustPut(t, tr, k8(2*i), ridOf(i))
	}
	path := leafPath(t, tr, k8(1))
	if len(path) != 2 {
		t.Fatalf("path %v, want root and leaf", path)
	}
	m := tr.Pool().Begin()
	f, err := m.Fetch(path[1])
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	img := readImage(nodepage.Node{Page: f.Page()})
	for i := 0; img.bytes() <= nodepage.EntryArea; i++ {
		img.entries = append(img.entries, entry{key: append([]byte{0xFF}, k8(i)...), rid: ridOf(i)})
	}
	var planErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				planErr = fmt.Errorf("panic: %v", r)
			}
		}()
		_, planErr = tr.plan(m, nil, img)
	}()
	if !errors.Is(planErr, ErrCorrupt) {
		t.Fatalf("planning a non-root split with no parent on the path gave %v, want ErrCorrupt", planErr)
	}
	if err := m.Abort(); err != nil {
		t.Fatal(err)
	}
	noPins(t, tr, "the refused plan")
}

func TestEveryCrabbingOperationButASplitNeedsAtMostTwoFrames(t *testing.T) {
	d := buildOnDiskIn(t, crab, 2000, false)
	model := map[string]core.RowID{}
	for i := 0; i < 2000; i++ {
		model[string(wideKey(i))] = ridOf(i)
	}
	big, err := OpenWith(newPool(t, d.src, 64, bufpool.LRU, bufpool.WriteBack), d.root, crab)
	if err != nil {
		t.Fatal(err)
	}
	var full []byte
	for i := 2000; full == nil; i++ {
		if _, fits := leafHasRoom(t, big, wideKey(i)); !fits {
			full = wideKey(i)
			continue
		}
		mustPut(t, big, wideKey(i), ridOf(i))
		model[string(wideKey(i))] = ridOf(i)
	}
	if err := big.Pool().FlushAll(); err != nil {
		t.Fatal(err)
	}
	one, err := OpenWith(newPool(t, d.src, 1, bufpool.LRU, bufpool.WriteBack), d.root, crab)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := one.Get(wideKey(0)); !errors.Is(err, bufpool.ErrNoFreeFrame) {
		t.Fatalf("a Get through one frame gave %v, want ErrNoFreeFrame: a descent holds the parent while it fetches the child", err)
	}
	noPins(t, one, "the refused Get")
	tr, err := OpenWith(newPool(t, d.src, 2, bufpool.LRU, bufpool.WriteBack), d.root, crab)
	if err != nil {
		t.Fatal(err)
	}
	ops := []struct {
		name string
		run  func() error
	}{
		{"Get", func() error {
			if rid, ok, err := tr.Get(wideKey(10)); err != nil || !ok || rid != ridOf(10) {
				return fmt.Errorf("Get = %+v %v %v", rid, ok, err)
			}
			return nil
		}},
		{"Get of a missing key", func() error { _, _, err := tr.Get(wideKey(5000)); return err }},
		{"Put that fits", func() error {
			model[string(append(wideKey(100), 1))] = ridOf(5001)
			return tr.Put(append(wideKey(100), 1), ridOf(5001))
		}},
		{"Put that overwrites", func() error {
			model[string(wideKey(20))] = ridOf(7)
			return tr.Put(wideKey(20), ridOf(7))
		}},
		{"Delete", func() error {
			delete(model, string(wideKey(30)))
			_, err := tr.Delete(wideKey(30))
			return err
		}},
		{"Delete of a missing key", func() error { _, err := tr.Delete(wideKey(6000)); return err }},
		{"PutMTR and DeleteMTR", func() error {
			m := tr.Pool().Begin()
			if err := tr.PutMTR(m, append(wideKey(200), 1), ridOf(5002)); err != nil {
				return abort(m, err)
			}
			if err := m.Commit(); err != nil {
				return err
			}
			m = tr.Pool().Begin()
			if _, err := tr.DeleteMTR(m, wideKey(40)); err != nil {
				return abort(m, err)
			}
			model[string(append(wideKey(200), 1))] = ridOf(5002)
			delete(model, string(wideKey(40)))
			return m.Commit()
		}},
		{"Validate", func() error { return tr.Validate() }},
		{"Height", func() error { _, err := tr.Height(); return err }},
		{"Scan", func() error {
			if err := sameKVs(collect(t, tr.Scan(nil, nil)), expectRange(model, nil, nil)); err != nil {
				return err
			}
			return nil
		}},
	}
	for _, op := range ops {
		if err := op.run(); err != nil {
			t.Fatalf("%s through two frames: %v", op.name, err)
		}
		noPins(t, tr, op.name)
	}
	if h, err := tr.Height(); err != nil || h != 3 {
		t.Fatalf("height %d %v, want 3", h, err)
	}
	pages := d.src.Len()
	if err := tr.Put(full, ridOf(1)); !errors.Is(err, bufpool.ErrNoFreeFrame) {
		t.Fatalf("a leaf split through two frames gave %v, want ErrNoFreeFrame: it latches the parent and the leaf and needs a new page", err)
	}
	noPins(t, tr, "the refused split")
	if d.src.Len() != pages {
		t.Fatalf("the refused split allocated %d pages", d.src.Len()-pages)
	}
	mustValidate(t, tr)
	checkModel(t, tr, model)
}
