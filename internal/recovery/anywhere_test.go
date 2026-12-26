package recovery

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

type anyKind uint8

const (
	anyPut anyKind = iota
	anyDel
	anyIns
	anyUpd
	anyRemove
	anyScratch
	anyDrop
)

type anyOp struct {
	kind anyKind
	key  string
	rid  core.RowID
	val  string
	fill byte
	end  wal.LSN
}

type anyModel struct {
	tree    map[string]core.RowID
	live    map[core.RowID]string
	scratch map[core.PageID]byte
}

func anyReplay(ops []anyOp) anyModel {
	m := anyModel{tree: map[string]core.RowID{}, live: map[core.RowID]string{}, scratch: map[core.PageID]byte{}}
	for _, o := range ops {
		switch o.kind {
		case anyPut:
			m.tree[o.key] = o.rid
		case anyDel:
			delete(m.tree, o.key)
		case anyIns, anyUpd:
			m.live[o.rid] = o.val
		case anyRemove:
			delete(m.live, o.rid)
		case anyScratch:
			m.scratch[o.rid.Page] = o.fill
		case anyDrop:
			delete(m.scratch, o.rid.Page)
		}
	}
	return m
}

type anyRun struct {
	t       *testing.T
	seed    int64
	d       *syncTrigger
	s       *Store
	tr      *disktree.Tree
	h       *heap.Heap
	root    core.PageID
	head    core.PageID
	rng     *rand.Rand
	ops     []anyOp
	durable wal.LSN
	frames  int
}

func (r *anyRun) plan() faultfs.CrashPlan {
	switch r.rng.Intn(5) {
	case 0:
		return faultfs.KeepNone()
	case 1:
		return faultfs.KeepAll()
	case 2:
		return faultfs.KeepPrefix(r.rng.Intn(30))
	}
	return faultfs.RandomPlan(r.rng.Int63())
}

func (r *anyRun) key() string {
	n := r.rng.Intn(400)
	return fmt.Sprintf("k%04d-%s", n, strings.Repeat(string(rune('a'+n%26)), n%90))
}

func (r *anyRun) val(max int) string {
	return strings.Repeat(string(rune('A'+r.rng.Intn(26))), 1+r.rng.Intn(max))
}

func (r *anyRun) scratch() (*anyOp, error) {
	m := r.s.Pool.Begin()
	f, err := m.NewPage(page.KindHeap)
	if err != nil {
		return nil, err
	}
	if err := m.WLatch(f); err != nil {
		return nil, err
	}
	fill := byte(1 + r.rng.Intn(250))
	p := f.Page()
	for i := page.HeaderSize; i < len(p); i++ {
		p[i] = fill
	}
	o := anyOp{kind: anyScratch, rid: core.RowID{Page: f.ID()}, fill: fill}
	return &o, m.Commit()
}

func (r *anyRun) drop(m anyModel) (*anyOp, error) {
	ids := make([]core.PageID, 0, len(m.scratch))
	for id := range m.scratch {
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	id := ids[r.rng.Intn(len(ids))]
	mt := r.s.Pool.Begin()
	if err := mt.Free(id); err != nil {
		return nil, err
	}
	o := anyOp{kind: anyDrop, rid: core.RowID{Page: id}}
	return &o, mt.Commit()
}

func (r *anyRun) step(m anyModel) (*anyOp, error) {
	switch x := r.rng.Intn(100); {
	case x < 33:
		o := anyOp{kind: anyPut, key: r.key(), rid: core.RowID{Page: core.PageID(r.rng.Intn(5000)), Slot: uint16(r.rng.Intn(500))}}
		return &o, r.tr.Put([]byte(o.key), o.rid)
	case x < 43:
		o := anyOp{kind: anyDel, key: r.key()}
		_, err := r.tr.Delete([]byte(o.key))
		return &o, err
	case x < 65:
		o := anyOp{kind: anyIns, val: r.val(400)}
		rid, err := r.h.Insert([]byte(o.val))
		o.rid = rid
		return &o, err
	case x < 77:
		rid, ok := pickRID(m.live, r.rng)
		if !ok {
			return nil, nil
		}
		o := anyOp{kind: anyUpd, rid: rid, val: r.val(1200)}
		_, err := r.h.Update(rid, []byte(o.val))
		return &o, err
	case x < 83:
		rid, ok := pickRID(m.live, r.rng)
		if !ok {
			return nil, nil
		}
		o := anyOp{kind: anyRemove, rid: rid}
		return &o, r.h.Delete(rid)
	case x < 86:
		return r.scratch()
	case x < 88:
		return r.drop(m)
	case x < 92:
		tail := r.s.Log.Tail()
		err := r.s.Commit()
		if err == nil {
			r.durable = tail
		}
		return nil, err
	case x < 96:
		tail := r.s.Log.Tail()
		_, err := r.s.Checkpoint()
		if err == nil {
			r.durable = tail
		}
		return nil, err
	}
	return nil, r.s.Pool.FlushAll()
}

func (r *anyRun) open() {
	tr, err := disktree.Open(r.s.Pool, r.root)
	if err != nil {
		r.t.Fatalf("seed %d: reopen the tree: %v", r.seed, err)
	}
	h, err := heap.Open(r.s.Pool, r.head)
	if err != nil {
		r.t.Fatalf("seed %d: reopen the heap: %v", r.seed, err)
	}
	r.tr, r.h = tr, h
}

func (r *anyRun) matches(m anyModel) error {
	if err := r.s.Pages.Verify(); err != nil {
		return fmt.Errorf("pagestore Verify: %w", err)
	}
	if err := r.tr.Validate(); err != nil {
		return fmt.Errorf("tree Validate: %w", err)
	}
	got, err := treeContents(r.tr)
	if err != nil {
		return err
	}
	if len(got) != len(m.tree) {
		return fmt.Errorf("the tree has %d keys, the model %d", len(got), len(m.tree))
	}
	for k, v := range m.tree {
		if got[k] != v {
			return fmt.Errorf("tree key %q is %v, want %v", k, got[k], v)
		}
	}
	if err := r.h.Validate(); err != nil {
		return fmt.Errorf("heap Validate: %w", err)
	}
	it, err := r.h.Scan()
	if err != nil {
		return err
	}
	rows := map[core.RowID]string{}
	for it.Next() {
		rows[it.RowID()] = string(it.Record())
	}
	if err := errors.Join(it.Err(), it.Close()); err != nil {
		return err
	}
	if len(rows) != len(m.live) {
		return fmt.Errorf("the heap has %d rows, the model %d", len(rows), len(m.live))
	}
	for rid, v := range m.live {
		if rows[rid] != v {
			return fmt.Errorf("heap row %v differs from the model", rid)
		}
	}
	for id, fill := range m.scratch {
		if !r.s.Pages.Allocated(id) {
			return fmt.Errorf("scratch page %d is not allocated", id)
		}
		p := pageBytes(r.t, r.s, id)
		for i := page.HeaderSize; i < len(p); i++ {
			if p[i] != fill {
				return fmt.Errorf("scratch page %d byte %d differs", id, i)
			}
		}
	}
	if n := r.s.Pool.Pinned(); n != 0 {
		return fmt.Errorf("%d frames pinned", n)
	}
	return nil
}

func (r *anyRun) round(n, steps int) {
	t := r.t
	r.d.arm(1+r.rng.Intn(150), r.plan())
	var uncertain *anyOp
	m := anyReplay(r.ops)
	for i := 0; i < steps && !r.d.hasFired(); i++ {
		o, err := r.step(m)
		if err != nil {
			if !r.d.hasFired() {
				t.Fatalf("seed %d round %d: an operation failed with no crash: %v", r.seed, n, err)
			}
			uncertain = o
			break
		}
		if o != nil {
			o.end = r.s.Log.Tail()
			r.ops = append(r.ops, *o)
			m = anyReplay(r.ops)
		}
	}
	r.d.fire()
	r.s.Discard()
	var firstEnd wal.LSN
	if r.rng.Intn(3) == 0 {
		r.d.arm(1+r.rng.Intn(20), r.plan())
		s, rep, err := Open(r.d, dataName, logName, opts(r.frames))
		firstEnd = rep.End
		if err == nil {
			s.Discard()
		}
		r.d.fire()
	}
	r.d.arm(0, faultfs.CrashPlan{})
	s, rep, err := Open(r.d, dataName, logName, opts(r.frames))
	if err != nil {
		t.Fatalf("seed %d round %d: restart: %v", r.seed, n, err)
	}
	r.s = s
	end := rep.End
	if firstEnd != 0 {
		end = firstEnd
	}
	if rep.Reads != 0 {
		t.Fatalf("seed %d round %d: redo read %d pages from disk", r.seed, n, rep.Reads)
	}
	if end < r.durable {
		t.Fatalf("seed %d round %d: the log was durable to %d, only %d came back", r.seed, n, r.durable, end)
	}
	k := sort.Search(len(r.ops), func(i int) bool { return r.ops[i].end > end })
	r.ops = r.ops[:k]
	r.open()
	if err := r.matches(anyReplay(r.ops)); err != nil {
		if uncertain == nil {
			t.Fatalf("seed %d round %d: after the restart: %v", r.seed, n, err)
		}
		alt := anyReplay(append(append([]anyOp(nil), r.ops...), *uncertain))
		if err2 := r.matches(alt); err2 != nil {
			t.Fatalf("seed %d round %d: after the restart: %v (with the interrupted operation: %v)", r.seed, n, err, err2)
		}
		uncertain.end = r.s.Log.Tail()
		r.ops = append(r.ops, *uncertain)
	}
	r.durable = rep.Final.EndLSN
}

func crashAnywhere(t *testing.T, seed int64, rounds, steps int) {
	d := &syncTrigger{FS: faultfs.New(), writes: seed%2 == 0}
	r := &anyRun{t: t, seed: seed, d: d, rng: rand.New(rand.NewSource(seed)), frames: 12}
	r.s = mustCreate(t, d, r.frames)
	var err error
	if r.tr, r.root, err = disktree.Create(r.s.Pool); err != nil {
		t.Fatalf("create the tree: %v", err)
	}
	if r.h, r.head, err = heap.Create(r.s.Pool); err != nil {
		t.Fatalf("create the heap: %v", err)
	}
	if _, err := r.s.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	r.durable = r.s.Log.Tail()
	for n := 0; n < rounds; n++ {
		r.round(n, steps)
	}
	if err := r.s.Close(); err != nil {
		t.Fatalf("seed %d: Close: %v", seed, err)
	}
	s, _ := mustOpen(t, d, r.frames)
	r.s = s
	r.open()
	if err := r.matches(anyReplay(r.ops)); err != nil {
		t.Fatalf("seed %d: after a clean Close: %v", seed, err)
	}
	if err := r.s.Close(); err != nil {
		t.Fatalf("seed %d: Close after the reopen: %v", seed, err)
	}
}

func TestPowerCutsAtAnyFsyncOrWriteMatchAReferenceModel(t *testing.T) {
	seeds := 40
	if testing.Short() {
		seeds = 8
	}
	for seed := int64(1); seed <= int64(seeds); seed++ {
		crashAnywhere(t, seed, 5, 600)
	}
}
