package recovery

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

const (
	dataName = "data.db"
	logName  = "wal"
)

func opts(frames int) bufpool.Options { return bufpool.Options{Frames: frames} }

func mustCreate(t testing.TB, d fileio.FS, frames int) *Store {
	t.Helper()
	s, err := Create(d, dataName, logName, opts(frames))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return s
}

func mustOpen(t testing.TB, d fileio.FS, frames int) (*Store, Report) {
	t.Helper()
	s, rep, err := Open(d, dataName, logName, opts(frames))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s, rep
}

func crashAndOpen(t testing.TB, d *faultfs.FS, s *Store, plan faultfs.CrashPlan, frames int) (*Store, Report) {
	t.Helper()
	d.Crash(plan)
	s.Discard()
	return mustOpen(t, d, frames)
}

type opKind uint8

const (
	opPut opKind = iota
	opDel
	opIns
	opUpd
	opRemove
	opReclaim
	opScratch
	opDrop
)

type op struct {
	kind opKind
	tree int
	key  string
	rid  core.RowID
	val  string
	page core.PageID
	fill byte
	end  wal.LSN
}

type model struct {
	trees   [2]map[string]core.RowID
	live    map[core.RowID]string
	tombs   map[core.RowID]bool
	scratch map[core.PageID]byte
}

func newModel() model {
	return model{
		trees:   [2]map[string]core.RowID{{}, {}},
		live:    map[core.RowID]string{},
		tombs:   map[core.RowID]bool{},
		scratch: map[core.PageID]byte{},
	}
}

func (m model) apply(o op) {
	switch o.kind {
	case opPut:
		m.trees[o.tree][o.key] = o.rid
	case opDel:
		delete(m.trees[o.tree], o.key)
	case opIns, opUpd:
		m.live[o.rid] = o.val
	case opRemove:
		delete(m.live, o.rid)
		m.tombs[o.rid] = true
	case opReclaim:
		delete(m.tombs, o.rid)
	case opScratch:
		m.scratch[o.page] = o.fill
	case opDrop:
		delete(m.scratch, o.page)
	}
}

func replay(ops []op) model {
	m := newModel()
	for _, o := range ops {
		m.apply(o)
	}
	return m
}

type stats struct {
	runs, ops, crashes, restartCrashes, midCheckpoint, midCkptEnd, closes, midFlush, images, diffs, formats, skipped, frees, lost, torn, reads int
	plans                                                                                                                                      map[string]int
}

type world struct {
	t      testing.TB
	d      *faultfs.FS
	s      *Store
	frames int
	rng    *rand.Rand
	trees  [2]*disktree.Tree
	roots  [2]core.PageID
	heap   *heap.Heap
	head   core.PageID
	ops    []op
	cur    model
	st     *stats
}

var treeOpts = [2]disktree.Options{{Concurrency: disktree.Coarse}, {Concurrency: disktree.Crabbing}}

func newWorld(t testing.TB, seed int64, frames int, st *stats) *world {
	t.Helper()
	d := faultfs.New()
	w := &world{t: t, d: d, s: mustCreate(t, d, frames), frames: frames, rng: rand.New(rand.NewSource(seed)), cur: newModel(), st: st}
	for i := range w.trees {
		tr, root, err := disktree.CreateWith(w.s.Pool, treeOpts[i])
		if err != nil {
			t.Fatalf("create tree %d: %v", i, err)
		}
		w.trees[i], w.roots[i] = tr, root
	}
	h, head, err := heap.Create(w.s.Pool)
	if err != nil {
		t.Fatalf("create heap: %v", err)
	}
	w.heap, w.head = h, head
	if err := w.s.Commit(); err != nil {
		t.Fatalf("Commit after creating the structures: %v", err)
	}
	return w
}

func (w *world) key() string {
	n := w.rng.Intn(300)
	return fmt.Sprintf("k%04d-%s", n, bytes.Repeat([]byte{'a' + byte(n%26)}, n%57))
}

func (w *world) value(max int) string {
	n := 1 + w.rng.Intn(max)
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('A' + w.rng.Intn(26))
	}
	return string(b)
}

func pickRID(m map[core.RowID]string, r *rand.Rand) (core.RowID, bool) {
	if len(m) == 0 {
		return core.RowID{}, false
	}
	ids := make([]core.RowID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(a, b int) bool {
		if ids[a].Page != ids[b].Page {
			return ids[a].Page < ids[b].Page
		}
		return ids[a].Slot < ids[b].Slot
	})
	return ids[r.Intn(len(ids))], true
}

func pickTomb(m map[core.RowID]bool, r *rand.Rand) (core.RowID, bool) {
	tmp := make(map[core.RowID]string, len(m))
	for id := range m {
		tmp[id] = ""
	}
	return pickRID(tmp, r)
}

func (w *world) record(o op) {
	o.end = w.s.Log.Tail()
	w.ops = append(w.ops, o)
	w.cur.apply(o)
	w.st.ops++
}

func (w *world) step() {
	t := w.t
	t.Helper()
	switch x := w.rng.Intn(100); {
	case x < 28:
		i := w.rng.Intn(2)
		o := op{kind: opPut, tree: i, key: w.key(), rid: core.RowID{Page: core.PageID(w.rng.Intn(1000)), Slot: uint16(w.rng.Intn(100))}}
		if err := w.trees[i].Put([]byte(o.key), o.rid); err != nil {
			t.Fatalf("tree %d Put: %v", i, err)
		}
		w.record(o)
	case x < 36:
		i := w.rng.Intn(2)
		k := w.key()
		ok, err := w.trees[i].Delete([]byte(k))
		if err != nil {
			t.Fatalf("tree %d Delete: %v", i, err)
		}
		if _, had := w.cur.trees[i][k]; had != ok {
			t.Fatalf("tree %d Delete(%q) said %v, the model says %v", i, k, ok, had)
		}
		w.record(op{kind: opDel, tree: i, key: k})
	case x < 56:
		v := w.value(300)
		rid, err := w.heap.Insert([]byte(v))
		if err != nil {
			t.Fatalf("heap Insert: %v", err)
		}
		w.record(op{kind: opIns, rid: rid, val: v})
	case x < 70:
		rid, ok := pickRID(w.cur.live, w.rng)
		if !ok {
			return
		}
		v := w.value(900)
		if _, err := w.heap.Update(rid, []byte(v)); err != nil {
			t.Fatalf("heap Update %v: %v", rid, err)
		}
		w.record(op{kind: opUpd, rid: rid, val: v})
	case x < 78:
		rid, ok := pickRID(w.cur.live, w.rng)
		if !ok {
			return
		}
		if err := w.heap.Delete(rid); err != nil {
			t.Fatalf("heap Delete %v: %v", rid, err)
		}
		w.record(op{kind: opRemove, rid: rid})
	case x < 84:
		rid, ok := pickTomb(w.cur.tombs, w.rng)
		if !ok {
			return
		}
		if err := w.heap.Reclaim(rid); err != nil {
			t.Fatalf("heap Reclaim %v: %v", rid, err)
		}
		w.record(op{kind: opReclaim, rid: rid})
	case x < 87:
		id, fill := w.scratch()
		w.record(op{kind: opScratch, page: id, fill: fill})
	case x < 89:
		ids := make([]core.PageID, 0, len(w.cur.scratch))
		for id := range w.cur.scratch {
			ids = append(ids, id)
		}
		if len(ids) == 0 {
			return
		}
		sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
		id := ids[w.rng.Intn(len(ids))]
		m := w.s.Pool.Begin()
		if err := m.Free(id); err != nil {
			t.Fatalf("MTR Free: %v", err)
		}
		if err := m.Commit(); err != nil {
			t.Fatalf("commit a free of page %d: %v", id, err)
		}
		w.st.frees++
		w.record(op{kind: opDrop, page: id})
	case x < 94:
		if err := w.s.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	case x < 97:
		if _, err := w.s.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
	default:
		if err := w.s.Pool.FlushAll(); err != nil {
			t.Fatalf("FlushAll: %v", err)
		}
	}
}

func (w *world) scratch() (core.PageID, byte) {
	w.t.Helper()
	m := w.s.Pool.Begin()
	f, err := m.NewPage(page.KindHeap)
	if err != nil {
		w.t.Fatalf("scratch NewPage: %v", err)
	}
	if err := m.WLatch(f); err != nil {
		w.t.Fatalf("scratch WLatch: %v", err)
	}
	fill := byte(1 + w.rng.Intn(250))
	p := f.Page()
	for i := page.HeaderSize; i < len(p); i++ {
		p[i] = fill
	}
	if err := m.Commit(); err != nil {
		w.t.Fatalf("scratch Commit: %v", err)
	}
	return f.ID(), fill
}

func (w *world) plan() (faultfs.CrashPlan, string) {
	switch w.rng.Intn(5) {
	case 0:
		return faultfs.KeepNone(), "KeepNone"
	case 1:
		return faultfs.KeepAll(), "KeepAll"
	case 2:
		return faultfs.KeepPrefix(w.rng.Intn(40)), "KeepPrefix"
	}
	return faultfs.RandomPlan(w.rng.Int63()), "RandomPlan"
}

func (w *world) crash() {
	t := w.t
	t.Helper()
	plan, name := w.plan()
	w.st.plans[name]++
	w.st.crashes++
	var flushed wal.LSN
	switch w.rng.Intn(6) {
	case 0:
		w.st.midCheckpoint++
		flushed = w.crashInside(dataName, func() error { _, err := w.s.Checkpoint(); return err }, plan)
	case 1:
		w.st.midFlush++
		flushed = w.crashInside(logName, w.s.Commit, plan)
	case 2:
		w.st.midCkptEnd++
		flushed = crashAfterTheDataCheckpoint(t, w.d, w.s, plan)
	case 3:
		w.st.closes++
		if err := w.s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		flushed = w.s.Log.Tail()
		w.d.Crash(plan)
	default:
		flushed = w.s.Log.FlushedLSN()
		w.d.Crash(plan)
	}
	w.s.Discard()
	w.st.torn += tornPages(w.d)
	interrupted := wal.LSN(0)
	if w.rng.Intn(4) == 0 {
		interrupted = w.crashDuringRestart()
	}
	s, rep, err := Open(w.d, dataName, logName, opts(w.frames))
	if err != nil {
		t.Fatalf("restart after a %s crash: %v", name, err)
	}
	w.s = s
	end := rep.End
	if interrupted != 0 {
		if end < interrupted {
			t.Fatalf("the interrupted restart saw the log end at %d, the next one at %d", interrupted, end)
		}
		end = interrupted
	}
	if end < flushed {
		t.Fatalf("the log was flushed to %d before the crash, only %d came back", flushed, end)
	}
	k := sort.Search(len(w.ops), func(i int) bool { return w.ops[i].end > end })
	w.st.lost += len(w.ops) - k
	w.st.images += rep.Images
	w.st.diffs += rep.Diffs
	w.st.formats += rep.Formats
	w.st.skipped += rep.Skipped
	w.st.reads += rep.Reads
	if rep.Reads != 0 {
		t.Fatalf("redo read %d pages from disk; every page's first record after a checkpoint must be a full image or an allocation", rep.Reads)
	}
	w.ops = w.ops[:k]
	w.cur = replay(w.ops)
	w.reopen()
	w.check(fmt.Sprintf("after a %s crash", name))
}

func (w *world) crashDuringRestart() wal.LSN {
	t := w.t
	t.Helper()
	w.st.restartCrashes++
	first, second := w.d.GateSync(dataName), w.d.GateSync(dataName)
	done := make(chan error, 1)
	var end wal.LSN
	go func() {
		s, rep, err := Open(w.d, dataName, logName, opts(w.frames))
		if err == nil {
			s.Discard()
		}
		end = rep.End
		done <- err
	}()
	select {
	case <-first.Waiting():
	case err := <-done:
		t.Fatalf("restart ended before its first data fsync: %v", err)
	}
	first.Release()
	select {
	case <-second.Waiting():
	case err := <-done:
		second.Release()
		t.Fatalf("restart ended before its checkpoint fsync: %v", err)
	}
	plan, _ := w.plan()
	w.d.Crash(plan)
	second.Release()
	if err := <-done; err == nil {
		t.Fatalf("a restart that lost power in its final checkpoint reported success")
	}
	return end
}

func (w *world) crashInside(file string, fn func() error, plan faultfs.CrashPlan) wal.LSN {
	t := w.t
	t.Helper()
	gate := w.d.GateSync(file)
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case <-gate.Waiting():
	case err := <-done:
		gate.Release()
		if err != nil {
			t.Fatalf("the call to interrupt failed before it reached an fsync of %s: %v", file, err)
		}
		flushed := w.s.Log.FlushedLSN()
		w.d.Crash(plan)
		return flushed
	}
	flushed := w.s.Log.FlushedLSN()
	w.d.Crash(plan)
	gate.Release()
	if err := <-done; err == nil {
		t.Fatalf("a call cut off by a power failure inside an fsync of %s reported success", file)
	}
	return flushed
}

func tornPages(d *faultfs.FS) int {
	img, _ := d.Durable(dataName)
	n := 0
	for off := page.Size; off+page.Size <= len(img); off += page.Size {
		if page.Page(img[off:off+page.Size]).Verify() != nil {
			n++
		}
	}
	return n
}

func (w *world) reopen() {
	t := w.t
	t.Helper()
	for i := range w.trees {
		tr, err := disktree.OpenWith(w.s.Pool, w.roots[i], treeOpts[i])
		if err != nil {
			t.Fatalf("reopen tree %d: %v", i, err)
		}
		w.trees[i] = tr
	}
	h, err := heap.Open(w.s.Pool, w.head)
	if err != nil {
		t.Fatalf("reopen heap: %v", err)
	}
	w.heap = h
}

func treeContents(tr *disktree.Tree) (map[string]core.RowID, error) {
	got := map[string]core.RowID{}
	it := tr.Scan(nil, nil)
	for it.Next() {
		got[string(it.Key())] = it.RowID()
	}
	return got, errors.Join(it.Err(), it.Close())
}

func (w *world) check(when string) {
	t := w.t
	t.Helper()
	if err := w.s.Pages.Verify(); err != nil {
		t.Fatalf("%s: pagestore Verify: %v", when, err)
	}
	for i, tr := range w.trees {
		if err := tr.Validate(); err != nil {
			t.Fatalf("%s: tree %d (%s) does not validate: %v", when, i, treeOpts[i].Concurrency, err)
		}
		got, err := treeContents(tr)
		if err != nil {
			t.Fatalf("%s: scan tree %d: %v", when, i, err)
		}
		if len(got) != len(w.cur.trees[i]) {
			t.Fatalf("%s: tree %d has %d keys, the model has %d", when, i, len(got), len(w.cur.trees[i]))
		}
		for k, rid := range w.cur.trees[i] {
			if got[k] != rid {
				t.Fatalf("%s: tree %d key %q is %v, want %v", when, i, k, got[k], rid)
			}
		}
	}
	if err := w.heap.Validate(); err != nil {
		t.Fatalf("%s: heap does not validate: %v", when, err)
	}
	it, err := w.heap.Scan()
	if err != nil {
		t.Fatalf("%s: heap Scan: %v", when, err)
	}
	rows := map[core.RowID]string{}
	for it.Next() {
		rows[it.RowID()] = string(it.Record())
	}
	if err := errors.Join(it.Err(), it.Close()); err != nil {
		t.Fatalf("%s: heap scan: %v", when, err)
	}
	if len(rows) != len(w.cur.live) {
		t.Fatalf("%s: the heap has %d rows, the model has %d", when, len(rows), len(w.cur.live))
	}
	for rid, v := range w.cur.live {
		if rows[rid] != v {
			t.Fatalf("%s: heap row %v is %q, want %q", when, rid, rows[rid], v)
		}
	}
	hs, err := w.heap.Stats()
	if err != nil {
		t.Fatalf("%s: heap Stats: %v", when, err)
	}
	if hs.Tombstones != len(w.cur.tombs) {
		t.Fatalf("%s: the heap has %d tombstones, the model has %d", when, hs.Tombstones, len(w.cur.tombs))
	}
	for id, fill := range w.cur.scratch {
		if !w.s.Pages.Allocated(id) {
			t.Fatalf("%s: scratch page %d is not allocated", when, id)
		}
		f, err := w.s.Pool.Fetch(id)
		if err != nil {
			t.Fatalf("%s: fetch scratch page %d: %v", when, id, err)
		}
		p := f.Page()
		for i := page.HeaderSize; i < len(p); i++ {
			if p[i] != fill {
				t.Fatalf("%s: scratch page %d byte %d is %#x, want %#x", when, id, i, p[i], fill)
			}
		}
		if err := w.s.Pool.Unpin(f, false); err != nil {
			t.Fatalf("unpin: %v", err)
		}
	}
	if n := w.s.Pool.Pinned(); n != 0 {
		t.Fatalf("%s: %d frames are still pinned", when, n)
	}
}
