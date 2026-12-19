package disktree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
)

var crab = Options{Concurrency: Crabbing}

func TestOptionsNameTheirModesAndCoarseStaysTheDefault(t *testing.T) {
	for c, want := range map[Concurrency]string{Coarse: "coarse", Crabbing: "crabbing", 7: "concurrency(7)"} {
		if got := c.String(); got != want {
			t.Errorf("Concurrency(%d).String() = %q, want %q", uint8(c), got, want)
		}
	}
	tr, src := newTree(t, 4)
	if tr.Options() != (Options{}) || tr.Options().Concurrency != Coarse {
		t.Fatalf("Create made a %s tree, the default must stay coarse", tr.Options().Concurrency)
	}
	again, err := Open(tr.Pool(), tr.Root())
	if err != nil || again.Options().Concurrency != Coarse {
		t.Fatalf("Open made a %v tree (%v)", again.Options().Concurrency, err)
	}
	if err := tr.Pool().FlushAll(); err != nil {
		t.Fatal(err)
	}
	c, err := OpenWith(newPool(t, src, 4, bufpool.LRU, bufpool.WriteBack), tr.Root(), crab)
	if err != nil {
		t.Fatal(err)
	}
	if c.Options() != crab {
		t.Fatalf("OpenWith(crabbing) made a %s tree", c.Options().Concurrency)
	}
}

func TestBadOptionsAreRefusedBeforeAnythingIsAllocated(t *testing.T) {
	cases := []struct {
		name string
		mode bufpool.Mode
		opts Options
	}{
		{"an unknown concurrency", bufpool.WriteBack, Options{Concurrency: 9}},
		{"crabbing on a write-through pool", bufpool.WriteThrough, crab},
	}
	for _, c := range cases {
		src := bufpool.NewMemSource()
		pool := newPool(t, src, 4, bufpool.LRU, c.mode)
		if _, _, err := CreateWith(pool, c.opts); !errors.Is(err, ErrBadOptions) {
			t.Errorf("%s: CreateWith gave %v, want ErrBadOptions", c.name, err)
		}
		m := pool.Begin()
		if _, _, err := CreateMTRWith(m, c.opts); !errors.Is(err, ErrBadOptions) {
			t.Errorf("%s: CreateMTRWith gave %v, want ErrBadOptions", c.name, err)
		}
		if err := m.Abort(); err != nil {
			t.Fatal(err)
		}
		_, root, err := Create(pool)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := OpenWith(pool, root, c.opts); !errors.Is(err, ErrBadOptions) {
			t.Errorf("%s: OpenWith gave %v, want ErrBadOptions", c.name, err)
		}
		if src.Len() != 1 || pool.Pinned() != 0 {
			t.Errorf("%s: the refusals left %d pages and %d pins", c.name, src.Len(), pool.Pinned())
		}
	}
}

func filledInternal(t *testing.T, last int) nodepage.Node {
	t.Helper()
	n, err := nodepage.NewInternal(10, 1)
	if err != nil {
		t.Fatal(err)
	}
	n.SetFirstChild(11)
	for i, size := range []int{1000, 1000, 1000, last} {
		if err := n.AppendInternal(bytes.Repeat([]byte{byte('b' + i)}, size), core.PageID(i+12)); err != nil {
			t.Fatal(err)
		}
	}
	return n
}

func TestTheSafeRuleIsExactAt1008FreeBytesForInternalNodesAndAFitForLeaves(t *testing.T) {
	if need := (nodepage.Node{Page: page.New(1, page.KindBTreeInternal)}).EntrySize(nodepage.MaxKeySize); need != 1008 {
		t.Fatalf("an internal entry with a MaxKeySize key takes %d bytes, the rule is written for 1008", need)
	}
	for _, c := range []struct {
		last, free int
		safe       bool
	}{{32, 1008, true}, {33, 1007, false}, {31, 1009, true}} {
		n := filledInternal(t, c.last)
		if n.FreeSpace() != c.free {
			t.Fatalf("test node has %d free bytes, want %d", n.FreeSpace(), c.free)
		}
		if got := safe(n, []byte("a")); got != c.safe {
			t.Errorf("an internal node with %d free bytes: safe = %v, want %v", c.free, got, c.safe)
		}
	}
	leaf := nodepage.NewLeaf(3)
	for i := 0; i < 200; i++ {
		if err := leaf.AppendLeaf(append([]byte{'a'}, k8(i)...), ridOf(i)); err != nil {
			t.Fatal(err)
		}
	}
	room := leaf.FreeSpace() - nodepage.SlotSize - nodepage.LeafSuffix
	if room < 1 {
		t.Fatalf("leaf left %d bytes of key room", room)
	}
	exact, over := bytes.Repeat([]byte{'z'}, room), bytes.Repeat([]byte{'z'}, room+1)
	if !safe(leaf, exact) || safe(leaf, over) {
		t.Fatalf("leaf with room for a %d-byte key: safe(exact) = %v, safe(one more) = %v", room, safe(leaf, exact), safe(leaf, over))
	}
	present := append([]byte{'a'}, k8(0)...)
	full := nodepage.NewLeaf(4)
	for i := 0; full.Fits(len(present)); i++ {
		if err := full.AppendLeaf(append([]byte{'a'}, k8(i)...), ridOf(i)); err != nil {
			t.Fatal(err)
		}
	}
	if !safe(full, present) || safe(full, append([]byte{'b'}, k8(0)...)) {
		t.Fatal("a full leaf must be safe for a key it holds (an overwrite) and unsafe for a new key")
	}
}

type crafted struct {
	src            *bufpool.MemSource
	root, mid, low core.PageID
	model          map[string]core.RowID
}

func craftThreeLevels(t *testing.T, last int) crafted {
	t.Helper()
	src := bufpool.NewMemSource()
	alloc := func(kind page.Kind) core.PageID {
		p, err := src.Allocate(kind)
		if err != nil {
			t.Fatal(err)
		}
		return p.ID()
	}
	root, mid := alloc(page.KindBTreeInternal), alloc(page.KindBTreeInternal)
	var leaves []core.PageID
	for i := 0; i < 5; i++ {
		leaves = append(leaves, alloc(page.KindBTreeLeaf))
	}
	c := crafted{src: src, root: root, mid: mid, low: leaves[0], model: map[string]core.RowID{}}
	write := func(n nodepage.Node) {
		if err := src.Write(n.Page); err != nil {
			t.Fatal(err)
		}
	}
	r, err := nodepage.NewInternal(root, 2)
	if err != nil {
		t.Fatal(err)
	}
	r.SetFirstChild(mid)
	write(r)
	m, err := nodepage.NewInternal(mid, 1)
	if err != nil {
		t.Fatal(err)
	}
	m.SetFirstChild(leaves[0])
	for i, size := range []int{1000, 1000, 1000, last} {
		if err := m.AppendInternal(bytes.Repeat([]byte{byte('b' + i)}, size), leaves[i+1]); err != nil {
			t.Fatal(err)
		}
	}
	write(m)
	for i, id := range leaves {
		l := nodepage.NewLeaf(id)
		if i+1 < len(leaves) {
			l.SetNext(leaves[i+1])
		}
		for j := 0; i == 0 && l.Fits(9); j++ {
			k := append([]byte{'a'}, k8(j)...)
			if err := l.AppendLeaf(k, ridOf(j)); err != nil {
				t.Fatal(err)
			}
			c.model[string(k)] = ridOf(j)
		}
		write(l)
	}
	return c
}

type latchLog struct {
	tr     *Tree
	events []traceEvent
	from   int
}

func (l *latchLog) record(e traceEvent) { l.events = append(l.events, e) }

func TestAPessimisticPutLetsGoOfTheRootOnlyOnceTheNodeBelowHasAtLeast1008FreeBytes(t *testing.T) {
	for _, c := range []struct {
		last, free  int
		rootLetGo   bool
		description string
	}{
		{32, 1008, true, "safe"},
		{33, 1007, false, "one byte short of safe"},
	} {
		d := craftThreeLevels(t, c.last)
		tr, err := OpenWith(newPool(t, d.src, 16, bufpool.LRU, bufpool.WriteBack), d.root, crab)
		if err != nil {
			t.Fatal(err)
		}
		before := mustValidate(t, tr)
		log := &latchLog{tr: tr, from: -1}
		tr.trace = log.record
		tr.pause = func(stage string) {
			if stage == "pessimistic" {
				log.from = len(log.events)
			}
		}
		key := append([]byte{'a'}, k8(1<<20)...)
		mustPut(t, tr, key, ridOf(5))
		tr.trace, tr.pause = nil, nil
		d.model[string(key)] = ridOf(5)
		if log.from < 0 {
			t.Fatalf("%s: the Put never went pessimistic; the leaf was not full", c.description)
		}
		var order []string
		letGoRoot, latchedLeaf := -1, -1
		for i, e := range log.events[log.from:] {
			order = append(order, fmt.Sprintf("%c%d", e.kind, e.id))
			if e.kind == traceUnlatch && e.id == d.root && letGoRoot < 0 {
				letGoRoot = i
			}
			if e.kind == traceWrite && e.id == d.low && latchedLeaf < 0 {
				latchedLeaf = i
			}
		}
		if latchedLeaf < 0 {
			t.Fatalf("%s: the pessimistic pass never write-latched the leaf: %v", c.description, order)
		}
		if got := letGoRoot >= 0 && letGoRoot < latchedLeaf; got != c.rootLetGo {
			t.Fatalf("%s (%d free bytes in the level-1 node): root let go before the leaf latch = %v, want %v; latches: %v",
				c.description, c.free, got, c.rootLetGo, order)
		}
		after := mustValidate(t, tr)
		if after.Height != 3 || after.Leaves != before.Leaves+1 || after.Internal != before.Internal {
			t.Fatalf("%s: the split changed the shape from %+v to %+v; only the leaf should split", c.description, before, after)
		}
		checkModel(t, tr, d.model)
	}
}

type latchChecker struct {
	tr      *Tree
	op      string
	held    map[core.PageID]traceEvent
	fresh   map[core.PageID]bool
	latches int
	broken  []string
}

func newLatchChecker(tr *Tree) *latchChecker {
	return &latchChecker{tr: tr, held: map[core.PageID]traceEvent{}, fresh: map[core.PageID]bool{}}
}

func (c *latchChecker) fail(format string, args ...interface{}) {
	if len(c.broken) < 10 {
		c.broken = append(c.broken, c.op+": "+fmt.Sprintf(format, args...))
	}
}

func (c *latchChecker) record(e traceEvent) {
	switch e.kind {
	case traceRead, traceWrite:
		c.latches++
		if _, ok := c.held[e.id]; ok {
			c.fail("latched page %d while already holding it", e.id)
		}
		low := -1
		for id, h := range c.held {
			if !c.fresh[id] && (low < 0 || h.level < low) {
				low = h.level
			}
		}
		if low >= 0 && e.level >= low {
			c.fail("latched page %d at level %d while holding a page at level %d: not top-down", e.id, e.level, low)
		}
		if low < 0 && e.id != c.tr.Root() && !(c.op == "scan" && e.leaf) {
			c.fail("latched page %d at level %d holding nothing: the parent was let go before the child was latched", e.id, e.level)
		}
		c.held[e.id] = e
	case traceFresh:
		c.held[e.id] = e
		c.fresh[e.id] = true
	case traceUnlatch:
		if _, ok := c.held[e.id]; !ok {
			c.fail("let go of page %d without holding it", e.id)
		}
		delete(c.held, e.id)
		delete(c.fresh, e.id)
	case traceDone:
		c.held, c.fresh = map[core.PageID]traceEvent{}, map[core.PageID]bool{}
	}
}

func (c *latchChecker) end(t *testing.T) {
	t.Helper()
	if len(c.held) != 0 {
		c.fail("finished still holding %d latches", len(c.held))
		c.held, c.fresh = map[core.PageID]traceEvent{}, map[core.PageID]bool{}
	}
	if len(c.broken) > 0 {
		t.Fatalf("latch protocol broken:\n%s", c.broken)
	}
}

func mixedKey(r *rand.Rand) []byte {
	n := 1 + r.Intn(24)
	if r.Intn(3) == 0 {
		n = 200 + r.Intn(nodepage.MaxKeySize-199)
	}
	k := make([]byte, n)
	r.Read(k)
	return k
}

func TestEveryCrabbingOperationLatchesTopDownAndHandOverHand(t *testing.T) {
	steps := 4000
	if testing.Short() {
		steps = 1000
	}
	tr, _ := newTreeIn(t, crab, 64)
	c := newLatchChecker(tr)
	tr.trace = c.record
	r := rand.New(rand.NewSource(41))
	model := map[string]core.RowID{}
	var keys []string
	pick := func() []byte {
		if len(keys) > 0 && r.Intn(2) == 0 {
			return []byte(keys[r.Intn(len(keys))])
		}
		return mixedKey(r)
	}
	for i := 0; i < steps; i++ {
		key := pick()
		switch op := r.Intn(20); {
		case op < 11:
			c.op = "put"
			rid := core.RowID{Page: core.PageID(i + 1), Slot: uint16(i)}
			mustPut(t, tr, key, rid)
			if _, ok := model[string(key)]; !ok {
				keys = append(keys, string(key))
			}
			model[string(key)] = rid
		case op < 14:
			c.op = "delete"
			ok, err := tr.Delete(key)
			if _, want := model[string(key)]; err != nil || ok != want {
				t.Fatalf("Delete = %v %v, model says %v", ok, err, want)
			}
			delete(model, string(key))
		case op < 17:
			c.op = "get"
			rid, ok, err := tr.Get(key)
			if want, wantOK := model[string(key)]; err != nil || ok != wantOK || rid != want {
				t.Fatalf("Get = %+v %v %v, model says %+v %v", rid, ok, err, want, wantOK)
			}
		case op < 19:
			c.op = "scan"
			it := tr.Scan(key, nil)
			for n := 0; n < 300 && it.Next(); n++ {
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
		default:
			c.op = "validate"
			if err := tr.Validate(); err != nil {
				t.Fatal(err)
			}
			c.op = "height"
			if _, err := tr.Height(); err != nil {
				t.Fatal(err)
			}
		}
		c.end(t)
	}
	tr.trace = nil
	s := mustValidate(t, tr)
	checkModel(t, tr, model)
	if s.Height < 4 || c.latches < steps {
		t.Fatalf("height %d after %d latches: the workload did not grow a deep enough tree", s.Height, c.latches)
	}
	t.Logf("%d operations, %d latches checked, final height %d, %d pages", steps, c.latches, s.Height, s.Pages())
}

func TestAnOptimisticPutWhoseLeafRootSplitsBeforeItsWriteLatchStartsAgainFromTheRoot(t *testing.T) {
	for _, op := range []string{"Put", "Delete"} {
		tr, src := newTreeIn(t, crab, 16)
		model := map[string]core.RowID{}
		for i := 0; i < 100; i++ {
			mustPut(t, tr, k8(2*i), ridOf(i))
			model[string(k8(2*i))] = ridOf(i)
		}
		fired := false
		tr.pause = func(stage string) {
			if stage != "root-leaf" || fired {
				return
			}
			fired = true
			for i := 100; i < 400; i++ {
				mustPut(t, tr, k8(2*i), ridOf(i))
				model[string(k8(2*i))] = ridOf(i)
			}
			if h, err := tr.Height(); h != 2 || err != nil {
				t.Fatalf("height %d %v: the root must split while the %s waits for its write latch", h, err, op)
			}
		}
		if op == "Put" {
			mustPut(t, tr, k8(1), ridOf(7777))
			model[string(k8(1))] = ridOf(7777)
		} else if ok, err := tr.Delete(k8(10)); !ok || err != nil {
			t.Fatalf("Delete after the root split = %v %v", ok, err)
		} else {
			delete(model, string(k8(10)))
		}
		tr.pause = nil
		if !fired {
			t.Fatalf("%s never paused between letting go of the leaf root and write-latching it", op)
		}
		s := mustValidate(t, tr)
		checkModel(t, tr, model)
		if s.Pages() != src.Len() || s.Height != 2 {
			t.Fatalf("%s: shape %+v over %d pages", op, s, src.Len())
		}
	}
}

func TestACrabbingScanOfAOneLeafTreeReDescendsByItsLastKeyAfterTheRootSplits(t *testing.T) {
	cases := []struct {
		name  string
		grow  func(i int) []byte
		count int
		want  func(model map[string]core.RowID) []kv
	}{
		{"separator above the last key", k8, 400, func(model map[string]core.RowID) []kv { return expectRange(model, nil, nil) }},
		{"separator below the last key", func(i int) []byte { return append(k8(i%39), byte(i)) }, 360, func(map[string]core.RowID) []kv {
			var out []kv
			for i := 0; i < 40; i++ {
				out = append(out, kv{key: k8(i), rid: ridOf(i)})
			}
			return out
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tr, _ := newTreeIn(t, crab, 8)
			model := map[string]core.RowID{}
			for i := 0; i < 40; i++ {
				mustPut(t, tr, k8(i), ridOf(i))
				model[string(k8(i))] = ridOf(i)
			}
			it := tr.Scan(nil, nil)
			if !it.Next() || !bytes.Equal(it.Key(), k8(0)) || it.RowID() != ridOf(0) {
				t.Fatalf("first entry %v %+v %v", it.Key(), it.RowID(), it.Err())
			}
			got := []kv{{key: k8(0), rid: it.RowID()}}
			for i := 40; i < 40+c.count; i++ {
				mustPut(t, tr, c.grow(i), ridOf(i))
				model[string(c.grow(i))] = ridOf(i)
			}
			if err := tr.Pool().FlushAll(); err != nil {
				t.Fatal(err)
			}
			root := rootNode(t, tr)
			if root.Leaf() || root.KeyCount() == 0 {
				t.Fatal("the root did not split under the open scan")
			}
			above := bytes.Compare(root.Key(0), k8(39)) > 0
			if above != (c.name == "separator above the last key") {
				t.Fatalf("separator % 02X vs last buffered key % 02X: the case is not the one named", root.Key(0), k8(39))
			}
			for it.Next() {
				got = append(got, kv{key: append([]byte(nil), it.Key()...), rid: it.RowID()})
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
			if err := sameKVs(got, c.want(model)); err != nil {
				t.Fatalf("the scan must re-descend from the root by its last key: %v", err)
			}
			noPins(t, tr, "the scan")
		})
	}
}

func rootNode(t *testing.T, tr *Tree) nodepage.Node {
	t.Helper()
	f, err := tr.Pool().Fetch(tr.Root())
	if err != nil {
		t.Fatal(err)
	}
	tr.Pool().RLatch(f)
	n, err := nodepage.Load(append(page.Page(nil), f.Page()...))
	tr.Pool().RUnlatch(f)
	if uerr := tr.Pool().Unpin(f, false); err != nil || uerr != nil {
		t.Fatal(err, uerr)
	}
	return n
}

func TestACrabbingScanMovesRightPastLeavesThatSplitWhileItWasAway(t *testing.T) {
	for _, when := range []string{"between Next calls", "while it moves right"} {
		tr, _ := newTreeIn(t, crab, 16)
		model := map[string]core.RowID{}
		for i := 0; i < 1200; i++ {
			mustPut(t, tr, k8(4*i), ridOf(i))
			model[string(k8(4*i))] = ridOf(i)
		}
		first := expectRange(model, nil, nil)
		leaves := mustValidate(t, tr).Leaves
		grow := func(at []byte) {
			for j := 0; j < 600; j++ {
				k := append(append([]byte(nil), at...), byte(j>>8), byte(j))
				mustPut(t, tr, k, ridOf(j))
				model[string(k)] = ridOf(j)
			}
		}
		it := tr.Scan(nil, nil)
		var got []kv
		for it.Next() {
			got = append(got, kv{key: append([]byte(nil), it.Key()...), rid: it.RowID()})
			if it.pos == len(it.keys) {
				break
			}
		}
		if len(got) < 50 || it.exhausted {
			t.Fatalf("%s: the first refill buffered %d keys", when, len(got))
		}
		if err := sameKVs(got, first[:len(got)]); err != nil {
			t.Fatalf("%s: the first leaf: %v", when, err)
		}
		last := got[len(got)-1].key
		next := first[len(got)+10].key
		fired := false
		if when == "between Next calls" {
			grow(last)
			grow(next)
			fired = true
		} else {
			tr.pause = func(stage string) {
				if stage == "move-right" && !fired {
					fired = true
					grow(next)
				}
			}
		}
		for it.Next() {
			got = append(got, kv{key: append([]byte(nil), it.Key()...), rid: it.RowID()})
		}
		tr.pause = nil
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		if !fired {
			t.Fatalf("%s: the scan never moved right", when)
		}
		s := mustValidate(t, tr)
		want := append(append([]kv(nil), got[:countUpTo(got, last)]...), afterKey(model, last)...)
		if err := sameKVs(got, want); err != nil {
			t.Fatalf("%s: every key above the last buffered one must be seen once, in order: %v", when, err)
		}
		if s.Leaves < leaves+2 {
			t.Fatalf("%s: %d leaves, was %d; the growth did not split the leaves around the scan", when, s.Leaves, leaves)
		}
	}
}

func countUpTo(got []kv, last []byte) int {
	n := 0
	for n < len(got) && bytes.Compare(got[n].key, last) <= 0 {
		n++
	}
	return n
}

func afterKey(model map[string]core.RowID, last []byte) []kv {
	var out []kv
	for _, e := range expectRange(model, nil, nil) {
		if bytes.Compare(e.key, last) > 0 {
			out = append(out, e)
		}
	}
	return out
}

func TestAPessimisticRetryRechecksTheLeafAndSkipsTheSplitWhenAnotherWriterMadeRoom(t *testing.T) {
	for _, same := range []bool{false, true} {
		tr, src := newTreeIn(t, crab, 16)
		model := map[string]core.RowID{}
		for i := 0; i < 226; i++ {
			mustPut(t, tr, k8(2*i), ridOf(i))
			model[string(k8(2*i))] = ridOf(i)
		}
		other := k8(3)
		if same {
			other = k8(1)
		}
		fired := false
		tr.pause = func(stage string) {
			if stage == "pessimistic" && !fired {
				fired = true
				mustPut(t, tr, other, ridOf(9000))
			}
		}
		mustPut(t, tr, k8(1), ridOf(9001))
		tr.pause = nil
		model[string(other)] = ridOf(9000)
		model[string(k8(1))] = ridOf(9001)
		if !fired {
			t.Fatal("the Put into a full leaf never restarted pessimistically")
		}
		s := mustValidate(t, tr)
		if src.Len() != 3 || s.Height != 2 || s.Leaves != 2 {
			t.Fatalf("same key %v: %d pages, shape %+v; only the other writer's root split may allocate", same, src.Len(), s)
		}
		checkModel(t, tr, model)
	}
}

func growsToFour(t *testing.T) int {
	t.Helper()
	probe, _ := newTreeIn(t, crab, 64)
	for k := 0; ; k++ {
		before := mustValidate(t, probe).Height
		mustPut(t, probe, bigKey(k), ridOf(k))
		if before == 3 && mustValidate(t, probe).Height == 4 {
			return k
		}
	}
}

func TestAWholePessimisticRootSplitIsOneMiniTransaction(t *testing.T) {
	k := growsToFour(t)
	for _, commit := range []bool{false, true} {
		tr, src := newTreeIn(t, crab, 64)
		model := map[string]core.RowID{}
		for i := 0; i < k; i++ {
			mustPut(t, tr, bigKey(i), ridOf(i))
			model[string(bigKey(i))] = ridOf(i)
		}
		before := mustValidate(t, tr)
		pages := src.Len()
		m := tr.Pool().Begin()
		if err := tr.PutMTR(m, bigKey(k), ridOf(k)); err != nil {
			t.Fatal(err)
		}
		if got := len(m.Modified()); got != MinFrames(3) || m.Held() != MinFrames(3) || src.Len() != pages+4 {
			t.Fatalf("a root split from height 3 changed %d pages, holds %d and allocated %d; want all %d in one MTR",
				got, m.Held(), src.Len()-pages, MinFrames(3))
		}
		if commit {
			if err := m.Commit(); err != nil {
				t.Fatal(err)
			}
			model[string(bigKey(k))] = ridOf(k)
		} else if err := m.Abort(); err != nil {
			t.Fatal(err)
		}
		after := mustValidate(t, tr)
		checkModel(t, tr, model)
		if commit && after.Height != 4 {
			t.Fatalf("the committed split left height %d", after.Height)
		}
		if !commit && (after != before || src.Len() != pages) {
			t.Fatalf("the aborted split left %+v over %d pages, want %+v over %d", after, src.Len(), before, pages)
		}
	}
}

func TestACrabbingPutThatFitsLatchesEachPageOfItsPathOnce(t *testing.T) {
	tr, src := newTreeIn(t, crab, 8)
	for i := 0; i < 600; i += 2 {
		mustPut(t, tr, k8(i), ridOf(i))
	}
	h, err := tr.Height()
	if err != nil || h != 2 {
		t.Fatalf("height %d %v, want 2", h, err)
	}
	pages := src.Len()
	for _, op := range []string{"Put", "Get", "Delete"} {
		before := fetches(tr)
		switch op {
		case "Put":
			mustPut(t, tr, k8(1), ridOf(1))
		case "Get":
			if _, ok, err := tr.Get(k8(1)); !ok || err != nil {
				t.Fatal(ok, err)
			}
		case "Delete":
			if ok, err := tr.Delete(k8(1)); !ok || err != nil {
				t.Fatal(ok, err)
			}
		}
		if got := fetches(tr) - before; got != uint64(h) {
			t.Fatalf("a crabbing %s fetched %d pages, want %d: each page on the path once", op, got, h)
		}
	}
	if src.Len() != pages {
		t.Fatal("a Put that fits allocated a page")
	}
}

func hangs(t *testing.T, what string, run func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Minute):
		t.Fatalf("%s did not return within a minute: it is waiting on a latch it holds itself", what)
		return nil
	}
}

func TestACrabbingDescentRefusesAPageThatPointsAtItselfOrSitsAtTheWrongLevel(t *testing.T) {
	cases := []struct {
		name string
		edit func(d *onDisk)
	}{
		{"the root points at itself", func(d *onDisk) {
			root := d.node(d.root)
			if err := root.SetChild(0, d.root); err != nil {
				t.Fatal(err)
			}
			d.put(root)
		}},
		{"the root points at a leaf", func(d *onDisk) {
			root := d.node(d.root)
			if err := root.SetChild(0, d.leaves()[0]); err != nil {
				t.Fatal(err)
			}
			d.put(root)
		}},
		{"a level-1 node points at itself", func(d *onDisk) {
			mid := d.node(d.node(d.root).Child(0))
			if err := mid.SetChild(0, mid.ID()); err != nil {
				t.Fatal(err)
			}
			d.put(mid)
		}},
		{"a level-1 node points at another level-1 node", func(d *onDisk) {
			root := d.node(d.root)
			mid := d.node(root.Child(0))
			if err := mid.SetChild(0, root.Child(1)); err != nil {
				t.Fatal(err)
			}
			d.put(mid)
		}},
	}
	for _, c := range cases {
		d := buildOnDiskIn(t, crab, 2000, false)
		c.edit(d)
		tr, err := d.open()
		if err != nil {
			t.Fatal(err)
		}
		ops := map[string]func() error{
			"Get":    func() error { _, _, err := tr.Get(wideKey(0)); return err },
			"Put":    func() error { return tr.Put(wideKey(0), ridOf(1)) },
			"Delete": func() error { _, err := tr.Delete(wideKey(0)); return err },
			"Scan":   func() error { it := tr.Scan(nil, nil); it.Next(); return it.Err() },
		}
		for name, run := range ops {
			if err := hangs(t, c.name+": "+name, run); !errors.Is(err, ErrCorrupt) {
				t.Errorf("%s: %s gave %v, want ErrCorrupt", c.name, name, err)
			}
			noPins(t, tr, name)
		}
	}
}

func TestAPessimisticDescentRefusesAPageThatChangedIntoALoopAfterTheOptimisticPass(t *testing.T) {
	for _, loop := range []bool{true, false} {
		tr, _ := newTreeIn(t, crab, 32)
		for i := 0; i < 3000; i++ {
			mustPut(t, tr, wideKey(2*i), ridOf(i))
		}
		if h, _ := tr.Height(); h != 3 {
			t.Fatalf("height %d, want 3", h)
		}
		var failed []byte
		tr.pause = onceAt("pessimistic", func() {
			mid := leafPath(t, tr, failed)[1]
			p := tr.Pool()
			f, err := p.Fetch(mid)
			if err != nil {
				t.Fatal(err)
			}
			p.WLatch(f)
			n := nodepage.Node{Page: f.Page()}
			target := mid
			if !loop {
				target = tr.Root()
			}
			if err := n.SetChild(n.ChildIndex(failed), target); err != nil {
				t.Fatal(err)
			}
			p.WUnlatch(f)
			if err := p.Unpin(f, true); err != nil {
				t.Fatal(err)
			}
		})
		var err error
		for i := 0; err == nil && i < 3000; i++ {
			failed = wideKey(2*i + 1)
			err = tr.Put(failed, ridOf(i))
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("loop %v: a pessimistic descent through a damaged node gave %v, want ErrCorrupt", loop, err)
		}
		noPins(t, tr, "the refused Put")
	}
}

func leafPath(t *testing.T, tr *Tree, key []byte) []core.PageID {
	t.Helper()
	var path []step
	id, v, err := tr.descend(nil, key, &path)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.release(v, nil); err != nil {
		t.Fatal(err)
	}
	var out []core.PageID
	for _, s := range path {
		out = append(out, s.id)
	}
	return append(out, id)
}

func TestACrabbingMutatorRefusesAnMTRThatAlreadyLatchesPagesInsteadOfWaitingOnThem(t *testing.T) {
	cases := []struct {
		name  string
		write bool
		leaf  bool
	}{
		{"write-latches the whole path", true, false},
		{"read-latches the whole path", false, false},
		{"read-latches only the leaf", false, true},
	}
	for _, c := range cases {
		tr, src := newTreeIn(t, crab, 16)
		model := map[string]core.RowID{}
		for i := 0; i < 600; i++ {
			mustPut(t, tr, k8(2*i), ridOf(i))
			model[string(k8(2*i))] = ridOf(i)
		}
		pages := src.Len()
		m := tr.Pool().Begin()
		path := leafPath(t, tr, k8(1))
		if c.leaf {
			path = path[len(path)-1:]
		}
		for _, id := range path {
			f, err := m.Fetch(id)
			if err != nil {
				t.Fatal(err)
			}
			latch := m.RLatch
			if c.write {
				latch = m.WLatch
			}
			if err := latch(f); err != nil {
				t.Fatal(err)
			}
		}
		done := make(chan error, 1)
		go func() {
			err := tr.PutMTR(m, k8(1), ridOf(1))
			if !errors.Is(err, ErrMTRHoldsLatches) {
				done <- fmt.Errorf("PutMTR gave %v, want ErrMTRHoldsLatches", err)
				return
			}
			if ok, err := tr.DeleteMTR(m, k8(2)); ok || !errors.Is(err, ErrMTRHoldsLatches) {
				done <- fmt.Errorf("DeleteMTR gave %v %v, want ErrMTRHoldsLatches", ok, err)
				return
			}
			done <- nil
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("an MTR that %s: %v", c.name, err)
			}
		case <-time.After(generous):
			t.Fatalf("an MTR that %s: the mutator waited for latches its own MTR holds", c.name)
		}
		if m.Held() != len(path) || m.Latches() != len(path) || len(m.Modified()) != 0 {
			t.Fatalf("an MTR that %s: after the refusals it holds %d pages, latches %d and changed %v, want %d, %d and none",
				c.name, m.Held(), m.Latches(), m.Modified(), len(path), len(path))
		}
		if err := m.Commit(); err != nil {
			t.Fatal(err)
		}
		if src.Len() != pages {
			t.Fatalf("an MTR that %s: the refused calls allocated %d pages", c.name, src.Len()-pages)
		}
		mustValidate(t, tr)
		checkModel(t, tr, model)
	}
}

func stack() string {
	buf := make([]byte, 1<<20)
	return string(buf[:runtime.Stack(buf, true)])
}

func idxKey(i int) []byte {
	n := 8 + (i*7919)%40
	if i%16 == 5 {
		n = 300 + (i*104729)%(nodepage.MaxKeySize-300)
	}
	k := make([]byte, n)
	binary.BigEndian.PutUint32(k, uint32(i))
	for j := 4; j < n; j++ {
		k[j] = byte(i*31 + j)
	}
	return k
}

func idxOf(k []byte) int { return int(binary.BigEndian.Uint32(k)) }

func idxRID(i int) core.RowID { return core.RowID{Page: core.PageID(i + 7), Slot: uint16(i * 3)} }

func TestBothKeepsEveryErrorItIsGiven(t *testing.T) {
	a, b := errors.New("a"), errors.New("b")
	if both(nil, nil) != nil || both(a, nil) != a || both(nil, b) != b {
		t.Fatal("both must pass a lone error through unchanged")
	}
	if err := both(a, b); !errors.Is(err, a) || !errors.Is(err, b) {
		t.Fatalf("both(a, b) = %v, want both", err)
	}
}

func evictAllExcept(t *testing.T, tr *Tree, keep core.PageID) {
	t.Helper()
	p := tr.Pool()
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	f, err := p.Fetch(keep)
	if err != nil {
		t.Fatal(err)
	}
	var held []*bufpool.Frame
	for len(held) < p.Frames()-1 {
		g, err := p.NewPage(page.KindHeap)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, g)
	}
	for _, g := range held {
		id := g.ID()
		if err := p.Unpin(g, false); err != nil {
			t.Fatal(err)
		}
		if err := p.Free(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Unpin(f, false); err != nil {
		t.Fatal(err)
	}
	if p.Resident() != 1 {
		t.Fatalf("%d pages resident, want only page %d", p.Resident(), keep)
	}
}

func TestADiskFailureDuringThePessimisticDescentChangesNothingAndLeavesNoPins(t *testing.T) {
	for _, lost := range []string{"root", "leaf"} {
		mem := bufpool.NewMemSource()
		fs := &faultSource{inner: mem}
		tr, _, err := CreateWith(newPool(t, fs, 4, bufpool.LRU, bufpool.WriteBack), crab)
		if err != nil {
			t.Fatal(err)
		}
		model := map[string]core.RowID{}
		for i := 0; i < 400; i++ {
			mustPut(t, tr, k8(2*i), ridOf(i))
			model[string(k8(2*i))] = ridOf(i)
		}
		tr.pause = func(stage string) {
			if stage != "pessimistic" || fs.readsDead {
				return
			}
			if lost == "root" {
				evictEverything(t, tr.Pool())
			} else {
				evictAllExcept(t, tr, tr.Root())
			}
			fs.readsDead = true
		}
		pages := mem.Len()
		var putErr error
		for i := 0; putErr == nil && i < 400; i++ {
			key := k8(2*i + 1)
			if putErr = tr.Put(key, ridOf(i)); putErr == nil {
				model[string(key)] = ridOf(i)
				pages = mem.Len()
			}
		}
		tr.pause, fs.readsDead = nil, false
		if !errors.Is(putErr, errInjected) {
			t.Fatalf("lost %s: a pessimistic descent that cannot read gave %v", lost, putErr)
		}
		noPins(t, tr, "the failed descent")
		if mem.Len() != pages {
			t.Fatalf("lost %s: the failed Put allocated %d pages", lost, mem.Len()-pages)
		}
		mustValidate(t, tr)
		checkModel(t, tr, model)
	}
}

func TestACrabbingScanThatCannotReadItsLeafAgainReportsTheErrorWithoutPins(t *testing.T) {
	fs := &faultSource{inner: bufpool.NewMemSource()}
	pool := newPool(t, fs, 4, bufpool.LRU, bufpool.WriteBack)
	tr, _, err := CreateWith(pool, crab)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 600; i++ {
		mustPut(t, tr, k8(i), ridOf(i))
	}
	it := tr.Scan(nil, nil)
	n := 0
	for it.Next() {
		n++
		if it.pos == len(it.keys) {
			break
		}
	}
	evictEverything(t, pool)
	fs.readsDead = true
	for it.Next() {
		n++
	}
	fs.readsDead = false
	if !errors.Is(it.Err(), errInjected) || n == 0 || n >= 600 {
		t.Fatalf("after %d keys the scan ended with %v, want the injected read failure", n, it.Err())
	}
	noPins(t, tr, "the failed refill")
}
