package disktree

import (
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
)

func within(t *testing.T, what string, run func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		return err
	case <-time.After(generous):
		t.Fatalf("%s did not return within %v: a latch cycle", what, generous)
		return nil
	}
}

func pinsReach(t *testing.T, f *bufpool.Frame, want int, early <-chan error, what string) {
	t.Helper()
	deadline := time.Now().Add(generous)
	for f.Pins() < want {
		select {
		case err := <-early:
			t.Fatalf("%s returned (%v) before it reached page %d", what, err, f.ID())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never reached page %d", what, f.ID())
		}
		runtime.Gosched()
	}
}

func leafHasRoom(t *testing.T, tr *Tree, key []byte) (core.PageID, bool) {
	t.Helper()
	id, v, err := tr.descend(nil, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	fits := v.n.Fits(len(key))
	if err := tr.release(v, nil); err != nil {
		t.Fatal(err)
	}
	return id, fits
}

func keyForAFullLeaf(t *testing.T, tr *Tree, model map[string]core.RowID, avoid core.PageID) []byte {
	t.Helper()
	for j := 1; j < 10000; j++ {
		key := k8(4000 + j)
		id, fits := leafHasRoom(t, tr, key)
		if !fits {
			if id == avoid {
				t.Fatalf("the full leaf is page %d, which the test keeps for something else", id)
			}
			return key
		}
		mustPut(t, tr, key, ridOf(j))
		model[string(key)] = ridOf(j)
	}
	t.Fatal("no leaf filled up")
	return nil
}

func tenApart(t *testing.T, frames int) (*Tree, map[string]core.RowID) {
	t.Helper()
	tr, _ := newTreeIn(t, crab, frames)
	model := map[string]core.RowID{}
	for i := 0; i < 400; i++ {
		mustPut(t, tr, k8(10*i), ridOf(i))
		model[string(k8(10*i))] = ridOf(i)
	}
	if h, err := tr.Height(); err != nil || h != 2 {
		t.Fatalf("height %d %v, want 2", h, err)
	}
	return tr, model
}

func TestACrabbingPutMTRWhoseMTROnlyPinnedAFullLeafLetsGoOfItsLatchBeforeStartingAgainAtTheRoot(t *testing.T) {
	tr, model := tenApart(t, 32)
	full := keyForAFullLeaf(t, tr, model, 0)
	b := leafOf(t, tr, full)
	m := tr.Pool().Begin()
	fb, err := m.Fetch(b)
	if err != nil {
		t.Fatal(err)
	}
	restarted := false
	tr.pause = onceAt("pessimistic", func() {
		restarted = true
		if !m.Holds(b) || m.Latched(b) {
			t.Fatalf("starting again at the root, the MTR holds leaf %d: %v, latched: %v; want the caller's pin and no latch",
				b, m.Holds(b), m.Latched(b))
		}
		err := within(t, "a Get of the full leaf while the PutMTR starts again", func() error {
			_, _, err := tr.Get(full)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	if err := tr.PutMTR(m, full, ridOf(4999)); err != nil {
		t.Fatal(err)
	}
	tr.pause = nil
	if !restarted {
		t.Fatal("the PutMTR into a full leaf never started again at the root")
	}
	if f, err := m.Fetch(b); err != nil || f != fb {
		t.Fatalf("after the split the MTR's frame for leaf %d changed (%v)", b, err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	model[string(full)] = ridOf(4999)
	mustValidate(t, tr)
	checkModel(t, tr, model)
}

func TestACrabbingDeleteMTRThatFindsNothingHandsTheCallersPinnedLeafBackWithoutALatch(t *testing.T) {
	tr, model := tenApart(t, 16)
	b := leafOf(t, tr, k8(1))
	m := tr.Pool().Begin()
	fb, err := m.Fetch(b)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := tr.DeleteMTR(m, k8(1)); ok || err != nil {
		t.Fatalf("DeleteMTR of a missing key = %v %v", ok, err)
	}
	if m.Held() != 1 || !m.Holds(b) || m.Latches() != 0 {
		t.Fatalf("after a delete that found nothing the MTR holds %d pages (leaf %d: %v) and latches %d; want only the caller's pin",
			m.Held(), b, m.Holds(b), m.Latches())
	}
	err = within(t, "a Get of the leaf while the MTR is still open", func() error {
		if _, ok, err := tr.Get(k8(0)); err != nil || !ok {
			return fmt.Errorf("Get(0) = %v %v", ok, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := tr.DeleteMTR(m, k8(0)); !ok || err != nil {
		t.Fatalf("a DeleteMTR in an MTR that latches nothing = %v %v", ok, err)
	}
	if f, err := m.Fetch(b); err != nil || f != fb {
		t.Fatalf("the MTR's frame for leaf %d changed (%v)", b, err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	delete(model, string(k8(0)))
	mustValidate(t, tr)
	checkModel(t, tr, model)
}

func TestACrabbingMTRThatChangedATreeRefusesASecondOperationWhileAReaderWaitsOnItsLeaf(t *testing.T) {
	readers := []struct {
		name string
		run  func(tr *Tree) error
	}{
		{"Get", func(tr *Tree) error { _, _, err := tr.Get(k8(0)); return err }},
		{"Validate", func(tr *Tree) error { return tr.Validate() }},
		{"Scan", func(tr *Tree) error {
			it := tr.Scan(nil, nil)
			for it.Next() {
			}
			return it.Err()
		}},
	}
	seconds := []struct {
		name string
		key  func(t *testing.T, tr *Tree, model map[string]core.RowID, avoid core.PageID) []byte
		run  func(tr *Tree, m *bufpool.MTR, key []byte) error
	}{
		{"PutMTR into a full leaf", keyForAFullLeaf, func(tr *Tree, m *bufpool.MTR, key []byte) error {
			return tr.PutMTR(m, key, ridOf(4999))
		}},
		{"PutMTR into a leaf with room", func(*testing.T, *Tree, map[string]core.RowID, core.PageID) []byte { return k8(3985) },
			func(tr *Tree, m *bufpool.MTR, key []byte) error { return tr.PutMTR(m, key, ridOf(4999)) }},
		{"DeleteMTR", func(*testing.T, *Tree, map[string]core.RowID, core.PageID) []byte { return k8(3990) },
			func(tr *Tree, m *bufpool.MTR, key []byte) error {
				ok, err := tr.DeleteMTR(m, key)
				if ok {
					return errors.New("DeleteMTR removed a key")
				}
				return err
			}},
	}
	for _, reader := range readers {
		for _, second := range seconds {
			t.Run(reader.name+" then "+second.name, func(t *testing.T) {
				tr, model := tenApart(t, 32)
				first := k8(5)
				a, fits := leafHasRoom(t, tr, first)
				if !fits {
					t.Fatal("the first call's leaf is full")
				}
				key := second.key(t, tr, model, a)
				if leafOf(t, tr, key) == a {
					t.Fatal("both calls land in one leaf")
				}
				m := tr.Pool().Begin()
				if err := tr.PutMTR(m, first, ridOf(5)); err != nil {
					t.Fatal(err)
				}
				fa, err := m.Fetch(a)
				if err != nil {
					t.Fatal(err)
				}
				readerDone := make(chan error, 1)
				go func() { readerDone <- reader.run(tr) }()
				pinsReach(t, fa, 2, readerDone, reader.name)
				err = within(t, "the MTR's "+second.name, func() error { return second.run(tr, m, key) })
				if !errors.Is(err, ErrMTRHoldsLatches) {
					t.Fatalf("the MTR's %s gave %v, want ErrMTRHoldsLatches: the MTR still write-latches leaf %d", second.name, err, a)
				}
				select {
				case err := <-readerDone:
					t.Fatalf("%s returned %v while the MTR write-latched leaf %d", reader.name, err, a)
				default:
				}
				if m.Held() != 1 || len(m.Modified()) != 1 {
					t.Fatalf("after the refusal the MTR holds %d pages and changed %v, want only leaf %d", m.Held(), m.Modified(), a)
				}
				if err := m.Commit(); err != nil {
					t.Fatal(err)
				}
				if err := <-readerDone; err != nil {
					t.Fatalf("%s: %v", reader.name, err)
				}
				model[string(first)] = ridOf(5)
				mustValidate(t, tr)
				checkModel(t, tr, model)
			})
		}
	}
}

func TestTwoCrabbingMTRsThatEachHoldALeafRefuseASecondOperationInsteadOfWaitingOnEachOther(t *testing.T) {
	tr, model := tenApart(t, 32)
	a, b := leafOf(t, tr, k8(5)), leafOf(t, tr, k8(3995))
	if a == b || leafOf(t, tr, k8(15)) != a || leafOf(t, tr, k8(3985)) != b {
		t.Fatal("the keys do not fall in two leaves as the test needs")
	}
	m1, m2 := tr.Pool().Begin(), tr.Pool().Begin()
	if err := tr.PutMTR(m1, k8(5), ridOf(5)); err != nil {
		t.Fatal(err)
	}
	if err := tr.PutMTR(m2, k8(3995), ridOf(3995)); err != nil {
		t.Fatal(err)
	}
	err := within(t, "MTR 1's second PutMTR, into MTR 2's leaf", func() error { return tr.PutMTR(m1, k8(3985), ridOf(3985)) })
	if !errors.Is(err, ErrMTRHoldsLatches) {
		t.Fatalf("MTR 1's second PutMTR gave %v, want ErrMTRHoldsLatches", err)
	}
	err = within(t, "MTR 2's second PutMTR, into MTR 1's leaf", func() error { return tr.PutMTR(m2, k8(15), ridOf(15)) })
	if !errors.Is(err, ErrMTRHoldsLatches) {
		t.Fatalf("MTR 2's second PutMTR gave %v, want ErrMTRHoldsLatches", err)
	}
	if err := m1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := m2.Commit(); err != nil {
		t.Fatal(err)
	}
	model[string(k8(5))] = ridOf(5)
	model[string(k8(3995))] = ridOf(3995)
	mustValidate(t, tr)
	checkModel(t, tr, model)
}

func TestACrabbingMTRKeepsItsOneTreeOperationWhetherItCommitsOrAborts(t *testing.T) {
	for _, commit := range []bool{false, true} {
		tr, src := newTreeIn(t, crab, 16)
		model := map[string]core.RowID{}
		for i := 0; i < 226; i++ {
			mustPut(t, tr, k8(i), ridOf(i))
			model[string(k8(i))] = ridOf(i)
		}
		if err := tr.Pool().FlushAll(); err != nil {
			t.Fatal(err)
		}
		pages := src.Len()
		m := tr.Pool().Begin()
		if err := tr.PutMTR(m, k8(5000), ridOf(5001)); err != nil {
			t.Fatal(err)
		}
		if src.Len() != pages+2 || len(m.Modified()) != 3 {
			t.Fatalf("the PutMTR into the full leaf root allocated %d pages and changed %v, want a root split", src.Len()-pages, m.Modified())
		}
		for _, i := range []int{5001, 7} {
			if err := tr.PutMTR(m, k8(i), ridOf(i+1)); !errors.Is(err, ErrMTRHoldsLatches) {
				t.Fatalf("a second PutMTR in the MTR gave %v, want ErrMTRHoldsLatches", err)
			}
		}
		if ok, err := tr.DeleteMTR(m, k8(3)); ok || !errors.Is(err, ErrMTRHoldsLatches) {
			t.Fatalf("a DeleteMTR after the PutMTR gave %v %v, want ErrMTRHoldsLatches", ok, err)
		}
		if src.Len() != pages+2 || len(m.Modified()) != 3 {
			t.Fatalf("the refused calls allocated %d pages and changed %v", src.Len()-pages-2, m.Modified())
		}
		if commit {
			if err := m.Commit(); err != nil {
				t.Fatal(err)
			}
			model[string(k8(5000))] = ridOf(5001)
		} else if err := m.Abort(); err != nil {
			t.Fatal(err)
		}
		s := mustValidate(t, tr)
		checkModel(t, tr, model)
		if s.Pages() != src.Len() || (!commit && (src.Len() != pages || s.Height != 1)) {
			t.Fatalf("commit %v: the tree owns %d pages, the source %d, height %d", commit, s.Pages(), src.Len(), s.Height)
		}
	}
}

func TestACrabbingMutatorNeverLetsGoOfAPageItsCallerPinned(t *testing.T) {
	for _, op := range []string{"DeleteMTR of a missing key", "PutMTR that splits"} {
		tr, model := tenApart(t, 16)
		key := k8(1)
		if op == "PutMTR that splits" {
			key = keyForAFullLeaf(t, tr, model, 0)
		}
		path := leafPath(t, tr, key)
		m := tr.Pool().Begin()
		frames := map[core.PageID]*bufpool.Frame{}
		for _, id := range path {
			f, err := m.Fetch(id)
			if err != nil {
				t.Fatal(err)
			}
			frames[id] = f
		}
		if op == "PutMTR that splits" {
			if err := tr.PutMTR(m, key, ridOf(4999)); err != nil {
				t.Fatal(err)
			}
			model[string(key)] = ridOf(4999)
		} else if ok, err := tr.DeleteMTR(m, key); ok || err != nil {
			t.Fatalf("DeleteMTR of a missing key = %v %v", ok, err)
		}
		for _, id := range path {
			if !m.Holds(id) {
				t.Fatalf("%s let go of page %d, which its caller pinned", op, id)
			}
		}
		for _, id := range path {
			if f, err := m.Fetch(id); err != nil || f != frames[id] {
				t.Fatalf("%s changed the caller's frame for page %d (%v)", op, id, err)
			}
		}
		if op == "DeleteMTR of a missing key" && (m.Latches() != 0 || m.Held() != len(path)) {
			t.Fatalf("%s left %d latches over %d pages, want the caller's %d pins only", op, m.Latches(), m.Held(), len(path))
		}
		if err := m.Commit(); err != nil {
			t.Fatal(err)
		}
		mustValidate(t, tr)
		checkModel(t, tr, model)
	}
}

func TestAPessimisticPutMTRKeepsOnlyThePagesBelowTheLastSafeNode(t *testing.T) {
	for _, c := range []struct {
		last, held int
		root       bool
	}{{32, 3, false}, {33, 4, true}} {
		d := craftThreeLevels(t, c.last)
		tr, err := OpenWith(newPool(t, d.src, 16, bufpool.LRU, bufpool.WriteBack), d.root, crab)
		if err != nil {
			t.Fatal(err)
		}
		key := append([]byte{'a'}, k8(1<<20)...)
		m := tr.Pool().Begin()
		if err := tr.PutMTR(m, key, ridOf(5)); err != nil {
			t.Fatal(err)
		}
		if m.Held() != c.held || m.Holds(d.root) != c.root {
			t.Fatalf("level-1 node with last key %d: the MTR holds %d pages (root %v), want %d (root %v)",
				c.last, m.Held(), m.Holds(d.root), c.held, c.root)
		}
		if err := m.Commit(); err != nil {
			t.Fatal(err)
		}
		d.model[string(key)] = ridOf(5)
		mustValidate(t, tr)
		checkModel(t, tr, d.model)
	}
}

func TestAPessimisticRetryThatFindsRoomLetsGoOfTheRootBeforeInserting(t *testing.T) {
	tr, _ := newTreeIn(t, crab, 16)
	model := map[string]core.RowID{}
	for i := 0; i < 226; i++ {
		mustPut(t, tr, k8(2*i), ridOf(i))
		model[string(k8(2*i))] = ridOf(i)
	}
	fired := false
	tr.pause = onceAt("pessimistic", func() {
		fired = true
		mustPut(t, tr, k8(3), ridOf(9000))
	})
	m := tr.Pool().Begin()
	if err := tr.PutMTR(m, k8(1), ridOf(9001)); err != nil {
		t.Fatal(err)
	}
	tr.pause = nil
	if !fired {
		t.Fatal("the PutMTR into a full leaf never went pessimistic")
	}
	if m.Held() != 1 || m.Holds(tr.Root()) {
		t.Fatalf("the retry holds %d pages (root %v), want only the leaf", m.Held(), m.Holds(tr.Root()))
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	model[string(k8(3))] = ridOf(9000)
	model[string(k8(1))] = ridOf(9001)
	mustValidate(t, tr)
	checkModel(t, tr, model)
}

func TestAnOptimisticMutatorMTRLetsGoOfTheRootOnceItSeesTheRootSplit(t *testing.T) {
	for _, op := range []string{"PutMTR", "DeleteMTR"} {
		tr, _ := newTreeIn(t, crab, 16)
		model := map[string]core.RowID{}
		for i := 0; i < 100; i++ {
			mustPut(t, tr, k8(2*i), ridOf(i))
			model[string(k8(2*i))] = ridOf(i)
		}
		fired := false
		tr.pause = onceAt("root-leaf", func() {
			fired = true
			for i := 100; i < 400; i++ {
				mustPut(t, tr, k8(2*i), ridOf(i))
				model[string(k8(2*i))] = ridOf(i)
			}
		})
		m := tr.Pool().Begin()
		if op == "PutMTR" {
			if err := tr.PutMTR(m, k8(1), ridOf(7777)); err != nil {
				t.Fatal(err)
			}
			model[string(k8(1))] = ridOf(7777)
		} else {
			if ok, err := tr.DeleteMTR(m, k8(10)); !ok || err != nil {
				t.Fatalf("DeleteMTR = %v %v", ok, err)
			}
			delete(model, string(k8(10)))
		}
		tr.pause = nil
		if !fired {
			t.Fatalf("%s never paused before write-latching the leaf root", op)
		}
		if m.Held() != 1 || m.Holds(tr.Root()) {
			t.Fatalf("%s: the MTR holds %d pages (root %v), want only the leaf", op, m.Held(), m.Holds(tr.Root()))
		}
		if err := m.Commit(); err != nil {
			t.Fatal(err)
		}
		mustValidate(t, tr)
		checkModel(t, tr, model)
	}
}

func TestACrabbingMutatorMTRNeverTakesTheTreeLock(t *testing.T) {
	tr, _ := newTreeIn(t, crab, 16)
	for i := 0; i < 600; i++ {
		mustPut(t, tr, k8(2*i), ridOf(i))
	}
	for _, op := range []string{"PutMTR", "DeleteMTR"} {
		m := tr.Pool().Begin()
		var err error
		if op == "PutMTR" {
			err = tr.PutMTR(m, k8(1), ridOf(1))
		} else {
			_, err = tr.DeleteMTR(m, k8(2))
		}
		if err != nil {
			t.Fatal(err)
		}
		if m.HasLock(&tr.mu) || !treeLockFree(tr) {
			t.Fatalf("a crabbing %s took the coarse tree lock", op)
		}
		if err := m.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	mustValidate(t, tr)
}
