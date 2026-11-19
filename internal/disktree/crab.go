package disktree

import (
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
)

type traceKind byte

const (
	traceRead    traceKind = 'R'
	traceWrite   traceKind = 'W'
	traceFresh   traceKind = 'N'
	traceUnlatch traceKind = 'U'
	traceDone    traceKind = 'C'
)

type traceEvent struct {
	kind  traceKind
	id    core.PageID
	level int
	leaf  bool
}

func (t *Tree) note(kind traceKind, f *bufpool.Frame) {
	if t.trace == nil {
		return
	}
	e := traceEvent{kind: kind}
	if f != nil {
		p := f.Page()
		e.id = f.ID()
		e.level = int(nodepage.Node{Page: p}.Level())
		e.leaf = p.Kind() == page.KindBTreeLeaf
	}
	t.trace(e)
}

func (t *Tree) finish(err error) error {
	t.note(traceDone, nil)
	return err
}

func both(err, other error) error {
	if err == nil {
		return other
	}
	if other == nil {
		return err
	}
	return errors.Join(err, other)
}

func misplaced(id core.PageID, got, parent uint16) error {
	return fmt.Errorf("%w: page %d is at level %d under a level-%d node", ErrCorrupt, id, got, parent)
}

func selfLoop(id core.PageID) error {
	return fmt.Errorf("%w: page %d points at itself", ErrCorrupt, id)
}

func safe(n nodepage.Node, key []byte) bool {
	if !n.Leaf() {
		return n.FreeSpace() >= n.EntrySize(nodepage.MaxKeySize)
	}
	if _, found := n.Search(key); found {
		return true
	}
	return n.Fits(len(key))
}

func (t *Tree) hop(m *bufpool.MTR, v view, key []byte) (view, error) {
	id, level := v.f.ID(), v.n.Level()
	child := v.n.Child(v.n.ChildIndex(key))
	if child == id {
		return view{}, t.release(v, selfLoop(id))
	}
	c, err := t.read(m, child)
	if err != nil {
		return view{}, t.release(v, err)
	}
	if err := t.release(v, nil); err != nil {
		return view{}, t.release(c, err)
	}
	if c.n.Level() != level-1 {
		return view{}, t.release(c, misplaced(child, c.n.Level(), level))
	}
	return c, nil
}

func (t *Tree) crabDown(key []byte) (core.PageID, view, error) {
	v, err := t.read(nil, t.root)
	if err != nil {
		return 0, view{}, err
	}
	for !v.n.Leaf() {
		if v, err = t.hop(nil, v, key); err != nil {
			return 0, view{}, err
		}
	}
	return v.f.ID(), v, nil
}

func (t *Tree) getCrab(key []byte) (core.RowID, bool, error) {
	_, v, err := t.crabDown(key)
	if err != nil {
		return core.RowID{}, false, err
	}
	var rid core.RowID
	i, found := v.n.Search(key)
	if found {
		rid = v.n.Row(i)
	}
	return rid, found, t.release(v, nil)
}

func (t *Tree) wlatch(m *bufpool.MTR, id core.PageID) (*bufpool.Frame, nodepage.Node, bool, error) {
	pinned := m.Holds(id)
	f, err := m.Fetch(id)
	if err != nil {
		return nil, nodepage.Node{}, pinned, err
	}
	if err := m.WLatch(f); err != nil {
		return nil, nodepage.Node{}, pinned, err
	}
	t.note(traceWrite, f)
	n, err := check(f, id)
	return f, n, pinned, err
}

func (t *Tree) letGo(m *bufpool.MTR, f *bufpool.Frame, pinned bool) error {
	t.note(traceUnlatch, f)
	if pinned {
		return m.Unlatch(f)
	}
	return m.Release(f)
}

func unlatched(m *bufpool.MTR) error {
	if n := m.Latches(); n > 0 {
		return fmt.Errorf("%w (latched pages: %d)", ErrMTRHoldsLatches, n)
	}
	return nil
}

func (t *Tree) crabLeaf(m *bufpool.MTR, key []byte) (*bufpool.Frame, nodepage.Node, bool, error) {
	for {
		v, err := t.read(m, t.root)
		if err != nil {
			return nil, nodepage.Node{}, false, err
		}
		if !v.n.Leaf() {
			return t.crabToLeaf(m, key, v)
		}
		if err := t.release(v, nil); err != nil {
			return nil, nodepage.Node{}, false, err
		}
		t.at("root-leaf")
		f, n, pinned, err := t.wlatch(m, t.root)
		if err != nil || n.Leaf() {
			return f, n, pinned, err
		}
		if err := t.letGo(m, f, pinned); err != nil {
			return nil, nodepage.Node{}, false, err
		}
	}
}

func (t *Tree) crabToLeaf(m *bufpool.MTR, key []byte, v view) (*bufpool.Frame, nodepage.Node, bool, error) {
	var err error
	for v.n.Level() > 1 {
		if v, err = t.hop(m, v, key); err != nil {
			return nil, nodepage.Node{}, false, err
		}
	}
	id := v.f.ID()
	child := v.n.Child(v.n.ChildIndex(key))
	if child == id {
		return nil, nodepage.Node{}, false, t.release(v, selfLoop(id))
	}
	f, n, pinned, err := t.wlatch(m, child)
	err = both(err, t.release(v, nil))
	if err == nil && n.Level() != 0 {
		err = misplaced(child, n.Level(), 1)
	}
	return f, n, pinned, err
}

func (t *Tree) putCrab(m *bufpool.MTR, key []byte, rid core.RowID) error {
	f, n, pinned, err := t.crabLeaf(m, key)
	if err != nil {
		return err
	}
	i, found := n.Search(key)
	if found {
		return n.SetRow(i, rid)
	}
	if n.Fits(len(key)) {
		return n.InsertLeaf(i, key, rid)
	}
	if err := t.letGo(m, f, pinned); err != nil {
		return err
	}
	return t.pessimistic(m, key, rid)
}

type grip struct {
	f      *bufpool.Frame
	pinned bool
}

func (t *Tree) letGoAll(m *bufpool.MTR, grips []grip) error {
	var err error
	for _, g := range grips {
		err = both(err, t.letGo(m, g.f, g.pinned))
	}
	return err
}

func (t *Tree) pessimistic(m *bufpool.MTR, key []byte, rid core.RowID) error {
	t.at("pessimistic")
	id := t.root
	f, n, pinned, err := t.wlatch(m, id)
	if err != nil {
		return err
	}
	var above []grip
	var path []step
	for {
		if safe(n, key) {
			if err := t.letGoAll(m, above); err != nil {
				return err
			}
			above, path = above[:0], path[:0]
		}
		if n.Leaf() {
			break
		}
		i := n.ChildIndex(key)
		child, level := n.Child(i), n.Level()
		if child == id {
			return selfLoop(id)
		}
		above = append(above, grip{f: f, pinned: pinned})
		path = append(path, step{id: id, index: i})
		if f, n, pinned, err = t.wlatch(m, child); err != nil {
			return err
		}
		if n.Level() != level-1 {
			return misplaced(child, n.Level(), level)
		}
		id = child
	}
	i, found := n.Search(key)
	if found {
		return n.SetRow(i, rid)
	}
	if n.Fits(len(key)) {
		return n.InsertLeaf(i, key, rid)
	}
	full := readImage(n)
	full.insert(i, entry{key: append([]byte(nil), key...), rid: rid})
	return t.split(m, path, full)
}

func (t *Tree) deleteCrab(m *bufpool.MTR, key []byte) (bool, error) {
	f, n, pinned, err := t.crabLeaf(m, key)
	if err != nil {
		return false, err
	}
	i, found := n.Search(key)
	if !found {
		return false, t.letGo(m, f, pinned)
	}
	return true, n.Remove(i)
}
