package disktree

import (
	"bytes"
	"fmt"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/index"
)

type Iterator struct {
	t         *Tree
	from, to  []byte
	last      []byte
	keys      [][]byte
	rows      []core.RowID
	pos       int
	key       []byte
	rid       core.RowID
	err       error
	exhausted bool
	done      bool
	cur       core.PageID
}

func (t *Tree) Scan(from, to []byte) *Iterator {
	it := &Iterator{t: t}
	if from != nil {
		it.from = append([]byte{}, from...)
	}
	if to != nil {
		it.to = append([]byte{}, to...)
	}
	return it
}

func (it *Iterator) Next() bool {
	if it.done {
		return false
	}
	for it.pos >= len(it.keys) {
		if it.exhausted {
			it.done = true
			return false
		}
		if err := it.refill(); err != nil {
			it.err = err
			it.done = true
			return false
		}
	}
	it.key, it.rid = it.keys[it.pos], it.rows[it.pos]
	it.pos++
	it.last = it.key
	return true
}

func (it *Iterator) refill() error {
	if it.t.crabbing() {
		return it.refillCrab()
	}
	it.t.mu.RLock()
	defer it.t.mu.RUnlock()
	it.keys, it.rows, it.pos = it.keys[:0], it.rows[:0], 0
	seek, after := it.from, false
	if it.last != nil {
		seek, after = it.last, true
	}
	id, v, err := it.t.descend(nil, seek, nil)
	if err != nil {
		return err
	}
	seen := map[core.PageID]bool{id: true}
	for {
		next := it.copyFrom(v, seek, after)
		if err := it.t.release(v, nil); err != nil {
			return err
		}
		if next == 0 {
			it.exhausted = true
		}
		if len(it.keys) > 0 || it.exhausted {
			return nil
		}
		if v, err = it.step(seen, next); err != nil {
			return err
		}
	}
}

func (it *Iterator) copyFrom(v view, seek []byte, after bool) core.PageID {
	i, found := v.n.Search(seek)
	if found && after {
		i++
	}
	for ; i < v.n.KeyCount(); i++ {
		k := v.n.KeyRef(i)
		if it.to != nil && bytes.Compare(k, it.to) >= 0 {
			it.exhausted = true
			break
		}
		it.keys = append(it.keys, append([]byte(nil), k...))
		it.rows = append(it.rows, v.n.Row(i))
	}
	return v.n.Next()
}

func (it *Iterator) step(seen map[core.PageID]bool, next core.PageID) (view, error) {
	if seen[next] {
		return view{}, fmt.Errorf("%w: the leaf chain loops back to page %d", ErrCorrupt, next)
	}
	seen[next] = true
	it.t.at("move-right")
	v, err := it.t.read(nil, next)
	if err != nil {
		return view{}, err
	}
	if !v.n.Leaf() {
		return view{}, it.t.release(v, fmt.Errorf("%w: leaf chain reaches page %d, which is not a leaf", ErrCorrupt, next))
	}
	return v, nil
}

func (it *Iterator) refillCrab() error {
	it.keys, it.rows, it.pos = it.keys[:0], it.rows[:0], 0
	seek, after := it.from, false
	if it.last != nil {
		seek, after = it.last, true
	}
	id, v, err := it.resume(seek)
	if err != nil {
		return err
	}
	seen := map[core.PageID]bool{id: true}
	for {
		it.cur = v.f.ID()
		next := it.copyFrom(v, seek, after)
		if err := it.t.release(v, nil); err != nil {
			return err
		}
		if len(it.keys) > 0 || it.exhausted {
			return nil
		}
		if next == 0 {
			it.exhausted = true
			return nil
		}
		if v, err = it.step(seen, next); err != nil {
			return err
		}
	}
}

func (it *Iterator) resume(seek []byte) (core.PageID, view, error) {
	if it.cur != 0 {
		it.t.at("refill")
		v, err := it.t.read(nil, it.cur)
		if err != nil {
			return 0, view{}, err
		}
		if v.n.Leaf() {
			return it.cur, v, nil
		}
		if err := it.t.release(v, nil); err != nil {
			return 0, view{}, err
		}
	}
	return it.t.crabDown(seek)
}

func (it *Iterator) Key() []byte       { return it.key }
func (it *Iterator) RowID() core.RowID { return it.rid }
func (it *Iterator) Err() error        { return it.err }
func (it *Iterator) Buffered() int     { return len(it.keys) - it.pos }

func (it *Iterator) Close() error {
	it.done = true
	it.keys, it.rows, it.pos = nil, nil, 0
	return nil
}

var _ index.Iterator = (*Iterator)(nil)
