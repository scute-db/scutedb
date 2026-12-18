package table

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

func (t *Table) Get(ctx *Ctx, pk []record.Value) (Row, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return Row{}, err
	}
	f, err := t.locate(pk)
	if err != nil {
		return Row{}, err
	}
	return f.row(), nil
}

func (t *Table) GetBy(ctx *Ctx, name string, key []record.Value) (Row, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return Row{}, err
	}
	ix, err := t.find(name)
	if err != nil {
		return Row{}, err
	}
	if !ix.def.Unique {
		return Row{}, fmt.Errorf("%w: GetBy needs a unique index, %q is not; use Lookup", ErrNotUnique, ix.def.Name)
	}
	k, err := ix.encode(key)
	if err != nil {
		return Row{}, err
	}
	if k.null {
		return Row{}, ErrNotFound
	}
	f, err := t.fetch(ix, k.prefix)
	if err != nil {
		return Row{}, err
	}
	return f.row(), nil
}

type Iterator struct {
	t    *Table
	ix   *index
	tree *disktree.Iterator
	heap *heap.Iterator
	bits *bitScan
	sel  *selection
	row  Row
	key  []byte
	err  error
	done bool
}

func (t *Table) Scan(ctx *Ctx) (*Iterator, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	hi, err := t.heap.ScanTuples()
	if err != nil {
		return nil, err
	}
	return &Iterator{t: t, heap: hi}, nil
}

func (ix *index) bound(vals []record.Value) ([]byte, error) {
	if len(vals) == 0 {
		return nil, nil
	}
	if len(vals) > len(ix.types) {
		return nil, fmt.Errorf("%w: index %q has %d columns, the bound has %d values", ErrBadKey, ix.def.Name, len(ix.types), len(vals))
	}
	b, err := record.EncodeKey(ix.types[:len(vals)], vals)
	if err != nil {
		return nil, fmt.Errorf("%w: index %q: %w", ErrBadKey, ix.def.Name, err)
	}
	return b, nil
}

func (t *Table) IndexScan(ctx *Ctx, name string, from, to []record.Value) (*Iterator, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	ix, err := t.find(name)
	if err != nil {
		return nil, err
	}
	lo, err := ix.bound(from)
	if err != nil {
		return nil, err
	}
	hi, err := ix.bound(to)
	if err != nil {
		return nil, err
	}
	return t.scanIndex(ix, lo, hi, false), nil
}

func (t *Table) ScanRange(ctx *Ctx, name string, lo, hi []byte) (*Iterator, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	ix, err := t.find(name)
	if err != nil {
		return nil, err
	}
	return t.scanIndex(ix, append([]byte(nil), lo...), append([]byte(nil), hi...), false), nil
}

func (t *Table) scanIndex(ix *index, lo, hi []byte, exact bool) *Iterator {
	if ix.isBitmap() {
		return &Iterator{t: t, ix: ix, bits: &bitScan{lo: lo, hi: hi, exact: exact, cur: string(lo), inValue: exact}}
	}
	return &Iterator{t: t, ix: ix, tree: ix.tree.Scan(lo, hi)}
}

func (t *Table) Lookup(ctx *Ctx, name string, key []record.Value) (*Iterator, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	ix, err := t.find(name)
	if err != nil {
		return nil, err
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("%w: Lookup on index %q needs at least one value", ErrBadKey, ix.def.Name)
	}
	lo, err := ix.bound(key)
	if err != nil {
		return nil, err
	}
	return t.scanIndex(ix, lo, successor(lo), len(key) == len(ix.types)), nil
}

func (it *Iterator) fail(err error) bool {
	it.err, it.done = err, true
	it.row, it.key = Row{}, nil
	return false
}

func (it *Iterator) Next() bool {
	if it.done {
		return false
	}
	it.t.mu.RLock()
	defer it.t.mu.RUnlock()
	if err := it.t.usable(); err != nil {
		return it.fail(err)
	}
	if it.sel != nil {
		return it.nextSelected()
	}
	if it.bits != nil {
		return it.nextBit()
	}
	if it.ix != nil {
		return it.nextEntry()
	}
	if !it.heap.Next() {
		return it.fail(it.heap.Err())
	}
	vals, err := it.t.decode(it.heap.Record())
	if err != nil {
		return it.fail(err)
	}
	it.row = Row{ID: it.heap.RowID(), Header: it.heap.Header(), Values: vals}
	return true
}

func (it *Iterator) nextEntry() bool {
	if it.ix.gone {
		return it.fail(fmt.Errorf("%w: %q was dropped during the scan", ErrNoIndex, it.ix.def.Name))
	}
	for it.tree.Next() {
		key, rid := it.tree.Key(), it.tree.RowID()
		prefix, err := splitEntry(key, rid)
		if err != nil {
			return it.fail(err)
		}
		hdr, rec, err := it.t.heap.ReadTuple(rid)
		if errors.Is(err, heap.ErrNoRow) {
			continue
		}
		if err != nil {
			return it.fail(err)
		}
		vals, err := it.t.decode(rec)
		if err != nil {
			return it.fail(err)
		}
		k, err := it.ix.key(vals)
		if err != nil {
			return it.fail(err)
		}
		if !bytes.Equal(k.prefix, prefix) {
			continue
		}
		it.row, it.key = Row{ID: rid, Header: hdr, Values: vals}, key
		return true
	}
	return it.fail(it.tree.Err())
}

func (it *Iterator) Row() Row    { return it.row }
func (it *Iterator) Key() []byte { return it.key }
func (it *Iterator) Err() error  { return it.err }

func (it *Iterator) Buffered() int {
	switch {
	case it.tree != nil:
		return it.tree.Buffered()
	case it.heap != nil:
		return it.heap.Buffered()
	}
	return 0
}

func (it *Iterator) Close() error {
	it.done = true
	it.row, it.key = Row{}, nil
	if it.tree != nil {
		return it.tree.Close()
	}
	if it.heap != nil {
		return it.heap.Close()
	}
	return nil
}
