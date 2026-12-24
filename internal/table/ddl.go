package table

import (
	"errors"
	"fmt"
	"sort"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
)

func heapPages(h *heap.Heap) ([]core.PageID, error) {
	var out []core.PageID
	seen := map[core.PageID]bool{}
	for id := h.Head(); id != 0; {
		if seen[id] {
			return nil, fmt.Errorf("%w: heap page %d is reached twice", ErrInconsistent, id)
		}
		seen[id] = true
		img, err := h.PageImage(id)
		if err != nil {
			return nil, err
		}
		info, err := heap.Inspect(img)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
		id = info.Next
	}
	return out, nil
}

func readNode(pool *bufpool.Pool, id core.PageID) (nodepage.Node, error) {
	f, err := pool.Fetch(id)
	if err != nil {
		return nodepage.Node{}, err
	}
	pool.RLatch(f)
	img := append(page.Page(nil), f.Page()...)
	pool.RUnlatch(f)
	if err := pool.Unpin(f, false); err != nil {
		return nodepage.Node{}, err
	}
	n, err := nodepage.Load(img)
	if err != nil {
		return nodepage.Node{}, fmt.Errorf("%w: tree page %d: %w", ErrInconsistent, id, err)
	}
	return n, nil
}

func treePages(pool *bufpool.Pool, root core.PageID) ([]core.PageID, error) {
	out := []core.PageID{root}
	seen := map[core.PageID]bool{root: true}
	for i := 0; i < len(out); i++ {
		n, err := readNode(pool, out[i])
		if err != nil {
			return nil, err
		}
		for c := 0; c < n.ChildCount(); c++ {
			id := n.Child(c)
			if seen[id] {
				return nil, fmt.Errorf("%w: tree page %d is reached twice", ErrInconsistent, id)
			}
			seen[id] = true
			out = append(out, id)
		}
	}
	return out, nil
}

func (t *Table) pages() ([]core.PageID, error) {
	out, err := heapPages(t.heap)
	if err != nil {
		return nil, err
	}
	for _, ix := range t.indexes {
		if ix.isBitmap() {
			continue
		}
		ids, err := treePages(t.pool, ix.def.Root)
		if err != nil {
			return nil, err
		}
		out = append(out, ids...)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func (t *Table) Pages() ([]core.PageID, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	return t.pages()
}

type FreeError struct {
	Pages []core.PageID
	Err   error
}

func (e *FreeError) Error() string {
	return fmt.Sprintf("scutedb/table: %d pages could not be freed: %v", len(e.Pages), e.Err)
}

func (e *FreeError) Unwrap() error { return e.Err }

func (t *Table) IndexPages(name string) ([]core.PageID, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	ix, err := t.find(name)
	if err != nil {
		return nil, err
	}
	if ix.isBitmap() {
		return nil, nil
	}
	return treePages(t.pool, ix.def.Root)
}

func FreePage(pool *bufpool.Pool, id core.PageID) error {
	m := pool.Begin()
	if err := m.Free(id); err != nil {
		return abort(m, err)
	}
	return m.Commit()
}

func freeAll(pool *bufpool.Pool, ids []core.PageID) error {
	var failed []core.PageID
	var errs []error
	for _, id := range ids {
		if err := FreePage(pool, id); err != nil {
			failed, errs = append(failed, id), append(errs, err)
		}
	}
	if len(failed) == 0 {
		return nil
	}
	return &FreeError{Pages: failed, Err: errors.Join(errs...)}
}

func newTree(pool *bufpool.Pool) (*disktree.Tree, core.PageID, error) {
	m := pool.Begin()
	tree, root, err := disktree.CreateMTR(m)
	if err != nil {
		return nil, 0, abort(m, err)
	}
	if err := m.Commit(); err != nil {
		return nil, 0, errors.Join(err, freeAll(pool, []core.PageID{root}))
	}
	return tree, root, nil
}

func newHeap(pool *bufpool.Pool) (*heap.Heap, core.PageID, error) {
	m := pool.Begin()
	h, head, err := heap.CreateMTR(m)
	if err != nil {
		return nil, 0, abort(m, err)
	}
	if err := m.Commit(); err != nil {
		return nil, 0, errors.Join(err, freeAll(pool, []core.PageID{head}))
	}
	return h, head, nil
}

func (t *Table) release() error {
	ids, err := t.pages()
	if err != nil {
		return err
	}
	return freeAll(t.pool, ids)
}

func (t *Table) Drop() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.usable(); err != nil {
		return err
	}
	t.state = ErrDropped
	for _, ix := range t.indexes {
		ix.gone = true
		ix.bits = nil
	}
	return t.release()
}

func (t *Table) AddIndex(ctx *Ctx, ixd catalog.IndexDef) (catalog.IndexDef, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.usable(); err != nil {
		return catalog.IndexDef{}, err
	}
	if _, err := t.find(ixd.Name); err == nil {
		return catalog.IndexDef{}, fmt.Errorf("%w: index %q on table %q", catalog.ErrDuplicateName, ixd.Name, t.def.Name)
	}
	if ixd.Primary {
		return catalog.IndexDef{}, fmt.Errorf("%w: table %q already has its primary index", ErrBadDef, t.def.Name)
	}
	ix, err := newIndex(t.def, ixd)
	if err != nil {
		return catalog.IndexDef{}, err
	}
	if ix.isBitmap() {
		ix.def.Root = 0
		if err := t.backfill([]*index{ix}); err != nil {
			return catalog.IndexDef{}, err
		}
	} else if err := t.addTree(ix); err != nil {
		return catalog.IndexDef{}, err
	}
	t.attach(ix)
	t.def.Indexes = append(t.def.Indexes, ix.def)
	out := ix.def
	out.Columns = append([]uint16(nil), ix.def.Columns...)
	return out, nil
}

func (t *Table) addTree(ix *index) error {
	tree, root, err := newTree(t.pool)
	if err != nil {
		return err
	}
	ix.tree, ix.def.Root = tree, root
	if err := t.backfill([]*index{ix}); err != nil {
		if ids, perr := treePages(t.pool, root); perr != nil {
			err = errors.Join(err, perr)
		} else {
			err = errors.Join(err, freeAll(t.pool, ids))
		}
		return err
	}
	return nil
}

func (t *Table) backfill(ixs []*index) error {
	if len(ixs) == 0 {
		return nil
	}
	it, err := t.heap.Scan()
	if err != nil {
		return err
	}
	defer it.Close()
	for it.Next() {
		vals, err := t.decode(it.Record())
		if err != nil {
			return err
		}
		keys, err := keysOf(ixs, vals)
		if err != nil {
			return err
		}
		for i, ix := range ixs {
			if !ix.def.Unique || keys[i].null {
				continue
			}
			rid, found, err := ix.probe(keys[i].prefix)
			if err != nil {
				return err
			}
			if found {
				t.stats.dups.Add(1)
				return fmt.Errorf("%w: rows %v and %v of table %q share a key of index %q", ErrDuplicate, rid, it.RowID(), t.def.Name, ix.def.Name)
			}
		}
		if err := t.maintain(ixs, it.RowID(), nil, keys); err != nil {
			return err
		}
	}
	return it.Err()
}

func (t *Table) DropIndex(ctx *Ctx, name string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.usable(); err != nil {
		return err
	}
	ix, err := t.find(name)
	if err != nil {
		return err
	}
	if ix.def.Primary {
		return fmt.Errorf("%w: table %q", catalog.ErrPrimaryIndex, t.def.Name)
	}
	ix.gone = true
	for i, x := range t.indexes {
		if x == ix {
			t.indexes = append(t.indexes[:i:i], t.indexes[i+1:]...)
			t.def.Indexes = append(t.def.Indexes[:i:i], t.def.Indexes[i+1:]...)
			break
		}
	}
	if ix.isBitmap() {
		ix.bits = nil
		return nil
	}
	ids, err := treePages(t.pool, ix.def.Root)
	if err != nil {
		return err
	}
	return freeAll(t.pool, ids)
}
