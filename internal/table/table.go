package table

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/scute-db/scutedb/internal/bitmap"
	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/record"
)

const (
	RowIDSize  = heap.RowIDSize
	MaxKeySize = nodepage.MaxKeySize - RowIDSize
)

var (
	ErrNoPool       = errors.New("scutedb/table: no buffer pool")
	ErrBadDef       = errors.New("scutedb/table: invalid table definition")
	ErrUnsupported  = errors.New("scutedb/table: unsupported index kind")
	ErrNotUnique    = errors.New("scutedb/table: the index is not unique, so a key can match many rows")
	ErrBadExpr      = errors.New("scutedb/table: invalid row expression")
	ErrDuplicate    = errors.New("scutedb/table: duplicate key in a unique index")
	ErrNotFound     = fmt.Errorf("scutedb/table: no such row: %w", core.ErrNotFound)
	ErrNoIndex      = errors.New("scutedb/table: no such index")
	ErrBadKey       = errors.New("scutedb/table: key values do not fit the index columns")
	ErrKeyTooLarge  = errors.New("scutedb/table: index key is longer than MaxKeySize")
	ErrDropped      = errors.New("scutedb/table: table was dropped")
	ErrClosed       = errors.New("scutedb/table: table is closed")
	ErrReleased     = errors.New("scutedb/table: the shared hold on the table was already released")
	ErrInconsistent = fmt.Errorf("scutedb/table: an index disagrees with the heap: %w", core.ErrCorrupt)
)

type Ctx struct{}

type Row struct {
	ID     core.RowID
	Header heap.TupleHeader
	Values []record.Value
}

type Stats struct {
	Inserts    uint64
	Updates    uint64
	Deletes    uint64
	Duplicates uint64
	HeapPages  uint64
	IndexPages uint64
}

type index struct {
	def   catalog.IndexDef
	tree  *disktree.Tree
	bits  map[string]*bitmap.Bitmap
	types []record.Type
	pos   []int
	gone  bool
}

type counters struct {
	inserts, updates, deletes, dups, heapPages, indexPages atomic.Uint64
}

type Table struct {
	mu      sync.RWMutex
	pool    *bufpool.Pool
	def     catalog.TableDef
	heap    *heap.Heap
	indexes []*index
	pk      *index
	state   error
	stats   counters
	fault   func(stage string) error
}

func supported(ix catalog.IndexDef) error {
	ok := false
	switch ix.Kind {
	case catalog.BTree:
		ok = ix.Unique || !ix.Primary
	case catalog.Bitmap:
		ok = !ix.Unique && !ix.Primary
	}
	if !ok {
		return fmt.Errorf("%w: index %q is a %s index with unique=%v, primary=%v", ErrUnsupported, ix.Name, ix.Kind, ix.Unique, ix.Primary)
	}
	return nil
}

func newIndex(def catalog.TableDef, ixd catalog.IndexDef) (*index, error) {
	if err := supported(ixd); err != nil {
		return nil, err
	}
	if len(ixd.Columns) == 0 {
		return nil, fmt.Errorf("%w: index %q has no columns", ErrBadDef, ixd.Name)
	}
	cur := def.Current()
	ix := &index{def: ixd, types: make([]record.Type, len(ixd.Columns)), pos: make([]int, len(ixd.Columns))}
	ix.def.Columns = append([]uint16(nil), ixd.Columns...)
	for i, id := range ixd.Columns {
		p := cur.Position(id)
		if p < 0 {
			return nil, fmt.Errorf("%w: index %q uses column id %d, which table %q does not have", ErrBadDef, ixd.Name, id, def.Name)
		}
		ix.pos[i], ix.types[i] = p, cur.Columns[p].Type
	}
	if ixd.Kind == catalog.Bitmap {
		ix.bits = map[string]*bitmap.Bitmap{}
	}
	return ix, nil
}

func (ix *index) isBitmap() bool { return ix.def.Kind == catalog.Bitmap }

func checkDef(def catalog.TableDef) error {
	if len(def.Current().Columns) == 0 {
		return fmt.Errorf("%w: table %q has no columns", ErrBadDef, def.Name)
	}
	if !def.Primary().Primary {
		return fmt.Errorf("%w: table %q has no primary index", ErrBadDef, def.Name)
	}
	for _, ix := range def.Indexes {
		if _, err := newIndex(def, ix); err != nil {
			return err
		}
	}
	return nil
}

func Create(pool *bufpool.Pool, def catalog.TableDef) (*Table, catalog.TableDef, error) {
	if pool == nil {
		return nil, catalog.TableDef{}, ErrNoPool
	}
	def = def.Clone()
	if err := checkDef(def); err != nil {
		return nil, catalog.TableDef{}, err
	}
	t := &Table{pool: pool, def: def}
	h, head, err := newHeap(pool)
	if err != nil {
		return nil, catalog.TableDef{}, fmt.Errorf("scutedb/table: create %q: %w", def.Name, err)
	}
	t.heap, t.def.HeapHead = h, head
	for i := range t.def.Indexes {
		if t.def.Indexes[i].Kind == catalog.Bitmap {
			t.def.Indexes[i].Root = 0
			ix, _ := newIndex(t.def, t.def.Indexes[i])
			t.attach(ix)
			continue
		}
		tree, root, err := newTree(pool)
		if err != nil {
			return nil, catalog.TableDef{}, fmt.Errorf("scutedb/table: create %q: %w", def.Name, errors.Join(err, t.release()))
		}
		t.def.Indexes[i].Root = root
		ix, _ := newIndex(t.def, t.def.Indexes[i])
		ix.tree = tree
		t.attach(ix)
	}
	return t, t.def.Clone(), nil
}

func Open(pool *bufpool.Pool, def catalog.TableDef) (*Table, error) {
	if pool == nil {
		return nil, ErrNoPool
	}
	def = def.Clone()
	if err := checkDef(def); err != nil {
		return nil, err
	}
	if def.HeapHead == 0 {
		return nil, fmt.Errorf("%w: table %q has no heap", ErrBadDef, def.Name)
	}
	t := &Table{pool: pool, def: def}
	h, err := heap.Open(pool, def.HeapHead)
	if err != nil {
		return nil, fmt.Errorf("scutedb/table: open %q: %w", def.Name, err)
	}
	t.heap = h
	var bitmaps []*index
	for _, ixd := range def.Indexes {
		if ixd.Kind == catalog.Bitmap {
			if ixd.Root != 0 {
				return nil, fmt.Errorf("%w: bitmap index %q of table %q has root page %d, but bitmap indexes live in memory", ErrBadDef, ixd.Name, def.Name, ixd.Root)
			}
			ix, _ := newIndex(def, ixd)
			t.attach(ix)
			bitmaps = append(bitmaps, ix)
			continue
		}
		if ixd.Root == 0 {
			return nil, fmt.Errorf("%w: index %q of table %q has no root", ErrBadDef, ixd.Name, def.Name)
		}
		tree, err := disktree.Open(pool, ixd.Root)
		if err != nil {
			return nil, fmt.Errorf("scutedb/table: open index %q of %q: %w", ixd.Name, def.Name, err)
		}
		ix, _ := newIndex(def, ixd)
		ix.tree = tree
		t.attach(ix)
	}
	if err := t.backfill(bitmaps); err != nil {
		return nil, fmt.Errorf("scutedb/table: rebuild the bitmap indexes of %q: %w", def.Name, err)
	}
	return t, nil
}

func (t *Table) usable() error { return t.state }

func (t *Table) Def() catalog.TableDef {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.def.Clone()
}

func (t *Table) Name() string { return t.def.Name }

func (t *Table) ID() uint32 { return t.def.ID }

func (t *Table) Stats() Stats {
	return Stats{
		Inserts:    t.stats.inserts.Load(),
		Updates:    t.stats.updates.Load(),
		Deletes:    t.stats.deletes.Load(),
		Duplicates: t.stats.dups.Load(),
		HeapPages:  t.stats.heapPages.Load(),
		IndexPages: t.stats.indexPages.Load(),
	}
}

func (t *Table) Quiesce() func() {
	t.mu.Lock()
	return t.mu.Unlock
}

func (t *Table) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != nil {
		return nil
	}
	t.state = ErrClosed
	return nil
}

func (t *Table) find(name string) (*index, error) {
	for _, ix := range t.indexes {
		if equalFold(ix.def.Name, name) {
			return ix, nil
		}
	}
	return nil, fmt.Errorf("%w: %q on table %q", ErrNoIndex, name, t.def.Name)
}

func (t *Table) primary() *index { return t.pk }

func (t *Table) attach(ix *index) {
	t.indexes = append(t.indexes, ix)
	if ix.def.Primary {
		t.pk = ix
	}
}

func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if x >= 'A' && x <= 'Z' {
			x += 'a' - 'A'
		}
		if y >= 'A' && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

func (t *Table) resolve(version uint16) (record.Schema, error) { return t.def.SchemaAt(version) }

func (t *Table) decode(rec []byte) ([]record.Value, error) {
	vals, err := record.Decode(t.resolve, t.def.Current(), rec)
	if err != nil {
		return nil, fmt.Errorf("scutedb/table: decode a row of %q: %w", t.def.Name, err)
	}
	return vals, nil
}

func abort(m *bufpool.MTR, err error) error {
	if aerr := m.Abort(); aerr != nil {
		return errors.Join(err, aerr)
	}
	return err
}
