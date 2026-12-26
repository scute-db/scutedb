package db

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/table"
)

const DefaultFrames = 1024

var (
	ErrClosed     = errors.New("scutedb/db: database is closed")
	ErrNoCatalog  = fmt.Errorf("scutedb/db: the file has no catalog head page: %w", core.ErrCorrupt)
	ErrBadCatalog = fmt.Errorf("scutedb/db: the stored catalog is damaged: %w", core.ErrCorrupt)
	ErrBroken     = errors.New("scutedb/db: a catalog write failed and could not be undone; reopen the file")
	ErrNotDurable = errors.New("scutedb/db: the change is made, but the checkpoint after it failed")
	ErrMismatch   = fmt.Errorf("scutedb/db: catalog, tables and pages disagree: %w", core.ErrCorrupt)
	ErrPoisoned   = errors.New("scutedb/db: an fsync failed, so nothing since the last good checkpoint can be trusted; reopen the file")
)

type Options struct {
	Frames int
	Policy bufpool.Policy
	FS     fileio.FS
	source func(bufpool.Source) bufpool.Source
}

type parentSyncer interface {
	SyncParent(path string) error
}

func (o Options) fs() fileio.FS {
	if o.FS == nil {
		return fileio.OS
	}
	return o.FS
}

func syncName(fsys fileio.FS, path string) error {
	if ps, ok := fsys.(parentSyncer); ok {
		return ps.SyncParent(path)
	}
	return fsys.SyncDir(filepath.Dir(path))
}

type DB struct {
	mu       sync.RWMutex
	store    *pagestore.Store
	pool     *bufpool.Pool
	cat      *catalog.Catalog
	cs       *catStore
	tables   map[uint32]*table.Table
	orphans  []core.PageID
	closed   bool
	broken   error
	poisoned error
}

func newPool(store *pagestore.Store, opts Options) (*bufpool.Pool, error) {
	frames := opts.Frames
	if frames == 0 {
		frames = DefaultFrames
	}
	var src bufpool.Source = store
	if opts.source != nil {
		src = opts.source(store)
	}
	return bufpool.New(src, bufpool.Options{Frames: frames, Policy: opts.Policy})
}

func Create(path string) (*DB, error) { return CreateWith(path, Options{}) }

func CreateWith(path string, opts Options) (*DB, error) {
	fsys := opts.fs()
	f, err := fsys.Create(path)
	if err != nil {
		return nil, err
	}
	store, err := pagestore.CreateFile(f)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: create %s: %w", path, err), f.Close())
	}
	if err := syncName(fsys, path); err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: create %s: %w", path, err), store.Discard())
	}
	d, err := create(store, opts)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: create %s: %w", path, err), store.Discard())
	}
	return d, nil
}

func create(store *pagestore.Store, opts Options) (*DB, error) {
	pool, err := newPool(store, opts)
	if err != nil {
		return nil, err
	}
	h, head, err := heap.Create(pool)
	if err != nil {
		return nil, err
	}
	if err := store.SetRoot(head); err != nil {
		return nil, err
	}
	d := &DB{store: store, pool: pool, cat: catalog.New(), cs: &catStore{heap: h}, tables: map[uint32]*table.Table{}}
	if err := d.cs.write(d.cat.Encode()); err != nil {
		return nil, err
	}
	if err := d.checkpoint(); err != nil {
		return nil, err
	}
	return d, nil
}

func Open(path string) (*DB, error) { return OpenWith(path, Options{}) }

func OpenWith(path string, opts Options) (*DB, error) {
	fsys := opts.fs()
	f, err := fsys.OpenExisting(path)
	if err != nil {
		return nil, err
	}
	store, err := pagestore.OpenFile(f)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: open %s: %w", path, err), f.Close())
	}
	if err := syncName(fsys, path); err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: open %s: %w", path, err), store.Discard())
	}
	d, err := open(store, opts)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: open %s: %w", path, err), store.Discard())
	}
	return d, nil
}

func open(store *pagestore.Store, opts Options) (*DB, error) {
	head := store.Root()
	if head == pagestore.NoPage {
		return nil, ErrNoCatalog
	}
	pool, err := newPool(store, opts)
	if err != nil {
		return nil, err
	}
	h, err := heap.Open(pool, head)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadCatalog, err)
	}
	cs, err := loadCatalog(h)
	if err != nil {
		return nil, err
	}
	cat, err := catalog.Decode(cs.bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadCatalog, err)
	}
	if err := distinctRoots(head, cat.Tables()); err != nil {
		return nil, err
	}
	d := &DB{store: store, pool: pool, cat: cat, cs: cs, tables: map[uint32]*table.Table{}}
	for _, def := range cat.Tables() {
		t, err := table.Open(pool, def)
		if err != nil {
			return nil, err
		}
		d.tables[def.ID] = t
	}
	return d, nil
}

func distinctRoots(head core.PageID, defs []catalog.TableDef) error {
	seen := map[core.PageID]string{head: "the catalog head"}
	claim := func(id core.PageID, what string) error {
		if prev, dup := seen[id]; dup {
			return fmt.Errorf("%w: page %d is both %s and %s", ErrBadCatalog, id, prev, what)
		}
		seen[id] = what
		return nil
	}
	for _, def := range defs {
		if err := claim(def.HeapHead, "the heap of "+def.Name); err != nil {
			return err
		}
		for _, ix := range def.Indexes {
			if ix.Kind == catalog.Bitmap {
				continue
			}
			if err := claim(ix.Root, "the root of index "+ix.Name+" of "+def.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *DB) usable() error {
	if d.closed {
		return ErrClosed
	}
	if d.poisoned != nil {
		return d.poisoned
	}
	return d.broken
}

func (d *DB) Pool() *bufpool.Pool { return d.pool }

func (d *DB) CatalogHead() core.PageID { return d.cs.heap.Head() }

func (d *DB) CatalogSize() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.cs.bytes)
}

func (d *DB) sorted() []*table.Table {
	out := make([]*table.Table, 0, len(d.tables))
	for _, t := range d.tables {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID() < out[j].ID() })
	return out
}

func (d *DB) lookup(name string) (*table.Table, catalog.TableDef, error) {
	def, err := d.cat.Lookup(name)
	if err != nil {
		return nil, catalog.TableDef{}, err
	}
	t, ok := d.tables[def.ID]
	if !ok {
		return nil, catalog.TableDef{}, fmt.Errorf("%w: table %q is in the catalog but not open", ErrMismatch, name)
	}
	return t, def, nil
}

func (d *DB) Table(name string) (*table.Table, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.usable(); err != nil {
		return nil, err
	}
	t, _, err := d.lookup(name)
	return t, err
}

func (d *DB) Lookup(name string) (catalog.TableDef, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.usable(); err != nil {
		return catalog.TableDef{}, err
	}
	return d.cat.Lookup(name)
}

func (d *DB) Tables() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []string
	for _, t := range d.sorted() {
		out = append(out, t.Name())
	}
	return out
}

func (d *DB) checkpoint() error {
	for _, t := range d.sorted() {
		defer t.Quiesce()()
	}
	if err := d.pool.FlushAll(); err != nil {
		return err
	}
	return d.poison(d.store.Checkpoint())
}

func (d *DB) poison(err error) error {
	if err == nil || !errors.Is(err, pagestore.ErrPoisoned) {
		return err
	}
	d.poisoned = fmt.Errorf("%w: %w", ErrPoisoned, err)
	return d.poisoned
}

func (d *DB) Checkpoint() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.usable(); err != nil {
		return err
	}
	return d.checkpoint()
}

func (d *DB) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	errs := []error{d.reap()}
	for _, t := range d.sorted() {
		errs = append(errs, t.Close())
	}
	if d.poisoned != nil {
		return errors.Join(append(errs, d.poisoned, d.store.Discard())...)
	}
	if d.broken != nil {
		return errors.Join(append(errs, d.broken, d.store.Discard())...)
	}
	if err := d.checkpoint(); err != nil {
		return errors.Join(append(errs, err, d.store.Discard())...)
	}
	return errors.Join(append(errs, d.store.Close())...)
}
