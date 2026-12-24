package db

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"sync"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/recovery"
	"github.com/scute-db/scutedb/internal/table"
	"github.com/scute-db/scutedb/internal/wal"
)

const (
	DefaultFrames = 1024
	LogSuffix     = ".wal"
)

var (
	ErrClosed     = errors.New("scutedb/db: database is closed")
	ErrNoCatalog  = fmt.Errorf("scutedb/db: the file has no catalog head page: %w", core.ErrCorrupt)
	ErrBadCatalog = fmt.Errorf("scutedb/db: the stored catalog is damaged: %w", core.ErrCorrupt)
	ErrBroken     = errors.New("scutedb/db: a catalog write failed and could not be undone; reopen the file")
	ErrNotDurable = errors.New("scutedb/db: the change is made, but the checkpoint after it failed")
	ErrMismatch   = fmt.Errorf("scutedb/db: catalog, tables and pages disagree: %w", core.ErrCorrupt)
	ErrPoisoned   = errors.New("scutedb/db: an fsync failed, so nothing since the last good checkpoint can be trusted; reopen the file")
	ErrNoLog      = errors.New("scutedb/db: the data file is there but its log file is missing")
	ErrLeaked     = fmt.Errorf("scutedb/db: pages are allocated that no table, index or catalog owns: %w", ErrMismatch)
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

type byPath struct {
	fileio.FS
	ps   parentSyncer
	path string
}

func (b byPath) SyncDir(string) error { return b.ps.SyncParent(b.path) }

func (o Options) fs(path string) fileio.FS {
	fsys := o.FS
	if fsys == nil {
		fsys = fileio.OS
	}
	if ps, ok := fsys.(parentSyncer); ok {
		return byPath{FS: fsys, ps: ps, path: path}
	}
	return fsys
}

func (o Options) recovery() recovery.Options {
	frames := o.Frames
	if frames == 0 {
		frames = DefaultFrames
	}
	return recovery.Options{Pool: bufpool.Options{Frames: frames, Policy: o.Policy}, Source: o.source}
}

func LogPath(path string) string { return path + LogSuffix }

type DB struct {
	mu       sync.RWMutex
	s        *recovery.Store
	store    *pagestore.Store
	pool     *bufpool.Pool
	log      *wal.Log
	report   recovery.Report
	cat      *catalog.Catalog
	cs       *catStore
	tables   map[uint32]*table.Table
	orphans  []core.PageID
	closed   bool
	broken   error
	poisoned error
}

func newDB(s *recovery.Store, cat *catalog.Catalog, cs *catStore) *DB {
	return &DB{s: s, store: s.Pages, pool: s.Pool, log: s.Log, cat: cat, cs: cs, tables: map[uint32]*table.Table{}}
}

func Create(path string) (*DB, error) { return CreateWith(path, Options{}) }

func CreateWith(path string, opts Options) (*DB, error) {
	s, err := recovery.CreateWith(opts.fs(path), path, LogPath(path), opts.recovery())
	if err != nil {
		return nil, fmt.Errorf("scutedb/db: create %s: %w", path, err)
	}
	d, err := create(s)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: create %s: %w", path, err), s.Discard())
	}
	return d, nil
}

func create(s *recovery.Store) (*DB, error) {
	h, head, err := heap.Create(s.Pool)
	if err != nil {
		return nil, err
	}
	if err := s.Pages.SetRoot(head); err != nil {
		return nil, err
	}
	d := newDB(s, catalog.New(), &catStore{heap: h})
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
	fsys := opts.fs(path)
	s, rep, err := recovery.OpenWith(fsys, path, LogPath(path), opts.recovery())
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if f, perr := fsys.OpenExisting(path); perr == nil {
				err = errors.Join(fmt.Errorf("%w: %w", ErrNoLog, err), f.Close())
			}
		}
		return nil, fmt.Errorf("scutedb/db: open %s: %w", path, err)
	}
	if err := fsys.SyncDir(filepath.Dir(path)); err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: open %s: %w", path, err), s.Discard())
	}
	d, err := open(s)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("scutedb/db: open %s: %w", path, err), s.Discard())
	}
	d.report = rep
	return d, nil
}

func open(s *recovery.Store) (*DB, error) {
	head := s.Pages.Root()
	if head == pagestore.NoPage {
		return nil, ErrNoCatalog
	}
	h, err := heap.Open(s.Pool, head)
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
	d := newDB(s, cat, cs)
	for _, def := range cat.Tables() {
		t, err := table.Open(s.Pool, def)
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

func (d *DB) Log() *wal.Log { return d.log }

func (d *DB) Recovery() recovery.Report { return d.report }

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
	_, err := d.s.Checkpoint()
	if err == nil {
		err = d.store.Checkpoint()
	}
	return d.poison(err)
}

func (d *DB) poison(err error) error {
	if err == nil || !(errors.Is(err, pagestore.ErrPoisoned) || errors.Is(err, wal.ErrPoisoned)) {
		return err
	}
	if d.poisoned == nil {
		d.poisoned = fmt.Errorf("%w: %w", ErrPoisoned, err)
	}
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

func (d *DB) commit(tx *Tx) error {
	d.mu.RLock()
	err := d.usable()
	if err == nil {
		err = d.log.FlushAll()
	}
	if err == nil && tx.done.Swap(true) {
		err = ErrTxDone
	}
	d.mu.RUnlock()
	if err == nil || !errors.Is(err, wal.ErrPoisoned) {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.poison(err)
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
		return errors.Join(append(errs, d.poisoned, d.s.Discard())...)
	}
	if d.broken != nil {
		return errors.Join(append(errs, d.broken, d.s.Discard())...)
	}
	return errors.Join(append(errs, d.poison(d.s.Close()))...)
}
