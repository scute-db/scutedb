package faultfs

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"sync"

	"github.com/scute-db/scutedb/internal/fileio"
)

const SectorSize = 512

const MaxSize = 1 << 30

var (
	ErrCrashed    = errors.New("scutedb/faultfs: the power failed; this handle is gone")
	ErrClosed     = errors.New("scutedb/faultfs: file is closed")
	ErrSyncFailed = errors.New("scutedb/faultfs: injected fsync failure")
	ErrInvalid    = errors.New("scutedb/faultfs: invalid argument")
	ErrTooLarge   = errors.New("scutedb/faultfs: the file would pass the fake disk's size limit")
	ErrNoOp       = errors.New("scutedb/faultfs: no such pending operation")
)

var errKilled = fmt.Errorf("%w: the process was killed", ErrClosed)

type Op struct {
	Truncate bool
	Off      int64
	Len      int
	Size     int64
	Evicted  bool
}

type FS struct {
	mu       sync.Mutex
	names    map[string]*inode
	durable  map[string]*inode
	failures map[string]int
	gates    map[string][]*Gate
	syncs    map[string]int
	dirSyncs map[string]int
	epoch    int
	ended    []error
}

var _ fileio.FS = (*FS)(nil)

func New() *FS {
	return &FS{
		names:    map[string]*inode{},
		durable:  map[string]*inode{},
		failures: map[string]int{},
		gates:    map[string][]*Gate{},
		syncs:    map[string]int{},
		dirSyncs: map[string]int{},
	}
}

func key(name string) string { return filepath.Clean(name) }

func fileName(op, name string) (string, error) {
	c := key(name)
	if b := filepath.Base(c); name == "" || b == "." || b == ".." || b == string(filepath.Separator) {
		return "", &fs.PathError{Op: op, Path: name, Err: ErrInvalid}
	}
	return c, nil
}

func (f *FS) Create(name string) (fileio.File, error) {
	n, err := fileName("create", name)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	ino, ok := f.names[n]
	if !ok {
		ino = &inode{name: n}
		f.names[n] = ino
	}
	return f.open(ino), nil
}

func (f *FS) OpenExisting(name string) (fileio.File, error) {
	n, err := fileName("open", name)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	ino, ok := f.names[n]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return f.open(ino), nil
}

func (f *FS) open(ino *inode) *handle { return &handle{fs: f, ino: ino, epoch: f.epoch} }

func (f *FS) Remove(name string) error {
	n, err := fileName("remove", name)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.names[n]; !ok {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
	}
	delete(f.names, n)
	return nil
}

func (f *FS) SyncDir(dir string) error {
	d := key(dir)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dirSyncs[d]++
	for n, ino := range f.names {
		if filepath.Dir(n) == d {
			f.durable[n] = ino
		}
	}
	for n := range f.durable {
		if _, ok := f.names[n]; !ok && filepath.Dir(n) == d {
			delete(f.durable, n)
		}
	}
	return nil
}

func (f *FS) Crash(plan CrashPlan) {
	f.mu.Lock()
	defer f.mu.Unlock()
	names := make([]string, 0, len(f.durable))
	for n := range f.durable {
		names = append(names, n)
	}
	sort.Strings(names)
	f.names = make(map[string]*inode, len(names))
	for _, n := range names {
		ino := f.durable[n]
		ino.base = ino.crashImage(plan)
		ino.cache = clone(ino.base)
		ino.pending = nil
		f.names[n] = ino
	}
	f.end(ErrCrashed)
}

func (f *FS) Restart() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.end(errKilled)
}

func (f *FS) end(reason error) {
	f.ended = append(f.ended, reason)
	f.epoch++
}

func (f *FS) Evict(name string, i int) error {
	n := key(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	ino, ok := f.names[n]
	if !ok {
		return &fs.PathError{Op: "evict", Path: name, Err: fs.ErrNotExist}
	}
	if i < 0 || i >= len(ino.pending) {
		return fmt.Errorf("%w: %s has %d pending, asked to evict number %d", ErrNoOp, n, len(ino.pending), i)
	}
	ino.pending[i].evicted = true
	return nil
}

func (f *FS) Pending(name string) ([]Op, error) {
	n := key(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	ino, ok := f.names[n]
	if !ok {
		return nil, &fs.PathError{Op: "pending", Path: name, Err: fs.ErrNotExist}
	}
	out := make([]Op, len(ino.pending))
	for i, o := range ino.pending {
		if o.trunc {
			out[i] = Op{Truncate: true, Size: o.off, Evicted: o.evicted}
		} else {
			out[i] = Op{Off: o.off, Len: len(o.data), Evicted: o.evicted}
		}
	}
	return out, nil
}

func (f *FS) Durable(name string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ino, ok := f.durable[key(name)]
	if !ok {
		return nil, false
	}
	return ino.durableView(), true
}

func (f *FS) FailSyncs(name string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n <= 0 {
		delete(f.failures, key(name))
		return
	}
	f.failures[key(name)] = n
}

func (f *FS) GateSync(name string) *Gate {
	g := &Gate{waiting: make(chan struct{}), release: make(chan struct{})}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gates[key(name)] = append(f.gates[key(name)], g)
	return g
}

func (f *FS) SyncCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.syncs[key(name)]
}

func (f *FS) DirSyncCount(dir string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dirSyncs[key(dir)]
}
