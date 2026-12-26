package db

import (
	"errors"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

const diskName = "data.db"

var errDirSync = errors.New("injected directory sync failure")

type countedFS struct {
	*faultfs.FS
	mu       sync.Mutex
	open     int
	created  []string
	opened   []string
	dirs     []string
	failDirs int
}

type countedFile struct {
	fileio.File
	fs     *countedFS
	closed bool
}

func (c *countedFS) hand(f fileio.File) fileio.File {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.open++
	return &countedFile{File: f, fs: c}
}

func (c *countedFS) Create(name string) (fileio.File, error) {
	f, err := c.FS.Create(name)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.created = append(c.created, name)
	c.mu.Unlock()
	return c.hand(f), nil
}

func (c *countedFS) OpenExisting(name string) (fileio.File, error) {
	f, err := c.FS.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.opened = append(c.opened, name)
	c.mu.Unlock()
	return c.hand(f), nil
}

func (c *countedFS) SyncDir(dir string) error {
	c.mu.Lock()
	c.dirs = append(c.dirs, dir)
	fail := c.failDirs > 0
	if fail {
		c.failDirs--
	}
	c.mu.Unlock()
	if fail {
		return errDirSync
	}
	return c.FS.SyncDir(dir)
}

func (c *countedFS) handles() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.open
}

func (f *countedFile) Close() error {
	f.fs.mu.Lock()
	if !f.closed {
		f.closed = true
		f.fs.open--
	}
	f.fs.mu.Unlock()
	return f.File.Close()
}

type disk struct {
	fs   *countedFS
	opts Options
}

func newDisk(frames int) *disk {
	fs := &countedFS{FS: faultfs.New()}
	return &disk{fs: fs, opts: Options{Frames: frames, FS: fs}}
}

func (k *disk) create(t testing.TB) *DB {
	t.Helper()
	d, err := CreateWith(diskName, k.opts)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func (k *disk) open(t testing.TB) *DB {
	t.Helper()
	d, err := OpenWith(diskName, k.opts)
	if err != nil {
		t.Fatalf("the database does not reopen: %v", err)
	}
	return d
}

func (k *disk) seeded(t testing.TB, rows int64) *DB {
	t.Helper()
	d := k.create(t)
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	if err := killInsert(d, 0, rows); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	return d
}

func (k *disk) pending(t testing.TB) []faultfs.Op {
	t.Helper()
	ops, err := k.fs.Pending(diskName)
	if err != nil {
		t.Fatal(err)
	}
	return ops
}

func (k *disk) pendingLog(t testing.TB) []faultfs.Op {
	t.Helper()
	ops, err := k.fs.Pending(LogPath(diskName))
	if err != nil {
		t.Fatal(err)
	}
	return ops
}

func (k *disk) cache(t testing.TB) []byte {
	t.Helper()
	f, err := k.fs.FS.OpenExisting(diskName)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, size)
	if n, err := f.ReadAt(b, 0); int64(n) != size {
		t.Fatal(err)
	}
	return b
}

func (k *disk) onDisk(t testing.TB) []byte {
	t.Helper()
	b, ok := k.fs.Durable(diskName)
	if !ok {
		t.Fatal("the file's name is not on the disk")
	}
	return b
}

func stole(d *DB, since uint64) bool {
	st := d.Pool().Stats()
	return st.Evictions != 0 || st.Writes != since
}
