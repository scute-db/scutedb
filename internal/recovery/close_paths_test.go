package recovery

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/wal"
)

var (
	errExtra3Close = errors.New("extra3: the file refused to close")
	errExtra3Sync  = errors.New("extra3: the fsync failed")
)

type extra3FS struct {
	*faultfs.FS
	mu       sync.Mutex
	open     map[string]int
	syncs    map[string]int
	refuse   string
	failFile string
	failAt   int
	failed   bool
}

func newExtra3FS() *extra3FS {
	return &extra3FS{FS: faultfs.New(), open: map[string]int{}, syncs: map[string]int{}, failAt: -1}
}

func (x *extra3FS) Create(name string) (fileio.File, error) {
	f, err := x.FS.Create(name)
	if err != nil {
		return nil, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.open[name]++
	return &extra3File{File: f, fs: x, name: name}, nil
}

func (x *extra3FS) stillOpen() map[string]int {
	x.mu.Lock()
	defer x.mu.Unlock()
	out := map[string]int{}
	for name, n := range x.open {
		if n != 0 {
			out[name] = n
		}
	}
	return out
}

func (x *extra3FS) refuseClose(name string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.refuse = name
}

func (x *extra3FS) didFail() bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.failed
}

type extra3File struct {
	fileio.File
	fs   *extra3FS
	name string
	once sync.Once
}

func (f *extra3File) Close() error {
	f.once.Do(func() {
		f.fs.mu.Lock()
		defer f.fs.mu.Unlock()
		f.fs.open[f.name]--
	})
	err := f.File.Close()
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.refuse == f.name {
		return errors.Join(fmt.Errorf("%w: %s", errExtra3Close, f.name), err)
	}
	return err
}

func (f *extra3File) sync(real func() error) error {
	f.fs.mu.Lock()
	n := f.fs.syncs[f.name]
	f.fs.syncs[f.name] = n + 1
	fail := f.fs.failFile == f.name && f.fs.failAt == n
	if fail {
		f.fs.failed = true
	}
	f.fs.mu.Unlock()
	if fail {
		return fmt.Errorf("%w: %s fsync %d", errExtra3Sync, f.name, n)
	}
	return real()
}

func (f *extra3File) Sync() error     { return f.sync(f.File.Sync) }
func (f *extra3File) Datasync() error { return f.sync(f.File.Datasync) }

func TestDiscardReportsTheCloseErrorOfWhicheverOneFileDidNotClose(t *testing.T) {
	for _, name := range []string{logName, dataName} {
		t.Run(name, func(t *testing.T) {
			d := newExtra3FS()
			s, err := Create(d, dataName, logName, opts(8))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			newPageWith(t, s, 5)
			d.refuseClose(name)
			if err := s.Discard(); !errors.Is(err, errExtra3Close) {
				t.Fatalf("only %s refused to close, yet Discard returned %v", name, err)
			}
			if left := d.stillOpen(); len(left) != 0 {
				t.Fatalf("Discard left files open: %v", left)
			}
			if err := s.Discard(); !errors.Is(err, ErrClosed) {
				t.Fatalf("a second Discard returned %v", err)
			}
		})
	}
}

func TestDiscardOfAStoreWhoseFilesBothCloseReportsNothing(t *testing.T) {
	d := newExtra3FS()
	s, err := Create(d, dataName, logName, opts(8))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := s.Discard(); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if left := d.stillOpen(); len(left) != 0 {
		t.Fatalf("Discard left files open: %v", left)
	}
}

func TestACreateThatFailsAtAnyOneFsyncLeavesNoFileOpen(t *testing.T) {
	failures := map[string]int{}
	for _, name := range []string{dataName, logName} {
		for at := 0; ; at++ {
			d := newExtra3FS()
			d.failFile, d.failAt = name, at
			s, err := Create(d, dataName, logName, opts(8))
			if !d.didFail() {
				if err != nil {
					t.Fatalf("Create with no failing fsync returned %v", err)
				}
				d.mu.Lock()
				d.failAt = -1
				d.mu.Unlock()
				if err := s.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				break
			}
			if err == nil || s != nil {
				t.Fatalf("fsync %d of %s failed, yet Create returned %v, %v", at, name, s, err)
			}
			if !errors.Is(err, errExtra3Sync) {
				t.Fatalf("fsync %d of %s failed, Create returned another error: %v", at, name, err)
			}
			if left := d.stillOpen(); len(left) != 0 {
				t.Fatalf("Create that failed at fsync %d of %s left files open: %v", at, name, left)
			}
			failures[name]++
		}
	}
	if failures[dataName] < 3 || failures[logName] < 3 {
		t.Fatalf("Create made too few fsyncs to reach both checkpoints: %v", failures)
	}
}

func TestACreateWhoseLastDataFileCheckpointFailsClosesBothFiles(t *testing.T) {
	probe := newExtra3FS()
	s, err := Create(probe, dataName, logName, opts(8))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	probe.mu.Lock()
	last := probe.syncs[dataName] - 1
	logSyncs := probe.syncs[logName]
	probe.mu.Unlock()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d := newExtra3FS()
	d.failFile, d.failAt = dataName, last
	s, err = Create(d, dataName, logName, opts(8))
	if !errors.Is(err, errExtra3Sync) || s != nil {
		t.Fatalf("Create = %v, %v, want no store and the fsync error", s, err)
	}
	d.mu.Lock()
	got := d.syncs[logName]
	d.mu.Unlock()
	if got != logSyncs {
		t.Fatalf("the log was fsynced %d times before the last data fsync, want %d: the failure was not in the final step", got, logSyncs)
	}
	if left := d.stillOpen(); len(left) != 0 {
		t.Fatalf("the failed Create left files open: %v", left)
	}
	l, err := wal.Open(d.FS, logName)
	if err != nil {
		t.Fatalf("the log left behind does not open: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close the log left behind: %v", err)
	}
}
