package recovery

import (
	"errors"
	"io/fs"
	"path/filepath"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

var errReopenDir = errors.New("the directory could not be synced")

type reopenFS struct {
	*faultfs.FS
	mu      sync.Mutex
	open    map[string]int
	failDir string
}

func newReopenFS() *reopenFS { return &reopenFS{FS: faultfs.New(), open: map[string]int{}} }

func (r *reopenFS) track(name string, f fileio.File, err error) (fileio.File, error) {
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.open[name]++
	return &reopenFile{File: f, fs: r, name: name}, nil
}

func (r *reopenFS) Create(name string) (fileio.File, error) {
	f, err := r.FS.Create(name)
	return r.track(name, f, err)
}

func (r *reopenFS) OpenExisting(name string) (fileio.File, error) {
	f, err := r.FS.OpenExisting(name)
	return r.track(name, f, err)
}

func (r *reopenFS) SyncDir(dir string) error {
	if r.failDir != "" && filepath.Clean(dir) == r.failDir {
		return errReopenDir
	}
	return r.FS.SyncDir(dir)
}

func (r *reopenFS) stillOpen() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int{}
	for name, n := range r.open {
		if n != 0 {
			out[name] = n
		}
	}
	return out
}

type reopenFile struct {
	fileio.File
	fs   *reopenFS
	name string
	once sync.Once
}

func (f *reopenFile) Close() error {
	f.once.Do(func() {
		f.fs.mu.Lock()
		defer f.fs.mu.Unlock()
		f.fs.open[f.name]--
	})
	return f.File.Close()
}

func TestCreateMakesTheDataFilesNameDurableEvenWhenTheLogLivesInAnotherDirectory(t *testing.T) {
	data, log := filepath.Join("db", "data.db"), filepath.Join("logs", "wal")
	d := faultfs.New()
	s, err := Create(d, data, log, opts(8))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	d.Crash(faultfs.KeepNone())
	s.Discard()
	s, _, err = Open(d, data, log, opts(8))
	if err != nil {
		t.Fatalf("Open after a power cut right after Create = %v, want the new database", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestCreateFailsAndLeavesNothingOpenWhenTheDataDirectoryCannotBeSynced(t *testing.T) {
	data, log := filepath.Join("db", "data.db"), filepath.Join("logs", "wal")
	d := newReopenFS()
	d.failDir = "db"
	s, err := Create(d, data, log, opts(8))
	if !errors.Is(err, errReopenDir) || s != nil {
		t.Fatalf("Create = %v, %v, want no store and the directory sync error", s, err)
	}
	if left := d.stillOpen(); len(left) != 0 {
		t.Fatalf("the failed Create left files open: %v", left)
	}
	if _, err := d.FS.OpenExisting(log); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the failed Create went on to make a log: %v", err)
	}
}

func TestAFailedOpenOrCreateClosesEveryFileItOpened(t *testing.T) {
	cases := []struct {
		name string
		call func(t *testing.T, d *reopenFS) error
		want error
	}{
		{"Open whose recovery refuses the log", func(t *testing.T, d *reopenFS) error {
			s := mustCreate(t, d, 8)
			appendRaw(t, s, wal.Record{Type: 9})
			d.Crash(faultfs.KeepNone())
			s.Discard()
			_, _, err := Open(d, dataName, logName, opts(8))
			return err
		}, ErrCorrupt},
		{"Open whose final checkpoint cannot sync the data file", func(t *testing.T, d *reopenFS) error {
			s := mustCreate(t, d, 8)
			newPageWith(t, s, 3)
			if err := s.Commit(); err != nil {
				t.Fatal(err)
			}
			d.Crash(faultfs.KeepNone())
			s.Discard()
			d.FailSyncs(dataName, 1)
			_, _, err := Open(d, dataName, logName, opts(8))
			return err
		}, faultfs.ErrSyncFailed},
		{"Open with a pool that cannot be built", func(t *testing.T, d *reopenFS) error {
			if err := mustCreate(t, d, 8).Close(); err != nil {
				t.Fatal(err)
			}
			_, _, err := Open(d, dataName, logName, opts(0))
			return err
		}, bufpool.ErrBadOptions},
		{"Open with a log that is missing", func(t *testing.T, d *reopenFS) error {
			s := mustCreate(t, d, 8)
			newPageWith(t, s, 3)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			_, _, err := Open(d, dataName, "nolog", opts(8))
			return err
		}, fs.ErrNotExist},
		{"Create over a log that already holds data", func(t *testing.T, d *reopenFS) error {
			if err := mustCreate(t, d, 8).Close(); err != nil {
				t.Fatal(err)
			}
			_, err := Create(d, "data2.db", logName, opts(8))
			return err
		}, wal.ErrExists},
		{"Create with a pool that cannot be built", func(t *testing.T, d *reopenFS) error {
			_, err := Create(d, dataName, logName, opts(0))
			return err
		}, bufpool.ErrBadOptions},
		{"Create whose new log cannot be synced", func(t *testing.T, d *reopenFS) error {
			d.FailSyncs(logName, 1)
			_, err := Create(d, dataName, logName, opts(8))
			return err
		}, wal.ErrPoisoned},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := newReopenFS()
			if err := tc.call(t, d); !errors.Is(err, tc.want) {
				t.Fatalf("the call returned %v, want %v", err, tc.want)
			}
			if left := d.stillOpen(); len(left) != 0 {
				t.Fatalf("files left open: %v", left)
			}
		})
	}
}

func TestClosingAStoreThatIsAlreadyClosedReportsOnlyThatAndTouchesNothing(t *testing.T) {
	ends := map[string]func(s *Store) error{
		"Close":   (*Store).Close,
		"Discard": (*Store).Discard,
	}
	for name, end := range ends {
		d := faultfs.New()
		s := mustCreate(t, d, 8)
		newPageWith(t, s, 3)
		if err := end(s); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		err := s.Close()
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Close after %s = %v, want ErrClosed", name, err)
		}
		if errors.Is(err, wal.ErrClosed) || errors.Is(err, pagestore.ErrClosed) || err.Error() != ErrClosed.Error() {
			t.Errorf("Close after %s went on to close the log and the pages again: %q", name, err)
		}
	}
}
