package recovery

import (
	"errors"
	"io/fs"
	"path/filepath"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

var ErrClosed = errors.New("scutedb/recovery: store is closed")

type Store struct {
	Pages  *pagestore.Store
	Pool   *bufpool.Pool
	Log    *wal.Log
	closed bool
}

type Options struct {
	Pool   bufpool.Options
	Source func(bufpool.Source) bufpool.Source
}

func Create(fsys fileio.FS, data, log string, opts bufpool.Options) (*Store, error) {
	return CreateWith(fsys, data, log, Options{Pool: opts})
}

func Open(fsys fileio.FS, data, log string, opts bufpool.Options) (*Store, Report, error) {
	return OpenWith(fsys, data, log, Options{Pool: opts})
}

func CreateWith(fsys fileio.FS, data, log string, opts Options) (*Store, error) {
	f, err := fsys.Create(data)
	if err != nil {
		return nil, err
	}
	st, err := pagestore.CreateFile(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	if err := fsys.SyncDir(filepath.Dir(data)); err != nil {
		st.Discard()
		return nil, err
	}
	l, err := wal.Create(fsys, log)
	if err != nil {
		st.Discard()
		return nil, err
	}
	s, err := assemble(st, l, opts)
	if err != nil {
		return nil, err
	}
	if _, err := s.Checkpoint(); err != nil {
		s.discard()
		return nil, err
	}
	if err := st.Checkpoint(); err != nil {
		s.discard()
		return nil, err
	}
	return s, nil
}

func OpenWith(fsys fileio.FS, data, log string, opts Options) (*Store, Report, error) {
	f, err := fsys.OpenExisting(data)
	if err != nil {
		return nil, Report{}, err
	}
	st, err := pagestore.OpenFile(f)
	if err != nil {
		f.Close()
		return nil, Report{}, err
	}
	l, err := wal.Open(fsys, log)
	if errors.Is(err, fs.ErrNotExist) && unborn(st.Meta()) {
		l, err = wal.Create(fsys, log)
	}
	if err != nil {
		st.Discard()
		return nil, Report{}, err
	}
	s, err := assemble(st, l, opts)
	if err != nil {
		return nil, Report{}, err
	}
	rep, err := Recover(st, s.Pool, l)
	if err != nil {
		s.discard()
		return nil, rep, err
	}
	return s, rep, nil
}

func unborn(m pagestore.Meta) bool {
	return m.RedoLSN == 0 && m.CkptLSN == 0 && m.Root == pagestore.NoPage && m.NextPage <= 1 && m.FreeCount == 0
}

func assemble(st *pagestore.Store, l *wal.Log, opts Options) (*Store, error) {
	s := &Store{Pages: st, Log: l}
	var src bufpool.Source = st
	if opts.Source != nil {
		src = opts.Source(st)
	}
	pool, err := bufpool.New(src, opts.Pool)
	if err == nil {
		err = pool.AttachLog(l)
	}
	if err != nil {
		s.discard()
		return nil, err
	}
	s.Pool = pool
	return s, nil
}

func (s *Store) discard() error {
	s.closed = true
	return errors.Join(s.Log.Discard(), s.Pages.Discard())
}

func (s *Store) Commit() error {
	if s.closed {
		return ErrClosed
	}
	return s.Log.FlushAll()
}

func (s *Store) Checkpoint() (CheckpointResult, error) {
	if s.closed {
		return CheckpointResult{}, ErrClosed
	}
	return Checkpoint(s.Pages, s.Pool, s.Log)
}

func (s *Store) Close() error {
	if s.closed {
		return ErrClosed
	}
	_, err := s.Checkpoint()
	s.closed = true
	lerr := s.Log.Close()
	var perr error
	if err != nil {
		perr = s.Pages.Discard()
	} else {
		perr = s.Pages.Close()
	}
	return errors.Join(err, lerr, perr)
}

func (s *Store) Discard() error {
	if s.closed {
		return ErrClosed
	}
	return s.discard()
}
