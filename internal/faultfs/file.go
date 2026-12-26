package faultfs

import (
	"fmt"
	"io"
	"io/fs"
)

type handle struct {
	fs     *FS
	ino    *inode
	epoch  int
	closed bool
}

func (h *handle) check() error {
	if h.closed {
		return ErrClosed
	}
	if h.epoch < h.fs.epoch {
		return h.fs.ended[h.epoch]
	}
	return nil
}

func (h *handle) wrap(op string, err error) error {
	return &fs.PathError{Op: op, Path: h.ino.name, Err: err}
}

func (h *handle) ReadAt(p []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if err := h.check(); err != nil {
		return 0, h.wrap("read", err)
	}
	if off < 0 {
		return 0, h.wrap("read", fmt.Errorf("%w: negative offset %d", ErrInvalid, off))
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= int64(len(h.ino.cache)) {
		return 0, io.EOF
	}
	n := copy(p, h.ino.cache[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *handle) WriteAt(p []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if err := h.check(); err != nil {
		return 0, h.wrap("write", err)
	}
	if off < 0 {
		return 0, h.wrap("write", fmt.Errorf("%w: negative offset %d", ErrInvalid, off))
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off > MaxSize-int64(len(p)) {
		return 0, h.wrap("write", ErrTooLarge)
	}
	h.ino.record(op{off: off, data: clone(p)})
	return len(p), nil
}

func (h *handle) Truncate(size int64) error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if err := h.check(); err != nil {
		return h.wrap("truncate", err)
	}
	if size < 0 {
		return h.wrap("truncate", fmt.Errorf("%w: negative size %d", ErrInvalid, size))
	}
	if size > MaxSize {
		return h.wrap("truncate", ErrTooLarge)
	}
	h.ino.record(op{trunc: true, off: size})
	return nil
}

func (h *handle) Size() (int64, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if err := h.check(); err != nil {
		return 0, h.wrap("size", err)
	}
	return int64(len(h.ino.cache)), nil
}

func (h *handle) Close() error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	err := h.check()
	h.closed = true
	if err != nil {
		return h.wrap("close", err)
	}
	return nil
}

func (h *handle) Sync() error     { return h.sync("sync") }
func (h *handle) Datasync() error { return h.sync("datasync") }

func (h *handle) sync(name string) error {
	f := h.fs
	f.mu.Lock()
	if err := h.check(); err != nil {
		f.mu.Unlock()
		return h.wrap(name, err)
	}
	file := h.ino.name
	f.syncs[file]++
	fail := f.failures[file] > 0
	if fail {
		f.failures[file]--
		if f.failures[file] == 0 {
			delete(f.failures, file)
		}
	}
	upto := h.ino.nextID
	var g *Gate
	if q := f.gates[file]; len(q) > 0 {
		g = q[0]
		if len(q) == 1 {
			delete(f.gates, file)
		} else {
			f.gates[file] = q[1:]
		}
	}
	if g != nil {
		f.mu.Unlock()
		g.block()
		f.mu.Lock()
		if err := h.check(); err != nil {
			f.mu.Unlock()
			return h.wrap(name, err)
		}
	}
	defer f.mu.Unlock()
	h.ino.settle(upto, !fail)
	if fail {
		return h.wrap(name, ErrSyncFailed)
	}
	return nil
}
