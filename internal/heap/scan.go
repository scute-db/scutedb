package heap

import (
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/storage"
)

type entry struct {
	rid core.RowID
	hdr TupleHeader
	rec []byte
	hop bool
}

type Iterator struct {
	h    *Heap
	page core.PageID
	last int
	buf  []entry
	pos  int
	rid  core.RowID
	hdr  TupleHeader
	rec  []byte
	err  error
	done bool
	seen map[core.PageID]bool
}

func (h *Heap) Scan() (storage.Iterator, error) {
	it, err := h.ScanTuples()
	if err != nil {
		return nil, err
	}
	return it, nil
}

func (h *Heap) ScanTuples() (*Iterator, error) {
	if err := h.usable(); err != nil {
		return nil, err
	}
	return &Iterator{h: h, page: h.head, last: -1, seen: map[core.PageID]bool{h.head: true}}, nil
}

func (it *Iterator) Next() bool {
	for it.err == nil {
		if it.pos < len(it.buf) {
			e := it.buf[it.pos]
			it.pos++
			if e.hop {
				hdr, rec, err := it.h.ReadTuple(e.rid)
				if errors.Is(err, ErrNoRow) {
					continue
				}
				if err != nil {
					it.err = err
					return false
				}
				e.hdr, e.rec = hdr, rec
			}
			it.rid, it.hdr, it.rec = e.rid, e.hdr, e.rec
			return true
		}
		if it.done {
			return false
		}
		it.err = it.refill()
	}
	return false
}

func (it *Iterator) refill() error {
	it.buf, it.pos = it.buf[:0], 0
	l := reader{it.h}
	for {
		f, err := l.get(it.page)
		if err != nil {
			return err
		}
		p := f.Page()
		n := count(p)
		for i := it.last + 1; i < n; i++ {
			s := slotAt(p, i)
			rid := core.RowID{Page: it.page, Slot: uint16(i)}
			switch {
			case s.row():
				body := stored(p, s)
				it.buf = append(it.buf, entry{rid: rid, hdr: readHeader(body), rec: append([]byte{}, body[TupleHeaderSize:]...)})
			case s.state == Moved:
				it.buf = append(it.buf, entry{rid: rid, hop: true})
			}
		}
		if n-1 > it.last {
			it.last = n - 1
		}
		next := nextOf(p)
		if err := l.put(f); err != nil {
			return err
		}
		if len(it.buf) > 0 {
			return nil
		}
		if next == 0 {
			it.done = true
			return nil
		}
		if it.seen[next] {
			return fmt.Errorf("%w: page %d links back to page %d, so the chain loops", ErrCorrupt, it.page, next)
		}
		it.seen[next] = true
		it.page, it.last = next, -1
	}
}

func (it *Iterator) RowID() core.RowID   { return it.rid }
func (it *Iterator) Header() TupleHeader { return it.hdr }
func (it *Iterator) Record() []byte      { return it.rec }
func (it *Iterator) Err() error          { return it.err }
func (it *Iterator) Buffered() int       { return len(it.buf) - it.pos }

func (it *Iterator) Close() error {
	it.done, it.buf, it.pos = true, nil, 0
	return nil
}
