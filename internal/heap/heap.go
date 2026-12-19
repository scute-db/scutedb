package heap

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/storage"
)

var (
	ErrNoPool         = errors.New("scutedb/heap: no buffer pool")
	ErrNoMTR          = errors.New("scutedb/heap: no mini-transaction")
	ErrOtherPool      = errors.New("scutedb/heap: the mini-transaction belongs to another buffer pool")
	ErrMTRBusy        = errors.New("scutedb/heap: a heap change must start in a mini-transaction that holds no page")
	ErrRecordTooLarge = errors.New("scutedb/heap: record does not fit in an empty page")
	ErrNotTombstone   = errors.New("scutedb/heap: only a deleted row (a tombstone) can be reclaimed")
	ErrClosed         = errors.New("scutedb/heap: heap is closed")
	ErrLockOrder      = errors.New("scutedb/heap: the heap mutex must be taken before any heap page latch")
	ErrNoRow          = fmt.Errorf("scutedb/heap: no live row there: %w", core.ErrNotFound)
	ErrCorrupt        = fmt.Errorf("scutedb/heap: heap is corrupt: %w", core.ErrCorrupt)
)

var _ storage.Engine = (*Heap)(nil)

const pickTries = 16

type spaceMap struct {
	ids  []core.PageID
	free map[core.PageID]*atomic.Int32
}

type PageSpace struct {
	Page core.PageID
	Free int
}

type Heap struct {
	pool   *bufpool.Pool
	head   core.PageID
	mu     sync.Mutex
	tail   core.PageID
	space  atomic.Pointer[spaceMap]
	closed atomic.Bool
	pause  func(stage string, m *bufpool.MTR)
}

type mark struct {
	id   core.PageID
	free int
}

type change struct {
	marks    []mark
	extended bool
	pred     core.PageID
}

func (c *change) note(f *bufpool.Frame) {
	c.marks = append(c.marks, mark{id: f.ID(), free: avail(f.Page())})
}

func newHeap(pool *bufpool.Pool, head core.PageID) *Heap {
	h := &Heap{pool: pool, head: head, tail: head}
	h.space.Store(&spaceMap{free: map[core.PageID]*atomic.Int32{}})
	return h
}

func Create(pool *bufpool.Pool) (*Heap, core.PageID, error) {
	if pool == nil {
		return nil, 0, ErrNoPool
	}
	m := pool.Begin()
	h, id, err := CreateMTR(m)
	if err != nil {
		return nil, 0, fmt.Errorf("scutedb/heap: create: %w", abort(m, err))
	}
	if err := m.Commit(); err != nil {
		return nil, 0, fmt.Errorf("scutedb/heap: create: %w", err)
	}
	return h, id, nil
}

func CreateMTR(m *bufpool.MTR) (*Heap, core.PageID, error) {
	if m == nil {
		return nil, 0, ErrNoMTR
	}
	f, err := m.NewPage(page.KindHeap)
	if err != nil {
		return nil, 0, err
	}
	if err := m.WLatch(f); err != nil {
		return nil, 0, err
	}
	id := f.ID()
	format(f.Page(), id, id)
	f.MarkVerified()
	h := newHeap(m.Pool(), id)
	h.publish(id, avail(f.Page()))
	return h, id, nil
}

func Open(pool *bufpool.Pool, head core.PageID) (*Heap, error) {
	if pool == nil {
		return nil, ErrNoPool
	}
	h := newHeap(pool, head)
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.reconcile(); err != nil {
		return nil, fmt.Errorf("scutedb/heap: open %d: %w", head, err)
	}
	return h, nil
}

func (h *Heap) Head() core.PageID   { return h.head }
func (h *Heap) Pool() *bufpool.Pool { return h.pool }

func abort(m *bufpool.MTR, err error) error {
	if aerr := m.Abort(); aerr != nil {
		return errors.Join(err, aerr)
	}
	return err
}

func (h *Heap) at(stage string, m *bufpool.MTR) {
	if h.pause != nil {
		h.pause(stage, m)
	}
}

func (h *Heap) usable() error {
	if h.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (h *Heap) owns(m *bufpool.MTR) error {
	if err := h.usable(); err != nil {
		return err
	}
	if m == nil {
		return ErrNoMTR
	}
	if m.Pool() != h.pool {
		return ErrOtherPool
	}
	if m.Held() != 0 || m.HasLock(&h.mu) {
		return ErrMTRBusy
	}
	return nil
}

func sized(rec []byte) error {
	if len(rec) > MaxRecordSize {
		return fmt.Errorf("%w: %d bytes, at most %d", ErrRecordTooLarge, len(rec), MaxRecordSize)
	}
	return nil
}

func (h *Heap) publish(id core.PageID, free int) {
	old := h.space.Load()
	if c, ok := old.free[id]; ok {
		c.Store(int32(free))
		return
	}
	next := &spaceMap{ids: append(old.ids[:len(old.ids):len(old.ids)], id), free: make(map[core.PageID]*atomic.Int32, len(old.free)+1)}
	for k, v := range old.free {
		next.free[k] = v
	}
	c := new(atomic.Int32)
	c.Store(int32(free))
	next.free[id] = c
	h.space.Store(next)
}

func (h *Heap) hint(id core.PageID, free int) {
	if c, ok := h.space.Load().free[id]; ok {
		c.Store(int32(free))
	}
}

func (h *Heap) pick(need int) (core.PageID, bool) {
	s := h.space.Load()
	for i := len(s.ids) - 1; i >= 0; i-- {
		if int(s.free[s.ids[i]].Load()) >= need {
			return s.ids[i], true
		}
	}
	return 0, false
}

func (h *Heap) FreeSpace() []PageSpace {
	s := h.space.Load()
	out := make([]PageSpace, 0, len(s.ids))
	for _, id := range s.ids {
		out = append(out, PageSpace{Page: id, Free: int(s.free[id].Load())})
	}
	return out
}

func (h *Heap) reconcile() error {
	id := h.tail
	for {
		f, err := h.pool.Fetch(id)
		if err != nil {
			return err
		}
		h.pool.RLatch(f)
		if err := h.check(f, id); err != nil {
			return h.drop(f, err)
		}
		free, next := avail(f.Page()), nextOf(f.Page())
		if err := h.drop(f, nil); err != nil {
			return err
		}
		h.publish(id, free)
		h.tail = id
		if next == 0 {
			return nil
		}
		if _, seen := h.space.Load().free[next]; seen {
			return fmt.Errorf("%w: page %d links back to page %d, so the chain loops", ErrCorrupt, id, next)
		}
		id = next
	}
}

func (h *Heap) adopt(pred, id core.PageID, free int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.space.Load().free[id]; ok || h.tail != pred {
		return
	}
	h.publish(id, free)
	h.tail = id
}

func (h *Heap) settle(c change) {
	for _, mk := range c.marks {
		h.hint(mk.id, mk.free)
	}
	if c.extended && len(c.marks) > 0 {
		last := c.marks[len(c.marks)-1]
		h.adopt(c.pred, last.id, last.free)
	}
}

func (h *Heap) check(f *bufpool.Frame, id core.PageID) error {
	p := f.Page()
	if p.Kind() != page.KindHeap || ownerOf(p) != h.head {
		return fmt.Errorf("%w: page %d is not a page of the heap at %d", ErrCorrupt, id, h.head)
	}
	if f.Verified() {
		return nil
	}
	if err := ValidatePage(p, id); err != nil {
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	f.MarkVerified()
	return nil
}

func (h *Heap) drop(f *bufpool.Frame, err error) error {
	h.pool.RUnlatch(f)
	if uerr := h.pool.Unpin(f, false); uerr != nil {
		return errors.Join(err, uerr)
	}
	return err
}

type latcher interface {
	get(id core.PageID) (*bufpool.Frame, error)
	put(f *bufpool.Frame) error
}

type reader struct{ h *Heap }

func (r reader) get(id core.PageID) (*bufpool.Frame, error) {
	f, err := r.h.pool.Fetch(id)
	if err != nil {
		return nil, err
	}
	r.h.pool.RLatch(f)
	if err := r.h.check(f, id); err != nil {
		return nil, r.h.drop(f, err)
	}
	return f, nil
}

func (r reader) put(f *bufpool.Frame) error { return r.h.drop(f, nil) }

type writer struct {
	h *Heap
	m *bufpool.MTR
}

func (w writer) get(id core.PageID) (*bufpool.Frame, error) {
	f, err := w.m.Fetch(id)
	if err != nil {
		return nil, err
	}
	if err := w.m.WLatch(f); err != nil {
		return nil, err
	}
	if err := w.h.check(f, id); err != nil {
		return nil, errors.Join(err, w.m.Release(f))
	}
	return f, nil
}

func (w writer) put(f *bufpool.Frame) error { return w.m.Release(f) }

type row struct {
	of, cf *bufpool.Frame
	s, cs  slot
	ok     bool
	to     core.RowID
}

func (r row) free(l latcher) error {
	var errs []error
	if r.cf != nil && r.cf != r.of {
		errs = append(errs, l.put(r.cf))
	}
	if r.of != nil {
		errs = append(errs, l.put(r.of))
	}
	return errors.Join(errs...)
}

func (h *Heap) pair(l latcher, rid core.RowID) (row, error) {
	for {
		of, err := l.get(rid.Page)
		if err != nil {
			return row{}, err
		}
		s, ok := slotOf(of.Page(), rid.Slot)
		if !ok || !s.forward() {
			return row{of: of, s: s, ok: ok}, nil
		}
		to := getRID(stored(of.Page(), s))
		r := row{of: of, s: s, ok: true, to: to}
		switch {
		case to.Page == rid.Page:
			r.cf = of
		case to.Page > rid.Page:
			if r.cf, err = l.get(to.Page); err != nil {
				return row{}, errors.Join(err, l.put(of))
			}
		default:
			if err := l.put(of); err != nil {
				return row{}, err
			}
			cf, err := l.get(to.Page)
			if err != nil {
				return row{}, err
			}
			if of, err = l.get(rid.Page); err != nil {
				return row{}, errors.Join(err, l.put(cf))
			}
			s2, ok := slotOf(of.Page(), rid.Slot)
			if !ok || !s2.forward() || getRID(stored(of.Page(), s2)) != to {
				if err := errors.Join(l.put(of), l.put(cf)); err != nil {
					return row{}, err
				}
				continue
			}
			r = row{of: of, cf: cf, s: s2, ok: true, to: to}
		}
		cs, ok := slotOf(r.cf.Page(), to.Slot)
		if !ok || !cs.copy() || getRID(stored(r.cf.Page(), cs)) != rid {
			return row{}, errors.Join(fmt.Errorf("%w: row %v forwards to %v, which is not its copy", ErrCorrupt, rid, to), r.free(l))
		}
		r.cs = cs
		return r, nil
	}
}

func (h *Heap) Insert(rec []byte) (core.RowID, error) {
	if err := h.usable(); err != nil {
		return core.RowID{}, err
	}
	if err := sized(rec); err != nil {
		return core.RowID{}, err
	}
	m := h.pool.Begin()
	rid, c, err := h.insert(m, rec)
	if err != nil {
		return core.RowID{}, abort(m, err)
	}
	if err := m.Commit(); err != nil {
		return core.RowID{}, err
	}
	h.settle(c)
	return rid, nil
}

func (h *Heap) InsertMTR(m *bufpool.MTR, rec []byte) (core.RowID, error) {
	if err := h.owns(m); err != nil {
		return core.RowID{}, err
	}
	if err := sized(rec); err != nil {
		return core.RowID{}, err
	}
	rid, c, err := h.insert(m, rec)
	if err != nil {
		return core.RowID{}, err
	}
	for _, mk := range c.marks {
		h.hint(mk.id, mk.free)
	}
	return rid, nil
}

func liveForm(hdr TupleHeader, rec []byte) []byte {
	b := make([]byte, TupleHeaderSize+len(rec))
	hdr.put(b)
	copy(b[TupleHeaderSize:], rec)
	return b
}

func copyForm(origin core.RowID, hdr TupleHeader, rec []byte) []byte {
	b := make([]byte, CopyPrefixSize+TupleHeaderSize+len(rec))
	putRID(b, origin)
	hdr.put(b[CopyPrefixSize:])
	copy(b[CopyPrefixSize+TupleHeaderSize:], rec)
	return b
}

func (h *Heap) insert(m *bufpool.MTR, rec []byte) (core.RowID, change, error) {
	return h.put(m, liveForm(TupleHeader{}, rec), 0)
}

func (h *Heap) put(m *bufpool.MTR, rec []byte, flags uint8) (core.RowID, change, error) {
	need := capFor(len(rec)) + SlotSize
	var c change
	for try := 0; try < pickTries; try++ {
		id, ok := h.pick(need)
		if !ok {
			break
		}
		f, err := writer{h, m}.get(id)
		if err != nil {
			return core.RowID{}, c, err
		}
		if i, ok := insertAt(f.Page(), rec, flags); ok {
			c.note(f)
			return core.RowID{Page: id, Slot: i}, c, nil
		}
		free := avail(f.Page())
		if err := m.Release(f); err != nil {
			return core.RowID{}, c, err
		}
		h.hint(id, free)
	}
	return h.extend(m, rec, flags)
}

func (h *Heap) extend(m *bufpool.MTR, rec []byte, flags uint8) (core.RowID, change, error) {
	var c change
	if n := m.Held(); n != 0 {
		return core.RowID{}, c, fmt.Errorf("%w: extend holds %d pages", ErrLockOrder, n)
	}
	if err := m.TakeLock(&h.mu); err != nil {
		return core.RowID{}, c, err
	}
	h.at("extend", m)
	if err := h.reconcile(); err != nil {
		return core.RowID{}, c, err
	}
	tail := h.tail
	tf, err := m.Fetch(tail)
	if err != nil {
		return core.RowID{}, c, err
	}
	if err := m.WLatch(tf); err != nil {
		return core.RowID{}, c, err
	}
	if err := h.check(tf, tail); err != nil {
		return core.RowID{}, c, err
	}
	if i, ok := insertAt(tf.Page(), rec, flags); ok {
		c.note(tf)
		return core.RowID{Page: tail, Slot: i}, c, nil
	}
	free := avail(tf.Page())
	if err := m.Release(tf); err != nil {
		return core.RowID{}, c, err
	}
	h.hint(tail, free)
	nf, err := m.NewPage(page.KindHeap)
	if err != nil {
		return core.RowID{}, c, err
	}
	if tf, err = m.Fetch(tail); err != nil {
		return core.RowID{}, c, err
	}
	first, second := tf, nf
	if nf.ID() < tail {
		first, second = nf, tf
	}
	if err := m.WLatch(first); err != nil {
		return core.RowID{}, c, err
	}
	if err := m.WLatch(second); err != nil {
		return core.RowID{}, c, err
	}
	if err := h.check(tf, tail); err != nil {
		return core.RowID{}, c, err
	}
	if nextOf(tf.Page()) != 0 {
		return core.RowID{}, c, fmt.Errorf("%w: tail page %d already links to %d", ErrCorrupt, tail, nextOf(tf.Page()))
	}
	id := nf.ID()
	format(nf.Page(), id, h.head)
	nf.MarkVerified()
	setNext(tf.Page(), id)
	i, ok := insertAt(nf.Page(), rec, flags)
	if !ok {
		return core.RowID{}, c, fmt.Errorf("%w: %d bytes do not fit in an empty page", ErrRecordTooLarge, len(rec))
	}
	c.note(nf)
	c.extended, c.pred = true, tail
	return core.RowID{Page: id, Slot: i}, c, nil
}

func (h *Heap) Read(rid core.RowID) ([]byte, error) {
	_, rec, err := h.ReadTuple(rid)
	return rec, err
}

func (h *Heap) ReadTuple(rid core.RowID) (TupleHeader, []byte, error) {
	if err := h.usable(); err != nil {
		return TupleHeader{}, nil, err
	}
	l := reader{h}
	r, err := h.pair(l, rid)
	if err != nil {
		return TupleHeader{}, nil, fmt.Errorf("scutedb/heap: read %v: %w", rid, err)
	}
	var body []byte
	switch {
	case r.ok && r.s.row():
		body = stored(r.of.Page(), r.s)
	case r.ok && r.s.state == Moved:
		body = stored(r.cf.Page(), r.cs)[CopyPrefixSize:]
	default:
		return TupleHeader{}, nil, errors.Join(fmt.Errorf("scutedb/heap: read %v: %w", rid, ErrNoRow), r.free(l))
	}
	hdr := readHeader(body)
	rec := append([]byte{}, body[TupleHeaderSize:]...)
	if err := r.free(l); err != nil {
		return TupleHeader{}, nil, err
	}
	return hdr, rec, nil
}

func (h *Heap) PageImage(id core.PageID) (page.Page, error) {
	l := reader{h}
	f, err := l.get(id)
	if err != nil {
		return nil, err
	}
	img := append(page.Page(nil), f.Page()...)
	return img, l.put(f)
}

func (h *Heap) Sync() error { return h.pool.FlushAll() }

func (h *Heap) Close() error {
	if h.closed.Swap(true) {
		return ErrClosed
	}
	return h.pool.FlushAll()
}
