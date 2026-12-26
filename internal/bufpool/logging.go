package bufpool

import (
	"errors"
	"fmt"
	"sort"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

var (
	ErrUnlogged = errors.New("scutedb/bufpool: a pool with a log changes pages only through a mini-transaction")
	ErrNoLog    = errors.New("scutedb/bufpool: the pool has no log attached")
)

type Log interface {
	Append(wal.Record) (wal.LSN, error)
	Flush(wal.LSN) error
	FlushedLSN() wal.LSN
}

var _ Log = (*wal.Log)(nil)

type DirtyPage struct {
	ID     core.PageID
	RecLSN wal.LSN
}

type dirtyEntry struct {
	recLSN  wal.LSN
	pageLSN wal.LSN
	written wal.LSN
	seq     uint64
}

func (p *Pool) AttachLog(l Log) error {
	if l == nil {
		return fmt.Errorf("%w: no log", ErrBadOptions)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.log != nil {
		return fmt.Errorf("%w: a log is already attached", ErrBadOptions)
	}
	for _, f := range p.frames {
		if f.dirty {
			return fmt.Errorf("%w: page %d was changed without a log; attach the log before any change", ErrBadOptions, f.id)
		}
	}
	p.log = l
	p.dpt = map[core.PageID]*dirtyEntry{}
	return nil
}

func (p *Pool) Log() Log {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.log
}

func (f *Frame) PageLSN() wal.LSN {
	f.pool.mu.Lock()
	defer f.pool.mu.Unlock()
	return f.lsn
}

func logAhead(log Log, lsn wal.LSN) error {
	if log == nil || lsn == 0 || log.FlushedLSN() > lsn {
		return nil
	}
	return log.Flush(lsn)
}

func (p *Pool) wroteLocked(id core.PageID, lsn wal.LSN) {
	e := p.dpt[id]
	if e == nil {
		return
	}
	p.writeSeq++
	e.written = lsn
	e.seq = p.writeSeq
}

func (p *Pool) srcFree(id core.PageID, lsn wal.LSN) error {
	if lsn != 0 {
		if s, ok := p.src.(interface {
			FreeAt(core.PageID, uint64) error
		}); ok {
			return s.FreeAt(id, uint64(lsn))
		}
	}
	return p.src.Free(id)
}

func (p *Pool) DirtyPages() []DirtyPage {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]DirtyPage, 0, len(p.dpt))
	for id, e := range p.dpt {
		out = append(out, DirtyPage{ID: id, RecLSN: e.recLSN})
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

func (p *Pool) WriteMark() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.writeSeq
}

func (p *Pool) MarkSynced(mark uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for id, e := range p.dpt {
		if e.seq != 0 && e.seq <= mark && e.written == e.pageLSN {
			delete(p.dpt, id)
			n++
		}
	}
	return n
}

func (p *Pool) stampLocked(f *Frame, lsn wal.LSN) {
	f.lsn = lsn
	f.dirty = true
	e := p.dpt[f.id]
	if e == nil {
		e = &dirtyEntry{recLSN: lsn}
		p.dpt[f.id] = e
	}
	e.pageLSN = lsn
}

func (p *Pool) claim(id core.PageID) (*Frame, error) {
	mu, table := p.stripe(id)
	for {
		mu.Lock()
		if f, ok := table[id]; ok {
			if f.state != stReady {
				done := f.done
				mu.Unlock()
				p.wait(id, done)
				continue
			}
			p.mu.Lock()
			p.pinLocked(f, true)
			p.mu.Unlock()
			mu.Unlock()
			return f, nil
		}
		mu.Unlock()
		fr, err := p.grab()
		if err != nil {
			return nil, fmt.Errorf("scutedb/bufpool: install page %d: %w", id, err)
		}
		mu.Lock()
		if _, ok := table[id]; ok {
			mu.Unlock()
			p.giveBack(fr)
			continue
		}
		p.mu.Lock()
		p.installLocked(fr, id, stReady)
		p.mu.Unlock()
		for i := range fr.buf {
			fr.buf[i] = 0
		}
		table[id] = fr
		mu.Unlock()
		return fr, nil
	}
}

func (p *Pool) Install(img page.Page, lsn wal.LSN) error {
	if len(img) != page.Size {
		return fmt.Errorf("%w: an image of %d bytes", ErrShortPage, len(img))
	}
	if p.Log() == nil {
		return ErrNoLog
	}
	id := img.ID()
	f, err := p.claim(id)
	if err != nil {
		return err
	}
	return p.redoInto(f, lsn, func(buf page.Page) error {
		copy(buf, img)
		return nil
	})
}

func (p *Pool) Redo(id core.PageID, lsn wal.LSN, apply func(page.Page) error) error {
	if p.Log() == nil {
		return ErrNoLog
	}
	f, err := p.Fetch(id)
	if err != nil {
		return err
	}
	return p.redoInto(f, lsn, apply)
}

func (p *Pool) redoInto(f *Frame, lsn wal.LSN, apply func(page.Page) error) error {
	p.WLatch(f)
	err := apply(f.buf)
	if err == nil && f.buf.ID() != f.id {
		err = fmt.Errorf("%w: redo of page %d left a header that says %d", ErrIDMismatch, f.id, f.buf.ID())
	}
	f.verified.Store(false)
	p.mu.Lock()
	if err == nil {
		p.stampLocked(f, lsn)
	}
	p.unpinLocked(f)
	p.mu.Unlock()
	p.WUnlatch(f)
	return err
}

func (p *Pool) canFree(id core.PageID, mine bool) error {
	if s, ok := p.src.(interface{ CanFree(core.PageID) error }); ok {
		if err := s.CanFree(id); err != nil {
			return fmt.Errorf("scutedb/bufpool: free page %d: %w", id, err)
		}
	}
	f, ok := p.lookup(id)
	if !ok {
		return nil
	}
	allowed := 0
	if mine {
		allowed = 1
	}
	if n := f.Pins(); n > allowed {
		return fmt.Errorf("%w: cannot free page %d, it has %d pins", ErrPinned, id, n)
	}
	return nil
}

func (m *MTR) LSN() wal.LSN { return m.lsn }

func (m *MTR) commitLogged(log Log) error {
	rec, frames, err := m.record()
	if err != nil {
		return errors.Join(err, m.rollback())
	}
	if rec == nil {
		err := m.release(false)
		m.unlock()
		return err
	}
	lsn, err := log.Append(*rec)
	if err != nil {
		return errors.Join(fmt.Errorf("scutedb/bufpool: log the mini-transaction: %w", err), m.rollback())
	}
	m.lsn = lsn
	m.pool.mu.Lock()
	for _, f := range frames {
		m.pool.stampLocked(f, lsn)
	}
	m.pool.mu.Unlock()
	errs := []error{m.release(false)}
	for _, id := range m.frees {
		errs = append(errs, m.pool.freePage(id, lsn))
	}
	m.unlock()
	return errors.Join(errs...)
}

func (m *MTR) record() (*wal.Record, []*Frame, error) {
	var changed []*hold
	for _, h := range m.holds {
		if h.changed() {
			changed = append(changed, h)
		}
	}
	if len(changed) == 0 && len(m.allocs) == 0 && len(m.frees) == 0 && !m.hasUndo {
		return nil, nil, nil
	}
	if len(m.undo.Payload) > MaxUndoSize {
		return nil, nil, fmt.Errorf("%w: a %d-byte undo payload, at most %d", ErrBadRecord, len(m.undo.Payload), MaxUndoSize)
	}
	for _, id := range m.frees {
		if err := m.pool.canFree(id, m.Holds(id)); err != nil {
			return nil, nil, err
		}
	}
	kinds := make(map[core.PageID]page.Kind, len(m.allocs))
	entries := make([]Entry, 0, len(m.allocs)+len(changed)+len(m.frees))
	for i, id := range m.allocs {
		kinds[id] = m.kinds[i]
		entries = append(entries, Entry{Kind: EntryAlloc, Page: id, PageKind: m.kinds[i]})
	}
	frames := make([]*Frame, 0, len(changed))
	for _, h := range changed {
		f := h.f
		id := f.ID()
		if f.buf.ID() != id {
			return nil, nil, fmt.Errorf("%w: frame holds page %d, its header now says %d", ErrIDMismatch, id, f.buf.ID())
		}
		frames = append(frames, f)
		if kind, ok := kinds[id]; ok {
			if r := DiffPages(page.New(id, kind), f.buf); len(r) > 0 {
				entries = append(entries, Entry{Kind: EntryDiff, Page: id, Ranges: r})
			}
			continue
		}
		m.pool.mu.Lock()
		_, dirty := m.pool.dpt[id]
		m.pool.mu.Unlock()
		if dirty {
			entries = append(entries, Entry{Kind: EntryDiff, Page: id, Ranges: DiffPages(h.before, f.buf)})
		} else {
			entries = append(entries, Entry{Kind: EntryImage, Page: id, Image: f.buf})
		}
	}
	for _, id := range m.frees {
		entries = append(entries, Entry{Kind: EntryFree, Page: id})
	}
	if len(entries) > MaxLogEntries {
		return nil, nil, fmt.Errorf("%w: %d entries, at most %d", ErrBadRecord, len(entries), MaxLogEntries)
	}
	payload := appendRecordHeader(nil, m.hasUndo, m.undo.Payload, len(entries))
	for _, e := range entries {
		switch e.Kind {
		case EntryAlloc:
			payload = appendAlloc(payload, e.Page, e.PageKind)
		case EntryFree:
			payload = appendFree(payload, e.Page)
		case EntryImage:
			payload = appendImage(payload, e.Page, e.Image)
		default:
			payload = appendDiff(payload, e.Page, e.Ranges)
		}
	}
	return &wal.Record{Type: wal.TypeMTR, Txn: m.undo.Txn, TxnPrevLSN: wal.LSN(m.undo.PrevLSN), Payload: payload}, frames, nil
}
