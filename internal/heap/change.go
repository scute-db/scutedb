package heap

import (
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
)

func (h *Heap) Update(rid core.RowID, rec []byte) (core.RowID, error) {
	if err := h.usable(); err != nil {
		return core.RowID{}, err
	}
	if err := sized(rec); err != nil {
		return core.RowID{}, err
	}
	m := h.pool.Begin()
	c, err := h.update(m, rid, rec)
	if err != nil {
		return core.RowID{}, abort(m, err)
	}
	if err := m.Commit(); err != nil {
		return core.RowID{}, err
	}
	h.settle(c)
	return rid, nil
}

func (h *Heap) UpdateMTR(m *bufpool.MTR, rid core.RowID, rec []byte) (core.RowID, error) {
	if err := h.owns(m); err != nil {
		return core.RowID{}, err
	}
	if err := sized(rec); err != nil {
		return core.RowID{}, err
	}
	c, err := h.update(m, rid, rec)
	if err != nil {
		return core.RowID{}, err
	}
	for _, mk := range c.marks {
		h.hint(mk.id, mk.free)
	}
	return rid, nil
}

func (h *Heap) update(m *bufpool.MTR, rid core.RowID, rec []byte) (change, error) {
	w := writer{h, m}
	for {
		r, err := h.pair(w, rid)
		if err != nil {
			return change{}, err
		}
		if !r.ok || !(r.s.row() || r.s.state == Moved) {
			return change{}, errors.Join(fmt.Errorf("scutedb/heap: update %v: %w", rid, ErrNoRow), r.free(w))
		}
		moved := r.s.state == Moved
		home, at, body := r.of, int(rid.Slot), stored(r.of.Page(), r.s)
		if moved {
			home, at, body = r.cf, int(r.to.Slot), stored(r.cf.Page(), r.cs)[CopyPrefixSize:]
		}
		hdr := readHeader(body)
		next := liveForm(hdr, rec)
		if moved {
			next = copyForm(rid, hdr, rec)
		}
		if rewrite(home.Page(), at, next) {
			var c change
			c.note(home)
			return c, nil
		}
		if err := r.free(w); err != nil {
			return change{}, err
		}
		to, err := h.copyOut(copyForm(rid, hdr, rec))
		if err != nil {
			return change{}, err
		}
		h.at("move", m)
		c, retry, err := h.repoint(m, rid, moved, r.to, to)
		if err != nil || retry {
			if derr := h.dropCopy(to, rid); derr != nil {
				err = errors.Join(err, derr)
			}
			if err != nil {
				return change{}, err
			}
			continue
		}
		return c, nil
	}
}

func (h *Heap) copyOut(rec []byte) (core.RowID, error) {
	m := h.pool.Begin()
	to, c, err := h.put(m, rec, flagCopy)
	if err != nil {
		return core.RowID{}, abort(m, err)
	}
	if err := m.Commit(); err != nil {
		return core.RowID{}, err
	}
	h.settle(c)
	return to, nil
}

func (h *Heap) repoint(m *bufpool.MTR, rid core.RowID, moved bool, was, to core.RowID) (change, bool, error) {
	w := writer{h, m}
	r, err := h.pair(w, rid)
	if err != nil {
		return change{}, false, err
	}
	same := r.ok && ((!moved && r.s.row()) || (moved && r.s.state == Moved && r.to == was))
	if !same {
		return change{}, true, r.free(w)
	}
	var c change
	if moved {
		retarget(r.of.Page(), int(rid.Slot), to)
		release(r.cf.Page(), int(was.Slot))
		if r.cf != r.of {
			c.note(r.cf)
		}
	} else {
		forward(r.of.Page(), int(rid.Slot), to)
	}
	c.note(r.of)
	return c, false, nil
}

func (h *Heap) dropCopy(to, origin core.RowID) error {
	m := h.pool.Begin()
	w := writer{h, m}
	f, err := w.get(to.Page)
	if err != nil {
		return abort(m, err)
	}
	var c change
	if s, ok := slotOf(f.Page(), to.Slot); ok && s.copy() && getRID(stored(f.Page(), s)) == origin {
		release(f.Page(), int(to.Slot))
		c.note(f)
	}
	if err := m.Commit(); err != nil {
		return err
	}
	h.settle(c)
	return nil
}

func (h *Heap) Delete(rid core.RowID) error {
	if err := h.usable(); err != nil {
		return err
	}
	m := h.pool.Begin()
	if err := h.delete(m, rid); err != nil {
		return abort(m, err)
	}
	return m.Commit()
}

func (h *Heap) DeleteMTR(m *bufpool.MTR, rid core.RowID) error {
	if err := h.owns(m); err != nil {
		return err
	}
	return h.delete(m, rid)
}

func (h *Heap) delete(m *bufpool.MTR, rid core.RowID) error {
	w := writer{h, m}
	f, err := w.get(rid.Page)
	if err != nil {
		return err
	}
	s, ok := slotOf(f.Page(), rid.Slot)
	if !ok || !(s.row() || s.state == Moved) {
		return errors.Join(fmt.Errorf("scutedb/heap: delete %v: %w", rid, ErrNoRow), w.put(f))
	}
	bury(f.Page(), int(rid.Slot))
	return nil
}

func (h *Heap) Reclaim(rid core.RowID) error {
	if err := h.usable(); err != nil {
		return err
	}
	m := h.pool.Begin()
	c, err := h.reclaim(m, rid)
	if err != nil {
		return abort(m, err)
	}
	if err := m.Commit(); err != nil {
		return err
	}
	h.settle(c)
	return nil
}

func (h *Heap) ReclaimMTR(m *bufpool.MTR, rid core.RowID) error {
	if err := h.owns(m); err != nil {
		return err
	}
	c, err := h.reclaim(m, rid)
	if err != nil {
		return err
	}
	for _, mk := range c.marks {
		h.hint(mk.id, mk.free)
	}
	return nil
}

func (h *Heap) reclaim(m *bufpool.MTR, rid core.RowID) (change, error) {
	w := writer{h, m}
	r, err := h.pair(w, rid)
	if err != nil {
		return change{}, err
	}
	if !r.ok || r.s.state != Tombstone {
		return change{}, errors.Join(fmt.Errorf("scutedb/heap: reclaim %v: %w", rid, ErrNotTombstone), r.free(w))
	}
	var c change
	if r.s.forward() {
		release(r.cf.Page(), int(r.to.Slot))
		if r.cf != r.of {
			c.note(r.cf)
		}
	}
	release(r.of.Page(), int(rid.Slot))
	c.note(r.of)
	return c, nil
}
