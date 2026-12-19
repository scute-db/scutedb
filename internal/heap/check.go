package heap

import (
	"fmt"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

type Stats struct {
	Pages      int
	Live       int
	Tombstones int
	Moved      int
	Copies     int
	FreeSlots  int
	FreeBytes  int
}

func (s Stats) Rows() int { return s.Live + s.Moved }

func (h *Heap) walk(fn func(id core.PageID, p page.Page) error) error {
	l := reader{h}
	seen := map[core.PageID]bool{}
	for id := h.head; id != 0; {
		if seen[id] {
			return fmt.Errorf("%w: page %d is reached twice, so the chain loops", ErrCorrupt, id)
		}
		seen[id] = true
		f, err := l.get(id)
		if err != nil {
			return err
		}
		next := nextOf(f.Page())
		if err := fn(id, f.Page()); err != nil {
			return h.drop(f, err)
		}
		if err := l.put(f); err != nil {
			return err
		}
		id = next
	}
	return nil
}

func (h *Heap) Stats() (Stats, error) {
	var st Stats
	err := h.walk(func(id core.PageID, p page.Page) error {
		st.Pages++
		st.FreeBytes += avail(p)
		for i := 0; i < count(p); i++ {
			s := slotAt(p, i)
			switch {
			case s.state == Free:
				st.FreeSlots++
			case s.state == Tombstone:
				st.Tombstones++
			case s.state == Moved:
				st.Moved++
			case s.copy():
				st.Copies++
			default:
				st.Live++
			}
		}
		return nil
	})
	return st, err
}

func (h *Heap) chain() (map[core.PageID]bool, error) {
	ids := map[core.PageID]bool{}
	err := h.walk(func(id core.PageID, p page.Page) error {
		ids[id] = true
		return nil
	})
	return ids, err
}

func (h *Heap) Validate() error {
	type image struct {
		id core.PageID
		p  page.Page
	}
	var images []image
	known := map[core.PageID]bool{}
	err := h.walk(func(id core.PageID, p page.Page) error {
		if err := ValidatePage(p, id); err != nil {
			return fmt.Errorf("%w: %w", ErrCorrupt, err)
		}
		images = append(images, image{id: id, p: append(page.Page(nil), p...)})
		known[id] = true
		return nil
	})
	if err != nil {
		return err
	}
	linked := func(id core.PageID) (bool, error) {
		if known[id] {
			return true, nil
		}
		fresh, err := h.chain()
		if err != nil {
			return false, err
		}
		known = fresh
		return known[id], nil
	}
	l := reader{h}
	for _, im := range images {
		for i := 0; i < count(im.p); i++ {
			s := slotAt(im.p, i)
			rid := core.RowID{Page: im.id, Slot: uint16(i)}
			var other core.PageID
			switch {
			case s.forward():
				r, err := h.pair(l, rid)
				if err != nil {
					return err
				}
				if err := r.free(l); err != nil {
					return err
				}
				if !r.s.forward() {
					continue
				}
				other = r.to.Page
			case s.copy():
				other = getRID(stored(im.p, s)).Page
			default:
				continue
			}
			ok, err := linked(other)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: slot %v links to page %d, which is not in the heap's chain", ErrCorrupt, rid, other)
			}
		}
	}
	return nil
}
