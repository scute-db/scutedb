package db

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sort"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/table"
)

func chainPages(h *heap.Heap) ([]core.PageID, error) {
	var out []core.PageID
	seen := map[core.PageID]bool{}
	for id := h.Head(); id != 0; {
		if seen[id] {
			return nil, fmt.Errorf("%w: catalog page %d is reached twice", ErrBadCatalog, id)
		}
		seen[id] = true
		img, err := h.PageImage(id)
		if err != nil {
			return nil, err
		}
		info, err := heap.Inspect(img)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
		id = info.Next
	}
	return out, nil
}

func allocated(s *pagestore.Store) []core.PageID {
	skip := map[core.PageID]bool{}
	for _, ids := range [][]core.PageID{s.FreePages(), s.PendingPages(), s.ListPages()} {
		for _, id := range ids {
			skip[id] = true
		}
	}
	var out []core.PageID
	for id := core.PageID(1); id < s.Meta().NextPage; id++ {
		if !skip[id] {
			out = append(out, id)
		}
	}
	return out
}

func (d *DB) Check() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.usable(); err != nil {
		return err
	}
	held := map[uint32]*table.Shared{}
	for _, t := range d.sorted() {
		s := t.Share()
		defer s.Release()
		held[t.ID()] = s
	}
	if err := d.cat.Check(); err != nil {
		return err
	}
	if err := d.cs.heap.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrBadCatalog, err)
	}
	stored, err := loadCatalog(d.cs.heap)
	if err != nil {
		return err
	}
	if !bytes.Equal(stored.bytes, d.cs.bytes) || !bytes.Equal(stored.bytes, d.cat.Encode()) || !reflect.DeepEqual(stored.rows, d.cs.rows) {
		return fmt.Errorf("%w: the catalog in its pages differs from the catalog in memory", ErrMismatch)
	}
	owned, err := chainPages(d.cs.heap)
	if err != nil {
		return err
	}
	owned = append(owned, d.orphans...)
	defs := d.cat.Tables()
	if len(defs) != len(d.tables) {
		return fmt.Errorf("%w: %d tables in the catalog, %d open", ErrMismatch, len(defs), len(d.tables))
	}
	for _, def := range defs {
		s, ok := held[def.ID]
		if !ok {
			return fmt.Errorf("%w: table %q is in the catalog but not open", ErrMismatch, def.Name)
		}
		got, err := s.Def()
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(got, def) {
			return fmt.Errorf("%w: table %q differs from its catalog entry", ErrMismatch, def.Name)
		}
		if _, err := s.Check(); err != nil {
			return err
		}
		ids, err := s.Pages()
		if err != nil {
			return err
		}
		owned = append(owned, ids...)
	}
	return checkOwners(owned, allocated(d.store))
}

func (d *DB) Validate() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.usable(); err != nil {
		return err
	}
	if err := d.cs.heap.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrBadCatalog, err)
	}
	for _, t := range d.sorted() {
		if err := t.Validate(); err != nil {
			return err
		}
	}
	if err := d.store.Verify(); err != nil {
		return err
	}
	err := d.store.VerifyPages()
	if errors.Is(err, pagestore.ErrCorrupt) {
		return fmt.Errorf("%w: %w", core.ErrCorrupt, err)
	}
	return err
}

func checkOwners(owned, alloc []core.PageID) error {
	sort.Slice(owned, func(i, j int) bool { return owned[i] < owned[j] })
	for i := 1; i < len(owned); i++ {
		if owned[i] == owned[i-1] {
			return fmt.Errorf("%w: page %d belongs to two structures", ErrMismatch, owned[i])
		}
	}
	var leaked []core.PageID
	i := 0
	for _, id := range alloc {
		if i < len(owned) && owned[i] == id {
			i++
			continue
		}
		leaked = append(leaked, id)
	}
	if i < len(owned) {
		return fmt.Errorf("%w: page %d is owned by a structure but not allocated (%d pages are allocated, structures own %d)", ErrMismatch, owned[i], len(alloc), len(owned))
	}
	if len(leaked) > 0 {
		return fmt.Errorf("%w: %d pages, the first is page %d (%d pages are allocated, structures own %d)", ErrLeaked, len(leaked), leaked[0], len(alloc), len(owned))
	}
	return nil
}
