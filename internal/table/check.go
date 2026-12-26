package table

import (
	"fmt"
	"sort"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
)

type Report struct {
	Rows    int
	Entries []int
}

type Shared struct {
	t    *Table
	done bool
}

func (t *Table) Share() *Shared {
	t.mu.RLock()
	return &Shared{t: t}
}

func (s *Shared) held() error {
	if s.done {
		return ErrReleased
	}
	return s.t.usable()
}

func (s *Shared) Def() (catalog.TableDef, error) {
	if s.done {
		return catalog.TableDef{}, ErrReleased
	}
	return s.t.def.Clone(), nil
}

func (s *Shared) Check() (Report, error) {
	if err := s.held(); err != nil {
		return Report{}, err
	}
	return s.t.check()
}

func (s *Shared) Pages() ([]core.PageID, error) {
	if err := s.held(); err != nil {
		return nil, err
	}
	return s.t.pages()
}

func (s *Shared) Release() {
	if s.done {
		return
	}
	s.done = true
	s.t.mu.RUnlock()
}

func (t *Table) Check() (Report, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return Report{}, err
	}
	return t.check()
}

func (s *Shared) Validate() error {
	if err := s.held(); err != nil {
		return err
	}
	return s.t.validate()
}

func (t *Table) Validate() error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return err
	}
	return t.validate()
}

func (t *Table) validate() error {
	if err := t.heap.Validate(); err != nil {
		return fmt.Errorf("scutedb/table: heap of %q: %w", t.def.Name, err)
	}
	for _, ix := range t.indexes {
		if ix.isBitmap() {
			continue
		}
		if err := ix.tree.Validate(); err != nil {
			return fmt.Errorf("scutedb/table: index %q of %q: %w", ix.def.Name, t.def.Name, err)
		}
	}
	return nil
}

func (t *Table) check() (Report, error) {
	if err := t.heap.Validate(); err != nil {
		return Report{}, fmt.Errorf("scutedb/table: heap of %q: %w", t.def.Name, err)
	}
	rep := Report{Entries: make([]int, len(t.indexes))}
	want := make([]map[string]core.RowID, len(t.indexes))
	owner := make([]map[string]core.RowID, len(t.indexes))
	for i := range t.indexes {
		want[i], owner[i] = map[string]core.RowID{}, map[string]core.RowID{}
	}
	it, err := t.heap.Scan()
	if err != nil {
		return Report{}, err
	}
	for it.Next() {
		rid := it.RowID()
		vals, err := t.decode(it.Record())
		if err != nil {
			return Report{}, err
		}
		rep.Rows++
		for i, ix := range t.indexes {
			k, err := ix.key(vals)
			if err != nil {
				return Report{}, err
			}
			want[i][string(entry(k.prefix, rid))] = rid
			if !ix.def.Unique || k.null {
				continue
			}
			if other, dup := owner[i][string(k.prefix)]; dup {
				return Report{}, fmt.Errorf("%w: rows %v and %v share a key of unique index %q", ErrInconsistent, other, rid, ix.def.Name)
			}
			owner[i][string(k.prefix)] = rid
		}
	}
	if err := it.Err(); err != nil {
		return Report{}, err
	}
	for i, ix := range t.indexes {
		if ix.isBitmap() {
			n, err := t.checkBits(ix, want[i])
			if err != nil {
				return Report{}, err
			}
			rep.Entries[i] = n
			continue
		}
		if err := ix.tree.Validate(); err != nil {
			return Report{}, fmt.Errorf("scutedb/table: index %q of %q: %w", ix.def.Name, t.def.Name, err)
		}
		n, err := t.checkEntries(ix, want[i])
		if err != nil {
			return Report{}, err
		}
		rep.Entries[i] = n
	}
	return rep, nil
}

func (t *Table) checkEntries(ix *index, want map[string]core.RowID) (int, error) {
	it := ix.tree.Scan(nil, nil)
	defer it.Close()
	n := 0
	for it.Next() {
		key, rid := it.Key(), it.RowID()
		if _, err := splitEntry(key, rid); err != nil {
			return 0, fmt.Errorf("index %q: %w", ix.def.Name, err)
		}
		if _, ok := want[string(key)]; !ok {
			return 0, fmt.Errorf("%w: index %q has an entry for row %v, which is not a live row with that key", ErrInconsistent, ix.def.Name, rid)
		}
		delete(want, string(key))
		n++
	}
	if err := it.Err(); err != nil {
		return 0, err
	}
	return n, missing(ix, want)
}

func (t *Table) checkBits(ix *index, want map[string]core.RowID) (int, error) {
	values := make([]string, 0, len(ix.bits))
	for k := range ix.bits {
		values = append(values, k)
	}
	sort.Strings(values)
	n := 0
	for _, k := range values {
		b := ix.bits[k]
		if b.IsEmpty() {
			return 0, fmt.Errorf("%w: bitmap index %q keeps an empty bitmap for key %x", ErrInconsistent, ix.def.Name, k)
		}
		var bad error
		b.ForEach(func(v uint64) bool {
			rid, err := RowAt(v)
			if err != nil {
				bad = fmt.Errorf("index %q: %w", ix.def.Name, err)
				return false
			}
			e := string(entry([]byte(k), rid))
			if _, ok := want[e]; !ok {
				bad = fmt.Errorf("%w: index %q has an entry for row %v, which is not a live row with that key", ErrInconsistent, ix.def.Name, rid)
				return false
			}
			delete(want, e)
			n++
			return true
		})
		if bad != nil {
			return 0, bad
		}
	}
	return n, missing(ix, want)
}

func missing(ix *index, want map[string]core.RowID) error {
	if len(want) > 0 {
		lack := make([]core.RowID, 0, len(want))
		for _, rid := range want {
			lack = append(lack, rid)
		}
		sort.Slice(lack, func(i, j int) bool {
			if lack[i].Page != lack[j].Page {
				return lack[i].Page < lack[j].Page
			}
			return lack[i].Slot < lack[j].Slot
		})
		return fmt.Errorf("%w: row %v has no entry in index %q (%d rows lack one)", ErrInconsistent, lack[0], ix.def.Name, len(lack))
	}
	return nil
}
