package table

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/scute-db/scutedb/internal/bitmap"
	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

type ikey struct {
	prefix []byte
	null   bool
}

func (ix *index) encode(vals []record.Value) (ikey, error) {
	b, err := record.EncodeKey(ix.types, vals)
	if err != nil {
		return ikey{}, fmt.Errorf("%w: index %q: %w", ErrBadKey, ix.def.Name, err)
	}
	if len(b) > MaxKeySize {
		return ikey{}, fmt.Errorf("%w: index %q needs %d bytes, at most %d fit", ErrKeyTooLarge, ix.def.Name, len(b), MaxKeySize)
	}
	k := ikey{prefix: b}
	for _, v := range vals {
		if v.IsNull() {
			k.null = true
		}
	}
	return k, nil
}

func (ix *index) key(row []record.Value) (ikey, error) {
	sub := make([]record.Value, len(ix.pos))
	for i, p := range ix.pos {
		sub[i] = row[p]
	}
	return ix.encode(sub)
}

func keysOf(ixs []*index, row []record.Value) ([]ikey, error) {
	out := make([]ikey, len(ixs))
	for i, ix := range ixs {
		k, err := ix.key(row)
		if err != nil {
			return nil, err
		}
		out[i] = k
	}
	return out, nil
}

func entry(prefix []byte, rid core.RowID) []byte {
	b := make([]byte, len(prefix)+RowIDSize)
	copy(b, prefix)
	binary.BigEndian.PutUint32(b[len(prefix):], uint32(rid.Page))
	binary.BigEndian.PutUint16(b[len(prefix)+4:], rid.Slot)
	return b
}

func splitEntry(key []byte, rid core.RowID) ([]byte, error) {
	if len(key) <= RowIDSize {
		return nil, fmt.Errorf("%w: index entry of %d bytes has no room for a key and a RowID", ErrInconsistent, len(key))
	}
	n := len(key) - RowIDSize
	got := core.RowID{Page: core.PageID(binary.BigEndian.Uint32(key[n:])), Slot: binary.BigEndian.Uint16(key[n+4:])}
	if got != rid {
		return nil, fmt.Errorf("%w: index entry ends in RowID %v but stores %v", ErrInconsistent, got, rid)
	}
	return key[:n], nil
}

func successor(prefix []byte) []byte {
	s := append([]byte(nil), prefix...)
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] != 0xFF {
			s[i]++
			return s[:i+1]
		}
	}
	return nil
}

func (ix *index) probe(prefix []byte) (core.RowID, bool, error) {
	it := ix.tree.Scan(prefix, successor(prefix))
	defer it.Close()
	for it.Next() {
		k := it.Key()
		if !bytes.HasPrefix(k, prefix) {
			break
		}
		if len(k) != len(prefix)+RowIDSize {
			return core.RowID{}, false, fmt.Errorf("%w: index %q entry of %d bytes under a %d-byte key", ErrInconsistent, ix.def.Name, len(k), len(prefix))
		}
		return it.RowID(), true, nil
	}
	return core.RowID{}, false, it.Err()
}

func (t *Table) unique(keys, old []ikey) error {
	for i, ix := range t.indexes {
		k := keys[i]
		if !ix.def.Unique || k.null {
			continue
		}
		if old != nil && bytes.Equal(old[i].prefix, k.prefix) {
			continue
		}
		rid, found, err := ix.probe(k.prefix)
		if err != nil {
			return err
		}
		if found {
			t.stats.dups.Add(1)
			return fmt.Errorf("%w: index %q of table %q already holds that key for row %v", ErrDuplicate, ix.def.Name, t.def.Name, rid)
		}
	}
	return nil
}

func prefixAt(keys []ikey, i int) []byte {
	if keys == nil {
		return nil
	}
	return keys[i].prefix
}

func (t *Table) maintain(ixs []*index, rid core.RowID, old, new []ikey) error {
	var done []int
	for i, ix := range ixs {
		o, n := prefixAt(old, i), prefixAt(new, i)
		if bytes.Equal(o, n) {
			continue
		}
		applied, err := t.swap(ix, rid, o, n)
		if applied {
			done = append(done, i)
		}
		if err != nil {
			errs := []error{err}
			for j := len(done) - 1; j >= 0; j-- {
				k := done[j]
				_, uerr := t.swap(ixs[k], rid, prefixAt(new, k), prefixAt(old, k))
				errs = append(errs, uerr)
			}
			return errors.Join(errs...)
		}
	}
	return nil
}

func (t *Table) step(stage string) error {
	if t.fault == nil {
		return nil
	}
	return t.fault(stage)
}

func (t *Table) run(stage string, pages *atomic.Uint64, work func(m *bufpool.MTR) error) (bool, error) {
	if err := t.step(stage); err != nil {
		return false, err
	}
	m := t.pool.Begin()
	if err := work(m); err != nil {
		return false, abort(m, err)
	}
	pages.Add(uint64(len(m.Modified())))
	return true, m.Commit()
}

func (t *Table) swap(ix *index, rid core.RowID, old, new []byte) (bool, error) {
	if ix.isBitmap() {
		return t.swapBits(ix, rid, old, new)
	}
	return t.run("index "+ix.def.Name, &t.stats.indexPages, func(m *bufpool.MTR) error {
		if old != nil {
			found, err := ix.tree.DeleteMTR(m, entry(old, rid))
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("%w: index %q has no entry for row %v", ErrInconsistent, ix.def.Name, rid)
			}
		}
		if new != nil {
			return ix.tree.PutMTR(m, entry(new, rid), rid)
		}
		return nil
	})
}

func RowBit(rid core.RowID) uint64 {
	return uint64(rid.Page)<<heap.SlotBits | uint64(rid.Slot)
}

func RowAt(v uint64) (core.RowID, error) {
	if v>>heap.SlotBits > math.MaxUint32 {
		return core.RowID{}, fmt.Errorf("%w: bitmap value %d is past the last page", ErrInconsistent, v)
	}
	return core.RowID{Page: core.PageID(v >> heap.SlotBits), Slot: uint16(v & (heap.MaxSlots - 1))}, nil
}

func (t *Table) swapBits(ix *index, rid core.RowID, old, new []byte) (bool, error) {
	if err := t.step("index " + ix.def.Name); err != nil {
		return false, err
	}
	if int(rid.Slot) >= heap.MaxSlots {
		return false, fmt.Errorf("%w: row %v has a slot past %d and cannot go in bitmap index %q", ErrInconsistent, rid, heap.MaxSlots-1, ix.def.Name)
	}
	v := RowBit(rid)
	if old != nil && !ix.bits[string(old)].Contains(v) {
		return false, fmt.Errorf("%w: index %q has no entry for row %v", ErrInconsistent, ix.def.Name, rid)
	}
	if new != nil && ix.bits[string(new)].Contains(v) {
		return false, fmt.Errorf("%w: index %q already has this entry for row %v", ErrInconsistent, ix.def.Name, rid)
	}
	if old != nil {
		b := ix.bits[string(old)]
		b.Remove(v)
		if b.IsEmpty() {
			delete(ix.bits, string(old))
		}
	}
	if new != nil {
		b := ix.bits[string(new)]
		if b == nil {
			b = bitmap.New()
			ix.bits[string(new)] = b
		}
		b.Add(v)
	}
	return true, nil
}

func (t *Table) prepare(vals []record.Value) ([]byte, []ikey, error) {
	rec, err := record.Encode(t.def.Current(), vals)
	if err != nil {
		return nil, nil, fmt.Errorf("scutedb/table: row for %q: %w", t.def.Name, err)
	}
	if len(rec) > heap.MaxRecordSize {
		return nil, nil, fmt.Errorf("scutedb/table: row for %q: %w: %d bytes, at most %d", t.def.Name, heap.ErrRecordTooLarge, len(rec), heap.MaxRecordSize)
	}
	keys, err := keysOf(t.indexes, vals)
	if err != nil {
		return nil, nil, err
	}
	return rec, keys, nil
}

func (t *Table) heapInsert(rec []byte) (core.RowID, bool, error) {
	var rid core.RowID
	applied, err := t.run("heap insert", &t.stats.heapPages, func(m *bufpool.MTR) error {
		var err error
		rid, err = t.heap.InsertMTR(m, rec)
		return err
	})
	return rid, applied, err
}

func (t *Table) heapUpdate(rid core.RowID, rec []byte) (bool, error) {
	return t.run("heap update", &t.stats.heapPages, func(m *bufpool.MTR) error {
		_, err := t.heap.UpdateMTR(m, rid, rec)
		return err
	})
}

func (t *Table) heapDelete(rid core.RowID) (bool, error) {
	return t.run("heap delete", &t.stats.heapPages, func(m *bufpool.MTR) error {
		return t.heap.DeleteMTR(m, rid)
	})
}

func (t *Table) heapReclaim(rid core.RowID) (bool, error) {
	return t.run("heap reclaim", &t.stats.heapPages, func(m *bufpool.MTR) error {
		return t.heap.ReclaimMTR(m, rid)
	})
}

func (t *Table) heapRemove(rid core.RowID) error {
	applied, err := t.heapDelete(rid)
	if !applied {
		return err
	}
	_, rerr := t.heapReclaim(rid)
	return errors.Join(err, rerr)
}

func (t *Table) heapRestore(rid core.RowID, rec []byte) error {
	_, err := t.heapUpdate(rid, rec)
	return err
}

func (t *Table) Insert(ctx *Ctx, vals []record.Value) (core.RowID, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.usable(); err != nil {
		return core.RowID{}, err
	}
	rec, keys, err := t.prepare(vals)
	if err != nil {
		return core.RowID{}, err
	}
	if err := t.unique(keys, nil); err != nil {
		return core.RowID{}, err
	}
	rid, applied, err := t.heapInsert(rec)
	if err != nil {
		if applied {
			err = errors.Join(err, t.heapRemove(rid))
		}
		return core.RowID{}, err
	}
	if err := t.maintain(t.indexes, rid, nil, keys); err != nil {
		return core.RowID{}, errors.Join(err, t.heapRemove(rid))
	}
	t.stats.inserts.Add(1)
	return rid, nil
}

type found struct {
	rid  core.RowID
	hdr  heap.TupleHeader
	rec  []byte
	vals []record.Value
}

func (f found) row() Row { return Row{ID: f.rid, Header: f.hdr, Values: f.vals} }

func (t *Table) locate(pk []record.Value) (found, error) {
	p := t.primary()
	k, err := p.encode(pk)
	if err != nil {
		return found{}, err
	}
	if k.null {
		return found{}, ErrNotFound
	}
	return t.fetch(p, k.prefix)
}

func (t *Table) fetch(ix *index, prefix []byte) (found, error) {
	rid, ok, err := ix.probe(prefix)
	if err != nil {
		return found{}, err
	}
	if !ok {
		return found{}, ErrNotFound
	}
	f, err := t.read(rid)
	if errors.Is(err, heap.ErrNoRow) {
		return found{}, fmt.Errorf("%w: index %q points at row %v, which is not live", ErrInconsistent, ix.def.Name, rid)
	}
	if err != nil {
		return found{}, err
	}
	k, err := ix.key(f.vals)
	if err != nil {
		return found{}, err
	}
	if !bytes.Equal(k.prefix, prefix) {
		return found{}, fmt.Errorf("%w: index %q points at row %v, whose key differs", ErrInconsistent, ix.def.Name, rid)
	}
	return f, nil
}

func (t *Table) read(rid core.RowID) (found, error) {
	hdr, rec, err := t.heap.ReadTuple(rid)
	if err != nil {
		return found{}, err
	}
	vals, err := t.decode(rec)
	if err != nil {
		return found{}, err
	}
	return found{rid: rid, hdr: hdr, rec: rec, vals: vals}, nil
}

func (t *Table) Update(ctx *Ctx, pk []record.Value, vals []record.Value) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.usable(); err != nil {
		return err
	}
	f, err := t.locate(pk)
	if err != nil {
		return err
	}
	return t.update(f, vals)
}

func (t *Table) update(f found, vals []record.Value) error {
	rec, keys, err := t.prepare(vals)
	if err != nil {
		return err
	}
	old, err := keysOf(t.indexes, f.vals)
	if err != nil {
		return err
	}
	if err := t.unique(keys, old); err != nil {
		return err
	}
	if applied, err := t.heapUpdate(f.rid, rec); err != nil {
		if applied {
			err = errors.Join(err, t.heapRestore(f.rid, f.rec))
		}
		return err
	}
	if err := t.maintain(t.indexes, f.rid, old, keys); err != nil {
		return errors.Join(err, t.heapRestore(f.rid, f.rec))
	}
	t.stats.updates.Add(1)
	return nil
}

func (t *Table) Delete(ctx *Ctx, pk []record.Value) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.usable(); err != nil {
		return err
	}
	f, err := t.locate(pk)
	if err != nil {
		return err
	}
	_, err = t.remove(f)
	return err
}

func (t *Table) remove(f found) (bool, error) {
	rid := f.rid
	old, err := keysOf(t.indexes, f.vals)
	if err != nil {
		return false, err
	}
	if err := t.maintain(t.indexes, rid, old, nil); err != nil {
		return false, err
	}
	applied, err := t.heapDelete(rid)
	if !applied {
		return false, errors.Join(err, t.maintain(t.indexes, rid, nil, old))
	}
	t.stats.deletes.Add(1)
	if err != nil {
		err = fmt.Errorf("scutedb/table: row %v is deleted, but writing its page failed: %w", rid, err)
	}
	if _, rerr := t.heapReclaim(rid); rerr != nil {
		err = errors.Join(err, fmt.Errorf("scutedb/table: row %v is deleted but its slot was not reclaimed: %w", rid, rerr))
	}
	return true, err
}

func (t *Table) lockedRow(rid core.RowID, decide func(Row) (bool, error)) (found, bool, error) {
	if err := t.usable(); err != nil {
		return found{}, false, err
	}
	f, err := t.read(rid)
	if errors.Is(err, heap.ErrNoRow) {
		return found{}, false, nil
	}
	if err != nil {
		return found{}, false, err
	}
	ok, err := decide(f.row())
	if err != nil || !ok {
		return found{}, false, err
	}
	return f, true, nil
}

func (t *Table) UpdateRow(ctx *Ctx, rid core.RowID, change func(Row) ([]record.Value, bool, error)) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var vals []record.Value
	f, ok, err := t.lockedRow(rid, func(r Row) (bool, error) {
		v, ok, err := change(r)
		vals = v
		return ok, err
	})
	if err != nil || !ok {
		return false, err
	}
	if err := t.update(f, vals); err != nil {
		return false, err
	}
	return true, nil
}

func (t *Table) DeleteRow(ctx *Ctx, rid core.RowID, decide func(Row) (bool, error)) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	f, ok, err := t.lockedRow(rid, decide)
	if err != nil || !ok {
		return false, err
	}
	return t.remove(f)
}
