package table

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
)

type bitScan struct {
	lo, hi  []byte
	exact   bool
	cur     string
	have    bool
	inValue bool
	started bool
	last    uint64
}

func (ix *index) nextValue(after string, have bool, lo, hi []byte) (string, bool) {
	best, found := "", false
	for k := range ix.bits {
		if have && k <= after {
			continue
		}
		if !have && lo != nil && k < string(lo) {
			continue
		}
		if hi != nil && k >= string(hi) {
			continue
		}
		if !found || k < best {
			best, found = k, true
		}
	}
	return best, found
}

func bitOf(rid core.RowID) (uint64, error) {
	if int(rid.Slot) >= heap.MaxSlots {
		return 0, fmt.Errorf("%w: row %v has a slot past %d, so it has no bitmap position", ErrInconsistent, rid, heap.MaxSlots-1)
	}
	return RowBit(rid), nil
}

func (it *Iterator) nextBit() bool {
	s := it.bits
	if it.ix.gone {
		return it.fail(fmt.Errorf("%w: %q was dropped during the scan", ErrNoIndex, it.ix.def.Name))
	}
	for {
		if !s.inValue {
			if s.exact {
				return it.fail(nil)
			}
			k, ok := it.ix.nextValue(s.cur, s.have, s.lo, s.hi)
			if !ok {
				return it.fail(nil)
			}
			s.cur, s.have, s.inValue, s.started = k, true, true, false
		}
		bi := it.ix.bits[s.cur].Iterator()
		if s.started {
			bi.SeekAfter(s.last)
		}
		v, ok := bi.Next()
		if !ok {
			s.inValue = false
			continue
		}
		s.last, s.started = v, true
		rid, err := RowAt(v)
		if err != nil {
			return it.fail(err)
		}
		hdr, rec, err := it.t.heap.ReadTuple(rid)
		if errors.Is(err, heap.ErrNoRow) {
			continue
		}
		if err != nil {
			return it.fail(err)
		}
		vals, err := it.t.decode(rec)
		if err != nil {
			return it.fail(err)
		}
		k, err := it.ix.key(vals)
		if err != nil {
			return it.fail(err)
		}
		if !bytes.Equal(k.prefix, []byte(s.cur)) {
			continue
		}
		it.row, it.key = Row{ID: rid, Header: hdr, Values: vals}, entry(k.prefix, rid)
		return true
	}
}
