package table

import (
	"encoding/binary"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
)

func stampHeaders(t *testing.T, w *world, rids []core.RowID) map[core.RowID]heap.TupleHeader {
	t.Helper()
	want := map[core.RowID]heap.TupleHeader{}
	for i, rid := range rids {
		hdr := heap.TupleHeader{Xmin: uint64(1000 + i), Xmax: uint64(5000 + 3*i)}
		f, err := w.pool.Fetch(rid.Page)
		if err != nil {
			t.Fatal(err)
		}
		w.pool.WLatch(f)
		info, err := heap.Inspect(f.Page())
		if err != nil || int(rid.Slot) >= len(info.Slots) {
			t.Fatalf("row %v: %d slots, %v", rid, len(info.Slots), err)
		}
		slot := info.Slots[rid.Slot]
		if slot.State != heap.Live || slot.Copy {
			t.Fatalf("row %v is not a plain live row: %+v", rid, slot)
		}
		binary.BigEndian.PutUint64(f.Page()[slot.Offset:], hdr.Xmin)
		binary.BigEndian.PutUint64(f.Page()[slot.Offset+8:], hdr.Xmax)
		w.pool.WUnlatch(f)
		if err := w.pool.Unpin(f, true); err != nil {
			t.Fatal(err)
		}
		got, _, err := w.t.heap.ReadTuple(rid)
		if err != nil || got != hdr {
			t.Fatalf("row %v: the heap holds %+v, stamped %+v: %v", rid, got, hdr, err)
		}
		want[rid] = hdr
	}
	return want
}

func TestEveryReadPathCarriesANonZeroStoredTupleHeader(t *testing.T) {
	w, rids := rowOpsWorld(t)
	want := stampHeaders(t, w, rids)
	r, err := w.t.Get(nil, pk(2))
	if err != nil || r.Header != want[rids[2]] {
		t.Fatalf("Get carries %+v, want %+v: %v", r.Header, want[rids[2]], err)
	}
	r, err = w.t.GetBy(nil, "by_email", key(tv("e3")))
	if err != nil || r.Header != want[rids[3]] {
		t.Fatalf("GetBy carries %+v, want %+v: %v", r.Header, want[rids[3]], err)
	}
	for _, c := range []struct {
		name string
		open func() (*Iterator, error)
		rows int
	}{
		{"heap scan", func() (*Iterator, error) { return w.t.Scan(nil) }, 40},
		{"tree index scan", func() (*Iterator, error) { return w.t.IndexScan(nil, "by_code", nil, nil) }, 40},
		{"tree range scan", func() (*Iterator, error) { return w.t.ScanRange(nil, "by_email", nil, nil) }, 40},
		{"tree lookup", func() (*Iterator, error) { return w.t.Lookup(nil, "by_code", key(iv(4))) }, 8},
		{"bitmap index scan", func() (*Iterator, error) { return w.t.IndexScan(nil, "bm_name", nil, nil) }, 40},
		{"bitmap range scan", func() (*Iterator, error) { return w.t.ScanRange(nil, "bm_name", nil, nil) }, 40},
		{"bitmap lookup", func() (*Iterator, error) { return w.t.Lookup(nil, "bm_name", key(tv("n1"))) }, 10},
		{"select over a bitmap", func() (*Iterator, error) { return w.t.Select(nil, Eq("bm_name", tv("n2"))) }, 10},
		{"select over a tree", func() (*Iterator, error) { return w.t.Select(nil, Eq("by_code", iv(1))) }, 8},
		{"select of an OR", func() (*Iterator, error) {
			return w.t.Select(nil, Or(Eq("bm_name", tv("n0")), Eq("by_code", iv(2))))
		}, 16},
	} {
		t.Run(c.name, func(t *testing.T) {
			it, err := c.open()
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for it.Next() {
				r := it.Row()
				hdr, ok := want[r.ID]
				if !ok || hdr == (heap.TupleHeader{}) {
					t.Fatalf("row %v was never stamped", r.ID)
				}
				if r.Header != hdr {
					t.Fatalf("row %v carries %+v, the heap holds %+v", r.ID, r.Header, hdr)
				}
				n++
			}
			if err := it.Err(); err != nil || n != c.rows {
				t.Fatalf("%d rows, want %d: %v", n, c.rows, err)
			}
			if err := it.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
