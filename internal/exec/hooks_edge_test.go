package exec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func TestGetAnnouncesTheKeyRangeThatHoldsExactlyItsPrimaryKey(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(46)), 50)
	primary := w.t.Def().Primary().Name
	for _, c := range []struct {
		id      int64
		present bool
	}{{-150, true}, {-3, true}, {4, true}, {193, true}, {5, false}, {255, false}, {-1, false}} {
		rec := &recorder{}
		pk := []record.Value{iv(c.id)}
		_, err := Get(rec.ctx(), w.t, pk)
		if c.present && err != nil {
			t.Fatalf("get %d: %v", c.id, err)
		}
		if !c.present && !errors.Is(err, table.ErrNotFound) {
			t.Fatalf("get of the missing id %d: %v", c.id, err)
		}
		ix, err := NewIndexScan(nil, w.t, primary, Range{Prefix: pk})
		if err != nil {
			t.Fatal(err)
		}
		lo, hi := ix.Bounds()
		key, err := record.EncodeKey([]record.Type{record.Int64}, pk)
		if err != nil {
			t.Fatal(err)
		}
		if len(rec.reads) != 1 {
			t.Fatalf("get %d announced %d reads", c.id, len(rec.reads))
		}
		got := rec.reads[0]
		if got.table != "people" || got.index != primary {
			t.Fatalf("get %d announced %q.%q", c.id, got.table, got.index)
		}
		if !bytes.Equal(got.lo, key) || !bytes.Equal(got.lo, lo) || !bytes.Equal(got.hi, hi) {
			t.Fatalf("get %d announced [%x, %x), an index scan for the same key reads [%x, %x)", c.id, got.lo, got.hi, lo, hi)
		}
		for _, n := range []struct {
			id     int64
			inside bool
		}{{c.id - 1, false}, {c.id, true}, {c.id + 1, false}} {
			k, err := record.EncodeKey([]record.Type{record.Int64}, []record.Value{iv(n.id)})
			if err != nil {
				t.Fatal(err)
			}
			if inside := bytes.Compare(got.lo, k) <= 0 && bytes.Compare(k, got.hi) < 0; inside != n.inside {
				t.Fatalf("get %d announced [%x, %x): the key of id %d inside is %v, want %v", c.id, got.lo, got.hi, n.id, inside, n.inside)
			}
		}
	}
}

func stampHeaders(t *testing.T, w *world) map[core.RowID]heap.TupleHeader {
	t.Helper()
	want := map[core.RowID]heap.TupleHeader{}
	for i, r := range drain(t, NewSeqScan(nil, w.t)) {
		hdr := heap.TupleHeader{Xmin: uint64(1000 + i), Xmax: uint64(5000 + 3*i)}
		f, err := w.pool.Fetch(r.ID.Page)
		if err != nil {
			t.Fatal(err)
		}
		w.pool.WLatch(f)
		info, err := heap.Inspect(f.Page())
		if err != nil || int(r.ID.Slot) >= len(info.Slots) {
			t.Fatalf("row %v: %d slots, %v", r.ID, len(info.Slots), err)
		}
		slot := info.Slots[r.ID.Slot]
		if slot.State != heap.Live || slot.Copy {
			t.Fatalf("row %v is not a plain live row: %+v", r.ID, slot)
		}
		binary.BigEndian.PutUint64(f.Page()[slot.Offset:], hdr.Xmin)
		binary.BigEndian.PutUint64(f.Page()[slot.Offset+8:], hdr.Xmax)
		w.pool.WUnlatch(f)
		if err := w.pool.Unpin(f, true); err != nil {
			t.Fatal(err)
		}
		want[r.ID] = hdr
	}
	return want
}

func TestEveryScanHandsTheVisibleHookEachRowsStoredTupleHeader(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(57)), 200)
	want := stampHeaders(t, w)
	for _, c := range []struct {
		name string
		open func(ctx *Ctx) (Operator, error)
	}{
		{"seq scan", func(ctx *Ctx) (Operator, error) { return NewSeqScan(ctx, w.t), nil }},
		{"tree index scan", func(ctx *Ctx) (Operator, error) { return NewIndexScan(ctx, w.t, "by_age", Range{}) }},
		{"tree prefix scan", func(ctx *Ctx) (Operator, error) {
			return NewIndexScan(ctx, w.t, "by_city_age", Range{Prefix: []record.Value{tv("ber")}})
		}},
		{"bitmap index scan", func(ctx *Ctx) (Operator, error) { return NewIndexScan(ctx, w.t, "bm_city", Range{}) }},
		{"bitmap and", func(ctx *Ctx) (Operator, error) {
			return NewBitmapAnd(ctx, w.t, []IndexEq{{"bm_city", tv("ams")}, {"bm_flag", bv(true)}})
		}},
		{"planned bitmap and", func(ctx *Ctx) (Operator, error) {
			return Plan(ctx, w.t, Query{Where: []Pred{Eq("city", tv("cai")), Eq("flag", bv(false))}})
		}},
		{"planned index scan", func(ctx *Ctx) (Operator, error) {
			return Plan(ctx, w.t, Query{Where: []Pred{Gte("age", iv(10))}, Columns: []string{"age", "id"}})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			asked := map[core.RowID]heap.TupleHeader{}
			op, err := c.open(&Ctx{Visible: func(rid core.RowID, h heap.TupleHeader) bool {
				asked[rid] = h
				return true
			}})
			if err != nil {
				t.Fatal(err)
			}
			rows := drain(t, op)
			if len(rows) == 0 || len(asked) != len(rows) {
				t.Fatalf("%d rows, the hook was asked about %d", len(rows), len(asked))
			}
			for _, r := range rows {
				hdr, ok := want[r.ID]
				if !ok || hdr == (heap.TupleHeader{}) {
					t.Fatalf("row %v was never stamped", r.ID)
				}
				if asked[r.ID] != hdr || r.Header != hdr {
					t.Fatalf("row %v: the hook saw %+v, the row carries %+v, the heap holds %+v", r.ID, asked[r.ID], r.Header, hdr)
				}
			}
		})
	}
}
