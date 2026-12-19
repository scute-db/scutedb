package exec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func rowpathKey(t testing.TB, id int64) []byte {
	t.Helper()
	k, err := record.EncodeKey([]record.Type{record.Int64}, []record.Value{iv(id)})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestGetAnnouncesARangeThatHoldsItsKeyAndNoOtherKey(t *testing.T) {
	w := newWorld(t, 32)
	for id := int64(4); id <= 6; id++ {
		if _, err := w.t.Insert(nil, []record.Value{iv(id), tv("ams"), iv(30), fv(1), bv(true), tv("n")}); err != nil {
			t.Fatal(err)
		}
	}
	rec := &recorder{}
	if _, err := Get(rec.ctx(), w.t, []record.Value{iv(5)}); err != nil {
		t.Fatal(err)
	}
	if len(rec.reads) != 1 {
		t.Fatalf("get announced %d reads, want 1", len(rec.reads))
	}
	lo, hi := rec.reads[0].lo, rec.reads[0].hi
	if !bytes.Equal(lo, rowpathKey(t, 5)) {
		t.Fatalf("the range starts at %x, want the key %x", lo, rowpathKey(t, 5))
	}
	if bytes.Compare(lo, hi) >= 0 {
		t.Fatalf("the range [%x, %x) is empty, so it does not hold the key that is read", lo, hi)
	}
	if bytes.Compare(hi, rowpathKey(t, 6)) > 0 {
		t.Fatalf("the range [%x, %x) reaches the next key %x", lo, hi, rowpathKey(t, 6))
	}
}

func TestARowThatTurnsInvisibleAfterTheScanIsNeitherUpdatedNorDeleted(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(41)), 50)
	for _, c := range []struct {
		name string
		run  func(ctx *Ctx) (int, error)
	}{
		{"update", func(ctx *Ctx) (int, error) { return Update(ctx, w.t, nil, []Assign{Set("age", iv(7))}) }},
		{"delete", func(ctx *Ctx) (int, error) { return Delete(ctx, w.t, nil) }},
	} {
		asked := map[core.RowID]int{}
		ctx := &Ctx{Visible: func(rid core.RowID, _ heap.TupleHeader) bool {
			asked[rid]++
			return asked[rid] == 1
		}}
		n, err := c.run(ctx)
		if n != 0 || err != nil {
			t.Fatalf("%s: changed %d rows that had turned invisible: %v", c.name, n, err)
		}
		if len(asked) != len(w.model) {
			t.Fatalf("%s: visible was asked about %d rows, the table has %d", c.name, len(asked), len(w.model))
		}
		for rid, times := range asked {
			if times != 2 {
				t.Fatalf("%s: visible was asked %d times about row %v, want once in the scan and once under the write lock", c.name, times, rid)
			}
		}
		w.agree(t)
	}
}

func rowpathStamp(t testing.TB, w *world, rid core.RowID, row []record.Value, xmin, xmax uint64) heap.TupleHeader {
	t.Helper()
	rec, err := record.Encode(w.t.Def().Current(), row)
	if err != nil {
		t.Fatal(err)
	}
	f, err := w.pool.Fetch(rid.Page)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	p := f.Page()
	at := bytes.Index(p, rec) - heap.TupleHeaderSize
	if at >= heap.PageHeaderSize {
		binary.BigEndian.PutUint64(p[at:], xmin)
		binary.BigEndian.PutUint64(p[at+8:], xmax)
	}
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	if at < heap.PageHeaderSize {
		t.Fatalf("row %v was not found on page %d", rid, rid.Page)
	}
	return heap.TupleHeader{Xmin: xmin, Xmax: xmax}
}

func TestVisibleReceivesTheHeaderStoredWithEachRowOnEveryPath(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	rids := map[int64]core.RowID{}
	for id := int64(1); id <= 6; id++ {
		row := []record.Value{iv(id), tv("ams"), iv(30), fv(1), bv(true), tv(fmt.Sprintf("n%d", id))}
		rid, err := w.t.Insert(nil, row)
		if err != nil {
			t.Fatal(err)
		}
		rids[id], w.model[id] = rid, row
	}
	want := rowpathStamp(t, w, rids[3], w.model[3], 7, 9)
	var got []heap.TupleHeader
	ctx := &Ctx{Visible: func(rid core.RowID, h heap.TupleHeader) bool {
		if rid == rids[3] {
			got = append(got, h)
		}
		return h.Xmax == 0
	}}
	received := func(what string, times int) {
		t.Helper()
		if len(got) != times {
			t.Fatalf("%s: visible was asked %d times about the stamped row, want %d", what, len(got), times)
		}
		for _, h := range got {
			if h != want {
				t.Fatalf("%s: visible received %+v, the row stores %+v", what, h, want)
			}
		}
		got = nil
	}
	if rows := drain(t, NewSeqScan(ctx, w.t)); len(rows) != 5 {
		t.Fatalf("a seq scan returned %d rows, want the 5 whose header shows no deleter", len(rows))
	}
	received("seq scan", 1)
	op, err := Plan(ctx, w.t, Query{Where: []Pred{Eq("id", iv(3))}})
	if err != nil {
		t.Fatal(err)
	}
	if rows := drain(t, op); len(rows) != 0 {
		t.Fatalf("an index scan returned the row its header hides: %v", rows)
	}
	received("index scan", 1)
	if _, err := Get(ctx, w.t, []record.Value{iv(3)}); !errors.Is(err, table.ErrNotFound) {
		t.Fatalf("get of the row its header hides: %v", err)
	}
	received("get", 1)
	if _, err := Get(ctx, w.t, []record.Value{iv(2)}); err != nil {
		t.Fatalf("get of a row with a zero header: %v", err)
	}
	seen := 0
	late := &Ctx{Visible: func(rid core.RowID, h heap.TupleHeader) bool {
		if rid != rids[3] {
			return true
		}
		got = append(got, h)
		seen++
		return seen%2 == 1 || h.Xmax == 0
	}}
	if n, err := Update(late, w.t, nil, []Assign{Set("age", iv(31))}); n != 5 || err != nil {
		t.Fatalf("update changed %d rows, want the 5 visible ones: %v", n, err)
	}
	received("update", 2)
	if n, err := Delete(late, w.t, nil); n != 5 || err != nil {
		t.Fatalf("delete removed %d rows, want the 5 visible ones: %v", n, err)
	}
	received("delete", 2)
	left := drain(t, NewSeqScan(nil, w.t))
	if len(left) != 1 || left[0].ID != rids[3] || rowKey(left[0].Values) != rowKey(w.model[3]) || left[0].Header != want {
		t.Fatalf("the hidden row did not survive untouched: %+v", left)
	}
	mustCheck(t, w.t)
}
