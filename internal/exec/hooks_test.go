package exec

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

type readCall struct {
	table, index string
	lo, hi       []byte
}

type recorder struct {
	reads   []readCall
	seen    map[core.RowID]bool
	headers int
	hide    func(core.RowID) bool
	fail    error
}

func (r *recorder) ctx() *Ctx {
	r.seen = map[core.RowID]bool{}
	return &Ctx{
		OnRead: func(tbl, index string, lo, hi []byte) error {
			r.reads = append(r.reads, readCall{tbl, index, append([]byte(nil), lo...), append([]byte(nil), hi...)})
			return r.fail
		},
		Visible: func(rid core.RowID, h heap.TupleHeader) bool {
			r.seen[rid] = true
			if h == (heap.TupleHeader{}) {
				r.headers++
			}
			return r.hide == nil || !r.hide(rid)
		},
	}
}

func TestScansAnnounceTheirRangeOnceBeforeReading(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(31)), 300)
	rec := &recorder{}
	ctx := rec.ctx()
	s := NewSeqScan(ctx, w.t)
	if len(rec.reads) != 0 {
		t.Fatal("building a plan must not announce a read")
	}
	rows := drain(t, s)
	if len(rec.reads) != 1 || rec.reads[0].table != "people" || rec.reads[0].index != "" || rec.reads[0].lo != nil || rec.reads[0].hi != nil {
		t.Fatalf("seq scan reads %+v", rec.reads)
	}
	if len(rec.seen) != len(rows) || rec.headers != len(rows) {
		t.Fatalf("visible saw %d rows, %d zero headers, scan returned %d", len(rec.seen), rec.headers, len(rows))
	}
	rec.reads = nil
	ix, err := NewIndexScan(ctx, w.t, "by_age", Range{Lo: &Bound{Value: iv(5)}, Hi: &Bound{Value: iv(9), Inclusive: true}})
	if err != nil {
		t.Fatal(err)
	}
	drain(t, ix)
	lo, hi := ix.Bounds()
	if len(rec.reads) != 1 || rec.reads[0].index != "by_age" || !bytes.Equal(rec.reads[0].lo, lo) || !bytes.Equal(rec.reads[0].hi, hi) {
		t.Fatalf("index scan reads %+v", rec.reads)
	}
	five, _ := record.EncodeKey([]record.Type{record.Int64}, []record.Value{iv(5)})
	nine, _ := record.EncodeKey([]record.Type{record.Int64}, []record.Value{iv(9)})
	if !bytes.Equal(lo, successor(five)) || !bytes.Equal(hi, successor(nine)) {
		t.Fatalf("bounds %x %x do not bracket (5, 9]", lo, hi)
	}
	rec.reads = nil
	bm, err := NewBitmapAnd(ctx, w.t, []IndexEq{{"bm_city", tv("ams")}, {"bm_flag", bv(true)}})
	if err != nil {
		t.Fatal(err)
	}
	drain(t, bm)
	if len(rec.reads) != 2 || rec.reads[0].index != "bm_city" || rec.reads[1].index != "bm_flag" {
		t.Fatalf("bitmap reads %+v", rec.reads)
	}
	rec.reads = nil
	if _, err := Get(ctx, w.t, []record.Value{iv(-893)}); err != nil {
		t.Fatal(err)
	}
	if len(rec.reads) != 1 || rec.reads[0].index != w.t.Def().Primary().Name {
		t.Fatalf("get reads %+v", rec.reads)
	}
}

func TestARefusedReadStopsEveryOperatorBeforeItReadsAnything(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(32)), 100)
	boom := errors.New("lock refused")
	rec := &recorder{fail: boom}
	ctx := rec.ctx()
	ix, _ := NewIndexScan(ctx, w.t, "by_age", Range{})
	bm, _ := NewBitmapAnd(ctx, w.t, []IndexEq{{"bm_city", tv("ams")}})
	for _, op := range []Operator{NewSeqScan(ctx, w.t), ix, bm} {
		if op.Next() || !errors.Is(op.Err(), boom) {
			t.Fatalf("%s: %v", Explain(op), op.Err())
		}
	}
	if len(rec.seen) != 0 {
		t.Fatal("rows were read after the refusal")
	}
	if _, err := Get(ctx, w.t, []record.Value{iv(4)}); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if n, err := Update(ctx, w.t, nil, []Assign{Set("age", iv(1))}); !errors.Is(err, boom) || n != 0 {
		t.Fatal(n, err)
	}
	if n, err := Delete(ctx, w.t, nil); !errors.Is(err, boom) || n != 0 {
		t.Fatal(n, err)
	}
	w.agree(t)
}

func TestInvisibleRowsAreSkippedByReadsUpdatesAndDeletes(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(33)), 400)
	hidden := map[core.RowID]bool{}
	rows := drain(t, NewSeqScan(nil, w.t))
	for i, r := range rows {
		if i%3 == 0 {
			hidden[r.ID] = true
		}
	}
	rec := &recorder{hide: func(rid core.RowID) bool { return hidden[rid] }}
	ctx := rec.ctx()
	visible := map[int64]bool{}
	for _, r := range rows {
		if !hidden[r.ID] {
			visible[r.Values[cID].Int()] = true
		}
	}
	r := rand.New(rand.NewSource(34))
	for i := 0; i < 100; i++ {
		q := Query{Where: randPreds(r, r.Intn(3))}
		op, err := Plan(ctx, w.t, q)
		if err != nil {
			t.Fatal(err)
		}
		got := drain(t, op)
		want := 0
		for id := range w.brute(q.Where) {
			if visible[id] {
				want++
			}
		}
		if len(got) != want {
			t.Fatalf("%s: %d visible rows, want %d", Explain(op), len(got), want)
		}
		for _, g := range got {
			if hidden[g.ID] {
				t.Fatal("an invisible row came back")
			}
		}
	}
	for _, row := range rows {
		_, err := Get(ctx, w.t, []record.Value{row.Values[cID]})
		if hidden[row.ID] != (err != nil) {
			t.Fatalf("get of row %v: %v", row.ID, err)
		}
	}
	n, err := Update(ctx, w.t, nil, []Assign{Set("age", iv(7))})
	if err != nil || n != len(visible) {
		t.Fatalf("update touched %d of %d visible rows: %v", n, len(visible), err)
	}
	n, err = Delete(ctx, w.t, nil)
	if err != nil || n != len(visible) {
		t.Fatalf("delete touched %d of %d visible rows: %v", n, len(visible), err)
	}
	left := drain(t, NewSeqScan(nil, w.t))
	if len(left) != len(hidden) {
		t.Fatalf("%d rows left, want %d", len(left), len(hidden))
	}
	for _, l := range left {
		if !hidden[l.ID] || rowKey(l.Values) != rowKey(w.model[l.Values[cID].Int()]) {
			t.Fatalf("an invisible row was changed: %v", l.ID)
		}
	}
	mustCheck(t, w.t)
}

func TestANilContextAndAZeroContextBothMeanNoHooks(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(35)), 60)
	a := drain(t, NewSeqScan(nil, w.t))
	b := drain(t, NewSeqScan(&Ctx{}, w.t))
	if len(a) != 60 || !sameKeys(keysOf(a), keysOf(b)) {
		t.Fatal("hooks changed results")
	}
}
