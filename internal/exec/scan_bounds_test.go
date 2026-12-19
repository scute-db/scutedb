package exec

import (
	"bytes"
	"math"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func TestChangingTheBoundsAnIndexScanHandsOutDoesNotChangeTheScan(t *testing.T) {
	w := scanlifeWorld(t)
	rec := &recorder{}
	ix, err := NewIndexScan(rec.ctx(), w.t, "by_age", Range{Lo: &Bound{Value: iv(3), Inclusive: true}, Hi: &Bound{Value: iv(6), Inclusive: true}})
	if err != nil {
		t.Fatal(err)
	}
	lo, hi := ix.Bounds()
	wantLo, wantHi := append([]byte(nil), lo...), append([]byte(nil), hi...)
	if len(lo) == 0 || len(hi) == 0 {
		t.Fatalf("bounds %x %x", lo, hi)
	}
	for i := range lo {
		lo[i] = 0xFF
	}
	for i := range hi {
		hi[i] = 0x00
	}
	if lo2, hi2 := ix.Bounds(); !bytes.Equal(lo2, wantLo) || !bytes.Equal(hi2, wantHi) {
		t.Fatalf("bounds became %x %x, want %x %x", lo2, hi2, wantLo, wantHi)
	}
	want := wantKeys(w.brute([]Pred{Gte("age", iv(3)), Lte("age", iv(6))}), nil)
	if got := keysOf(drain(t, ix)); len(got) == 0 || !sameKeys(got, want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
	if len(rec.reads) != 1 || !bytes.Equal(rec.reads[0].lo, wantLo) || !bytes.Equal(rec.reads[0].hi, wantHi) {
		t.Fatalf("announced %+v, want %x %x", rec.reads, wantLo, wantHi)
	}
}

func TestRangesStayExactAtTheLargestInteger(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	const top = math.MaxInt64
	ages := []record.Value{iv(top), iv(top - 1), iv(0), iv(math.MinInt64), record.Null(record.Int64)}
	for i, age := range ages {
		row := []record.Value{iv(int64(i)), tv("ams"), age, fv(1), bv(true), record.Null(record.Text)}
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatal(err)
		}
		w.model[int64(i)] = row
	}
	cases := []struct {
		name  string
		index string
		rg    Range
		where []Pred
	}{
		{"above the largest", "by_age", Range{Lo: &Bound{Value: iv(top)}}, []Pred{Gt("age", iv(top))}},
		{"from the largest", "by_age", Range{Lo: &Bound{Value: iv(top), Inclusive: true}}, []Pred{Gte("age", iv(top))}},
		{"up to the largest", "by_age", Range{Hi: &Bound{Value: iv(top), Inclusive: true}}, []Pred{Lte("age", iv(top))}},
		{"below the largest", "by_age", Range{Hi: &Bound{Value: iv(top)}}, []Pred{Lt("age", iv(top))}},
		{"equal to the largest", "by_age", Range{Prefix: []record.Value{iv(top)}}, []Pred{Eq("age", iv(top))}},
		{"a city above the largest", "by_city_age", Range{Prefix: []record.Value{tv("ams")}, Lo: &Bound{Value: iv(top)}}, []Pred{Gt("age", iv(top))}},
		{"a city and the largest", "by_city_age", Range{Prefix: []record.Value{tv("ams"), iv(top)}}, []Pred{Eq("age", iv(top))}},
	}
	for _, c := range cases {
		ix, err := NewIndexScan(nil, w.t, c.index, c.rg)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		got, want := keysOf(drain(t, ix)), wantKeys(w.brute(c.where), nil)
		if !sameKeys(got, want) {
			t.Fatalf("%s: %s returned %d rows, want %d", c.name, Explain(ix), len(got), len(want))
		}
		op, err := Plan(nil, w.t, Query{Where: c.where})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := keysOf(drain(t, op)); !sameKeys(got, want) {
			t.Fatalf("%s: the planned query returned %d rows, want %d", c.name, len(got), len(want))
		}
	}
}

func TestABitmapAndAnnouncesForEachTermTheRangeAnIndexScanOfThatValueCovers(t *testing.T) {
	w := scanlifeWorld(t)
	terms := []IndexEq{{"bm_city", tv("ams")}, {"bm_flag", bv(true)}, {"by_age", iv(4)}}
	rec := &recorder{}
	bm, err := NewBitmapAnd(rec.ctx(), w.t, terms)
	if err != nil {
		t.Fatal(err)
	}
	want := wantKeys(w.brute([]Pred{Eq("city", tv("ams")), Eq("flag", bv(true)), Eq("age", iv(4))}), nil)
	if got := keysOf(drain(t, bm)); len(got) == 0 || !sameKeys(got, want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
	if len(rec.reads) != len(terms) {
		t.Fatalf("announced %+v", rec.reads)
	}
	for i, term := range terms {
		ix, err := NewIndexScan(nil, w.t, term.Index, Range{Prefix: []record.Value{term.Value}})
		if err != nil {
			t.Fatal(err)
		}
		lo, hi := ix.Bounds()
		got := rec.reads[i]
		if got.table != "people" || got.index != term.Index || !bytes.Equal(got.lo, lo) || !bytes.Equal(got.hi, hi) {
			t.Fatalf("term %d announced %s [%x, %x), want %s [%x, %x)", i, got.index, got.lo, got.hi, term.Index, lo, hi)
		}
		if bytes.Compare(got.lo, got.hi) >= 0 {
			t.Fatalf("term %d announced the empty range [%x, %x)", i, got.lo, got.hi)
		}
	}
}

func TestScansReportAnIndexByItsCatalogNameHoweverTheCallerSpelledIt(t *testing.T) {
	w := scanlifeWorld(t)
	rec := &recorder{}
	ctx := rec.ctx()
	ix, err := NewIndexScan(ctx, w.t, "BY_Age", Range{Prefix: []record.Value{iv(4)}})
	if err != nil {
		t.Fatal(err)
	}
	if ix.Index() != "by_age" {
		t.Fatalf("index scan names its index %q", ix.Index())
	}
	if got := Explain(ix); got != "IndexScan people using by_age (age = 4)\n" {
		t.Fatalf("got\n%s", got)
	}
	want := wantKeys(w.brute([]Pred{Eq("age", iv(4))}), nil)
	if got := keysOf(drain(t, ix)); len(got) == 0 || !sameKeys(got, want) {
		t.Fatalf("index scan returned %d rows, want %d", len(got), len(want))
	}
	if len(rec.reads) != 1 || rec.reads[0].index != "by_age" {
		t.Fatalf("index scan announced %+v", rec.reads)
	}
	rec.reads = nil
	bm, err := NewBitmapAnd(ctx, w.t, []IndexEq{{"BM_City", tv("ams")}, {"Bm_FLAG", bv(true)}})
	if err != nil {
		t.Fatal(err)
	}
	if got := Explain(bm); got != "BitmapAnd people (bm_city: city = \"ams\" AND bm_flag: flag = true)\n" {
		t.Fatalf("got\n%s", got)
	}
	want = wantKeys(w.brute([]Pred{Eq("city", tv("ams")), Eq("flag", bv(true))}), nil)
	if got := keysOf(drain(t, bm)); len(got) == 0 || !sameKeys(got, want) {
		t.Fatalf("bitmap and returned %d rows, want %d", len(got), len(want))
	}
	if len(rec.reads) != 2 || rec.reads[0].index != "bm_city" || rec.reads[1].index != "bm_flag" {
		t.Fatalf("bitmap and announced %+v", rec.reads)
	}
}
