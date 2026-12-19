package exec

import (
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func TestExplainSpellsEachIndexRangeTheWayItWasAsked(t *testing.T) {
	w := scanlifeWorld(t)
	cases := []struct {
		name  string
		index string
		rg    Range
		want  string
	}{
		{"whole index", "by_age", Range{}, "IndexScan people using by_age\n"},
		{"up to and including", "by_age", Range{Hi: &Bound{Value: iv(6), Inclusive: true}}, "IndexScan people using by_age (age <= 6)\n"},
		{"strictly below", "by_age", Range{Hi: &Bound{Value: iv(6)}}, "IndexScan people using by_age (age < 6)\n"},
		{"from and including", "by_age", Range{Lo: &Bound{Value: iv(3), Inclusive: true}}, "IndexScan people using by_age (age >= 3)\n"},
		{"strictly above", "by_age", Range{Lo: &Bound{Value: iv(3)}}, "IndexScan people using by_age (age > 3)\n"},
		{"closed on both sides", "by_age", Range{Lo: &Bound{Value: iv(3), Inclusive: true}, Hi: &Bound{Value: iv(6), Inclusive: true}}, "IndexScan people using by_age (age >= 3 AND age <= 6)\n"},
		{"open on both sides", "by_age", Range{Lo: &Bound{Value: iv(3)}, Hi: &Bound{Value: iv(6)}}, "IndexScan people using by_age (age > 3 AND age < 6)\n"},
		{"prefix and closed end", "by_city_age", Range{Prefix: []record.Value{tv("ams")}, Hi: &Bound{Value: iv(6), Inclusive: true}}, "IndexScan people using by_city_age (city = \"ams\" AND age <= 6)\n"},
	}
	for _, c := range cases {
		ix, err := NewIndexScan(nil, w.t, c.index, c.rg)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := Explain(ix); got != c.want {
			t.Fatalf("%s:\ngot\n%s\nwant\n%s", c.name, got, c.want)
		}
	}
}

func TestExplainOfAPlannedQueryKeepsAnInclusiveUpperBound(t *testing.T) {
	w := scanlifeWorld(t)
	q := Query{Where: []Pred{Gt("age", iv(3)), Lte("age", iv(6))}}
	if got := explainOf(t, w, q); got != "IndexScan people using by_age (age > 3 AND age <= 6)\n" {
		t.Fatalf("got\n%s", got)
	}
	op, err := Plan(nil, w.t, q)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := keysOf(drain(t, op)), wantKeys(w.brute(q.Where), nil); len(got) == 0 || !sameKeys(got, want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
}
