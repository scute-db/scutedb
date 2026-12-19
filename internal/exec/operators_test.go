package exec

import (
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func indexCols(t testing.TB, w *world, name string) []int {
	t.Helper()
	def := w.t.Def()
	ixd, ok := def.Index(name)
	if !ok {
		t.Fatalf("no index %q", name)
	}
	out := make([]int, len(ixd.Columns))
	for i, id := range ixd.Columns {
		out[i] = def.Current().Position(id)
	}
	return out
}

func randRange(r *rand.Rand, ixCols []int) Range {
	var rg Range
	k := r.Intn(len(ixCols) + 1)
	for i := 0; i < k; i++ {
		v := randValue(r, ixCols[i])
		for v.IsNull() {
			v = randValue(r, ixCols[i])
		}
		rg.Prefix = append(rg.Prefix, v)
	}
	if k == len(ixCols) {
		return rg
	}
	pick := func() *Bound {
		v := randValue(r, ixCols[k])
		for v.IsNull() {
			v = randValue(r, ixCols[k])
		}
		return &Bound{Value: v, Inclusive: r.Intn(2) == 0}
	}
	switch r.Intn(4) {
	case 0:
		rg.Lo = pick()
	case 1:
		rg.Hi = pick()
	case 2:
		rg.Lo, rg.Hi = pick(), pick()
	}
	return rg
}

func inRange(row []record.Value, ixCols []int, rg Range) bool {
	for i, v := range rg.Prefix {
		x := row[ixCols[i]]
		if x.IsNull() || modelCmp(x, v) != 0 {
			return false
		}
	}
	if rg.Lo == nil && rg.Hi == nil {
		return true
	}
	x := row[ixCols[len(rg.Prefix)]]
	if x.IsNull() {
		return false
	}
	if rg.Lo != nil {
		c := modelCmp(x, rg.Lo.Value)
		if c < 0 || (c == 0 && !rg.Lo.Inclusive) {
			return false
		}
	}
	if rg.Hi != nil {
		c := modelCmp(x, rg.Hi.Value)
		if c > 0 || (c == 0 && !rg.Hi.Inclusive) {
			return false
		}
	}
	return true
}

func cmpNullFirst(a, b record.Value) int {
	switch {
	case a.IsNull() && b.IsNull():
		return 0
	case a.IsNull():
		return -1
	case b.IsNull():
		return 1
	}
	return modelCmp(a, b)
}

func inIndexOrder(rows []Row, ixCols []int) bool {
	for i := 1; i < len(rows); i++ {
		c := 0
		for _, p := range ixCols {
			if c = cmpNullFirst(rows[i-1].Values[p], rows[i].Values[p]); c != 0 {
				break
			}
		}
		if c > 0 {
			return false
		}
		if c == 0 {
			a, b := rows[i-1].ID, rows[i].ID
			if a.Page > b.Page || (a.Page == b.Page && a.Slot >= b.Slot) {
				return false
			}
		}
	}
	return true
}

func TestSeqScanReturnsEveryRowOnceWithTheTableColumns(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(2)), 900)
	s := NewSeqScan(nil, w.t)
	if got := s.Columns(); len(got) != len(cols) || got[cCity] != "city" {
		t.Fatalf("columns %v", got)
	}
	rows := drain(t, s)
	if !sameKeys(keysOf(rows), wantKeys(w.model, nil)) || !distinctIDs(rows) {
		t.Fatalf("seq scan returned %d rows, want %d", len(rows), len(w.model))
	}
	if s.Next() || s.Err() != nil || s.Close() != nil {
		t.Fatal("a finished scan must stay finished and clean")
	}
}

func TestIndexScanMatchesABruteForceRangeOnEveryIndexKind(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	r := rand.New(rand.NewSource(3))
	w.fill(t, r, 1200)
	names := []string{"people_pkey", "bm_city", "by_age", "by_city_age", "by_name", "by_score", "bm_flag"}
	def := w.t.Def()
	names[0] = def.Primary().Name
	for _, name := range names {
		ix := indexCols(t, w, name)
		for i := 0; i < 60; i++ {
			rg := randRange(r, ix)
			s, err := NewIndexScan(nil, w.t, name, rg)
			if err != nil {
				t.Fatalf("%s %+v: %v", name, rg, err)
			}
			rows := drain(t, s)
			want := map[int64][]record.Value{}
			for id, row := range w.model {
				if inRange(row, ix, rg) {
					want[id] = row
				}
			}
			if !sameKeys(keysOf(rows), wantKeys(want, nil)) {
				line, _ := s.explain()
				t.Fatalf("%s: got %d rows, want %d", line, len(rows), len(want))
			}
			if !inIndexOrder(rows, ix) {
				t.Fatalf("index %s range %+v: rows not in index order", name, rg)
			}
		}
	}
}

func TestIndexScanWithAnEmptyRangeReadsTheWholeIndexIncludingNulls(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(4)), 400)
	s, err := NewIndexScan(nil, w.t, "by_age", Range{})
	if err != nil {
		t.Fatal(err)
	}
	rows := drain(t, s)
	if len(rows) != len(w.model) || !inIndexOrder(rows, []int{cAge}) {
		t.Fatalf("full index scan gave %d rows of %d", len(rows), len(w.model))
	}
	if !rows[0].Values[cAge].IsNull() {
		t.Fatal("NULL keys sort first in a full index scan")
	}
	if s.Index() != "by_age" {
		t.Fatal(s.Index())
	}
	if lo, hi := s.Bounds(); lo != nil || hi != nil {
		t.Fatalf("bounds %x %x", lo, hi)
	}
}

func TestARangeBoundExcludesNullKeysEvenWithNoLowerBound(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	for i, a := range []record.Value{record.Null(record.Int64), iv(1), iv(5), record.Null(record.Int64)} {
		row := []record.Value{iv(int64(i)), tv("x"), a, fv(1), bv(true), record.Null(record.Text)}
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatal(err)
		}
	}
	s, err := NewIndexScan(nil, w.t, "by_age", Range{Hi: &Bound{Value: iv(9)}})
	if err != nil {
		t.Fatal(err)
	}
	rows := drain(t, s)
	if len(rows) != 2 || rows[0].Values[cAge].Int() != 1 || rows[1].Values[cAge].Int() != 5 {
		t.Fatalf("age < 9 returned %v", keysOf(rows))
	}
	s, err = NewIndexScan(nil, w.t, "by_city_age", Range{Prefix: []record.Value{tv("x")}, Hi: &Bound{Value: iv(5), Inclusive: true}})
	if err != nil {
		t.Fatal(err)
	}
	if rows := drain(t, s); len(rows) != 2 {
		t.Fatalf("city = x AND age <= 5 returned %v", keysOf(rows))
	}
}

func TestEachRangeOperatorIsExactAtItsBoundary(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	for i := int64(0); i < 10; i++ {
		row := []record.Value{iv(i), tv("c"), iv(i), fv(float64(i)), bv(true), tv(string(rune('a' + i)))}
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range []int64{255, 256, 511, 512} {
		row := []record.Value{iv(1000 + v), tv("d"), iv(v), fv(-1), bv(true), record.Null(record.Text)}
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		rg   Range
		want int
	}{
		{Range{Lo: &Bound{Value: iv(9)}, Hi: &Bound{Value: iv(255), Inclusive: true}}, 1},
		{Range{Lo: &Bound{Value: iv(255)}, Hi: &Bound{Value: iv(511), Inclusive: true}}, 2},
		{Range{Lo: &Bound{Value: iv(255), Inclusive: true}, Hi: &Bound{Value: iv(256)}}, 1},
		{Range{Prefix: []record.Value{iv(255)}}, 1},
	} {
		s, err := NewIndexScan(nil, w.t, "by_age", c.rg)
		if err != nil {
			t.Fatal(err)
		}
		if rows := drain(t, s); len(rows) != c.want {
			line, _ := s.explain()
			t.Fatalf("%s: %d rows, want %d", line, len(rows), c.want)
		}
	}
	cases := []struct {
		rg   Range
		want int
	}{
		{Range{Lo: &Bound{Value: iv(4), Inclusive: true}}, 6},
		{Range{Lo: &Bound{Value: iv(4)}}, 5},
		{Range{Hi: &Bound{Value: iv(4), Inclusive: true}}, 5},
		{Range{Hi: &Bound{Value: iv(4)}}, 4},
		{Range{Lo: &Bound{Value: iv(4)}, Hi: &Bound{Value: iv(4)}}, 0},
		{Range{Lo: &Bound{Value: iv(4), Inclusive: true}, Hi: &Bound{Value: iv(4), Inclusive: true}}, 1},
		{Range{Lo: &Bound{Value: iv(7)}, Hi: &Bound{Value: iv(2)}}, 0},
		{Range{Prefix: []record.Value{iv(3)}}, 1},
	}
	if _, err := Delete(nil, w.t, []Pred{Eq("city", tv("d"))}); err != nil {
		t.Fatal(err)
	}
	for _, ix := range []string{"by_age", "by_score"} {
		for _, c := range cases {
			rg := c.rg
			if ix == "by_score" {
				rg = floatRange(rg)
			}
			s, err := NewIndexScan(nil, w.t, ix, rg)
			if err != nil {
				t.Fatal(err)
			}
			if rows := drain(t, s); len(rows) != c.want {
				line, _ := s.explain()
				t.Fatalf("%s: %d rows, want %d", line, len(rows), c.want)
			}
		}
	}
	s, err := NewIndexScan(nil, w.t, "by_name", Range{Lo: &Bound{Value: tv("c")}, Hi: &Bound{Value: tv("f"), Inclusive: true}})
	if err != nil {
		t.Fatal(err)
	}
	if rows := drain(t, s); len(rows) != 3 {
		t.Fatalf("name in (c, f] gave %v", keysOf(rows))
	}
}

func floatRange(rg Range) Range {
	conv := func(b *Bound) *Bound {
		if b == nil {
			return nil
		}
		return &Bound{Value: fv(float64(b.Value.Int())), Inclusive: b.Inclusive}
	}
	out := Range{Lo: conv(rg.Lo), Hi: conv(rg.Hi)}
	for _, v := range rg.Prefix {
		out.Prefix = append(out.Prefix, fv(float64(v.Int())))
	}
	return out
}

func TestTextRangesRespectEscapedZeroBytesAndPrefixes(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	names := []string{"", "a", "ab", "ab\x00", "ab\x00c", "abc", "b"}
	for i, n := range names {
		row := []record.Value{iv(int64(i)), tv("c"), iv(1), fv(1), bv(true), tv(n)}
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		rg   Range
		want []string
	}{
		{Range{Lo: &Bound{Value: tv("ab")}}, []string{"ab\x00", "ab\x00c", "abc", "b"}},
		{Range{Hi: &Bound{Value: tv("ab"), Inclusive: true}}, []string{"", "a", "ab"}},
		{Range{Lo: &Bound{Value: tv("ab"), Inclusive: true}, Hi: &Bound{Value: tv("abc")}}, []string{"ab", "ab\x00", "ab\x00c"}},
		{Range{Prefix: []record.Value{tv("ab")}}, []string{"ab"}},
	} {
		s, err := NewIndexScan(nil, w.t, "by_name", c.rg)
		if err != nil {
			t.Fatal(err)
		}
		rows := drain(t, s)
		var got []string
		for _, r := range rows {
			got = append(got, r.Values[cName].Text())
		}
		if len(got) != len(c.want) {
			t.Fatalf("%+v: got %q want %q", c.rg, got, c.want)
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Fatalf("%+v: got %q want %q", c.rg, got, c.want)
			}
		}
	}
}

func TestIndexScanRejectsBadRanges(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	cases := []struct {
		index string
		rg    Range
		want  error
	}{
		{"nope", Range{}, table.ErrNoIndex},
		{"by_age", Range{Prefix: []record.Value{record.Null(record.Int64)}}, ErrBadRange},
		{"by_age", Range{Prefix: []record.Value{iv(1), iv(2)}}, ErrBadRange},
		{"by_age", Range{Prefix: []record.Value{iv(1)}, Lo: &Bound{Value: iv(1)}}, ErrBadRange},
		{"by_age", Range{Lo: &Bound{Value: record.Null(record.Int64)}}, ErrBadRange},
		{"by_age", Range{Hi: &Bound{Value: record.Null(record.Int64)}}, ErrBadRange},
		{"by_age", Range{Lo: &Bound{Value: tv("x")}}, ErrBadRange},
		{"by_age", Range{Hi: &Bound{Value: tv("x")}}, ErrBadRange},
		{"by_age", Range{Prefix: []record.Value{tv("x")}}, ErrBadRange},
	}
	for _, c := range cases {
		if _, err := NewIndexScan(nil, w.t, c.index, c.rg); !errors.Is(err, c.want) {
			t.Fatalf("%s %+v: got %v, want %v", c.index, c.rg, err, c.want)
		}
	}
}

func TestFilterMatchesABruteForceFilterOverRandomPredicates(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	r := rand.New(rand.NewSource(5))
	w.fill(t, r, 800)
	for i := 0; i < 300; i++ {
		preds := randPreds(r, 1+r.Intn(3))
		f, err := NewFilter(NewSeqScan(nil, w.t), w.t, preds)
		if err != nil {
			t.Fatal(err)
		}
		rows := drain(t, f)
		if !sameKeys(keysOf(rows), wantKeys(w.brute(preds), nil)) {
			t.Fatalf("filter %s: got %d rows, want %d", describe(preds), len(rows), len(w.brute(preds)))
		}
		if f.Next() || f.Err() != nil {
			t.Fatal("a drained filter must stay finished")
		}
	}
}

func TestFilterAboveAProjectionBindsToTheProjectedColumns(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	r := rand.New(rand.NewSource(6))
	w.fill(t, r, 300)
	p, err := NewProject(NewSeqScan(nil, w.t), []string{"age", "ID"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := NewFilter(p, w.t, []Pred{Gte("AGE", iv(30))})
	if err != nil {
		t.Fatal(err)
	}
	rows := drain(t, f)
	if !sameKeys(keysOf(rows), wantKeys(w.brute([]Pred{Gte("age", iv(30))}), []string{"age", "id"})) {
		t.Fatalf("got %d rows", len(rows))
	}
	if _, err := NewFilter(p, w.t, []Pred{Eq("city", tv("x"))}); !errors.Is(err, ErrNoColumn) {
		t.Fatalf("a filter on a projected-away column: %v", err)
	}
}

func TestProjectKeepsTheRowIDAndReordersColumns(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(7)), 200)
	p, err := NewProject(NewSeqScan(nil, w.t), []string{"Name", "id", "name"})
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Columns(); len(got) != 3 || got[0] != "name" || got[1] != "id" {
		t.Fatalf("columns %v", got)
	}
	rows := drain(t, p)
	if !sameKeys(keysOf(rows), wantKeys(w.model, []string{"name", "id", "name"})) {
		t.Fatal("projection differs from the model")
	}
	for _, r := range rows {
		full, err := w.t.Get(nil, []record.Value{r.Values[1]})
		if err != nil || full.ID != r.ID {
			t.Fatalf("row %v lost its RowID: %v", r.ID, err)
		}
	}
	if _, err := NewProject(NewSeqScan(nil, w.t), []string{"nope"}); !errors.Is(err, ErrNoColumn) {
		t.Fatal(err)
	}
	if _, err := NewProject(NewSeqScan(nil, w.t), nil); !errors.Is(err, ErrBadQuery) {
		t.Fatal(err)
	}
}

func TestLimitStopsAfterNRowsAndClosesItsChild(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(8)), 500)
	for _, n := range []int{0, 1, 7, 499, 500, 501, 10000} {
		s := NewSeqScan(nil, w.t)
		l, err := NewLimit(s, n)
		if err != nil {
			t.Fatal(err)
		}
		rows := drain(t, l)
		want := n
		if want > len(w.model) {
			want = len(w.model)
		}
		if len(rows) != want || !distinctIDs(rows) {
			t.Fatalf("limit %d gave %d rows", n, len(rows))
		}
		if n < len(w.model) && !s.done {
			t.Fatalf("limit %d left its child open", n)
		}
		if l.Next() {
			t.Fatal("a finished limit returned a row")
		}
	}
	if _, err := NewLimit(NewSeqScan(nil, w.t), -1); !errors.Is(err, ErrBadQuery) {
		t.Fatal(err)
	}
}

func TestLimitReadsOnlyWhatItNeeds(t *testing.T) {
	w := newWorld(t, 1024, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(9)), 3000)
	w.pool.ResetStats()
	full := drain(t, NewSeqScan(nil, w.t))
	all := w.pool.Stats()
	w.pool.ResetStats()
	l, _ := NewLimit(NewSeqScan(nil, w.t), 5)
	few := drain(t, l)
	some := w.pool.Stats()
	if len(full) != 3000 || len(few) != 5 {
		t.Fatalf("%d and %d rows", len(full), len(few))
	}
	if some.Hits+some.Misses > 3 || all.Hits+all.Misses < 50 {
		t.Fatalf("limit 5 fetched %d pages, the full scan %d", some.Hits+some.Misses, all.Hits+all.Misses)
	}
}

func TestBitmapAndMatchesABruteForceConjunction(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	r := rand.New(rand.NewSource(10))
	w.fill(t, r, 1500)
	for i := 0; i < 80; i++ {
		c := tv(cities[r.Intn(len(cities))])
		f := bv(r.Intn(2) == 0)
		a := iv(int64(r.Intn(60)))
		terms := []IndexEq{{"BM_CITY", c}, {"bm_flag", f}}
		preds := []Pred{Eq("city", c), Eq("flag", f)}
		if i%2 == 0 {
			terms = append(terms, IndexEq{"by_age", a})
			preds = append(preds, Eq("age", a))
		}
		s, err := NewBitmapAnd(nil, w.t, terms)
		if err != nil {
			t.Fatal(err)
		}
		rows := drain(t, s)
		if !sameKeys(keysOf(rows), wantKeys(w.brute(preds), nil)) {
			t.Fatalf("%s: %d rows, want %d", describe(preds), len(rows), len(w.brute(preds)))
		}
		for j := 1; j < len(rows); j++ {
			a, b := rows[j-1].ID, rows[j].ID
			if a.Page > b.Page || (a.Page == b.Page && a.Slot >= b.Slot) {
				t.Fatal("bitmap results come in heap order")
			}
		}
	}
}

func TestBitmapAndRejectsBadTerms(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	if _, err := NewBitmapAnd(nil, w.t, nil); !errors.Is(err, ErrBadQuery) {
		t.Fatal(err)
	}
	if _, err := NewBitmapAnd(nil, w.t, []IndexEq{{"nope", iv(1)}}); !errors.Is(err, table.ErrNoIndex) {
		t.Fatal(err)
	}
	if _, err := NewBitmapAnd(nil, w.t, []IndexEq{{"bm_city", record.Null(record.Text)}}); !errors.Is(err, ErrBadRange) {
		t.Fatal(err)
	}
	if _, err := NewBitmapAnd(nil, w.t, []IndexEq{{"bm_city", iv(3)}}); !errors.Is(err, ErrBadRange) {
		t.Fatal(err)
	}
}

func TestPredicatesFollowSQLComparisonRules(t *testing.T) {
	nan := fv(scores[5])
	cases := []struct {
		p    Pred
		v    record.Value
		want bool
	}{
		{Eq("a", iv(1)), iv(1), true},
		{Eq("a", iv(1)), record.Null(record.Int64), false},
		{Eq("a", record.Null(record.Int64)), record.Null(record.Int64), false},
		{Lt("a", iv(1)), iv(0), true},
		{Lt("a", iv(1)), iv(1), false},
		{Lte("a", iv(1)), iv(1), true},
		{Gt("a", iv(1)), iv(1), false},
		{Gte("a", iv(1)), iv(1), true},
		{Gt("a", iv(1)), iv(2), true},
		{Eq("a", fv(0)), fv(scores[1]), true},
		{Gt("a", fv(1e308)), nan, true},
		{Eq("a", nan), nan, true},
		{Eq("a", iv(1)), tv("1"), false},
		{Pred{Column: "a", Op: 9, Value: iv(1)}, iv(1), false},
		{Lt("a", tv("b")), tv("ab"), true},
		{Lt("a", bv(true)), bv(false), true},
	}
	for _, c := range cases {
		if got := c.p.Holds(c.v); got != c.want {
			t.Fatalf("%s on %s: got %v", c.p, c.v, got)
		}
	}
	if Op(9).String() != "op(9)" || Op(0).valid() {
		t.Fatal("unknown operators must print and validate as unknown")
	}
}

func TestBindingRejectsUnknownColumnsOperatorsAndTypes(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	for _, c := range []struct {
		p    Pred
		want error
	}{
		{Eq("nope", iv(1)), ErrNoColumn},
		{Pred{Column: "age", Op: 0, Value: iv(1)}, ErrBadPredicate},
		{Pred{Column: "age", Op: GTE + 1, Value: iv(1)}, ErrBadPredicate},
		{Eq("age", tv("1")), ErrBadPredicate},
		{Eq("age", record.Value{}), ErrBadPredicate},
	} {
		if _, err := Plan(nil, w.t, Query{Where: []Pred{c.p}}); !errors.Is(err, c.want) {
			t.Fatalf("%s: got %v, want %v", c.p, err, c.want)
		}
		if _, err := NewFilter(NewSeqScan(nil, w.t), w.t, []Pred{c.p}); !errors.Is(err, c.want) {
			t.Fatalf("filter %s: got %v, want %v", c.p, err, c.want)
		}
	}
	if _, err := NewFilter(NewSeqScan(nil, w.t), w.t, nil); !errors.Is(err, ErrBadQuery) {
		t.Fatal(err)
	}
	if _, err := Plan(nil, w.t, Query{Limit: -2}); !errors.Is(err, ErrBadQuery) {
		t.Fatal(err)
	}
	if _, err := Plan(nil, w.t, Query{Columns: []string{"zz"}}); !errors.Is(err, ErrNoColumn) {
		t.Fatal(err)
	}
	if _, err := ExplainQuery(w.t, Query{Where: []Pred{Eq("zz", iv(1))}}); !errors.Is(err, ErrNoColumn) {
		t.Fatal(err)
	}
}

func TestOperatorsReportTheTableErrorWhenTheTableIsClosed(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(11)), 50)
	ops := func() []Operator {
		ix, _ := NewIndexScan(nil, w.t, "by_age", Range{})
		bm, _ := NewBitmapAnd(nil, w.t, []IndexEq{{"bm_city", tv("ams")}})
		return []Operator{NewSeqScan(nil, w.t), ix, bm}
	}
	open := ops()
	for _, op := range open {
		if !op.Next() {
			t.Fatalf("no first row: %v", op.Err())
		}
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	for _, op := range append(open, ops()...) {
		f, _ := NewFilter(op, w.t, []Pred{Gte("id", iv(-1<<40))})
		if f.Next() || !errors.Is(f.Err(), table.ErrClosed) {
			t.Fatalf("after close: %v", f.Err())
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	l, _ := NewLimit(NewSeqScan(nil, w.t), 3)
	p, _ := NewProject(l, []string{"id"})
	if p.Next() || !errors.Is(p.Err(), table.ErrClosed) {
		t.Fatalf("limit and project pass the error up: %v", p.Err())
	}
}

func TestClosingAnOperatorBeforeItStartsIsSafe(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(12)), 20)
	s := NewSeqScan(nil, w.t)
	l, _ := NewLimit(s, 2)
	p, _ := NewProject(l, []string{"id"})
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if p.Next() || s.Next() || s.Buffered() != 0 {
		t.Fatal("a closed plan returned a row")
	}
	s2 := NewSeqScan(nil, w.t)
	if !s2.Next() {
		t.Fatal(s2.Err())
	}
	if err := s2.Close(); err != nil || s2.Next() {
		t.Fatal("close mid-scan")
	}
}
