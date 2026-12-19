package table

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

var selectCols = map[string][]int{
	"primary": {colID},
	"u_email": {colEmail},
	"b_name":  {colName},
	"b_flag":  {colFlag},
	"n_code":  {colCode},
	"n_pair":  {colName, colCode},
	"b_pair":  {colFlag, colCode},
}

func selectWorld(t testing.TB, frames int) *world {
	t.Helper()
	return specsWorld(t, frames, uniqueIx("u_email", "email"), bitmapIx("b_name", "name"), bitmapIx("b_flag", "flag"),
		nonUnique("n_code", "code"), nonUnique("n_pair", "name", "code"), bitmapIx("b_pair", "flag", "code"))
}

type refExpr struct {
	e    Expr
	eval func(row []record.Value) bool
}

func refEq(index string, vals ...record.Value) refExpr {
	cols := selectCols[index]
	return refExpr{e: Eq(index, vals...), eval: func(row []record.Value) bool {
		for i, v := range vals {
			if !record.Equal(row[cols[i]], v) {
				return false
			}
		}
		return true
	}}
}

func refAnd(args ...refExpr) refExpr {
	es := make([]Expr, len(args))
	for i, a := range args {
		es[i] = a.e
	}
	return refExpr{e: And(es...), eval: func(row []record.Value) bool {
		for _, a := range args {
			if !a.eval(row) {
				return false
			}
		}
		return true
	}}
}

func refOr(args ...refExpr) refExpr {
	es := make([]Expr, len(args))
	for i, a := range args {
		es[i] = a.e
	}
	return refExpr{e: Or(es...), eval: func(row []record.Value) bool {
		for _, a := range args {
			if a.eval(row) {
				return true
			}
		}
		return false
	}}
}

func refAndNot(a, b refExpr) refExpr {
	return refExpr{e: AndNot(a.e, b.e), eval: func(row []record.Value) bool { return a.eval(row) && !b.eval(row) }}
}

type randExpr struct {
	r *rand.Rand
}

func (g randExpr) value(col int) record.Value {
	switch col {
	case colID:
		return iv(int64(g.r.Intn(400)))
	case colEmail:
		return tv(fmt.Sprintf("e%d", g.r.Intn(400)))
	case colName:
		if g.r.Intn(6) == 0 {
			return nullText()
		}
		return tv(fmt.Sprintf("n%d", g.r.Intn(6)))
	case colFlag:
		if g.r.Intn(8) == 0 {
			return record.Null(record.Bool)
		}
		return bv(g.r.Intn(2) == 0)
	default:
		if g.r.Intn(7) == 0 {
			return nullInt()
		}
		return iv(int64(g.r.Intn(9)))
	}
}

func (g randExpr) leaf() refExpr {
	names := []string{"primary", "u_email", "b_name", "b_flag", "n_code", "n_pair", "b_pair"}
	name := names[g.r.Intn(len(names))]
	cols := selectCols[name]
	n := 1 + g.r.Intn(len(cols))
	vals := make([]record.Value, n)
	for i := range vals {
		vals[i] = g.value(cols[i])
	}
	return refEq(name, vals...)
}

func (g randExpr) expr(depth int) refExpr {
	if depth == 0 || g.r.Intn(3) == 0 {
		return g.leaf()
	}
	switch g.r.Intn(3) {
	case 0:
		args := make([]refExpr, 1+g.r.Intn(3))
		for i := range args {
			args[i] = g.expr(depth - 1)
		}
		return refAnd(args...)
	case 1:
		args := make([]refExpr, 1+g.r.Intn(3))
		for i := range args {
			args[i] = g.expr(depth - 1)
		}
		return refOr(args...)
	default:
		return refAndNot(g.expr(depth-1), g.expr(depth-1))
	}
}

func selectRow(g randExpr, id int64) []record.Value {
	row := blank(id)
	row[colEmail] = tv(fmt.Sprintf("e%d", id))
	row[colName] = g.value(colName)
	row[colCode] = g.value(colCode)
	row[colFlag] = g.value(colFlag)
	return row
}

func bruteForce(t testing.TB, tb *Table, e refExpr) []core.RowID {
	t.Helper()
	var out []core.RowID
	for _, r := range collect(t)(tb.Scan(nil)) {
		if e.eval(r.Values) {
			out = append(out, r.ID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return ridLess(out[i], out[j]) })
	return out
}

func sameRIDs(a, b []core.RowID) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func assertMatchAgrees(t testing.TB, tb *Table, e refExpr) int {
	t.Helper()
	want := bruteForce(t, tb, e)
	got, err := tb.MatchIDs(nil, e.e)
	if err != nil {
		t.Fatalf("%s: %v", e.e, err)
	}
	if !sameRIDs(got, want) {
		t.Fatalf("%s: Match gave %d rows %v, a full scan %d rows %v", e.e, len(got), got, len(want), want)
	}
	rows := collect(t)(tb.Select(nil, e.e))
	if len(rows) != len(want) {
		t.Fatalf("%s: Select gave %d rows, want %d", e.e, len(rows), len(want))
	}
	for i, r := range rows {
		if r.ID != want[i] || !e.eval(r.Values) {
			t.Fatalf("%s: Select row %d is %v, want %v", e.e, i, r.ID, want[i])
		}
	}
	return len(want)
}

func TestMatchAgreesWithAFullScanForRandomExpressionsOverEveryIndexKind(t *testing.T) {
	w := selectWorld(t, 64)
	g := randExpr{r: rand.New(rand.NewSource(7))}
	for id := int64(0); id < 1500; id++ {
		mustInsert(t, w.t, selectRow(g, id))
	}
	for id := int64(0); id < 1500; id += 7 {
		if err := w.t.Delete(nil, pk(id)); err != nil {
			t.Fatal(err)
		}
	}
	nonEmpty := 0
	for i := 0; i < 400; i++ {
		if assertMatchAgrees(t, w.t, g.expr(3)) > 0 {
			nonEmpty++
		}
	}
	if nonEmpty < 100 {
		t.Fatalf("only %d of 400 expressions matched anything", nonEmpty)
	}
	t.Logf("%d of 400 random expressions matched at least one row", nonEmpty)
}

func TestTheClassicBitmapQueriesGiveTheRightRows(t *testing.T) {
	w := selectWorld(t, 64)
	g := randExpr{r: rand.New(rand.NewSource(3))}
	for id := int64(0); id < 2000; id++ {
		mustInsert(t, w.t, selectRow(g, id))
	}
	cases := []refExpr{
		refAnd(refEq("b_name", tv("n1")), refEq("b_flag", bv(true))),
		refOr(refEq("b_name", tv("n1")), refEq("b_name", tv("n2")), refEq("b_name", nullText())),
		refAndNot(refEq("b_flag", bv(true)), refEq("n_code", iv(3))),
		refAnd(refEq("b_pair", bv(false), iv(2)), refEq("n_pair", tv("n4"))),
		refAnd(refEq("b_flag", bv(true)), refEq("primary", iv(12))),
		refAnd(refEq("u_email", tv("e5")), refEq("u_email", tv("e6"))),
	}
	for _, c := range cases {
		assertMatchAgrees(t, w.t, c)
	}
	in := In("b_name", tv("n1"), tv("n2"))
	or := Or(Eq("b_name", tv("n1")), Eq("b_name", tv("n2")))
	a, err := w.t.Match(nil, in)
	if err != nil {
		t.Fatal(err)
	}
	b, err := w.t.Match(nil, or)
	if err != nil {
		t.Fatal(err)
	}
	if !a.Equal(b) || a.IsEmpty() {
		t.Fatal("In differs from the Or it stands for")
	}
}

func TestMatchHandsOutAFreshBitmapThatDoesNotAliasTheIndex(t *testing.T) {
	w := selectWorld(t, 64)
	g := randExpr{r: rand.New(rand.NewSource(5))}
	for id := int64(0); id < 100; id++ {
		mustInsert(t, w.t, selectRow(g, id))
	}
	got, err := w.t.Match(nil, Eq("b_flag", bv(true)))
	if err != nil {
		t.Fatal(err)
	}
	n := got.Cardinality()
	got.Add(1 << 40)
	again, err := w.t.Match(nil, Eq("b_flag", bv(true)))
	if err != nil {
		t.Fatal(err)
	}
	if again.Cardinality() != n {
		t.Fatal("changing a Match result changed the index")
	}
	none, err := w.t.Match(nil, Eq("b_name", tv("never")))
	if err != nil || none == nil || !none.IsEmpty() {
		t.Fatalf("a value with no rows gave %v, %v; want a non-nil empty bitmap", none, err)
	}
	none.Add(5)
	mustCheck(t, w.t)
}

func TestSelectRechecksEveryRowAgainstTheExpression(t *testing.T) {
	w := selectWorld(t, 64)
	var want []int64
	for id := int64(0); id < 300; id++ {
		row := user(id, fmt.Sprintf("e%d", id), fmt.Sprintf("n%d", id%3), id%5)
		mustInsert(t, w.t, row)
		if id%3 == 1 && id%5 != 0 {
			want = append(want, id)
		}
	}
	e := AndNot(Eq("b_name", tv("n1")), Eq("n_code", iv(0)))
	it, err := w.t.Select(nil, e)
	if err != nil {
		t.Fatal(err)
	}
	if !it.Next() || it.Row().Values[colID].Int() != 1 {
		t.Fatalf("first row %v, %v", it.Row().Values, it.Err())
	}
	if err := w.t.Update(nil, pk(4), user(4, "e4", "n2", 4)); err != nil {
		t.Fatal(err)
	}
	if err := w.t.Update(nil, pk(7), user(7, "e7", "n1", 0)); err != nil {
		t.Fatal(err)
	}
	if err := w.t.Delete(nil, pk(13)); err != nil {
		t.Fatal(err)
	}
	if err := w.t.Update(nil, pk(2), user(2, "e2", "n1", 2)); err != nil {
		t.Fatal(err)
	}
	got := []int64{1}
	for it.Next() {
		got = append(got, it.Row().Values[colID].Int())
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	var exp []int64
	for _, id := range want {
		if id != 4 && id != 7 && id != 13 {
			exp = append(exp, id)
		}
	}
	if !sameInts(got, exp) {
		t.Fatalf("Select gave %v\nwant %v", got, exp)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if it.Next() {
		t.Fatal("Next after Close")
	}
}

func TestBadExpressionsAreRefused(t *testing.T) {
	w := selectWorld(t, 32)
	mustInsert(t, w.t, user(1, "a", "n", 1))
	cases := []struct {
		e    Expr
		want error
	}{
		{Expr{}, ErrBadExpr},
		{And(), ErrBadExpr},
		{Or(), ErrBadExpr},
		{And(Eq("b_name", tv("n")), Or()), ErrBadExpr},
		{Eq("b_name"), ErrBadExpr},
		{Eq("zzz", iv(1)), ErrNoIndex},
		{Eq("b_name", iv(1)), ErrBadKey},
		{Eq("n_pair", tv("a"), iv(1), iv(2)), ErrBadKey},
		{AndNot(Eq("b_name", tv("n")), Eq("nope", iv(1))), ErrNoIndex},
	}
	for _, c := range cases {
		if _, err := w.t.Match(nil, c.e); !errors.Is(err, c.want) {
			t.Fatalf("Match(%s) = %v, want %v", c.e, err, c.want)
		}
		if _, err := w.t.MatchIDs(nil, c.e); !errors.Is(err, c.want) {
			t.Fatalf("MatchIDs(%s) = %v, want %v", c.e, err, c.want)
		}
		if _, err := w.t.Select(nil, c.e); !errors.Is(err, c.want) {
			t.Fatalf("Select(%s) = %v, want %v", c.e, err, c.want)
		}
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	ok := Eq("b_name", tv("n"))
	if _, err := w.t.Match(nil, ok); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err := w.t.Select(nil, ok); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err := w.t.Lookup(nil, "b_name", key(tv("n"))); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestExpressionsPrintLikeSQL(t *testing.T) {
	e := And(Eq("status", tv("open")), In("region", tv("north"), tv("east")), AndNot(Eq("pair", tv("a"), iv(1)), Eq("x", record.Null(record.Int64))))
	want := `status = "open" AND (region = "north" OR region = "east") AND (pair = "a",1 AND NOT x = NULL)`
	if got := e.String(); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if got := (Expr{}).String(); got != "<empty>" {
		t.Fatal(got)
	}
}

func TestMatchIDsComeInHeapOrderAcrossManyPages(t *testing.T) {
	w := selectWorld(t, 64)
	for id := int64(0); id < 3000; id++ {
		mustInsert(t, w.t, user(id, fmt.Sprintf("e%d", id), "same", id%2))
	}
	got, err := w.t.MatchIDs(nil, And(Eq("b_name", tv("same")), Eq("n_code", iv(1))))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1500 {
		t.Fatalf("%d rows", len(got))
	}
	pages := map[core.PageID]bool{}
	for i, rid := range got {
		pages[rid.Page] = true
		if i > 0 && !ridLess(got[i-1], rid) {
			t.Fatalf("row %v after %v", rid, got[i-1])
		}
	}
	if len(pages) < 10 {
		t.Fatalf("only %d heap pages", len(pages))
	}
}
