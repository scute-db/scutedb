package exec

import (
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func TestAPredicateNeverHoldsForAValueOfAnotherType(t *testing.T) {
	vals := []record.Value{iv(1), tv("a"), fv(1), bv(true)}
	for _, op := range []Op{EQ, LT, LTE, GT, GTE} {
		for _, want := range vals {
			for _, got := range vals {
				p := Pred{Column: "c", Op: op, Value: want}
				if same := want.Type() == got.Type(); p.Holds(got) != (same && op != LT && op != GT) {
					t.Fatalf("%s holds for %s: %v", p, got, p.Holds(got))
				}
			}
		}
	}
}

func TestANameThatOnlyStartsWithAColumnNameIsNotThatColumn(t *testing.T) {
	w := newWorld(t, 32)
	for _, name := range []string{"ids", "agee", "city1", "i", "ag", ""} {
		where := []Pred{Eq(name, iv(1))}
		if _, err := Plan(nil, w.t, Query{Where: where}); !errors.Is(err, ErrNoColumn) {
			t.Fatalf("Plan where %q: %v", name, err)
		}
		if _, err := Plan(nil, w.t, Query{Columns: []string{name}}); !errors.Is(err, ErrNoColumn) {
			t.Fatalf("Plan columns %q: %v", name, err)
		}
		if _, err := NewFilter(NewSeqScan(nil, w.t), w.t, where); !errors.Is(err, ErrNoColumn) {
			t.Fatalf("NewFilter %q: %v", name, err)
		}
		if _, err := Update(nil, w.t, nil, []Assign{Set(name, iv(1))}); !errors.Is(err, ErrNoColumn) {
			t.Fatalf("Update set %q: %v", name, err)
		}
		if _, err := Delete(nil, w.t, where); !errors.Is(err, ErrNoColumn) {
			t.Fatalf("Delete where %q: %v", name, err)
		}
	}
}

func zooTable(t testing.TB) *table.Table {
	t.Helper()
	c := catalog.New()
	specs := []catalog.ColumnSpec{
		{Name: "id", Type: record.Int64},
		{Name: "Zone", Type: record.Text, Nullable: true},
		{Name: "size", Type: record.Int64, Nullable: true},
	}
	if _, err := c.CreateTable("zoo", specs, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	def, err := c.Lookup("zoo")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: 16})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := table.Create(pool, def)
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func TestColumnNamesMatchInAnyLetterCaseUpToTheLetterZ(t *testing.T) {
	tb := zooTable(t)
	for i, zone := range []string{"north", "south", "north"} {
		if _, err := tb.Insert(nil, []record.Value{iv(int64(i)), tv(zone), iv(int64(10 * i))}); err != nil {
			t.Fatal(err)
		}
	}
	q := Query{Where: []Pred{Eq("zONE", tv("north")), Gte("SIZE", iv(0))}, Columns: []string{"SiZe", "zone", "ZONE"}}
	op, err := Plan(nil, tb, q)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := Explain(op), "Project (size, Zone, Zone)\n  -> Filter (Zone = \"north\" AND size >= 0)\n    -> SeqScan zoo\n"; got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	if got, want := keysOf(drain(t, op)), []string{"0|\"north\"|\"north\"", "20|\"north\"|\"north\""}; !sameKeys(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	n, err := Update(nil, tb, []Pred{Eq("ZONE", tv("south"))}, []Assign{Set("SIZE", iv(99)), Set("zone", tv("east"))})
	if err != nil || n != 1 {
		t.Fatalf("update: %d rows, %v", n, err)
	}
	if n, err := Delete(nil, tb, []Pred{Eq("zone", tv("east")), Eq("Size", iv(99))}); err != nil || n != 1 {
		t.Fatalf("delete: %d rows, %v", n, err)
	}
}

func TestExplainShowsTheCatalogSpellingOfAColumnWhateverTheCallerTyped(t *testing.T) {
	w := newWorld(t, 32, catalog.IndexSpec{Name: "by_age", Columns: []string{"age"}, Kind: catalog.BTree})
	cases := []struct {
		where []Pred
		want  string
	}{
		{[]Pred{Eq("CITY", tv("ams")), Gt("Score", fv(1))},
			"Filter (city = \"ams\" AND score > 1)\n  -> SeqScan people\n"},
		{[]Pred{Lt("AGE", iv(9)), Eq("fLaG", bv(true))},
			"Filter (flag = true)\n  -> IndexScan people using by_age (age < 9)\n"},
	}
	for _, c := range cases {
		if got := explainOf(t, w, Query{Where: c.where}); got != c.want {
			t.Fatalf("got\n%s\nwant\n%s", got, c.want)
		}
	}
	f, err := NewFilter(NewSeqScan(nil, w.t), w.t, []Pred{Lte("NAME", tv("n"))})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := Explain(f), "Filter (name <= \"n\")\n  -> SeqScan people\n"; got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

type shortRows struct {
	Operator
	keep int
}

func (s shortRows) Row() Row {
	r := s.Operator.Row()
	if len(r.Values) > s.keep {
		r.Values = r.Values[:s.keep]
	}
	return r
}

func TestAFilterDropsARowThatIsTooShortToHoldThePredicateColumn(t *testing.T) {
	w := newWorld(t, 32)
	w.fill(t, rand.New(rand.NewSource(21)), 50)
	where := []Pred{Gte("age", iv(0))}
	want := len(w.brute(where))
	if want == 0 {
		t.Fatal("the fixture has no row with an age")
	}
	for _, c := range []struct{ keep, rows int }{{cAge + 1, want}, {cAge, 0}, {0, 0}} {
		f, err := NewFilter(shortRows{NewSeqScan(nil, w.t), c.keep}, w.t, where)
		if err != nil {
			t.Fatal(err)
		}
		if rows := drain(t, f); len(rows) != c.rows {
			t.Fatalf("rows cut to %d values: %d rows pass, want %d", c.keep, len(rows), c.rows)
		}
	}
}
