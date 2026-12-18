package exec

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/record"
)

func explainOf(t testing.TB, w *world, q Query) string {
	t.Helper()
	s, err := ExplainQuery(w.t, q)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestThePlannerChoosesTheAccessPathShownByExplain(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	pkey := w.t.Def().Primary().Name
	cases := []struct {
		name string
		q    Query
		want string
	}{
		{"no predicate", Query{}, "SeqScan people\n"},
		{"unindexed column", Query{Where: []Pred{Eq("name", tv("a")), Gt("id", iv(3))}},
			"IndexScan people using by_name (name = \"a\")\n  -> " + "\n"},
		{"primary key point", Query{Where: []Pred{Eq("id", iv(42))}},
			"IndexScan people using " + pkey + " (id = 42)\n"},
		{"primary key range", Query{Where: []Pred{Gte("id", iv(10)), Lt("id", iv(20))}},
			"IndexScan people using " + pkey + " (id >= 10 AND id < 20)\n"},
		{"equality before range", Query{Where: []Pred{Gt("age", iv(30)), Eq("score", fv(2))}},
			"Filter (age > 30)\n  -> IndexScan people using by_score (score = 2)\n"},
		{"unique beats non-unique", Query{Where: []Pred{Eq("age", iv(3)), Eq("name", tv("bo"))}},
			"Filter (age = 3)\n  -> IndexScan people using by_name (name = \"bo\")\n"},
		{"composite prefix and range", Query{Where: []Pred{Eq("city", tv("ams")), Gte("age", iv(18)), Lt("age", iv(65))}},
			"IndexScan people using by_city_age (city = \"ams\" AND age >= 18 AND age < 65)\n"},
		{"composite full equality", Query{Where: []Pred{Eq("age", iv(30)), Eq("city", tv("ams"))}},
			"IndexScan people using by_city_age (city = \"ams\" AND age = 30)\n"},
		{"second column alone uses its own index", Query{Where: []Pred{Lt("age", iv(5))}},
			"IndexScan people using by_age (age < 5)\n"},
		{"several equalities with a bitmap", Query{Where: []Pred{Eq("flag", bv(true)), Eq("city", tv("ams")), Gt("score", fv(0))}},
			"Filter (score > 0)\n  -> BitmapAnd people (bm_flag: flag = true AND bm_city: city = \"ams\")\n"},
		{"tightest bounds win", Query{Where: []Pred{Gt("age", iv(3)), Gte("age", iv(3)), Gte("age", iv(1)), Lte("age", iv(9)), Lt("age", iv(9)), Lte("age", iv(12))}},
			"IndexScan people using by_age (age > 3 AND age < 9)\n"},
		{"a NULL constant never drives an index", Query{Where: []Pred{Eq("age", record.Null(record.Int64))}},
			"Filter (age = NULL)\n  -> SeqScan people\n"},
		{"project and limit sit on top", Query{Where: []Pred{Eq("city", tv("ber")), Lt("score", fv(1)), Gt("age", iv(3))}, Columns: []string{"id", "AGE"}, Limit: 10},
			"Limit 10\n  -> Project (id, age)\n    -> Filter (score < 1)\n      -> IndexScan people using by_city_age (city = \"ber\" AND age > 3)\n"},
		{"a bitmap and a tree equality combine", Query{Where: []Pred{Eq("city", tv("ber")), Eq("score", fv(1))}},
			"BitmapAnd people (bm_city: city = \"ber\" AND by_score: score = 1)\n"},
	}
	cases[1].want = "Filter (id > 3)\n  -> IndexScan people using by_name (name = \"a\")\n"
	for _, c := range cases {
		if got := explainOf(t, w, c.q); got != c.want {
			t.Fatalf("%s:\ngot\n%s\nwant\n%s", c.name, got, c.want)
		}
	}
}

func TestThePlannerFallsBackToASeqScanWhenNoLeadingColumnIsHit(t *testing.T) {
	w := newWorld(t, 32, catalog.IndexSpec{Name: "by_city_age", Columns: []string{"city", "age"}, Kind: catalog.BTree})
	got := explainOf(t, w, Query{Where: []Pred{Eq("age", iv(3)), Eq("flag", bv(false))}})
	if got != "Filter (age = 3 AND flag = false)\n  -> SeqScan people\n" {
		t.Fatalf("got\n%s", got)
	}
}

func TestSeveralEqualitiesWithoutABitmapIndexUseOneTreeIndex(t *testing.T) {
	w := newWorld(t, 32,
		catalog.IndexSpec{Name: "by_age", Columns: []string{"age"}, Kind: catalog.BTree},
		catalog.IndexSpec{Name: "by_score", Columns: []string{"score"}, Kind: catalog.BTree})
	got := explainOf(t, w, Query{Where: []Pred{Eq("age", iv(3)), Eq("score", fv(1))}})
	if got != "Filter (score = 1)\n  -> IndexScan people using by_age (age = 3)\n" {
		t.Fatalf("got\n%s", got)
	}
}

func TestARangeOnABitmapIndexIsUsedWhenNoTreeFits(t *testing.T) {
	w := newWorld(t, 32, catalog.IndexSpec{Name: "bm_age", Columns: []string{"age"}, Kind: catalog.Bitmap})
	r := rand.New(rand.NewSource(13))
	w.fill(t, r, 600)
	q := Query{Where: []Pred{Gte("age", iv(20)), Lt("age", iv(25))}}
	if got := explainOf(t, w, q); got != "IndexScan people using bm_age (age >= 20 AND age < 25)\n" {
		t.Fatalf("got\n%s", got)
	}
	op, err := Plan(nil, w.t, q)
	if err != nil {
		t.Fatal(err)
	}
	if !sameKeys(keysOf(drain(t, op)), wantKeys(w.brute(q.Where), nil)) {
		t.Fatal("bitmap range differs from brute force")
	}
}

func TestEveryPlanShapeReturnsTheBruteForceAnswer(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	r := rand.New(rand.NewSource(14))
	w.fill(t, r, 1000)
	shapes := map[string]int{}
	for i := 0; i < 700; i++ {
		q := Query{Where: randPreds(r, r.Intn(5))}
		if i%4 == 0 {
			q.Where = append(q.Where, Eq("flag", bv(r.Intn(2) == 0)), Eq("score", fv(scores[r.Intn(len(scores))])))
		}
		if r.Intn(3) == 0 {
			q.Columns = []string{"id", "city", "age"}[:1+r.Intn(3)]
		}
		op, err := Plan(nil, w.t, q)
		if err != nil {
			t.Fatal(err)
		}
		line := strings.Fields(Explain(op))[0]
		if strings.HasPrefix(Explain(op), "Filter") || strings.HasPrefix(Explain(op), "Project") {
			lines := strings.Split(strings.TrimSpace(Explain(op)), "\n")
			line = strings.Fields(strings.TrimPrefix(strings.TrimSpace(lines[len(lines)-1]), "-> "))[0]
		}
		shapes[line]++
		rows := drain(t, op)
		if want := wantKeys(w.brute(q.Where), q.Columns); !sameKeys(keysOf(rows), want) {
			t.Fatalf("%s\ngot %d rows, want %d", Explain(op), len(rows), len(want))
		}
		if !distinctIDs(rows) {
			t.Fatalf("%s returned a row twice", Explain(op))
		}
	}
	for _, s := range []string{"SeqScan", "IndexScan", "BitmapAnd"} {
		if shapes[s] < 10 {
			t.Fatalf("only %d plans used %s: %v", shapes[s], s, shapes)
		}
	}
}

func TestLimitedQueriesReturnASubsetOfTheRightSize(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	r := rand.New(rand.NewSource(15))
	w.fill(t, r, 600)
	for i := 0; i < 200; i++ {
		q := Query{Where: randPreds(r, r.Intn(3)), Limit: 1 + r.Intn(40)}
		op, err := Plan(nil, w.t, q)
		if err != nil {
			t.Fatal(err)
		}
		rows := drain(t, op)
		all := w.brute(q.Where)
		want := q.Limit
		if len(all) < want {
			want = len(all)
		}
		if len(rows) != want || !distinctIDs(rows) {
			t.Fatalf("%s: %d rows, want %d", Explain(op), len(rows), want)
		}
		for _, row := range rows {
			m, ok := all[row.Values[cID].Int()]
			if !ok || rowKey(m) != rowKey(row.Values) {
				t.Fatalf("%s returned a row that does not match", Explain(op))
			}
		}
	}
}
