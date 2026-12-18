package exec

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
)

func tree(name string, unique bool, columns ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: columns, Unique: unique, Kind: catalog.BTree}
}

func bitmapOn(name, column string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: []string{column}, Kind: catalog.Bitmap}
}

func reversed(specs []catalog.IndexSpec) []catalog.IndexSpec {
	out := make([]catalog.IndexSpec, len(specs))
	for i, s := range specs {
		out[len(specs)-1-i] = s
	}
	return out
}

func TestTheLastTieBreaksDoNotDependOnTheOrderTheIndexesWereCreatedIn(t *testing.T) {
	cases := []struct {
		name  string
		specs []catalog.IndexSpec
		where []Pred
		want  string
	}{
		{"a tree beats a bitmap for a range",
			[]catalog.IndexSpec{bitmapOn("bm_age", "age"), tree("by_age", false, "age")},
			[]Pred{Lt("age", iv(5))},
			"IndexScan people using by_age (age < 5)\n"},
		{"a tree beats a bitmap for an equality",
			[]catalog.IndexSpec{bitmapOn("bm_age", "age"), tree("by_age", false, "age")},
			[]Pred{Eq("age", iv(5))},
			"IndexScan people using by_age (age = 5)\n"},
		{"a unique tree beats a plain tree for a range",
			[]catalog.IndexSpec{tree("all_names", false, "name"), tree("one_name", true, "name")},
			[]Pred{Gt("name", tv("a"))},
			"IndexScan people using one_name (name > \"a\")\n"},
		{"a unique tree beats a plain tree for a partial equality",
			[]catalog.IndexSpec{tree("all_names", false, "name"), tree("one_name_age", true, "name", "age")},
			[]Pred{Eq("name", tv("a"))},
			"IndexScan people using one_name_age (name = \"a\")\n"},
	}
	for _, c := range cases {
		for _, specs := range [][]catalog.IndexSpec{c.specs, reversed(c.specs)} {
			w := newWorld(t, 32, specs...)
			if got := explainOf(t, w, Query{Where: c.where}); got != c.want {
				t.Fatalf("%s, %s created first:\ngot\n%s\nwant\n%s", c.name, specs[0].Name, got, c.want)
			}
		}
	}
}

func TestTheFirstEqualityOnAColumnDrivesTheIndexAndTheSecondIsFiltered(t *testing.T) {
	w := newWorld(t, 32, tree("by_age", false, "age"))
	got := explainOf(t, w, Query{Where: []Pred{Eq("age", iv(3)), Eq("age", iv(5))}})
	if want := "Filter (age = 5)\n  -> IndexScan people using by_age (age = 3)\n"; got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestAPartialEqualityOnAUniqueIndexIsNotTreatedAsAPointLookup(t *testing.T) {
	w := newWorld(t, 32, tree("one_city_name", true, "city", "name"), tree("by_city_age", false, "city", "age"))
	got := explainOf(t, w, Query{Where: []Pred{Eq("city", tv("ams")), Eq("age", iv(3))}})
	if want := "IndexScan people using by_city_age (city = \"ams\" AND age = 3)\n"; got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestBitmapAndTakesOneTermPerColumnFromTheRightIndex(t *testing.T) {
	cases := []struct {
		name  string
		specs []catalog.IndexSpec
		where []Pred
		want  string
	}{
		{"two equalities on one column are one term, so no BitmapAnd",
			[]catalog.IndexSpec{bitmapOn("bm_city", "city")},
			[]Pred{Eq("city", tv("ams")), Eq("city", tv("ber"))},
			"Filter (city = \"ber\")\n  -> IndexScan people using bm_city (city = \"ams\")\n"},
		{"a repeated column is filtered on top of the BitmapAnd",
			[]catalog.IndexSpec{bitmapOn("bm_city", "city"), bitmapOn("bm_flag", "flag")},
			[]Pred{Eq("city", tv("ams")), Eq("city", tv("ber")), Eq("flag", bv(true))},
			"Filter (city = \"ber\")\n  -> BitmapAnd people (bm_city: city = \"ams\" AND bm_flag: flag = true)\n"},
		{"a bitmap is preferred over a tree created before it",
			[]catalog.IndexSpec{tree("by_city", false, "city"), bitmapOn("bm_city", "city"), bitmapOn("bm_flag", "flag")},
			[]Pred{Eq("city", tv("ams")), Eq("flag", bv(true))},
			"BitmapAnd people (bm_city: city = \"ams\" AND bm_flag: flag = true)\n"},
		{"without a bitmap the first tree on the column is used",
			[]catalog.IndexSpec{tree("by_age", false, "age"), tree("by_age_too", false, "age"), bitmapOn("bm_flag", "flag")},
			[]Pred{Eq("age", iv(3)), Eq("flag", bv(true))},
			"BitmapAnd people (by_age: age = 3 AND bm_flag: flag = true)\n"},
	}
	for _, c := range cases {
		w := newWorld(t, 32, c.specs...)
		if got := explainOf(t, w, Query{Where: c.where}); got != c.want {
			t.Fatalf("%s:\ngot\n%s\nwant\n%s", c.name, got, c.want)
		}
	}
}

func TestAPointLookupOnAUniqueIndexBeatsBitmapAnd(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	pkey := w.t.Def().Primary().Name
	cases := []struct {
		where []Pred
		want  string
	}{
		{[]Pred{Eq("city", tv("ams")), Eq("name", tv("bo")), Eq("flag", bv(true))},
			"Filter (city = \"ams\" AND flag = true)\n  -> IndexScan people using by_name (name = \"bo\")\n"},
		{[]Pred{Eq("flag", bv(false)), Eq("city", tv("ber")), Eq("id", iv(7))},
			"Filter (flag = false AND city = \"ber\")\n  -> IndexScan people using " + pkey + " (id = 7)\n"},
	}
	for _, c := range cases {
		if got := explainOf(t, w, Query{Where: c.where}); got != c.want {
			t.Fatalf("got\n%s\nwant\n%s", got, c.want)
		}
	}
}

func TestALimitOfMinusOneIsRejectedByThePlanner(t *testing.T) {
	w := newWorld(t, 32)
	if op, err := Plan(nil, w.t, Query{Limit: -1}); !errors.Is(err, ErrBadQuery) || op != nil {
		t.Fatalf("Plan with limit -1: operator %v, error %v", op, err)
	}
	if s, err := ExplainQuery(w.t, Query{Limit: -1}); !errors.Is(err, ErrBadQuery) || s != "" {
		t.Fatalf("ExplainQuery with limit -1: %q, error %v", s, err)
	}
}
