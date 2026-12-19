package exec

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

var cols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "city", Type: record.Text, Nullable: true},
	{Name: "age", Type: record.Int64, Nullable: true},
	{Name: "score", Type: record.Float64, Nullable: true},
	{Name: "flag", Type: record.Bool, Nullable: true},
	{Name: "name", Type: record.Text, Nullable: true},
}

const (
	cID = iota
	cCity
	cAge
	cScore
	cFlag
	cName
)

var allSpecs = []catalog.IndexSpec{
	{Name: "bm_city", Columns: []string{"city"}, Kind: catalog.Bitmap},
	{Name: "by_age", Columns: []string{"age"}, Kind: catalog.BTree},
	{Name: "by_city_age", Columns: []string{"city", "age"}, Kind: catalog.BTree},
	{Name: "by_name", Columns: []string{"name"}, Unique: true, Kind: catalog.BTree},
	{Name: "by_score", Columns: []string{"score"}, Kind: catalog.BTree},
	{Name: "bm_flag", Columns: []string{"flag"}, Kind: catalog.Bitmap},
}

type world struct {
	t     *table.Table
	pool  *bufpool.Pool
	model map[int64][]record.Value
}

func newWorld(t testing.TB, frames int, specs ...catalog.IndexSpec) *world {
	t.Helper()
	c := catalog.New()
	if _, err := c.CreateTable("people", cols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	for _, s := range specs {
		if _, err := c.CreateIndex("people", s); err != nil {
			t.Fatal(err)
		}
	}
	def, err := c.Lookup("people")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: frames})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := table.Create(pool, def)
	if err != nil {
		t.Fatal(err)
	}
	return &world{t: tb, pool: pool, model: map[int64][]record.Value{}}
}

var cities = []string{"ams", "ber", "cai", "dub", ""}
var scores = []float64{-1.5, math.Copysign(0, -1), 0, 0.5, 2, math.NaN(), math.Inf(1), math.Inf(-1)}

func iv(v int64) record.Value   { return record.IntValue(v) }
func tv(s string) record.Value  { return record.TextValue(s) }
func fv(f float64) record.Value { return record.FloatValue(f) }
func bv(b bool) record.Value    { return record.BoolValue(b) }

func randValue(r *rand.Rand, col int) record.Value {
	typ := cols[col].Type
	if col != cID && r.Intn(10) == 0 {
		return record.Null(typ)
	}
	switch col {
	case cID:
		return iv(int64(r.Intn(4000)) - 2000)
	case cCity:
		return tv(cities[r.Intn(len(cities))])
	case cAge:
		return iv(int64(r.Intn(60)))
	case cScore:
		return fv(scores[r.Intn(len(scores))])
	case cFlag:
		return bv(r.Intn(2) == 0)
	}
	return tv(fmt.Sprintf("n%d", r.Intn(100000)))
}

func randRow(r *rand.Rand, id int64) []record.Value {
	row := make([]record.Value, len(cols))
	row[cID] = iv(id)
	for c := 1; c < len(cols); c++ {
		row[c] = randValue(r, c)
	}
	row[cName] = record.Null(record.Text)
	if r.Intn(3) > 0 {
		row[cName] = tv(fmt.Sprintf("n%d", id))
	}
	return row
}

func (w *world) fill(t testing.TB, r *rand.Rand, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		id := int64(i)*7 - int64(n)*3
		row := randRow(r, id)
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatalf("insert %v: %v", row, err)
		}
		w.model[id] = row
	}
}

func modelCmp(a, b record.Value) int {
	switch a.Type() {
	case record.Int64:
		x, y := a.Int(), b.Int()
		switch {
		case x < y:
			return -1
		case x > y:
			return 1
		}
		return 0
	case record.Float64:
		x, y := a.Float(), b.Float()
		xn, yn := x != x, y != y
		switch {
		case xn && yn:
			return 0
		case xn:
			return 1
		case yn:
			return -1
		case x < y:
			return -1
		case x > y:
			return 1
		}
		return 0
	case record.Bool:
		x, y := 0, 0
		if a.Bool() {
			x = 1
		}
		if b.Bool() {
			y = 1
		}
		return x - y
	}
	return strings.Compare(a.Text(), b.Text())
}

func modelHolds(p Pred, v record.Value) bool {
	if v.IsNull() || p.Value.IsNull() {
		return false
	}
	c := modelCmp(v, p.Value)
	switch p.Op {
	case EQ:
		return c == 0
	case LT:
		return c < 0
	case LTE:
		return c <= 0
	case GT:
		return c > 0
	case GTE:
		return c >= 0
	}
	return false
}

func colIndex(name string) int {
	for i, c := range cols {
		if strings.EqualFold(c.Name, name) {
			return i
		}
	}
	return -1
}

func (w *world) brute(preds []Pred) map[int64][]record.Value {
	out := map[int64][]record.Value{}
	for id, row := range w.model {
		ok := true
		for _, p := range preds {
			if !modelHolds(p, row[colIndex(p.Column)]) {
				ok = false
				break
			}
		}
		if ok {
			out[id] = row
		}
	}
	return out
}

func rowKey(vals []record.Value) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = v.String()
	}
	return strings.Join(parts, "|")
}

func project(row []record.Value, names []string) []record.Value {
	if len(names) == 0 {
		return row
	}
	out := make([]record.Value, len(names))
	for i, n := range names {
		out[i] = row[colIndex(n)]
	}
	return out
}

func drain(t testing.TB, op Operator) []Row {
	t.Helper()
	rows, err := Drain(op)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	return rows
}

func keysOf(rows []Row) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = rowKey(r.Values)
	}
	sort.Strings(out)
	return out
}

func wantKeys(rows map[int64][]record.Value, names []string) []string {
	var out []string
	for _, r := range rows {
		out = append(out, rowKey(project(r, names)))
	}
	sort.Strings(out)
	return out
}

func sameKeys(a, b []string) bool {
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

func mustCheck(t testing.TB, tb *table.Table) {
	t.Helper()
	if _, err := tb.Check(); err != nil {
		t.Fatalf("check: %v", err)
	}
}

func randPred(r *rand.Rand) Pred {
	col := r.Intn(len(cols))
	if col == cName {
		col = cAge
	}
	v := randValue(r, col)
	if col == cID {
		v = iv(int64(r.Intn(1200)) - 600)
	}
	return Pred{Column: cols[col].Name, Op: Op(1 + r.Intn(5)), Value: v}
}

func randPreds(r *rand.Rand, n int) []Pred {
	out := make([]Pred, n)
	for i := range out {
		out[i] = randPred(r)
	}
	return out
}

func distinctIDs(rows []Row) bool {
	seen := map[core.RowID]bool{}
	for _, r := range rows {
		if seen[r.ID] {
			return false
		}
		seen[r.ID] = true
	}
	return true
}
