package table

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

type model struct {
	rows map[int64][]record.Value
	keys [][]int
}

func (m *model) clash(row []record.Value, self int64, hasSelf bool) bool {
	if _, ok := m.rows[row[colID].Int()]; ok && (!hasSelf || row[colID].Int() != self) {
		return true
	}
	for _, cols := range m.keys {
		null := false
		for _, c := range cols {
			if row[c].IsNull() {
				null = true
			}
		}
		if null {
			continue
		}
		for id, other := range m.rows {
			if hasSelf && id == self {
				continue
			}
			same := true
			for _, c := range cols {
				if !record.Equal(row[c], other[c]) {
					same = false
				}
			}
			if same {
				return true
			}
		}
	}
	return false
}

type gen struct {
	r *rand.Rand
	m *model
}

func (g gen) text(n int) record.Value {
	if g.r.Intn(8) == 0 {
		return nullText()
	}
	if g.r.Intn(12) == 0 && len(g.m.rows) > 0 {
		if row, ok := g.m.rows[g.pick()]; ok {
			return row[colEmail]
		}
	}
	s := fmt.Sprintf("%d-", g.r.Intn(5000))
	return tv(s + strings.Repeat("z", g.r.Intn(n)))
}

func (g gen) row(id int64) []record.Value {
	row := blank(id)
	row[colEmail] = g.text(900)
	if g.r.Intn(6) != 0 {
		row[colName] = tv(fmt.Sprintf("n%d", g.r.Intn(40)))
	}
	if g.r.Intn(6) != 0 {
		row[colCode] = iv(int64(g.r.Intn(400)))
	}
	if g.r.Intn(3) == 0 {
		row[colScore] = record.FloatValue(float64(g.r.Intn(4000)) / 4)
	}
	if g.r.Intn(5) == 0 {
		row[colBlob] = record.BytesValue(bytes.Repeat([]byte{byte(id)}, g.r.Intn(1500)))
	}
	return row
}

func (g gen) pick() int64 {
	if len(g.m.rows) == 0 || g.r.Intn(10) == 0 {
		return int64(g.r.Intn(1000))
	}
	ids := make([]int64, 0, len(g.m.rows))
	for id := range g.m.rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids[g.r.Intn(len(ids))]
}

func compareWithModel(t *testing.T, tb *Table, m *model) {
	t.Helper()
	got := collect(t)(tb.Scan(nil))
	if len(got) != len(m.rows) {
		t.Fatalf("scan: %d rows, model %d", len(got), len(m.rows))
	}
	for _, r := range got {
		want, ok := m.rows[r.Values[colID].Int()]
		if !ok || !sameRow(r.Values, want) {
			t.Fatalf("scan row %v, model %v", rowString(r.Values), want)
		}
	}
	for i, name := range []string{"u1", "u2", "u3"} {
		rows := collect(t)(tb.IndexScan(nil, name, nil, nil))
		if len(rows) != len(m.rows) {
			t.Fatalf("index %s: %d rows, model %d", name, len(rows), len(m.rows))
		}
		for j := 1; j < len(rows); j++ {
			a, b := pickCols(rows[j-1].Values, m.keys[i]), pickCols(rows[j].Values, m.keys[i])
			if c := record.CompareTuples(a, b); c > 0 || (c == 0 && !anyNull(a) && rows[j-1].ID != rows[j].ID) {
				t.Fatalf("index %s out of order at %d: %v then %v", name, j, a, b)
			}
		}
	}
	ids := make([]int64, 0, len(m.rows))
	for id := range m.rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		got, err := tb.Get(nil, pk(id))
		if err != nil || !sameRow(got.Values, m.rows[id]) {
			t.Fatalf("Get(%d) = %v, %v; model %v", id, got.Values, err, m.rows[id])
		}
	}
}

func pickCols(row []record.Value, cols []int) []record.Value {
	out := make([]record.Value, len(cols))
	for i, c := range cols {
		out[i] = row[c]
	}
	return out
}

func anyNull(vals []record.Value) bool {
	for _, v := range vals {
		if v.IsNull() {
			return true
		}
	}
	return false
}

func TestTablesAgreeWithAMapThroughASmallPool(t *testing.T) {
	steps := 700
	if testing.Short() {
		steps = 200
	}
	var evictions uint64
	var height int
	for seed := int64(1); seed <= 3; seed++ {
		w := newWorld(t, 16, []string{"email"}, []string{"name", "code"}, []string{"score"})
		m := &model{rows: map[int64][]record.Value{}, keys: [][]int{{colEmail}, {colName, colCode}, {colScore}}}
		g := gen{r: rand.New(rand.NewSource(seed)), m: m}
		counts := map[string]int{}
		for step := 0; step < steps; step++ {
			op := g.r.Intn(10)
			switch {
			case op < 6:
				id := int64(1000 + step)
				if g.r.Intn(8) == 0 {
					id = g.pick()
				}
				row := g.row(id)
				dup := m.clash(row, 0, false)
				_, err := w.t.Insert(nil, row)
				if dup != errors.Is(err, ErrDuplicate) || (!dup && err != nil) {
					t.Fatalf("seed %d step %d insert %v: err %v, model says duplicate=%v", seed, step, rowString(row), err, dup)
				}
				if err == nil {
					m.rows[id] = row
				}
				counts[fmt.Sprintf("insert dup=%v", dup)]++
			case op < 9:
				id := g.pick()
				old, exists := m.rows[id]
				row := g.row(id)
				if exists && g.r.Intn(2) == 0 {
					row = append([]record.Value(nil), old...)
					c := 1 + g.r.Intn(6)
					row[c] = g.row(id)[c]
					if g.r.Intn(20) == 0 {
						row[colID] = iv(g.pick())
					}
				}
				err := w.t.Update(nil, pk(id), row)
				switch {
				case !exists:
					if !errors.Is(err, ErrNotFound) {
						t.Fatalf("update of missing %d: %v", id, err)
					}
				case m.clash(row, id, true):
					if !errors.Is(err, ErrDuplicate) {
						t.Fatalf("seed %d step %d update %d to %v: %v, want ErrDuplicate", seed, step, id, rowString(row), err)
					}
					counts["update dup"]++
				default:
					if err != nil {
						t.Fatalf("seed %d step %d update %d: %v", seed, step, id, err)
					}
					delete(m.rows, id)
					m.rows[row[colID].Int()] = row
					counts["update"]++
				}
			default:
				id := g.pick()
				_, exists := m.rows[id]
				err := w.t.Delete(nil, pk(id))
				if exists != (err == nil) || (!exists && !errors.Is(err, ErrNotFound)) {
					t.Fatalf("delete %d (exists=%v): %v", id, exists, err)
				}
				delete(m.rows, id)
				counts["delete"]++
			}
			rep, err := w.t.Check()
			if err != nil {
				t.Fatalf("seed %d step %d: %v", seed, step, err)
			}
			if rep.Rows != len(m.rows) {
				t.Fatalf("seed %d step %d: %d rows, model %d", seed, step, rep.Rows, len(m.rows))
			}
			if w.pool.Pinned() != 0 {
				t.Fatalf("seed %d step %d: %d frames pinned", seed, step, w.pool.Pinned())
			}
			if step%100 == 99 {
				compareWithModel(t, w.t, m)
			}
		}
		compareWithModel(t, w.t, m)
		evictions += w.pool.Stats().Evictions
		for _, ix := range w.t.indexes {
			h, err := ix.tree.Height()
			if err != nil {
				t.Fatal(err)
			}
			if h > height {
				height = h
			}
		}
		t.Logf("seed %d: %d rows at the end, %v", seed, len(m.rows), counts)
	}
	if evictions == 0 || height < 3 {
		t.Fatalf("the pool never evicted (%d) or the trees stayed short (height %d)", evictions, height)
	}
	t.Logf("%d evictions, tallest index height %d", evictions, height)
}
