package table

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func modelLookup(m map[int64][]record.Value, cols []int, vals []record.Value) []int64 {
	var out []int64
	for id, row := range m {
		ok := true
		for i, v := range vals {
			if !record.Equal(row[cols[i]], v) {
				ok = false
			}
		}
		if ok {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func TestEveryIndexKindAgreesWithAMapThroughRandomChangesAndReopens(t *testing.T) {
	steps, frames := 600, 24
	if testing.Short() {
		steps, frames = 250, 12
	}
	names := []string{"u_email", "b_name", "b_flag", "n_code", "n_pair", "b_pair"}
	var reopens, lookups, matches int
	for seed := int64(1); seed <= 3; seed++ {
		w := selectWorld(t, frames)
		r := rand.New(rand.NewSource(seed))
		g := randExpr{r: r}
		m := map[int64][]record.Value{}
		pickID := func() int64 { return int64(r.Intn(500)) }
		newRow := func(id int64) []record.Value {
			row := selectRow(g, id)
			row[colBlob] = record.BytesValue(make([]byte, r.Intn(1200)))
			return row
		}
		for step := 0; step < steps; step++ {
			switch op := r.Intn(10); {
			case op < 5:
				id := pickID()
				row := newRow(id)
				_, exists := m[id]
				_, err := w.t.Insert(nil, row)
				if exists != errors.Is(err, ErrDuplicate) || (!exists && err != nil) {
					t.Fatalf("seed %d step %d insert %d (exists=%v): %v", seed, step, id, exists, err)
				}
				if err == nil {
					m[id] = row
				}
			case op < 8:
				id := pickID()
				old, exists := m[id]
				row := newRow(id)
				if exists && r.Intn(3) == 0 {
					row = append([]record.Value(nil), old...)
					row[colScore] = record.FloatValue(float64(step))
				}
				err := w.t.Update(nil, pk(id), row)
				if exists != (err == nil) || (!exists && !errors.Is(err, ErrNotFound)) {
					t.Fatalf("seed %d step %d update %d (exists=%v): %v", seed, step, id, exists, err)
				}
				if err == nil {
					m[id] = row
				}
			default:
				id := pickID()
				_, exists := m[id]
				err := w.t.Delete(nil, pk(id))
				if exists != (err == nil) {
					t.Fatalf("seed %d step %d delete %d (exists=%v): %v", seed, step, id, exists, err)
				}
				delete(m, id)
			}
			rep, err := w.t.Check()
			if err != nil {
				t.Fatalf("seed %d step %d: %v", seed, step, err)
			}
			if rep.Rows != len(m) {
				t.Fatalf("seed %d step %d: %d rows, model %d", seed, step, rep.Rows, len(m))
			}
			for i, n := range rep.Entries {
				if n != len(m) {
					t.Fatalf("seed %d step %d: index %d has %d entries for %d rows", seed, step, i, n, len(m))
				}
			}
			if step%25 == 24 {
				for _, name := range names {
					cols := selectCols[name]
					n := 1 + r.Intn(len(cols))
					vals := make([]record.Value, n)
					for i := range vals {
						vals[i] = g.value(cols[i])
					}
					rows := lookup(t, w.t, name, vals...)
					if n == len(cols) {
						assertAscending(t, name, rows)
					}
					if got, want := sortedIDs(rows), modelLookup(m, cols, vals); !sameInts(got, want) {
						t.Fatalf("seed %d step %d Lookup %s %v: %v, model %v", seed, step, name, vals, got, want)
					}
					lookups++
				}
				for i := 0; i < 5; i++ {
					assertMatchAgrees(t, w.t, g.expr(3))
					matches++
				}
			}
			if step%150 == 149 {
				before := snapshot(t, w)
				reopened, err := Open(w.pool, w.t.Def())
				if err != nil {
					t.Fatal(err)
				}
				if err := w.t.Close(); err != nil {
					t.Fatal(err)
				}
				w.t = reopened
				sameImage(t, fmt.Sprintf("seed %d reopen at step %d", seed, step), before, snapshot(t, w))
				reopens++
			}
			if w.pool.Pinned() != 0 {
				t.Fatalf("seed %d step %d: %d frames pinned", seed, step, w.pool.Pinned())
			}
		}
		if w.pool.Stats().Evictions == 0 {
			t.Fatalf("seed %d: the pool never evicted", seed)
		}
	}
	t.Logf("%d reopens, %d lookups and %d expressions checked against the model", reopens, lookups, matches)
}
