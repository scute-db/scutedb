package exec

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

const streamRows = 20000

type peaker interface{ Peak() int }

func streamWorld(t testing.TB, n int) *world {
	t.Helper()
	w := newWorld(t, 12,
		catalog.IndexSpec{Name: "by_age", Columns: []string{"age"}, Kind: catalog.BTree},
		catalog.IndexSpec{Name: "bm_city", Columns: []string{"city"}, Kind: catalog.Bitmap})
	r := rand.New(rand.NewSource(41))
	for i := 0; i < n; i++ {
		row := []record.Value{iv(int64(i)), tv(cities[r.Intn(4)]), iv(int64(r.Intn(1000))), fv(1), bv(true), tv(fmt.Sprintf("person %d", i))}
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatal(err)
		}
	}
	return w
}

func maxRowsPerHeapPage(t testing.TB, w *world) int {
	t.Helper()
	per := map[core.PageID]int{}
	for _, r := range drain(t, NewSeqScan(nil, w.t)) {
		per[r.ID.Page]++
	}
	best := 0
	for _, n := range per {
		if n > best {
			best = n
		}
	}
	return best
}

func TestScansStreamWithNoPinsHeldAndAtMostOnePageBuffered(t *testing.T) {
	n := streamRows
	if testing.Short() {
		n = 4000
	}
	w := streamWorld(t, n)
	heapPage := maxRowsPerHeapPage(t, w)
	leaf := page.Size / (9 + table.RowIDSize)
	ix, err := NewIndexScan(nil, w.t, "by_age", Range{})
	if err != nil {
		t.Fatal(err)
	}
	rng, err := NewIndexScan(nil, w.t, "by_age", Range{Lo: &Bound{Value: iv(100)}, Hi: &Bound{Value: iv(900)}})
	if err != nil {
		t.Fatal(err)
	}
	seq := NewSeqScan(nil, w.t)
	f, _ := NewFilter(NewSeqScan(nil, w.t), w.t, []Pred{Lt("age", iv(500))})
	l, _ := NewLimit(f, n)
	p, _ := NewProject(l, []string{"name"})
	cases := []struct {
		name  string
		op    Operator
		peak  peaker
		bound int
		min   int
	}{
		{"seq scan", seq, &seq.scan, heapPage, n},
		{"index scan", ix, &ix.scan, leaf, n},
		{"index range", rng, &rng.scan, leaf, n / 2},
		{"filter and project", p, nil, heapPage, n / 3},
	}
	for _, c := range cases {
		w.pool.ResetStats()
		rows := 0
		for c.op.Next() {
			rows++
			if pins := w.pool.Pinned(); pins != 0 {
				t.Fatalf("%s: %d frames pinned between Next calls", c.name, pins)
			}
			if b := c.op.Buffered(); b > c.bound || b < 0 {
				t.Fatalf("%s: %d entries buffered, one page holds at most %d", c.name, b, c.bound)
			}
		}
		if err := c.op.Err(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if rows < c.min {
			t.Fatalf("%s: only %d rows", c.name, rows)
		}
		if c.peak != nil && (c.peak.Peak() < 2 || c.peak.Peak() > c.bound) {
			t.Fatalf("%s: peak buffer %d, want between 2 and %d", c.name, c.peak.Peak(), c.bound)
		}
		if st := w.pool.Stats(); st.Evictions == 0 {
			t.Fatalf("%s: a %d-frame pool should evict during a %d-row scan", c.name, w.pool.Frames(), rows)
		}
		if err := c.op.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if heapPage*20 > n || leaf*20 > n {
		t.Fatalf("one page (%d heap rows, %d leaf entries) must be far smaller than the table (%d rows)", heapPage, leaf, n)
	}
}

func TestAWriterCanChangeTheTableBetweenTwoNextCalls(t *testing.T) {
	w := streamWorld(t, 3000)
	done := make(chan error, 1)
	go func() {
		ops := []Operator{NewSeqScan(nil, w.t)}
		ix, _ := NewIndexScan(nil, w.t, "by_age", Range{Lo: &Bound{Value: iv(0), Inclusive: true}})
		bm, _ := NewBitmapAnd(nil, w.t, []IndexEq{{"bm_city", tv("ams")}})
		ops = append(ops, ix, bm)
		next := int64(1 << 20)
		for _, op := range ops {
			seen := 0
			for op.Next() {
				seen++
				if seen%50 == 0 {
					next++
					row := []record.Value{iv(next), tv("ams"), iv(next % 1000), fv(1), bv(true), tv("late")}
					if _, err := w.t.Insert(nil, row); err != nil {
						done <- err
						return
					}
					if err := w.t.Update(nil, []record.Value{iv(int64(seen % 3000))}, []record.Value{iv(int64(seen % 3000)), tv("ber"), iv(999), fv(2), bv(false), tv("moved")}); err != nil {
						done <- err
						return
					}
				}
			}
			if err := op.Err(); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("a writer waited on an open scan: the scan holds the table between Next calls")
	}
	mustCheck(t, w.t)
}
