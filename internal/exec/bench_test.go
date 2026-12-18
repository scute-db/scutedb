package exec

import (
	"runtime"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/record"
)

const benchRows = 1000000

var (
	benchOnce sync.Once
	benchW    *world
)

func benchWorld(b *testing.B) *world {
	b.Helper()
	benchOnce.Do(func() {
		w := newWorld(b, 4096, catalog.IndexSpec{Name: "by_age", Columns: []string{"age"}, Kind: catalog.BTree})
		for i := 0; i < benchRows; i++ {
			row := []record.Value{iv(int64(i)), tv(cities[i%4]), iv(int64(i*7919) % (benchRows / 10)), fv(float64(i % 100)), bv(i%2 == 0), record.Null(record.Text)}
			if _, err := w.t.Insert(nil, row); err != nil {
				b.Fatal(err)
			}
		}
		benchW = w
	})
	return benchW
}

func count(b *testing.B, op Operator) int {
	n := 0
	for op.Next() {
		n++
	}
	if err := op.Err(); err != nil {
		b.Fatal(err)
	}
	return n
}

func BenchmarkPointQueryThroughTheIndex(b *testing.B) {
	w := benchWorld(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		op, err := Plan(nil, w.t, Query{Where: []Pred{Eq("age", iv(int64(i*31)%(benchRows/10)))}})
		if err != nil {
			b.Fatal(err)
		}
		if count(b, op) != 10 {
			b.Fatal("want 10 rows")
		}
	}
}

func BenchmarkPointQueryThroughASeqScan(b *testing.B) {
	w := benchWorld(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f, err := NewFilter(NewSeqScan(nil, w.t), w.t, []Pred{Eq("age", iv(int64(i*31)%(benchRows/10)))})
		if err != nil {
			b.Fatal(err)
		}
		if count(b, f) != 10 {
			b.Fatal("want 10 rows")
		}
	}
}

func BenchmarkStreamAMillionRows(b *testing.B) {
	w := benchWorld(b)
	var live uint64
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		base := m.HeapAlloc
		s := NewSeqScan(nil, w.t)
		n := 0
		for s.Next() {
			n++
			if n%250000 == 0 {
				runtime.GC()
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > base && m.HeapAlloc-base > live {
					live = m.HeapAlloc - base
				}
			}
		}
		if s.Err() != nil || n != benchRows {
			b.Fatalf("%d rows: %v", n, s.Err())
		}
		b.ReportMetric(float64(s.Peak()), "max-buffered")
	}
	b.ReportMetric(float64(live)/1024, "live-KB")
}
