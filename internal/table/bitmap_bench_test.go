package table

import (
	"fmt"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/record"
)

const bitmapBenchRows = 100000

var (
	bitmapBenchOnce  sync.Once
	bitmapBenchTable *Table
)

func bitmapBenchSetup(b *testing.B) *Table {
	bitmapBenchOnce.Do(func() {
		pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: 16384})
		if err != nil {
			b.Fatal(err)
		}
		def := specsDef(b, bitmapIx("bm_name", "name"), nonUnique("bt_name", "name"), bitmapIx("bm_code", "code"),
			nonUnique("bt_code", "code"), bitmapIx("bm_flag", "flag"))
		tb, _, err := Create(pool, def)
		if err != nil {
			b.Fatal(err)
		}
		for i := int64(0); i < bitmapBenchRows; i++ {
			row := user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("s%d", i*7%4), i*7919%(bitmapBenchRows/4))
			row[colFlag] = bv(i%5 == 0)
			if _, err := tb.Insert(nil, row); err != nil {
				b.Fatal(err)
			}
		}
		bitmapBenchTable = tb
	})
	return bitmapBenchTable
}

func benchMatch(b *testing.B, e Expr) {
	tb := bitmapBenchSetup(b)
	b.ResetTimer()
	n := 0
	for i := 0; i < b.N; i++ {
		ids, err := tb.MatchIDs(nil, e)
		if err != nil {
			b.Fatal(err)
		}
		n = len(ids)
	}
	b.ReportMetric(float64(n), "rows")
}

func benchScan(b *testing.B, keep func([]record.Value) bool) {
	tb := bitmapBenchSetup(b)
	b.ResetTimer()
	n := 0
	for i := 0; i < b.N; i++ {
		it, err := tb.Scan(nil)
		if err != nil {
			b.Fatal(err)
		}
		n = 0
		for it.Next() {
			if keep(it.Row().Values) {
				n++
			}
		}
		if it.Err() != nil {
			b.Fatal(it.Err())
		}
	}
	b.ReportMetric(float64(n), "rows")
}

func BenchmarkOneValueLowCardinality(b *testing.B) {
	b.Run("bitmap", func(b *testing.B) { benchMatch(b, Eq("bm_name", tv("s1"))) })
	b.Run("btree", func(b *testing.B) { benchMatch(b, Eq("bt_name", tv("s1"))) })
	b.Run("scan", func(b *testing.B) { benchScan(b, func(v []record.Value) bool { return v[colName].Text() == "s1" }) })
}

func BenchmarkOneValueHighCardinality(b *testing.B) {
	b.Run("bitmap", func(b *testing.B) { benchMatch(b, Eq("bm_code", iv(1234))) })
	b.Run("btree", func(b *testing.B) { benchMatch(b, Eq("bt_code", iv(1234))) })
	b.Run("scan", func(b *testing.B) { benchScan(b, func(v []record.Value) bool { return v[colCode].Int() == 1234 }) })
}

func BenchmarkTwoPredicatesAndNot(b *testing.B) {
	b.Run("bitmap", func(b *testing.B) { benchMatch(b, AndNot(Eq("bm_name", tv("s1")), Eq("bm_flag", bv(true)))) })
	b.Run("btree+bitmap", func(b *testing.B) { benchMatch(b, AndNot(Eq("bt_name", tv("s1")), Eq("bm_flag", bv(true)))) })
	b.Run("scan", func(b *testing.B) {
		benchScan(b, func(v []record.Value) bool { return v[colName].Text() == "s1" && !v[colFlag].Bool() })
	})
}

func BenchmarkRebuildBitmapIndexesOnOpen(b *testing.B) {
	tb := bitmapBenchSetup(b)
	def := tb.Def()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Open(tb.pool, def); err != nil {
			b.Fatal(err)
		}
	}
}
