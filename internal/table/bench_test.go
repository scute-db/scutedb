package table

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/record"
)

const benchRows = 100000

var (
	benchOnce  sync.Once
	benchTable *Table
)

func benchEmail(i int64) string { return fmt.Sprintf("user%07d@example.com", (i*7919+13)%benchRows) }

func benchSetup(b *testing.B) *Table {
	benchOnce.Do(func() {
		pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: 8192})
		if err != nil {
			b.Fatal(err)
		}
		tb, _, err := Create(pool, usersDef(b, []string{"email"}))
		if err != nil {
			b.Fatal(err)
		}
		for i := int64(0); i < benchRows; i++ {
			if _, err := tb.Insert(nil, user(i, benchEmail(i), fmt.Sprintf("name%06d", i), i)); err != nil {
				b.Fatal(err)
			}
		}
		benchTable = tb
	})
	return benchTable
}

func BenchmarkPointLookupByUniqueIndex(b *testing.B) {
	tb := benchSetup(b)
	r := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := benchEmail(r.Int63n(benchRows))
		if _, err := tb.GetBy(nil, "u1", []record.Value{record.TextValue(e)}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPointLookupByFullScan(b *testing.B) {
	tb := benchSetup(b)
	r := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := benchEmail(r.Int63n(benchRows))
		it, err := tb.Scan(nil)
		if err != nil {
			b.Fatal(err)
		}
		found := 0
		for it.Next() {
			if it.Row().Values[colEmail].Text() == e {
				found++
			}
		}
		if it.Err() != nil || found != 1 {
			b.Fatalf("found %d, err %v", found, it.Err())
		}
	}
}

func BenchmarkInsertWithSecondaryIndexes(b *testing.B) {
	for k := 0; k <= 3; k++ {
		b.Run(fmt.Sprintf("secondary=%d", k), func(b *testing.B) {
			sets := [][]string{{"email"}, {"code"}, {"name"}}
			pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: 4096})
			if err != nil {
				b.Fatal(err)
			}
			tb, _, err := Create(pool, usersDef(b, sets[:k]...))
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				id := int64(i)
				if _, err := tb.Insert(nil, user(id, fmt.Sprintf("e%09d", (id*7919)%1000000007), fmt.Sprintf("n%09d", (id*31337)%1000000007), id)); err != nil {
					b.Fatal(err)
				}
			}
			st := tb.Stats()
			b.ReportMetric(float64(st.HeapPages+st.IndexPages)/float64(b.N), "pages/insert")
		})
	}
}
