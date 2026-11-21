package bitmap

import (
	"fmt"
	"math/rand"
	"testing"
)

const (
	heapPages   = 1000
	rowsPerPage = 100
)

func rowID(page, slot uint64) uint64 { return page<<10 | slot }

type shape struct {
	name  string
	build func() *Bitmap
}

func columnShapes() []shape {
	sample := func(seed int64, oneIn int) func() *Bitmap {
		return func() *Bitmap {
			r := rand.New(rand.NewSource(seed))
			b := New()
			for p := uint64(0); p < heapPages; p++ {
				for s := uint64(0); s < rowsPerPage; s++ {
					if r.Intn(oneIn) == 0 {
						b.Add(rowID(p, s))
					}
				}
			}
			return b
		}
	}
	return []shape{
		{"every row", sample(1, 1)},
		{"half the rows", sample(2, 2)},
		{"1 row in 100", sample(3, 100)},
		{"1 row in 10000", sample(4, 10000)},
		{"first 10000 rows only", func() *Bitmap {
			b := New()
			for p := uint64(0); p < 100; p++ {
				for s := uint64(0); s < rowsPerPage; s++ {
					b.Add(rowID(p, s))
				}
			}
			return b
		}},
		{"all 1024 slots of every page", func() *Bitmap {
			b := New()
			for p := uint64(0); p < heapPages; p++ {
				for s := uint64(0); s < 1024; s++ {
					b.Add(rowID(p, s))
				}
			}
			return b
		}},
	}
}

func TestFootprintOfTypicalColumnShapes(t *testing.T) {
	if testing.Short() {
		t.Skip("builds about 1.2 million values")
	}
	t.Logf("%-30s %9s %6s %6s %8s %9s", "shape", "values", "arrays", "bitmap", "bytes", "B/value")
	for _, sh := range columnShapes() {
		b := sh.build()
		checkCanonical(t, b)
		s := b.Stats()
		if s.Bytes != len(b.Encode()) {
			t.Fatalf("%s: Stats.Bytes = %d, Encode wrote %d", sh.name, s.Bytes, len(b.Encode()))
		}
		n := b.Cardinality()
		t.Logf("%-30s %9d %6d %6d %8d %9.3f", sh.name, n, s.ArrayContainers, s.BitmapContainers, s.Bytes, float64(s.Bytes)/float64(n))
		switch sh.name {
		case "every row":
			if s.BitmapContainers != 15 || s.ArrayContainers != 1 {
				t.Fatalf("%s: %+v, want 15 full-width bitmaps and a 40-page array tail", sh.name, s)
			}
		case "half the rows", "1 row in 100", "1 row in 10000":
			if s.BitmapContainers != 0 {
				t.Fatalf("%s: %+v, want arrays only", sh.name, s)
			}
		case "all 1024 slots of every page":
			if s.BitmapContainers != 16 || s.ArrayContainers != 0 {
				t.Fatalf("%s: %+v, want 16 bitmaps", sh.name, s)
			}
		}
	}
}

func BenchmarkAddSequentialRowIDs(b *testing.B) {
	bm := New()
	for i := 0; i < b.N; i++ {
		bm.Add(rowID(uint64(i/rowsPerPage), uint64(i%rowsPerPage)))
	}
}

func BenchmarkContains(b *testing.B) {
	for _, sh := range columnShapes()[:4] {
		bm := sh.build()
		r := rand.New(rand.NewSource(9))
		probes := make([]uint64, 4096)
		for i := range probes {
			probes[i] = rowID(uint64(r.Intn(heapPages)), uint64(r.Intn(rowsPerPage)))
		}
		b.Run(sh.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				bm.Contains(probes[i&4095])
			}
		})
	}
}

func BenchmarkAnd(b *testing.B) {
	shapes := columnShapes()
	built := make([]*Bitmap, 4)
	for i := range built {
		built[i] = shapes[i].build()
	}
	pairs := [][2]int{{0, 1}, {1, 1}, {1, 2}, {2, 3}}
	for _, p := range pairs {
		x, y := built[p[0]], built[p[1]]
		if p[0] == p[1] {
			y = shapes[p[1]].build()
			y.Remove(rowID(0, 0))
		}
		name := fmt.Sprintf("%s AND %s", shapes[p[0]].name, shapes[p[1]].name)
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				And(x, y)
			}
		})
	}
}

func BenchmarkIterate(b *testing.B) {
	for _, sh := range columnShapes()[:3] {
		bm := sh.build()
		b.Run(sh.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				it := bm.Iterator()
				for {
					if _, ok := it.Next(); !ok {
						break
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(bm.Cardinality()), "ns/value")
		})
	}
}

func BenchmarkDecode(b *testing.B) {
	for _, sh := range columnShapes()[:3] {
		enc := sh.build().Encode()
		b.Run(sh.name, func(b *testing.B) {
			b.SetBytes(int64(len(enc)))
			for i := 0; i < b.N; i++ {
				if _, err := Decode(enc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
