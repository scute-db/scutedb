package bitmap

import (
	"bytes"
	"math/rand"
	"sync"
	"testing"
)

func TestManyReadersCanShareOneBitmapWithoutLocks(t *testing.T) {
	r := rand.New(rand.NewSource(0xcc))
	keys := []uint64{0, 1, 2, 3}
	a, ma := randomSet(r, keys)
	o, mo := randomSet(r, keys)
	wantAnd, wantOr, wantNot := And(a, o), Or(a, o), AndNot(a, o)
	wantEnc := a.Encode()
	wantList := ma.sorted()
	if len(wantList) == 0 {
		t.Fatalf("the random set came out empty; pick another seed")
	}
	probes := make([]uint64, 2000)
	for i := range probes {
		probes[i] = keys[r.Intn(len(keys))]<<16 | uint64(r.Intn(65536))
	}
	const readers = 8
	start := make(chan struct{})
	errs := make(chan string, readers)
	var wg sync.WaitGroup
	for g := 0; g < readers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for i, p := range probes {
				if (i+g)%7 == 0 && a.Contains(p) != ma[p] {
					errs <- "Contains disagreed with the model"
					return
				}
				if o.Contains(p) != mo[p] {
					errs <- "Contains on the second bitmap disagreed with the model"
					return
				}
			}
			switch g % 4 {
			case 0:
				if !And(a, o).Equal(wantAnd) || !Or(a, o).Equal(wantOr) || !AndNot(a, o).Equal(wantNot) {
					errs <- "a set operation gave a different answer under concurrency"
					return
				}
			case 1:
				if !bytes.Equal(a.Encode(), wantEnc) {
					errs <- "Encode gave different bytes under concurrency"
					return
				}
			case 2:
				it := a.Iterator()
				it.Seek(wantList[len(wantList)/2])
				v, ok := it.Next()
				if !ok || v != wantList[len(wantList)/2] {
					errs <- "Seek gave a different answer under concurrency"
					return
				}
			case 3:
				if !equalSlices(a.ToSlice(), wantList) || a.Cardinality() != uint64(len(wantList)) {
					errs <- "ToSlice gave a different answer under concurrency"
					return
				}
				c := a.Clone()
				c.OrWith(o)
				if !c.Equal(wantOr) {
					errs <- "OrWith on a private clone gave a different answer"
					return
				}
			}
		}(g)
	}
	close(start)
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}
