package disktree

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
)

func TestCrabbingWritersSplittingSharedLeavesWhileReadersAndScansRunEndInTheExactState(t *testing.T) {
	const writers, readers, maxHeight = 8, 4, 5
	per := 600
	if testing.Short() {
		per = 150
	}
	total := writers * per
	src := bufpool.NewMemSource()
	frames := crabFrames(writers, readers, maxHeight)
	pool := newPool(t, src, frames, bufpool.LRUK, bufpool.WriteBack)
	tr, root, err := CreateWith(pool, crab)
	if err != nil {
		t.Fatal(err)
	}
	done := make([]atomic.Bool, total)
	var wg sync.WaitGroup
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g) + 100))
			order := r.Perm(per)
			for n, j := range order {
				i := j*writers + g
				if err := tr.Put(idxKey(i), idxRID(i)); err != nil {
					t.Errorf("writer %d: Put(%d): %v", g, i, err)
					return
				}
				done[i].Store(true)
				if n%5 == 4 {
					k := order[r.Intn(n+1)]*writers + g
					if err := tr.Put(idxKey(k), idxRID(k)); err != nil {
						t.Errorf("writer %d: overwrite of %d: %v", g, k, err)
						return
					}
				}
			}
		}(g)
	}
	stop := make(chan struct{})
	var gets, scans, checked atomic.Int64
	var rwg sync.WaitGroup
	for g := 0; g < readers; g++ {
		rwg.Add(1)
		go func(g int) {
			defer rwg.Done()
			r := rand.New(rand.NewSource(int64(g) + 900))
			for {
				select {
				case <-stop:
					return
				default:
				}
				if r.Intn(4) != 0 {
					i := r.Intn(total)
					must := done[i].Load()
					rid, ok, err := tr.Get(idxKey(i))
					if err != nil || (must && !ok) || (ok && rid != idxRID(i)) {
						t.Errorf("reader %d: Get(%d) = %+v %v %v, written before it started: %v", g, i, rid, ok, err, must)
						return
					}
					gets.Add(1)
					continue
				}
				a := r.Intn(total)
				b := a + 1 + r.Intn(400)
				if b > total {
					b = total
				}
				var want []int
				for i := a; i < b; i++ {
					if done[i].Load() {
						want = append(want, i)
					}
				}
				it := tr.Scan(idxKey(a), idxKey(b))
				var seen []int
				var last []byte
				for it.Next() {
					k := it.Key()
					i := idxOf(k)
					if last != nil && bytes.Compare(last, k) >= 0 {
						t.Errorf("reader %d: scan went from % 02X to % 02X", g, last, k)
						return
					}
					if i < a || i >= b || !bytes.Equal(k, idxKey(i)) || it.RowID() != idxRID(i) {
						t.Errorf("reader %d: scan of [%d, %d) returned key %d with %+v", g, a, b, i, it.RowID())
						return
					}
					seen = append(seen, i)
					last = append(last[:0], k...)
				}
				if err := it.Err(); err != nil {
					t.Errorf("reader %d: scan: %v", g, err)
					return
				}
				at := 0
				for _, w := range want {
					for at < len(seen) && seen[at] < w {
						at++
					}
					if at == len(seen) || seen[at] != w {
						t.Errorf("reader %d: scan of [%d, %d) missed key %d, written before the scan began", g, a, b, w)
						return
					}
				}
				scans.Add(1)
				checked.Add(int64(len(want)))
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	rwg.Wait()
	if t.Failed() {
		return
	}
	model := map[string]core.RowID{}
	for i := 0; i < total; i++ {
		model[string(idxKey(i))] = idxRID(i)
	}
	s := mustValidate(t, tr)
	if s.Keys != total || s.Height < 3 || s.Height > maxHeight {
		t.Fatalf("the tree holds %d keys at height %d, want %d keys and a height from 3 to %d, the height the pool is sized for",
			s.Keys, s.Height, total, maxHeight)
	}
	checkModel(t, tr, model)
	if gets.Load() == 0 || scans.Load() == 0 {
		t.Fatalf("%d gets and %d scans ran alongside the writers", gets.Load(), scans.Load())
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	again, err := OpenWith(newPool(t, src, 8, bufpool.LRU, bufpool.WriteBack), root, crab)
	if err != nil {
		t.Fatal(err)
	}
	checkModel(t, again, model)
	t.Logf("height %d, %d pages in %d frames, %d evictions; %d gets, %d scans checking %d keys alongside",
		s.Height, s.Pages(), frames, pool.Stats().Evictions, gets.Load(), scans.Load(), checked.Load())
}

func hotKey(i int) []byte {
	k := make([]byte, 50+(i*7919)%(950))
	binary.BigEndian.PutUint32(k, uint32(i))
	for j := 4; j < len(k); j++ {
		k[j] = byte(i + j)
	}
	return k
}

func TestCrabbingNeverDeadlocksWhenEveryOperationHammersTheSameFewLeaves(t *testing.T) {
	const goroutines, keys, maxHeight = 12, 600, 5
	ops := 1500
	if testing.Short() {
		ops = 300
	}
	src := bufpool.NewMemSource()
	pool := newPool(t, src, crabFrames(goroutines, 0, maxHeight), bufpool.LRU, bufpool.WriteBack)
	tr, _, err := CreateWith(pool, crab)
	if err != nil {
		t.Fatal(err)
	}
	var counts [6]atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g) * 7))
			for n := 0; n < ops; n++ {
				i := r.Intn(keys)
				if r.Intn(3) == 0 {
					i = r.Intn(keys / 20)
				}
				op := r.Intn(10)
				var err error
				switch {
				case op < 4:
					err = tr.Put(hotKey(i), core.RowID{Page: core.PageID(i + 1), Slot: uint16(n)})
					counts[0].Add(1)
				case op < 6:
					_, err = tr.Delete(hotKey(i))
					counts[1].Add(1)
				case op < 8:
					var rid core.RowID
					var ok bool
					rid, ok, err = tr.Get(hotKey(i))
					if err == nil && ok && rid.Page != core.PageID(i+1) {
						t.Errorf("goroutine %d: Get(%d) returned a RowID written for key %d", g, i, rid.Page-1)
						return
					}
					counts[2].Add(1)
				case op < 9:
					it := tr.Scan(hotKey(i), nil)
					var last []byte
					for m := 0; m < 60 && it.Next(); m++ {
						if last != nil && bytes.Compare(last, it.Key()) >= 0 {
							t.Errorf("goroutine %d: scan went backwards", g)
							return
						}
						if it.RowID().Page != core.PageID(idxOf(it.Key())+1) {
							t.Errorf("goroutine %d: scan paired key %d with %+v", g, idxOf(it.Key()), it.RowID())
							return
						}
						last = append(last[:0], it.Key()...)
					}
					err = it.Err()
					counts[3].Add(1)
				case n%30 == 0:
					err = tr.Validate()
					counts[4].Add(1)
				default:
					_, err = tr.Height()
					counts[5].Add(1)
				}
				if err != nil {
					t.Errorf("goroutine %d, op %d: %v", g, op, err)
					return
				}
			}
		}(g)
	}
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Minute):
		t.Fatalf("the goroutines made no progress for five minutes: a latch cycle\n%s", stack())
	}
	if t.Failed() {
		return
	}
	s := mustValidate(t, tr)
	model := map[string]core.RowID{}
	for _, e := range collect(t, tr.Scan(nil, nil)) {
		model[string(e.key)] = e.rid
	}
	checkModel(t, tr, model)
	if s.Keys != len(model) || counts[4].Load() == 0 || s.Height < 3 || s.Height > maxHeight {
		t.Fatalf("shape %+v, model %d keys, %d validates; the pool is sized for height %d", s, len(model), counts[4].Load(), maxHeight)
	}
	t.Logf("%d puts, %d deletes, %d gets, %d scans, %d validates, %d heights; final height %d, %d pages, %d evictions",
		counts[0].Load(), counts[1].Load(), counts[2].Load(), counts[3].Load(), counts[4].Load(), counts[5].Load(),
		s.Height, s.Pages(), pool.Stats().Evictions)
}
