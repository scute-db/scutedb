package table

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

func writerFinishes(t *testing.T, what string, f func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("%s is still blocked: the open scan holds the table lock between Next calls", what)
	}
}

func TestOpenBitmapScansHoldNoTableLockBetweenNextCalls(t *testing.T) {
	w := selectWorld(t, 32)
	for id := int64(0); id < 50; id++ {
		mustInsert(t, w.t, user(id, fmt.Sprintf("e%d", id), "red", id%3))
	}
	lk, err := w.t.Lookup(nil, "b_name", key(tv("red")))
	if err != nil {
		t.Fatal(err)
	}
	ranged, err := w.t.IndexScan(nil, "b_name", key(tv("a")), nil)
	if err != nil {
		t.Fatal(err)
	}
	sel, err := w.t.Select(nil, And(Eq("b_name", tv("red")), Eq("n_code", iv(1))))
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range []*Iterator{lk, ranged, sel} {
		if !it.Next() {
			t.Fatal(it.Err())
		}
	}
	next := int64(100)
	for i := 0; i < 3; i++ {
		id := next
		next++
		writerFinishes(t, "insert", func() error {
			_, err := w.t.Insert(nil, user(id, fmt.Sprintf("e%d", id), "red", 1))
			return err
		})
		writerFinishes(t, "update", func() error {
			return w.t.Update(nil, pk(int64(10+i)), user(int64(10+i), fmt.Sprintf("x%d", i), "blue", 2))
		})
		for _, it := range []*Iterator{lk, ranged, sel} {
			if !it.Next() {
				t.Fatal(it.Err())
			}
		}
	}
	for _, it := range []*Iterator{lk, ranged, sel} {
		for it.Next() {
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
	}
	mustCheck(t, w.t)
}

func TestABitmapLookupResumesStrictlyAfterItsLastRowWhileTheValueChanges(t *testing.T) {
	for seed := int64(1); seed <= 3; seed++ {
		w := selectWorld(t, 32)
		r := rand.New(rand.NewSource(seed))
		red := map[int64]bool{}
		for id := int64(0); id < 2000; id++ {
			name := "red"
			if r.Intn(4) == 0 {
				name = "blue"
			}
			mustInsert(t, w.t, user(id, fmt.Sprintf("e%d", id), name, 0))
			red[id] = name == "red"
		}
		alwaysRed := map[int64]bool{}
		for id, isRed := range red {
			if isRed {
				alwaysRed[id] = true
			}
		}
		it, err := w.t.Lookup(nil, "b_name", key(tv("red")))
		if err != nil {
			t.Fatal(err)
		}
		seen := map[int64]bool{}
		var last core.RowID
		next := int64(10000)
		for n := 0; it.Next(); n++ {
			row := it.Row()
			id := row.Values[colID].Int()
			if seen[id] {
				t.Fatalf("seed %d: row %d returned twice", seed, id)
			}
			seen[id] = true
			if n > 0 && !ridLess(last, row.ID) {
				t.Fatalf("seed %d: row %v after %v", seed, row.ID, last)
			}
			last = row.ID
			if !red[id] || row.Values[colName].Text() != "red" {
				t.Fatalf("seed %d: row %d is not red now", seed, id)
			}
			for k := 0; k < 3; k++ {
				victim := int64(r.Intn(2000))
				switch r.Intn(4) {
				case 0:
					if _, ok := red[victim]; ok {
						if err := w.t.Delete(nil, pk(victim)); err != nil {
							t.Fatal(err)
						}
						delete(red, victim)
						delete(alwaysRed, victim)
					}
				case 1:
					if _, ok := red[victim]; ok {
						name := "blue"
						if r.Intn(2) == 0 {
							name = "red"
						}
						if err := w.t.Update(nil, pk(victim), user(victim, fmt.Sprintf("e%d", victim), name, 0)); err != nil {
							t.Fatal(err)
						}
						if !red[victim] || name != "red" {
							delete(alwaysRed, victim)
						}
						red[victim] = name == "red"
					}
				default:
					if next >= 11000 {
						continue
					}
					if _, err := w.t.Insert(nil, user(next, fmt.Sprintf("e%d", next), "red", 0)); err != nil {
						t.Fatal(err)
					}
					red[next] = true
					next++
				}
			}
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		for id := range alwaysRed {
			if !seen[id] {
				t.Fatalf("seed %d: row %d was red for the whole scan but was not returned", seed, id)
			}
		}
		mustCheck(t, w.t)
	}
}

func TestWritersAndBitmapReadersRunTogetherAndEndConsistent(t *testing.T) {
	w := selectWorld(t, 128)
	const writers, perWriter = 4, 150
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	stop := make(chan struct{})
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g)))
			base := int64(g * 10000)
			for i := int64(0); i < perWriter; i++ {
				id := base + i
				if _, err := w.t.Insert(nil, user(id, fmt.Sprintf("e%d", id), fmt.Sprintf("n%d", r.Intn(3)), int64(g))); err != nil {
					errs <- err
					return
				}
				if i%3 == 2 {
					if err := w.t.Update(nil, pk(id-1), user(id-1, fmt.Sprintf("e%d", id-1), "moved", int64(g))); err != nil {
						errs <- err
						return
					}
				}
				if i%5 == 4 {
					if err := w.t.Delete(nil, pk(id-2)); err != nil {
						errs <- err
						return
					}
				}
			}
		}(g)
	}
	var readers sync.WaitGroup
	for g := 0; g < 3; g++ {
		readers.Add(1)
		go func(g int) {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var it *Iterator
				var err error
				switch g {
				case 0:
					it, err = w.t.Lookup(nil, "b_name", []record.Value{tv("moved")})
				case 1:
					it, err = w.t.Select(nil, AndNot(Eq("n_code", iv(1)), Eq("b_name", tv("n0"))))
				default:
					_, err = w.t.Check()
				}
				if err != nil {
					errs <- err
					return
				}
				if it == nil {
					continue
				}
				for it.Next() {
					if g == 0 && it.Row().Values[colName].Text() != "moved" {
						errs <- fmt.Errorf("lookup gave a row named %s", it.Row().Values[colName].Text())
						return
					}
				}
				if err := it.Err(); err != nil {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	rep := mustCheck(t, w.t)
	moved := lookup(t, w.t, "b_name", tv("moved"))
	all := collect(t)(w.t.Scan(nil))
	want := 0
	for _, r := range all {
		if r.Values[colName].Text() == "moved" {
			want++
		}
	}
	if len(moved) != want || rep.Rows != len(all) {
		t.Fatalf("moved: lookup %d, scan %d", len(moved), want)
	}
}
