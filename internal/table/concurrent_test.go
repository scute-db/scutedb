package table

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func TestConcurrentWritersAndReadersKeepEveryIndexExact(t *testing.T) {
	const writers, readers, perWriter = 4, 3, 220
	ops := 900
	if testing.Short() {
		ops = 300
	}
	w := newWorld(t, 4*10+3*2+16, []string{"email"}, []string{"code"})
	pad := strings.Repeat("p", 120)
	models := make([]map[int64][]record.Value, writers)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	errs := make(chan error, writers+readers)
	for g := 0; g < writers; g++ {
		models[g] = map[int64][]record.Value{}
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g) + 1))
			m := models[g]
			base := int64(g * 10000)
			for i := 0; i < ops; i++ {
				id := base + int64(r.Intn(perWriter))
				row := user(id, fmt.Sprintf("w%d-%d-%d-%s", g, id, i, pad), pad+pad, base+int64(i))
				_, exists := m[id]
				var err error
				switch c := r.Intn(10); {
				case c < 5 && !exists:
					_, err = w.t.Insert(nil, row)
				case c < 8 && exists:
					err = w.t.Update(nil, pk(id), row)
				case exists:
					err = w.t.Delete(nil, pk(id))
					row = nil
				default:
					continue
				}
				if err != nil {
					errs <- fmt.Errorf("writer %d op %d on %d: %w", g, i, id, err)
					return
				}
				if row == nil {
					delete(m, id)
				} else {
					m[id] = row
				}
			}
		}(g)
	}
	var rg sync.WaitGroup
	for g := 0; g < readers; g++ {
		rg.Add(1)
		go func(g int) {
			defer rg.Done()
			r := rand.New(rand.NewSource(int64(100 + g)))
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := readOnce(w.t, r, n); err != nil {
					errs <- fmt.Errorf("reader %d: %w", g, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	rg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	all := map[int64][]record.Value{}
	for _, m := range models {
		for id, row := range m {
			all[id] = row
		}
	}
	rep := mustCheck(t, w.t)
	if rep.Rows != len(all) {
		t.Fatalf("%d rows, models %d", rep.Rows, len(all))
	}
	for id, want := range all {
		got, err := w.t.Get(nil, pk(id))
		if err != nil || !sameRow(got.Values, want) {
			t.Fatalf("row %d: %v %v", id, got.Values, err)
		}
	}
	if w.pool.Pinned() != 0 {
		t.Fatalf("%d frames pinned", w.pool.Pinned())
	}
	st := w.pool.Stats()
	if st.Evictions == 0 {
		t.Fatalf("the pool never evicted: %+v", st)
	}
	t.Logf("%d rows, pool %+v", len(all), st)
}

func readOnce(tb *Table, r *rand.Rand, n int) error {
	switch n % 4 {
	case 0:
		id := int64(r.Intn(4))*10000 + int64(r.Intn(220))
		row, err := tb.Get(nil, pk(id))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if row.Values[colID].Int() != id {
			return fmt.Errorf("Get(%d) returned row %d", id, row.Values[colID].Int())
		}
		again, err := tb.GetBy(nil, "u1", key(row.Values[colEmail]))
		if err == nil && again.Values[colID].Int() != id {
			return fmt.Errorf("email %v belongs to %d and %d", row.Values[colEmail], id, again.Values[colID].Int())
		}
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
	case 1, 2:
		name := []string{"u1", "u2"}[n%2]
		col := []int{colEmail, colCode}[n%2]
		ix, err := tb.find(name)
		if err != nil {
			return err
		}
		it, err := tb.IndexScan(nil, name, nil, nil)
		if err != nil {
			return err
		}
		var last []byte
		for k := 0; k < 150 && it.Next(); k++ {
			if bytes.Compare(it.Key(), last) <= 0 {
				return fmt.Errorf("index %s went backwards", name)
			}
			last = append(last[:0], it.Key()...)
			want, err := ix.encode([]record.Value{it.Row().Values[col]})
			if err != nil {
				return err
			}
			if !bytes.HasPrefix(it.Key(), want.prefix) {
				return fmt.Errorf("index %s returned a row whose key differs from its entry", name)
			}
		}
		return it.Err()
	default:
		it, err := tb.Scan(nil)
		if err != nil {
			return err
		}
		for k := 0; k < 100 && it.Next(); k++ {
		}
		return it.Err()
	}
	return nil
}

func TestRacingInsertsOfOneUniqueKeyHaveExactlyOneWinner(t *testing.T) {
	const racers = 8
	w := newWorld(t, 48, []string{"email"})
	for round := 0; round < 25; round++ {
		start := make(chan struct{})
		results := make(chan error, racers)
		var wg sync.WaitGroup
		for g := 0; g < racers; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				<-start
				_, err := w.t.Insert(nil, user(int64(round*100+g), fmt.Sprintf("same-%d", round), "n", int64(round*100+g)))
				results <- err
			}(g)
		}
		close(start)
		wg.Wait()
		close(results)
		wins := 0
		for err := range results {
			switch {
			case err == nil:
				wins++
			case !errors.Is(err, ErrDuplicate):
				t.Fatal(err)
			}
		}
		if wins != 1 {
			t.Fatalf("round %d: %d winners", round, wins)
		}
	}
	rep := mustCheck(t, w.t)
	if rep.Rows != 25 {
		t.Fatalf("%d rows", rep.Rows)
	}
	if st := w.t.Stats(); st.Duplicates != 25*(racers-1) {
		t.Fatalf("stats %+v", st)
	}
}
