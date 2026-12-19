package db

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func TestCheckpointsRunBetweenWritesOnSeveralTables(t *testing.T) {
	const tables, writersPer = 2, 2
	ops := 400
	if testing.Short() {
		ops = 120
	}
	e := newEnv(t, tables*writersPer*10+16)
	d := e.create(t)
	for i := 0; i < tables; i++ {
		tb := mustCreate(t, d, fmt.Sprintf("t%d", i))
		if err := d.CreateIndex(tb.Name(), unique("by_email", "email")); err != nil {
			t.Fatal(err)
		}
	}
	models := make([]map[int64][]record.Value, tables*writersPer)
	var wg sync.WaitGroup
	errs := make(chan error, tables*writersPer+1)
	ticks, first := make(chan struct{}, 1), make(chan struct{})
	var once sync.Once
	done := make(chan struct{})
	for w := range models {
		models[w] = map[int64][]record.Value{}
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			tb, err := d.Table(fmt.Sprintf("t%d", w%tables))
			if err != nil {
				errs <- err
				return
			}
			r := rand.New(rand.NewSource(int64(w)))
			m := models[w]
			base := int64(w * 100000)
			for i := 0; i < ops; i++ {
				id := base + int64(r.Intn(150))
				row := user(id, fmt.Sprintf("w%d-%d-%d", w, id, i), "n", id)
				_, exists := m[id]
				switch {
				case !exists:
					_, err = tb.Insert(nil, row)
				case r.Intn(3) == 0:
					err, row = tb.Delete(nil, pk(id)), nil
				default:
					err = tb.Update(nil, pk(id), row)
				}
				if err != nil {
					errs <- fmt.Errorf("writer %d: %w", w, err)
					return
				}
				if row == nil {
					delete(m, id)
				} else {
					m[id] = row
				}
				switch {
				case w == 0 && i == ops/2:
					ticks <- struct{}{}
					select {
					case <-first:
					case <-done:
					}
				case i%40 == 39:
					select {
					case ticks <- struct{}{}:
					default:
					}
				}
			}
		}(w)
	}
	checkpoints := 0
	finished := stopAfter(&wg)
	go func() {
		defer close(done)
		for {
			select {
			case <-finished:
				return
			case <-ticks:
			}
			if err := d.Checkpoint(); err != nil {
				errs <- err
				return
			}
			checkpoints++
			once.Do(func() { close(first) })
		}
	}()
	wg.Wait()
	<-done
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	mustCheck(t, d)
	d = e.reopen(t, d)
	mustCheck(t, d)
	for w, m := range models {
		tb := mustTable(t, d, fmt.Sprintf("t%d", w%tables))
		for id, want := range m {
			got, err := tb.Get(nil, pk(id))
			if err != nil || rowText(got.Values) != rowText(want) {
				t.Fatalf("writer %d row %d: %v %v", w, id, got.Values, err)
			}
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if checkpoints == 0 {
		t.Fatal("no checkpoint ran")
	}
}

func stopAfter(wg *sync.WaitGroup) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		wg.Wait()
		close(ch)
	}()
	return ch
}
