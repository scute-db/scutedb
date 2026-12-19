package exec

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func TestConcurrentQueriesAndWritersStayConsistent(t *testing.T) {
	w := newWorld(t, 64, allSpecs...)
	const per = 300
	writers, readers := 3, 3
	models := make([]map[int64][]record.Value, writers)
	r := rand.New(rand.NewSource(51))
	for g := 0; g < writers; g++ {
		models[g] = map[int64][]record.Value{}
		for i := 0; i < per; i++ {
			id := int64(g*per + i)
			row := randRow(r, id)
			if _, err := w.t.Insert(nil, row); err != nil {
				t.Fatal(err)
			}
			models[g][id] = row
		}
	}
	steps := 60
	if testing.Short() {
		steps = 25
	}
	var wg sync.WaitGroup
	errs := make(chan error, writers+readers)
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(100 + g)))
			m := &world{t: w.t, model: models[g]}
			lo, hi := iv(int64(g*per)), iv(int64(g*per+per))
			for s := 0; s < steps; s++ {
				where := append(randPreds(r, r.Intn(2)), Gte("id", lo), Lt("id", hi))
				if r.Intn(4) == 0 {
					want := m.brute(where)
					n, err := Delete(nil, w.t, where)
					if err != nil || n != len(want) {
						errs <- fmt.Errorf("writer %d delete: %d of %d, %v", g, n, len(want), err)
						return
					}
					for id := range want {
						delete(m.model, id)
					}
					continue
				}
				set := []Assign{Set("age", randValue(r, cAge)), Set("city", randValue(r, cCity))}
				want := m.brute(where)
				n, err := Update(nil, w.t, where, set)
				if err != nil || n != len(want) {
					errs <- fmt.Errorf("writer %d update: %d of %d, %v", g, n, len(want), err)
					return
				}
				for id, row := range want {
					row = append([]record.Value(nil), row...)
					row[cAge], row[cCity] = set[0].Value, set[1].Value
					m.model[id] = row
				}
			}
		}(g)
	}
	for g := 0; g < readers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(200 + g)))
			for s := 0; s < steps; s++ {
				q := Query{Where: randPreds(r, 1+r.Intn(3))}
				op, err := Plan(nil, w.t, q)
				if err != nil {
					errs <- err
					return
				}
				for op.Next() {
					row := op.Row()
					for _, p := range q.Where {
						if !modelHolds(p, row.Values[colIndex(p.Column)]) {
							errs <- fmt.Errorf("reader %d: %s returned a row where %s is false", g, Explain(op), p)
							return
						}
					}
				}
				if err := op.Err(); err != nil {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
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
	w.model = all
	w.agree(t)
}
