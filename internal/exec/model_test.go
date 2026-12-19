package exec

import (
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func (w *world) agree(t testing.TB) {
	t.Helper()
	rows := drain(t, NewSeqScan(nil, w.t))
	if !sameKeys(keysOf(rows), wantKeys(w.model, nil)) {
		t.Fatalf("table has %d rows, model %d, or they differ", len(rows), len(w.model))
	}
	mustCheck(t, w.t)
}

var settable = []int{cCity, cAge, cScore, cFlag}

func TestRandomUpdatesAndDeletesAgreeWithAModelAndKeepEveryIndexConsistent(t *testing.T) {
	steps := 400
	if testing.Short() {
		steps = 120
	}
	for _, seed := range []int64{21, 22, 23} {
		w := newWorld(t, 16, allSpecs...)
		r := rand.New(rand.NewSource(seed))
		w.fill(t, r, 400)
		next := int64(100000)
		for step := 0; step < steps; step++ {
			where := randPreds(r, r.Intn(3))
			switch k := r.Intn(10); {
			case k < 5:
				var set []Assign
				for _, c := range settable {
					if r.Intn(2) == 0 {
						set = append(set, Set(cols[c].Name, randValue(r, c)))
					}
				}
				if len(set) == 0 {
					set = append(set, Set("age", randValue(r, cAge)))
				}
				want := w.brute(where)
				n, err := Update(nil, w.t, where, set)
				if err != nil {
					t.Fatalf("seed %d step %d update %s: %v", seed, step, describe(where), err)
				}
				if n != len(want) {
					t.Fatalf("seed %d step %d: updated %d rows, want %d", seed, step, n, len(want))
				}
				for id, row := range want {
					row = append([]record.Value(nil), row...)
					for _, a := range set {
						row[colIndex(a.Column)] = a.Value
					}
					w.model[id] = row
				}
			case k < 7:
				if r.Intn(3) > 0 {
					where = append(where, randPred(r))
				}
				want := w.brute(where)
				n, err := Delete(nil, w.t, where)
				if err != nil {
					t.Fatalf("seed %d step %d delete: %v", seed, step, err)
				}
				if n != len(want) {
					t.Fatalf("seed %d step %d: deleted %d rows, want %d", seed, step, n, len(want))
				}
				for id := range want {
					delete(w.model, id)
				}
			default:
				for i := 0; i < 1+r.Intn(30); i++ {
					next++
					row := randRow(r, next)
					if _, err := w.t.Insert(nil, row); err != nil {
						t.Fatal(err)
					}
					w.model[next] = row
				}
			}
			if step%10 == 0 {
				w.agree(t)
			}
		}
		w.agree(t)
		if w.pool.Stats().Evictions == 0 {
			t.Fatal("the pool is meant to be small enough to evict")
		}
	}
}

func TestAnUpdateCountsEachRowOnceEvenWhenItMovesTheKeyAheadOfTheScan(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(24)), 500)
	where := []Pred{Gte("age", iv(10))}
	if got := explainOf(t, w, Query{Where: where}); got != "IndexScan people using by_age (age >= 10)\n" {
		t.Fatalf("plan %s", got)
	}
	want := len(w.brute(where))
	n, err := Update(nil, w.t, where, []Assign{Set("age", iv(59))})
	if err != nil || n != want {
		t.Fatalf("updated %d of %d: %v", n, want, err)
	}
	for id := range w.brute(where) {
		w.model[id][cAge] = iv(59)
	}
	w.agree(t)
	n, err = Delete(nil, w.t, []Pred{Gte("age", iv(0))})
	if err != nil || n != len(w.brute([]Pred{Gte("age", iv(0))})) {
		t.Fatalf("deleted %d: %v", n, err)
	}
	for id := range w.brute([]Pred{Gte("age", iv(0))}) {
		delete(w.model, id)
	}
	w.agree(t)
}

func TestAnUpdateThatBreaksAUniqueIndexChangesNothingForThatRow(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(25)), 100)
	var holder, other int64 = -1, -1
	for id, row := range w.model {
		if row[cName].IsNull() {
			continue
		}
		if holder < 0 {
			holder = id
		} else if other < 0 {
			other = id
		}
	}
	n, err := Update(nil, w.t, []Pred{Eq("id", iv(other))}, []Assign{Set("name", w.model[holder][cName])})
	if !errors.Is(err, table.ErrDuplicate) || n != 0 {
		t.Fatalf("got %d, %v", n, err)
	}
	w.agree(t)
	n, err = Update(nil, w.t, []Pred{Eq("id", iv(other))}, []Assign{Set("name", tv("fresh")), Set("id", iv(777777))})
	if err != nil || n != 1 {
		t.Fatalf("got %d, %v", n, err)
	}
	row := append([]record.Value(nil), w.model[other]...)
	row[cName], row[cID] = tv("fresh"), iv(777777)
	delete(w.model, other)
	w.model[777777] = row
	w.agree(t)
	got, err := Get(nil, w.t, []record.Value{iv(777777)})
	if err != nil || rowKey(got.Values) != rowKey(row) {
		t.Fatalf("get after a primary key change: %v", err)
	}
}

func TestUpdateRejectsBadAssignmentsBeforeTouchingAnything(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(26)), 50)
	for _, c := range []struct {
		set  []Assign
		want error
	}{
		{nil, ErrBadQuery},
		{[]Assign{Set("nope", iv(1))}, ErrNoColumn},
		{[]Assign{Set("age", tv("x"))}, ErrBadQuery},
	} {
		if n, err := Update(nil, w.t, nil, c.set); !errors.Is(err, c.want) || n != 0 {
			t.Fatalf("%v: %d %v", c.set, n, err)
		}
	}
	if _, err := Update(nil, w.t, []Pred{Eq("zz", iv(1))}, []Assign{Set("age", iv(1))}); !errors.Is(err, ErrNoColumn) {
		t.Fatal(err)
	}
	if _, err := Delete(nil, w.t, []Pred{Eq("zz", iv(1))}); !errors.Is(err, ErrNoColumn) {
		t.Fatal(err)
	}
	n, err := Update(nil, w.t, []Pred{Gte("id", iv(-1<<40))}, []Assign{Set("id", record.Null(record.Int64))})
	if !errors.Is(err, record.ErrNullNotAllowed) || n != 0 {
		t.Fatalf("NULL into the primary key: %d %v", n, err)
	}
	w.agree(t)
}

func TestUpdateAndDeleteStopAtTheFirstTableError(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(27)), 50)
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := Update(nil, w.t, nil, []Assign{Set("age", iv(1))}); !errors.Is(err, table.ErrClosed) || n != 0 {
		t.Fatalf("%d %v", n, err)
	}
	if n, err := Delete(nil, w.t, nil); !errors.Is(err, table.ErrClosed) || n != 0 {
		t.Fatalf("%d %v", n, err)
	}
	if _, err := Get(nil, w.t, []record.Value{iv(0)}); !errors.Is(err, table.ErrClosed) {
		t.Fatal(err)
	}
}

func TestAStatementStopsAtItsFirstFailedRowAndReportsHowManyItChanged(t *testing.T) {
	w := newWorld(t, 32, allSpecs...)
	w.fill(t, rand.New(rand.NewSource(28)), 40)
	where := []Pred{Gte("id", iv(-1<<40))}
	n, err := Update(nil, w.t, where, []Assign{Set("name", tv("same"))})
	if !errors.Is(err, table.ErrDuplicate) || n != 1 {
		t.Fatalf("got %d, %v", n, err)
	}
	mustCheck(t, w.t)
	op, _ := Plan(nil, w.t, Query{Where: []Pred{Eq("name", tv("same"))}})
	if rows := drain(t, op); len(rows) != 1 {
		t.Fatalf("%d rows took the name", len(rows))
	}
}

func TestARowThatStopsMatchingBeforeItsWriteIsLeftAlone(t *testing.T) {
	for _, del := range []bool{false, true} {
		w := newWorld(t, 32, allSpecs...)
		w.fill(t, rand.New(rand.NewSource(29)), 200)
		where := []Pred{Gte("age", iv(30))}
		want := w.brute(where)
		var victim int64
		for id := range want {
			victim = id
			break
		}
		changed := false
		ctx := &Ctx{Visible: func(rid core.RowID, h heap.TupleHeader) bool {
			if !changed {
				changed = true
				row := append([]record.Value(nil), w.model[victim]...)
				row[cAge] = iv(1)
				if err := w.t.Update(nil, []record.Value{iv(victim)}, row); err != nil {
					t.Fatal(err)
				}
				w.model[victim] = row
			}
			return true
		}}
		var n int
		var err error
		if del {
			n, err = Delete(ctx, w.t, where)
		} else {
			n, err = Update(ctx, w.t, where, []Assign{Set("city", tv("zzz"))})
		}
		if err != nil || n != len(want)-1 {
			t.Fatalf("delete=%v: changed %d rows, want %d: %v", del, n, len(want)-1, err)
		}
		for id, row := range want {
			if id == victim {
				continue
			}
			if del {
				delete(w.model, id)
				continue
			}
			row = append([]record.Value(nil), row...)
			row[cCity] = tv("zzz")
			w.model[id] = row
		}
		w.agree(t)
	}
}

func TestARowChangedAfterTheScanBufferedItIsCheckedAgainUnderTheWriteLock(t *testing.T) {
	for _, del := range []bool{false, true} {
		w := newWorld(t, 32)
		w.fill(t, rand.New(rand.NewSource(31)), 200)
		where := []Pred{Gte("age", iv(30))}
		if got := explainOf(t, w, Query{Where: where}); got != "Filter (age >= 30)\n  -> SeqScan people\n" {
			t.Fatalf("plan %s", got)
		}
		want := w.brute(where)
		all := drain(t, NewSeqScan(nil, w.t))
		var victim int64
		found := false
		for _, r := range all[1:] {
			id := r.Values[cID].Int()
			if _, ok := want[id]; ok && r.ID.Page == all[0].ID.Page {
				victim, found = id, true
				break
			}
		}
		if !found {
			t.Fatal("no second matching row on the first heap page")
		}
		calls := 0
		ctx := &Ctx{Visible: func(rid core.RowID, h heap.TupleHeader) bool {
			calls++
			if calls == 1 {
				row := append([]record.Value(nil), w.model[victim]...)
				row[cAge] = iv(1)
				if err := w.t.Update(nil, []record.Value{iv(victim)}, row); err != nil {
					t.Fatal(err)
				}
				w.model[victim] = row
			}
			return true
		}}
		var n int
		var err error
		if del {
			n, err = Delete(ctx, w.t, where)
		} else {
			n, err = Update(ctx, w.t, where, []Assign{Set("city", tv("zzz"))})
		}
		if err != nil || n != len(want)-1 {
			t.Fatalf("delete=%v: changed %d rows, want %d: %v", del, n, len(want)-1, err)
		}
		if calls < 2*len(want) {
			t.Fatalf("delete=%v: the scan saw the change already (%d visibility calls for %d rows), so the second check was not reached", del, calls, len(want))
		}
		for id, row := range want {
			if id == victim {
				continue
			}
			if del {
				delete(w.model, id)
				continue
			}
			row = append([]record.Value(nil), row...)
			row[cCity] = tv("zzz")
			w.model[id] = row
		}
		w.agree(t)
	}
}
