package exec

import (
	"errors"
	"math/rand"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

var (
	fuzzOnce  sync.Once
	fuzzWorld *world
)

func fuzzValue(col int, b byte) record.Value {
	if b%11 == 0 {
		return record.Null(cols[col].Type)
	}
	switch col {
	case cID:
		return iv(int64(int8(b)) * 9)
	case cCity:
		return tv(cities[int(b)%len(cities)])
	case cAge:
		return iv(int64(b % 64))
	case cScore:
		return fv(scores[int(b)%len(scores)])
	case cFlag:
		return bv(b%2 == 0)
	}
	return tv("n" + string(rune('0'+b%10)))
}

func FuzzPlansAgreeWithABruteForceFilter(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 1, 1, 7})
	f.Add([]byte{1, 1, 3, 4, 1, 2, 2, 5, 30})
	f.Add([]byte{3, 1, 2, 2, 1, 1, 5, 5, 0, 1, 4, 9})
	f.Add([]byte{2, 2, 20, 2, 4, 40, 0, 3, 3, 3})
	f.Add([]byte{6, 1, 1, 9, 2, 2, 7, 0, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzOnce.Do(func() {
			fuzzWorld = newWorld(t, 64, allSpecs...)
			fuzzWorld.fill(t, rand.New(rand.NewSource(61)), 700)
		})
		w := fuzzWorld
		var q Query
		bad := false
		i := 0
		for ; i+3 <= len(data) && len(q.Where) < 5; i += 3 {
			col := int(data[i]) % (len(cols) + 1)
			op := Op(data[i+1] % 7)
			if col == len(cols) {
				q.Where = append(q.Where, Pred{Column: "missing", Op: EQ, Value: iv(1)})
				bad = true
				continue
			}
			if !op.valid() {
				bad = true
			}
			q.Where = append(q.Where, Pred{Column: cols[col].Name, Op: op, Value: fuzzValue(col, data[i+2])})
		}
		if i < len(data) {
			q.Limit = int(data[i] % 16)
		}
		if i+1 < len(data) && data[i+1]%3 == 0 {
			q.Columns = []string{"age", "id"}
		}
		op, err := Plan(nil, w.t, q)
		if bad {
			if err == nil || !(errors.Is(err, ErrNoColumn) || errors.Is(err, ErrBadPredicate)) {
				t.Fatalf("query %+v: want a binding error, got %v", q, err)
			}
			return
		}
		if err != nil {
			t.Fatalf("query %+v: %v", q, err)
		}
		rows, err := Drain(op)
		if err != nil {
			t.Fatal(err)
		}
		all := w.brute(q.Where)
		if q.Limit == 0 {
			if !sameKeys(keysOf(rows), wantKeys(all, q.Columns)) {
				t.Fatalf("%s: %d rows, want %d", Explain(op), len(rows), len(all))
			}
			return
		}
		want := q.Limit
		if len(all) < want {
			want = len(all)
		}
		if len(rows) != want || !distinctIDs(rows) {
			t.Fatalf("%s: %d rows, want %d", Explain(op), len(rows), want)
		}
	})
}
