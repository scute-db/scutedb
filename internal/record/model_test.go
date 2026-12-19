package record

import (
	"math/rand"
	"testing"
)

type storedRow struct {
	bytes []byte
	model map[uint16]Value
}

func randColumn(r *rand.Rand, id uint16) Column {
	c := Column{ID: id, Name: "c", Type: allTypes[r.Intn(len(allTypes))], Nullable: r.Intn(2) == 0}
	switch {
	case !c.Nullable:
		c.Default = randValue(r, c.Type, false)
	case r.Intn(3) == 0:
		c.Default = randValue(r, c.Type, true)
	}
	return c
}

func expectedUnder(target Schema, model map[uint16]Value) []Value {
	out := make([]Value, len(target.Columns))
	for i, c := range target.Columns {
		v, ok := model[c.ID]
		switch {
		case ok:
			out[i] = v
		case c.Default.Valid():
			out[i] = c.Default
		default:
			out[i] = Null(c.Type)
		}
	}
	return out
}

func TestRandomSchemaEvolutionMatchesAMapModel(t *testing.T) {
	steps := 3000
	if testing.Short() {
		steps = 600
	}
	r := rand.New(rand.NewSource(2026))
	nextID := uint16(1)
	first := Schema{Version: 1}
	for i := 0; i < 1+r.Intn(4); i++ {
		first.Columns = append(first.Columns, randColumn(r, nextID))
		nextID++
	}
	history := []Schema{first}
	resolve := func(v uint16) (Schema, error) { return resolverOf(history...)(v) }
	var rows []storedRow
	checks := 0
	for step := 0; step < steps; step++ {
		cur := history[len(history)-1]
		switch op := r.Intn(10); {
		case op < 2 && len(cur.Columns) < 12:
			next := Schema{Version: cur.Version + 1, Columns: append(append([]Column(nil), cur.Columns...), randColumn(r, nextID))}
			nextID++
			if r.Intn(2) == 0 && len(next.Columns) > 1 {
				i, j := r.Intn(len(next.Columns)), r.Intn(len(next.Columns))
				next.Columns[i], next.Columns[j] = next.Columns[j], next.Columns[i]
			}
			history = append(history, next)
		case op < 3 && len(cur.Columns) > 1:
			drop := r.Intn(len(cur.Columns))
			next := Schema{Version: cur.Version + 1}
			for i, c := range cur.Columns {
				if i != drop {
					next.Columns = append(next.Columns, c)
				}
			}
			history = append(history, next)
		case op < 7:
			vals := make([]Value, len(cur.Columns))
			model := map[uint16]Value{}
			for i, c := range cur.Columns {
				vals[i] = randValue(r, c.Type, c.Nullable)
				model[c.ID] = vals[i]
			}
			rows = append(rows, storedRow{mustEncode(t, cur, vals), model})
		default:
			if len(rows) == 0 {
				continue
			}
			target := cur
			if r.Intn(3) == 0 {
				target = history[r.Intn(len(history))]
			}
			for _, sr := range rows {
				want := expectedUnder(target, sr.model)
				got, err := Decode(resolve, target, sr.bytes)
				if err != nil || !sameValues(got, want) {
					t.Fatalf("step %d, target v%d: got %v (%v)\nwant %v", step, target.Version, got, err, want)
				}
				if len(target.Columns) > 0 {
					i := r.Intn(len(target.Columns))
					f, err := Field(resolve, target, sr.bytes, i)
					if err != nil || !Equal(f, want[i]) {
						t.Fatalf("step %d: Field %d = %v (%v), want %v", step, i, f, err, want[i])
					}
				}
				checks++
			}
		}
	}
	if len(history) < 50 || checks < 1000 {
		t.Fatalf("the walk was too tame: %d versions, %d checks", len(history), checks)
	}
	t.Logf("%d schema versions, %d rows, %d decode checks", len(history), len(rows), checks)
}
