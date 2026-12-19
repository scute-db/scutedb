package db

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

type mTable struct {
	indexes map[string][]int
	rows    map[int64][]record.Value
}

type dbModel map[string]*mTable

func (m dbModel) clash(tb *mTable, row []record.Value, self int64, hasSelf bool) bool {
	if _, ok := tb.rows[row[0].Int()]; ok && (!hasSelf || row[0].Int() != self) {
		return true
	}
	for _, cols := range tb.indexes {
		if clashOn(tb, cols, row, self, hasSelf) {
			return true
		}
	}
	return false
}

func clashOn(tb *mTable, cols []int, row []record.Value, self int64, hasSelf bool) bool {
	for _, c := range cols {
		if row[c].IsNull() {
			return false
		}
	}
	for id, other := range tb.rows {
		if hasSelf && id == self {
			continue
		}
		same := true
		for _, c := range cols {
			if !record.Equal(row[c], other[c]) {
				same = false
			}
		}
		if same {
			return true
		}
	}
	return false
}

func (m dbModel) names() []string {
	var out []string
	for n := range m {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func randomRow(r *rand.Rand, id int64) []record.Value {
	row := user(id, fmt.Sprintf("e%d-%s", r.Intn(3000), strings.Repeat("q", r.Intn(200))), fmt.Sprintf("n%d", r.Intn(30)), int64(r.Intn(300)))
	if r.Intn(7) == 0 {
		row[1] = record.Null(record.Text)
	}
	return row
}

var indexChoices = map[string][]string{"by_email": {"email"}, "by_name_code": {"name", "code"}, "by_code": {"code"}}

func colIndex(name string) int {
	for i, c := range userCols {
		if c.Name == name {
			return i
		}
	}
	return -1
}

func compareDB(t *testing.T, d *DB, m dbModel) {
	t.Helper()
	if fmt.Sprint(sortedNames(d.Tables())) != fmt.Sprint(m.names()) {
		t.Fatalf("tables %v, model %v", d.Tables(), m.names())
	}
	for _, name := range m.names() {
		mt := m[name]
		tb := mustTable(t, d, name)
		def := tb.Def()
		if len(def.Indexes) != len(mt.indexes)+1 {
			t.Fatalf("table %s has %d indexes, model %d", name, len(def.Indexes)-1, len(mt.indexes))
		}
		it, err := tb.Scan(nil)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for it.Next() {
			want, ok := mt.rows[it.Row().Values[0].Int()]
			if !ok || rowText(want) != rowText(it.Row().Values) {
				t.Fatalf("table %s row %s, model %v", name, rowText(it.Row().Values), want)
			}
			n++
		}
		if it.Err() != nil || n != len(mt.rows) {
			t.Fatalf("table %s: %d rows, model %d, err %v", name, n, len(mt.rows), it.Err())
		}
	}
}

func sortedNames(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func TestARandomMixOfDDLAndRowsAgreesWithAModelAcrossReopens(t *testing.T) {
	steps := 800
	if testing.Short() {
		steps = 150
	}
	e := newEnv(t, 16)
	d := e.create(t)
	m := dbModel{}
	r := rand.New(rand.NewSource(42))
	counts := map[string]int{}
	next := int64(0)
	evictions := uint64(0)
	for step := 0; step < steps; step++ {
		names := m.names()
		pickTable := func() (string, *mTable) {
			if len(names) == 0 || r.Intn(15) == 0 {
				n := "t" + fmt.Sprint(r.Intn(5))
				return n, m[n]
			}
			n := names[r.Intn(len(names))]
			return n, m[n]
		}
		switch op := r.Intn(100); {
		case op < 3:
			name := "t" + fmt.Sprint(r.Intn(5))
			_, err := d.CreateTable(name, userCols, []string{"id"})
			_, exists := m[name]
			if exists != errors.Is(err, catalog.ErrDuplicateName) || (!exists && err != nil) {
				t.Fatalf("step %d create %s (exists %v): %v", step, name, exists, err)
			}
			if err == nil {
				m[name] = &mTable{indexes: map[string][]int{}, rows: map[int64][]record.Value{}}
			}
			counts["create table"]++
		case op < 4:
			name, mt := pickTable()
			err := d.DropTable(name)
			if (mt == nil) != errors.Is(err, catalog.ErrNoTable) || (mt != nil && err != nil) {
				t.Fatalf("step %d drop %s: %v", step, name, err)
			}
			delete(m, name)
			counts["drop table"]++
		case op < 9:
			name, mt := pickTable()
			keys := []string{"by_email", "by_name_code", "by_code"}
			ix := keys[r.Intn(len(keys))]
			err := d.CreateIndex(name, unique(ix, indexChoices[ix]...))
			switch {
			case mt == nil:
				if !errors.Is(err, catalog.ErrNoTable) {
					t.Fatalf("step %d index on missing table: %v", step, err)
				}
			case mt.indexes[ix] != nil:
				if !errors.Is(err, catalog.ErrDuplicateName) {
					t.Fatalf("step %d index twice: %v", step, err)
				}
			default:
				var cols []int
				for _, c := range indexChoices[ix] {
					cols = append(cols, colIndex(c))
				}
				dup := false
				probe := &mTable{rows: map[int64][]record.Value{}}
				for id, row := range mt.rows {
					if clashOn(probe, cols, row, 0, false) {
						dup = true
					}
					probe.rows[id] = row
				}
				if dup != errors.Is(err, table.ErrDuplicate) || (!dup && err != nil) {
					t.Fatalf("step %d create index %s (dup %v): %v", step, ix, dup, err)
				}
				if err == nil {
					mt.indexes[ix] = cols
				}
				counts[fmt.Sprintf("create index dup=%v", dup)]++
			}
		case op < 13:
			name, mt := pickTable()
			keys := []string{"by_email", "by_name_code", "by_code"}
			ix := keys[r.Intn(len(keys))]
			err := d.DropIndex(name, ix)
			if mt == nil || mt.indexes[ix] == nil {
				if err == nil {
					t.Fatalf("step %d drop of a missing index succeeded", step)
				}
				continue
			}
			if err != nil {
				t.Fatalf("step %d drop index: %v", step, err)
			}
			delete(mt.indexes, ix)
			counts["drop index"]++
		case op < 15:
			evictions += d.pool.Stats().Evictions
			d = e.reopen(t, d)
			counts["reopen"]++
		default:
			name, mt := pickTable()
			if mt == nil {
				continue
			}
			tb := mustTable(t, d, name)
			switch k := r.Intn(10); {
			case k < 6:
				next++
				id := next
				if r.Intn(10) == 0 {
					id = int64(r.Intn(int(next)))
				}
				row := randomRow(r, id)
				dup := m.clash(mt, row, 0, false)
				_, err := tb.Insert(nil, row)
				if dup != errors.Is(err, table.ErrDuplicate) || (!dup && err != nil) {
					t.Fatalf("step %d insert (dup %v): %v", step, dup, err)
				}
				if err == nil {
					mt.rows[id] = row
				}
				counts["insert"]++
			case k < 8:
				id := int64(r.Intn(int(next) + 1))
				row := randomRow(r, id)
				_, exists := mt.rows[id]
				err := tb.Update(nil, pk(id), row)
				switch {
				case !exists:
					if !errors.Is(err, table.ErrNotFound) {
						t.Fatalf("step %d update missing: %v", step, err)
					}
				case m.clash(mt, row, id, true):
					if !errors.Is(err, table.ErrDuplicate) {
						t.Fatalf("step %d update dup: %v", step, err)
					}
				case err != nil:
					t.Fatalf("step %d update: %v", step, err)
				default:
					mt.rows[id] = row
				}
				counts["update"]++
			default:
				id := int64(r.Intn(int(next) + 1))
				_, exists := mt.rows[id]
				err := tb.Delete(nil, pk(id))
				if exists != (err == nil) {
					t.Fatalf("step %d delete (exists %v): %v", step, exists, err)
				}
				delete(mt.rows, id)
				counts["delete"]++
			}
		}
		if err := d.Check(); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		if step%50 == 49 {
			compareDB(t, d, m)
		}
	}
	evictions += d.pool.Stats().Evictions
	d = e.reopen(t, d)
	mustCheck(t, d)
	compareDB(t, d, m)
	if evictions == 0 && !testing.Short() {
		t.Fatalf("no evictions through a 16-frame pool")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("%v, %d evictions", counts, evictions)
}
