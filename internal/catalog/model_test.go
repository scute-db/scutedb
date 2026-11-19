package catalog

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

type mCol struct {
	name     string
	typ      record.Type
	nullable bool
	id       uint16
}

type mIndex struct {
	name    string
	cols    []string
	unique  bool
	kind    IndexKind
	primary bool
	id      uint32
}

type mTable struct {
	name     string
	id       uint32
	cols     []mCol
	pk       []string
	indexes  []mIndex
	versions int
	nextCol  uint16
}

type model struct {
	tables    []*mTable
	nextTable uint32
	nextIndex uint32
}

func (m *model) table(name string) (int, *mTable) {
	for i, t := range m.tables {
		if strings.EqualFold(t.name, name) {
			return i, t
		}
	}
	return -1, nil
}

func (t *mTable) col(name string) (int, *mCol) {
	for i := range t.cols {
		if strings.EqualFold(t.cols[i].name, name) {
			return i, &t.cols[i]
		}
	}
	return -1, nil
}

func (t *mTable) index(name string) (int, *mIndex) {
	for i := range t.indexes {
		if strings.EqualFold(t.indexes[i].name, name) {
			return i, &t.indexes[i]
		}
	}
	return -1, nil
}

func (t *mTable) checkColumnList(names []string) error {
	seen := map[string]bool{}
	for _, n := range names {
		if _, c := t.col(n); c == nil {
			return ErrUnknownColumn
		}
		if seen[strings.ToLower(n)] {
			return ErrDuplicateColumn
		}
		seen[strings.ToLower(n)] = true
	}
	return nil
}

var (
	tablePool  = []string{"t0", "t1", "t2", "T1"}
	columnPool = []string{"a", "b", "c", "d", "A", "e"}
	indexPool  = []string{"i0", "i1", "primary", "I0"}
)

func pick(r *rand.Rand, pool []string, max int) []string {
	out := make([]string, r.Intn(max+1))
	for i := range out {
		out[i] = pool[r.Intn(len(pool))]
	}
	return out
}

func randSpec(r *rand.Rand, name string) ColumnSpec {
	s := ColumnSpec{Name: name, Type: record.Type(1 + r.Intn(5)), Nullable: r.Intn(2) == 0}
	if r.Intn(2) == 0 {
		switch s.Type {
		case record.Int64:
			s.Default = record.IntValue(int64(r.Intn(9)))
		case record.Float64:
			s.Default = record.FloatValue(float64(r.Intn(9)) / 4)
		case record.Bool:
			s.Default = record.BoolValue(r.Intn(2) == 0)
		case record.Text:
			s.Default = record.TextValue("x")
		default:
			s.Default = record.BytesValue([]byte{1})
		}
	}
	return s
}

func (m *model) createTable(name string, specs []ColumnSpec, pk []string) error {
	if _, t := m.table(name); t != nil {
		return ErrDuplicateName
	}
	if len(specs) == 0 {
		return ErrNoColumns
	}
	t := &mTable{name: name, versions: 1}
	for i, s := range specs {
		if _, c := t.col(s.Name); c != nil {
			return ErrDuplicateName
		}
		t.cols = append(t.cols, mCol{s.Name, s.Type, s.Nullable, uint16(i + 1)})
	}
	if len(pk) == 0 {
		return ErrNoPrimaryKey
	}
	if err := t.checkColumnList(pk); err != nil {
		return err
	}
	for _, n := range pk {
		if _, c := t.col(n); c.nullable {
			return ErrNullablePrimaryKey
		}
	}
	t.id, t.nextCol, t.pk = m.nextTable, uint16(len(specs)+1), pk
	t.indexes = []mIndex{{name: PrimaryIndexName, cols: pk, unique: true, kind: BTree, primary: true, id: m.nextIndex}}
	m.nextTable++
	m.nextIndex++
	m.tables = append(m.tables, t)
	return nil
}

func (m *model) addColumn(table string, s ColumnSpec) error {
	_, t := m.table(table)
	switch {
	case t == nil:
		return ErrNoTable
	case func() bool { _, c := t.col(s.Name); return c != nil }():
		return ErrDuplicateName
	case !s.Nullable && !s.Default.Valid():
		return ErrNotNullWithoutDefault
	}
	t.cols = append(t.cols, mCol{s.Name, s.Type, s.Nullable, t.nextCol})
	t.nextCol++
	t.versions++
	return nil
}

func (m *model) dropColumn(table, column string) error {
	_, t := m.table(table)
	if t == nil {
		return ErrNoTable
	}
	i, c := t.col(column)
	if c == nil {
		return ErrUnknownColumn
	}
	for _, ix := range t.indexes {
		for _, n := range ix.cols {
			if !strings.EqualFold(n, column) {
				continue
			}
			if ix.primary {
				return ErrInPrimaryKey
			}
			return ErrColumnInIndex
		}
	}
	t.cols = append(t.cols[:i:i], t.cols[i+1:]...)
	t.versions++
	return nil
}

func (m *model) createIndex(table string, s IndexSpec) error {
	_, t := m.table(table)
	switch {
	case t == nil:
		return ErrNoTable
	case func() bool { _, ix := t.index(s.Name); return ix != nil }():
		return ErrDuplicateName
	case s.Unique && s.Kind == Bitmap:
		return ErrBadIndex
	case len(s.Columns) == 0:
		return ErrNoColumns
	}
	if err := t.checkColumnList(s.Columns); err != nil {
		return err
	}
	t.indexes = append(t.indexes, mIndex{name: s.Name, cols: s.Columns, unique: s.Unique, kind: s.Kind, id: m.nextIndex})
	m.nextIndex++
	return nil
}

func (m *model) dropIndex(table, index string) error {
	_, t := m.table(table)
	if t == nil {
		return ErrNoTable
	}
	i, ix := t.index(index)
	switch {
	case ix == nil:
		return ErrNoIndex
	case ix.primary:
		return ErrPrimaryIndex
	}
	t.indexes = append(t.indexes[:i:i], t.indexes[i+1:]...)
	return nil
}

func (m *model) dropTable(name string) error {
	i, t := m.table(name)
	if t == nil {
		return ErrNoTable
	}
	m.tables = append(m.tables[:i:i], m.tables[i+1:]...)
	return nil
}

func compareWithModel(c *Catalog, m *model) error {
	got := c.Tables()
	if len(got) != len(m.tables) {
		return fmt.Errorf("%d tables, model has %d", len(got), len(m.tables))
	}
	for k, mt := range m.tables {
		td := got[k]
		if td.Name != mt.name || td.ID != mt.id || len(td.Schemas) != mt.versions || td.NextColumnID != mt.nextCol {
			return fmt.Errorf("table %q: id %d versions %d next %d; model %q id %d versions %d next %d",
				td.Name, td.ID, len(td.Schemas), td.NextColumnID, mt.name, mt.id, mt.versions, mt.nextCol)
		}
		cur := td.Current()
		if len(cur.Columns) != len(mt.cols) {
			return fmt.Errorf("table %q has %d columns, model %d", td.Name, len(cur.Columns), len(mt.cols))
		}
		for i, mc := range mt.cols {
			col := cur.Columns[i]
			if col.Name != mc.name || col.Type != mc.typ || col.Nullable != mc.nullable || col.ID != mc.id {
				return fmt.Errorf("table %q column %d: %+v, model %+v", td.Name, i, col, mc)
			}
		}
		if len(td.Indexes) != len(mt.indexes) {
			return fmt.Errorf("table %q has %d indexes, model %d", td.Name, len(td.Indexes), len(mt.indexes))
		}
		for i, mi := range mt.indexes {
			ix := td.Indexes[i]
			if ix.Name != mi.name || ix.Unique != mi.unique || ix.Kind != mi.kind || ix.Primary != mi.primary || ix.ID != mi.id || len(ix.Columns) != len(mi.cols) {
				return fmt.Errorf("table %q index %d: %+v, model %+v", td.Name, i, ix, mi)
			}
			for j, n := range mi.cols {
				col, _ := td.Column(n)
				if ix.Columns[j] != col.ID {
					return fmt.Errorf("table %q index %q column %d is id %d, model says %q", td.Name, ix.Name, j, ix.Columns[j], n)
				}
			}
		}
	}
	return nil
}

func TestRandomDDLMatchesASimpleModel(t *testing.T) {
	ops := 20000
	if testing.Short() {
		ops = 3000
	}
	r := rand.New(rand.NewSource(14))
	c := New()
	m := &model{nextTable: 1, nextIndex: 1}
	counts := map[string]int{}
	for op := 0; op < ops; op++ {
		var got, want error
		var name string
		switch k := r.Intn(14); {
		case k < 2:
			name = "create table"
			tbl := tablePool[r.Intn(len(tablePool))]
			var specs []ColumnSpec
			for _, n := range pick(r, columnPool, 4) {
				specs = append(specs, randSpec(r, n))
			}
			pk := pick(r, columnPool, 2)
			if len(specs) > 0 && r.Intn(4) != 0 {
				pk = []string{specs[r.Intn(len(specs))].Name}
				if r.Intn(3) == 0 {
					pk = append(pk, specs[r.Intn(len(specs))].Name)
				}
				for i := range specs {
					specs[i].Nullable = specs[i].Nullable && r.Intn(3) == 0
				}
			}
			_, got = c.CreateTable(tbl, specs, pk)
			want = m.createTable(tbl, specs, pk)
		case k < 3:
			name = "drop table"
			tbl := tablePool[r.Intn(len(tablePool))]
			_, got = c.DropTable(tbl)
			want = m.dropTable(tbl)
		case k < 6:
			name = "add column"
			tbl := tablePool[r.Intn(len(tablePool))]
			spec := randSpec(r, columnPool[r.Intn(len(columnPool))])
			_, got = c.AddColumn(tbl, spec)
			want = m.addColumn(tbl, spec)
		case k < 9:
			name = "drop column"
			tbl, col := tablePool[r.Intn(len(tablePool))], columnPool[r.Intn(len(columnPool))]
			_, got = c.DropColumn(tbl, col)
			want = m.dropColumn(tbl, col)
		case k < 12:
			name = "create index"
			tbl := tablePool[r.Intn(len(tablePool))]
			spec := IndexSpec{Name: indexPool[r.Intn(len(indexPool))], Columns: pick(r, columnPool, 3), Unique: r.Intn(3) == 0, Kind: IndexKind(1 + r.Intn(2))}
			if _, mt := m.table(tbl); mt != nil && r.Intn(2) == 0 {
				spec.Columns = []string{mt.cols[r.Intn(len(mt.cols))].name}
			}
			_, got = c.CreateIndex(tbl, spec)
			want = m.createIndex(tbl, spec)
		default:
			name = "drop index"
			tbl, ix := tablePool[r.Intn(len(tablePool))], indexPool[r.Intn(len(indexPool))]
			if _, mt := m.table(tbl); mt != nil && r.Intn(2) == 0 {
				ix = mt.indexes[r.Intn(len(mt.indexes))].name
			}
			_, got = c.DropIndex(tbl, ix)
			want = m.dropIndex(tbl, ix)
		}
		if (got == nil) != (want == nil) || (want != nil && !errors.Is(got, want)) {
			t.Fatalf("op %d %s: catalog said %v, model said %v", op, name, got, want)
		}
		if got == nil {
			counts[name+" ok"]++
		} else {
			counts[name+" refused"]++
		}
		if err := compareWithModel(c, m); err != nil {
			t.Fatalf("op %d %s: %v", op, name, err)
		}
		if err := c.Check(); err != nil {
			t.Fatalf("op %d %s: Check: %v", op, name, err)
		}
		if op%50 == 0 {
			b := c.Encode()
			d, err := Decode(b)
			if err != nil {
				t.Fatalf("op %d: Decode: %v", op, err)
			}
			if !bytes.Equal(d.Encode(), b) || !reflect.DeepEqual(d.Tables(), c.Tables()) {
				t.Fatalf("op %d: catalog changed through Encode/Decode", op)
			}
		}
	}
	for _, k := range []string{"create table", "drop table", "add column", "drop column", "create index", "drop index"} {
		if counts[k+" ok"] < 100 || counts[k+" refused"] < 100 {
			t.Fatalf("the walk was too tame for %s: %v", k, counts)
		}
	}
	t.Logf("%v", counts)
}

func TestConcurrentReadersAlwaysSeeAConsistentCatalogWhileDDLRuns(t *testing.T) {
	c := New()
	mustCreate(t, c, "t", []ColumnSpec{{Name: "id", Type: record.Int64}}, "id")
	const adds = 200
	done := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				td, err := c.Lookup("t")
				if err != nil {
					errs <- err
					return
				}
				if len(td.Schemas) != len(td.Current().Columns) || int(td.NextColumnID) != len(td.Schemas)+1 {
					errs <- fmt.Errorf("torn read: %d versions, %d columns, next id %d", len(td.Schemas), len(td.Current().Columns), td.NextColumnID)
					return
				}
				if _, err := Decode(c.Encode()); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for i := 0; i < adds; i++ {
		if _, err := c.AddColumn("t", ColumnSpec{Name: fmt.Sprintf("c%d", i), Type: record.Int64, Nullable: true}); err != nil {
			t.Fatal(err)
		}
		if i%10 == 0 {
			if err := c.SetHeapHead("t", 5); err != nil {
				t.Fatal(err)
			}
		}
	}
	close(done)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	td, _ := c.Lookup("t")
	if len(td.Schemas) != adds+1 || len(td.Current().Columns) != adds+1 || td.HeapHead != 5 {
		t.Fatalf("final: %d versions, %d columns", len(td.Schemas), len(td.Current().Columns))
	}
}

func TestEveryCatalogMethodIsSafeAlongsideEveryOther(t *testing.T) {
	c := New()
	mustCreate(t, c, "base", []ColumnSpec{{Name: "id", Type: record.Int64}, {Name: "v", Type: record.Int64, Nullable: true}}, "id")
	const rounds = 150
	errs := make(chan error, 64)
	report := func(err error) {
		if err == nil {
			return
		}
		select {
		case errs <- err:
		default:
		}
	}
	writers := []func(i int){
		func(i int) {
			name := fmt.Sprintf("tmp%d", i)
			_, err := c.CreateTable(name, []ColumnSpec{{Name: "id", Type: record.Int64}}, []string{"id"})
			report(err)
			_, err = c.DropTable(name)
			report(err)
		},
		func(i int) {
			col := fmt.Sprintf("c%d", i)
			_, err := c.AddColumn("base", ColumnSpec{Name: col, Type: record.Text, Nullable: true})
			report(err)
			_, err = c.DropColumn("base", col)
			report(err)
		},
		func(i int) {
			ix := fmt.Sprintf("i%d", i)
			_, err := c.CreateIndex("base", IndexSpec{Name: ix, Columns: []string{"v"}, Kind: BTree})
			report(err)
			report(c.SetIndexRoot("base", ix, core.PageID(i+1)))
			_, err = c.DropIndex("base", ix)
			report(err)
		},
		func(i int) { report(c.SetHeapHead("base", core.PageID(i+1))) },
	}
	done := make(chan struct{})
	var wwg, rwg sync.WaitGroup
	for g := 0; g < 2; g++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				td, err := c.Lookup("base")
				report(err)
				_, err = c.LookupID(td.ID)
				report(err)
				if len(c.Tables()) == 0 {
					report(errors.New("Tables listed nothing"))
				}
				report(c.Check())
				_, err = Decode(c.Encode())
				report(err)
			}
		}()
	}
	for _, w := range writers {
		wwg.Add(1)
		go func(w func(int)) {
			defer wwg.Done()
			for i := 0; i < rounds; i++ {
				w(i)
			}
		}(w)
	}
	wwg.Wait()
	close(done)
	rwg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	td, err := c.Lookup("base")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Tables()) != 1 || len(td.Schemas) != 1+2*rounds || len(td.Indexes) != 1 || td.HeapHead != rounds ||
		td.NextColumnID != 3+rounds || c.nextTableID != 2+rounds || c.nextIndexID != 2+2*rounds {
		t.Fatalf("final: %d tables, %d versions, %d indexes, heap %d, next column %d, next table %d, next index %d",
			len(c.Tables()), len(td.Schemas), len(td.Indexes), td.HeapHead, td.NextColumnID, c.nextTableID, c.nextIndexID)
	}
	mustCheck(t, c)
}
