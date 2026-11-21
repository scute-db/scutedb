package table

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
)

var errInjected = errors.New("injected failure")

type faultSource struct {
	mu      sync.Mutex
	inner   *bufpool.MemSource
	calls   int
	failAt  int
	failAll bool
	tripped bool
}

func (s *faultSource) trip() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.failAt > 0 && (s.calls == s.failAt || (s.failAll && s.calls > s.failAt)) {
		s.tripped = true
		return true
	}
	return false
}

func (s *faultSource) arm(at int, all bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls, s.failAt, s.failAll, s.tripped = 0, at, all, false
}

func (s *faultSource) disarm() (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	calls, tripped := s.calls, s.tripped
	s.failAt, s.failAll = 0, false
	return calls, tripped
}

func (s *faultSource) Read(id core.PageID) (page.Page, error) {
	if s.trip() {
		return nil, errInjected
	}
	return s.inner.Read(id)
}

func (s *faultSource) Write(p page.Page) error {
	if s.trip() {
		return errInjected
	}
	return s.inner.Write(p)
}

func (s *faultSource) Allocate(kind page.Kind) (page.Page, error) {
	if s.trip() {
		return nil, errInjected
	}
	return s.inner.Allocate(kind)
}

func (s *faultSource) Free(id core.PageID) error {
	if s.trip() {
		return errInjected
	}
	return s.inner.Free(id)
}

type world struct {
	t    *Table
	pool *bufpool.Pool
	src  *faultSource
}

var userCols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "email", Type: record.Text, Nullable: true},
	{Name: "name", Type: record.Text, Nullable: true},
	{Name: "code", Type: record.Int64, Nullable: true},
	{Name: "score", Type: record.Float64, Nullable: true},
	{Name: "flag", Type: record.Bool, Nullable: true},
	{Name: "blob", Type: record.Bytes, Nullable: true},
}

const (
	colID = iota
	colEmail
	colName
	colCode
	colScore
	colFlag
	colBlob
)

func usersDef(t testing.TB, uniques ...[]string) catalog.TableDef {
	t.Helper()
	c := catalog.New()
	if _, err := c.CreateTable("users", userCols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	for i, cols := range uniques {
		spec := catalog.IndexSpec{Name: fmt.Sprintf("u%d", i+1), Columns: cols, Unique: true, Kind: catalog.BTree}
		if _, err := c.CreateIndex("users", spec); err != nil {
			t.Fatal(err)
		}
	}
	def, err := c.Lookup("users")
	if err != nil {
		t.Fatal(err)
	}
	return def
}

func newWorld(t testing.TB, frames int, uniques ...[]string) *world {
	t.Helper()
	src := &faultSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: frames})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := Create(pool, usersDef(t, uniques...))
	if err != nil {
		t.Fatal(err)
	}
	return &world{t: tb, pool: pool, src: src}
}

func iv(v int64) record.Value               { return record.IntValue(v) }
func tv(s string) record.Value              { return record.TextValue(s) }
func nullText() record.Value                { return record.Null(record.Text) }
func nullInt() record.Value                 { return record.Null(record.Int64) }
func pk(id int64) []record.Value            { return []record.Value{iv(id)} }
func key(vs ...record.Value) []record.Value { return vs }

func user(id int64, email, name string, code int64) []record.Value {
	return []record.Value{iv(id), tv(email), tv(name), iv(code), record.FloatValue(float64(id) / 2),
		record.BoolValue(id%2 == 0), record.BytesValue([]byte{byte(id)})}
}

func blank(id int64) []record.Value {
	return []record.Value{iv(id), nullText(), nullText(), nullInt(), record.Null(record.Float64),
		record.Null(record.Bool), record.Null(record.Bytes)}
}

func with(row []record.Value, col int, v record.Value) []record.Value {
	out := append([]record.Value(nil), row...)
	out[col] = v
	return out
}

func mustInsert(t testing.TB, tb *Table, row []record.Value) core.RowID {
	t.Helper()
	rid, err := tb.Insert(nil, row)
	if err != nil {
		t.Fatalf("insert %v: %v", row, err)
	}
	return rid
}

func mustCheck(t testing.TB, tb *Table) Report {
	t.Helper()
	rep, err := tb.Check()
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	return rep
}

func sameRow(a, b []record.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !record.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func rowString(vals []record.Value) string {
	var b bytes.Buffer
	for i, v := range vals {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(v.String())
	}
	return b.String()
}

type image struct {
	pages   map[core.PageID]string
	entries [][]string
	rows    []string
	live    int
}

func snapshot(t testing.TB, w *world) image {
	t.Helper()
	tb := w.t
	ids, err := tb.Pages()
	if err != nil {
		t.Fatal(err)
	}
	im := image{pages: map[core.PageID]string{}, live: w.src.inner.Len()}
	for _, id := range ids {
		f, err := w.pool.Fetch(id)
		if err != nil {
			t.Fatal(err)
		}
		w.pool.RLatch(f)
		im.pages[id] = string(f.Page())
		w.pool.RUnlatch(f)
		if err := w.pool.Unpin(f, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, ix := range tb.indexes {
		var es []string
		if ix.bits != nil {
			im.entries = append(im.entries, bitEntries(ix))
			continue
		}
		it := ix.tree.Scan(nil, nil)
		for it.Next() {
			es = append(es, fmt.Sprintf("%x=%v", it.Key(), it.RowID()))
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		im.entries = append(im.entries, es)
	}
	im.rows = scanAll(t, tb)
	return im
}

func scanAll(t testing.TB, tb *Table) []string {
	t.Helper()
	it, err := tb.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for it.Next() {
		out = append(out, fmt.Sprintf("%v:%s", it.Row().ID, rowString(it.Row().Values)))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

func sameImage(t testing.TB, what string, a, b image) {
	t.Helper()
	if a.live != b.live {
		t.Fatalf("%s: %d live pages before, %d after", what, a.live, b.live)
	}
	if len(a.pages) != len(b.pages) {
		t.Fatalf("%s: the table had %d pages, now %d", what, len(a.pages), len(b.pages))
	}
	for id, p := range a.pages {
		if b.pages[id] != p {
			t.Fatalf("%s: page %d changed", what, id)
		}
	}
	if fmt.Sprint(a.entries) != fmt.Sprint(b.entries) {
		t.Fatalf("%s: index entries changed:\n%v\n%v", what, a.entries, b.entries)
	}
	if fmt.Sprint(a.rows) != fmt.Sprint(b.rows) {
		t.Fatalf("%s: rows changed:\n%v\n%v", what, a.rows, b.rows)
	}
}

func treeImage(t testing.TB, w *world, name string) map[core.PageID]string {
	t.Helper()
	ix, err := w.t.find(name)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := treePages(w.pool, ix.def.Root)
	if err != nil {
		t.Fatal(err)
	}
	out := map[core.PageID]string{}
	for _, id := range ids {
		n, err := readNode(w.pool, id)
		if err != nil {
			t.Fatal(err)
		}
		out[id] = string(n.Page)
	}
	return out
}

func bitEntries(ix *index) []string {
	var es []string
	for k, b := range ix.bits {
		b.ForEach(func(v uint64) bool {
			rid, _ := RowAt(v)
			es = append(es, fmt.Sprintf("%x=%v", k, rid))
			return true
		})
	}
	sort.Strings(es)
	return es
}
