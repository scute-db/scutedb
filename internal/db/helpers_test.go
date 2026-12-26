package db

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

var errInjected = errors.New("injected failure")

type faultSource struct {
	mu      sync.Mutex
	inner   bufpool.Source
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

func (s *faultSource) FreeAt(id core.PageID, lsn uint64) error {
	if s.trip() {
		return errInjected
	}
	if at, ok := s.inner.(interface {
		FreeAt(core.PageID, uint64) error
	}); ok {
		return at.FreeAt(id, lsn)
	}
	return s.inner.Free(id)
}

func (s *faultSource) CanFree(id core.PageID) error {
	if c, ok := s.inner.(interface{ CanFree(core.PageID) error }); ok {
		return c.CanFree(id)
	}
	return nil
}

type env struct {
	path string
	src  *faultSource
	opts Options
}

func newEnv(t testing.TB, frames int) *env {
	t.Helper()
	e := &env{path: filepath.Join(t.TempDir(), "test.db")}
	e.opts = Options{Frames: frames, source: func(s bufpool.Source) bufpool.Source {
		e.src = &faultSource{inner: s}
		return e.src
	}}
	return e
}

func (e *env) create(t testing.TB) *DB {
	t.Helper()
	d, err := CreateWith(e.path, e.opts)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func (e *env) open(t testing.TB) *DB {
	t.Helper()
	d, err := OpenWith(e.path, e.opts)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func (e *env) reopen(t testing.TB, d *DB) *DB {
	t.Helper()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	return e.open(t)
}

var userCols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "email", Type: record.Text, Nullable: true},
	{Name: "name", Type: record.Text, Nullable: true},
	{Name: "code", Type: record.Int64, Nullable: true},
}

func user(id int64, email, name string, code int64) []record.Value {
	return []record.Value{record.IntValue(id), record.TextValue(email), record.TextValue(name), record.IntValue(code)}
}

func pk(id int64) []record.Value { return []record.Value{record.IntValue(id)} }

func unique(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Unique: true, Kind: catalog.BTree}
}

func mustTable(t testing.TB, d *DB, name string) *table.Table {
	t.Helper()
	tb, err := d.Table(name)
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func mustCreate(t testing.TB, d *DB, name string) *table.Table {
	t.Helper()
	tb, err := d.CreateTable(name, userCols, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func fill(t testing.TB, tb *table.Table, from, to int64, pad int) {
	t.Helper()
	for i := from; i < to; i++ {
		if _, err := tb.Insert(nil, user(i, fmt.Sprintf("e%d-%s", i, strings.Repeat("x", pad)), fmt.Sprintf("n%d", i%13), i*3)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
}

func mustCheck(t testing.TB, d *DB) {
	t.Helper()
	if err := d.Check(); err != nil {
		t.Fatalf("check: %v", err)
	}
}

func rowText(vals []record.Value) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = v.String()
	}
	return strings.Join(parts, ",")
}

func state(t testing.TB, d *DB) string {
	t.Helper()
	var b strings.Builder
	for _, name := range d.Tables() {
		tb := mustTable(t, d, name)
		def := tb.Def()
		fmt.Fprintf(&b, "table %s:", def.Name)
		for _, ix := range def.Indexes {
			fmt.Fprintf(&b, " %s%v", ix.Name, ix.Columns)
		}
		b.WriteString("\n")
		it, err := tb.Scan(nil)
		if err != nil {
			t.Fatal(err)
		}
		var rows []string
		for it.Next() {
			rows = append(rows, rowText(it.Row().Values))
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		sort.Strings(rows)
		b.WriteString(strings.Join(rows, "\n"))
		b.WriteString("\n")
		for _, ix := range def.Indexes {
			it, err := tb.IndexScan(nil, ix.Name, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for it.Next() {
				n++
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(&b, "index %s: %d rows\n", ix.Name, n)
		}
	}
	return b.String()
}
