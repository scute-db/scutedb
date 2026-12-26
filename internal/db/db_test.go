package db

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestADatabaseKeepsItsTablesRowsAndIndexesAcrossReopen(t *testing.T) {
	e := newEnv(t, 64)
	d := e.create(t)
	users := mustCreate(t, d, "users")
	if err := d.CreateIndex("users", unique("by_email", "email")); err != nil {
		t.Fatal(err)
	}
	fill(t, users, 0, 3000, 40)
	for i := int64(0); i < 3000; i += 10 {
		if err := users.Update(nil, pk(i), user(i, fmt.Sprintf("moved-%d", i), "m", -i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := int64(5); i < 3000; i += 10 {
		if err := users.Delete(nil, pk(i)); err != nil {
			t.Fatal(err)
		}
	}
	orders, err := d.CreateTable("orders", []catalog.ColumnSpec{{Name: "id", Type: record.Int64}, {Name: "user_id", Type: record.Int64}, {Name: "ref", Type: record.Text}}, []string{"user_id", "id"})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.CreateIndex("orders", unique("by_ref", "ref")); err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 500; i++ {
		if _, err := orders.Insert(nil, []record.Value{record.IntValue(i), record.IntValue(i % 50), record.TextValue(fmt.Sprintf("r%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	mustCheck(t, d)
	want := state(t, d)
	if e.src.inner.(*pagestore.Store) == nil {
		t.Fatal("no store")
	}
	d = e.reopen(t, d)
	mustCheck(t, d)
	if got := state(t, d); got != want {
		t.Fatalf("after reopen the database differs:\n%.300s\nwant\n%.300s", got, want)
	}
	if names := d.Tables(); fmt.Sprint(names) != "[users orders]" {
		t.Fatalf("tables %v", names)
	}
	users = mustTable(t, d, "USERS")
	row, err := users.GetBy(nil, "by_email", []record.Value{record.TextValue("moved-20")})
	if err != nil || row.Values[0].Int() != 20 {
		t.Fatalf("lookup after reopen: %v %v", row.Values, err)
	}
	if _, err := users.Insert(nil, user(9000, "moved-20", "x", 1)); !errors.Is(err, table.ErrDuplicate) {
		t.Fatalf("uniqueness after reopen: %v", err)
	}
	if _, err := users.Insert(nil, user(15, "e15", "x", 1)); err != nil {
		t.Fatalf("a deleted key after reopen: %v", err)
	}
	def, err := d.Lookup("orders")
	if err != nil || len(def.Indexes) != 2 || def.HeapHead == 0 {
		t.Fatalf("lookup orders: %+v %v", def, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTheCatalogHeadPageNeverMoves(t *testing.T) {
	e := newEnv(t, 64)
	d := e.create(t)
	head := d.CatalogHead()
	if head == 0 || d.store.Root() != head {
		t.Fatalf("head %d, store root %d", head, d.store.Root())
	}
	cols := []catalog.ColumnSpec{{Name: "id", Type: record.Int64}}
	for i := 0; i < 12; i++ {
		cols = append(cols, catalog.ColumnSpec{Name: fmt.Sprintf("column_with_a_long_name_number_%02d", i), Type: record.Text, Nullable: true})
	}
	sizes := []int{d.CatalogSize()}
	for i := 0; i < 24; i++ {
		if _, err := d.CreateTable(fmt.Sprintf("table_with_a_fairly_long_name_%02d", i), cols, []string{"id"}); err != nil {
			t.Fatal(err)
		}
		if d.CatalogHead() != head || d.store.Root() != head {
			t.Fatalf("after %d tables the head moved to %d", i+1, d.CatalogHead())
		}
	}
	sizes = append(sizes, d.CatalogSize())
	if want := (d.CatalogSize() + ChunkDataSize - 1) / ChunkDataSize; len(d.cs.rows) != want || want < 3 {
		t.Fatalf("a %d-byte catalog sits in %d rows, want %d (at least 3)", d.CatalogSize(), len(d.cs.rows), want)
	}
	d = e.reopen(t, d)
	mustCheck(t, d)
	if d.CatalogHead() != head || len(d.Tables()) != 24 {
		t.Fatalf("after reopen: head %d, %d tables", d.CatalogHead(), len(d.Tables()))
	}
	for i := 0; i < 23; i++ {
		if err := d.DropTable(fmt.Sprintf("table_with_a_fairly_long_name_%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	sizes = append(sizes, d.CatalogSize())
	if len(d.cs.rows) != 1 {
		t.Fatalf("a %d-byte catalog still takes %d rows", d.CatalogSize(), len(d.cs.rows))
	}
	mustCheck(t, d)
	d = e.reopen(t, d)
	mustCheck(t, d)
	if d.CatalogHead() != head || len(d.Tables()) != 1 {
		t.Fatalf("after drops and reopen: head %d, tables %v", d.CatalogHead(), d.Tables())
	}
	t.Logf("catalog sizes: empty %d, 24 tables %d, 1 table %d bytes; head page %d throughout", sizes[0], sizes[1], sizes[2], head)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDropTableGivesBackEveryPageForReuse(t *testing.T) {
	e := newEnv(t, 64)
	d := e.create(t)
	tb := mustCreate(t, d, "big")
	if err := d.CreateIndex("big", unique("by_email", "email")); err != nil {
		t.Fatal(err)
	}
	fill(t, tb, 0, 2000, 60)
	pages, err := tb.Pages()
	if err != nil {
		t.Fatal(err)
	}
	mustCheck(t, d)
	if err := d.DropTable("big"); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, d)
	free := d.store.FreePages()
	if len(free) != len(pages) {
		t.Fatalf("%d pages free after dropping a %d-page table", len(free), len(pages))
	}
	if _, err := tb.Get(nil, pk(1)); !errors.Is(err, table.ErrDropped) {
		t.Fatalf("the dropped table still answers: %v", err)
	}
	next := d.store.Meta().NextPage
	again := mustCreate(t, d, "again")
	fill(t, again, 0, 1500, 60)
	mustCheck(t, d)
	if d.store.Meta().NextPage != next {
		t.Fatalf("the file grew from %d to %d pages although %d pages were free", next, d.store.Meta().NextPage, len(free))
	}
	if _, err := d.Table("big"); !errors.Is(err, catalog.ErrNoTable) {
		t.Fatalf("Table of a dropped table: %v", err)
	}
	d = e.reopen(t, d)
	mustCheck(t, d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateIndexOverExistingRowsAndItsRefusal(t *testing.T) {
	e := newEnv(t, 32)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	fill(t, tb, 0, 800, 50)
	if err := d.CreateIndex("users", unique("by_email", "email")); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, d)
	before, size, used := state(t, d), string(d.cs.bytes), d.store.Meta().NextPage
	err := d.CreateIndex("users", unique("by_name", "name"))
	if !errors.Is(err, table.ErrDuplicate) {
		t.Fatalf("an index over 13 distinct names on 800 rows: %v", err)
	}
	mustCheck(t, d)
	if state(t, d) != before || string(d.cs.bytes) != size {
		t.Fatal("a refused CreateIndex changed the database")
	}
	if err := d.CreateIndex("users", unique("by_name", "name", "code")); err != nil {
		t.Fatalf("the same name after a refusal: %v", err)
	}
	if d.store.Meta().NextPage < used {
		t.Fatal("pages went backwards")
	}
	if err := d.DropIndex("users", "by_email"); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, d)
	d = e.reopen(t, d)
	mustCheck(t, d)
	def, err := d.Lookup("users")
	if err != nil || len(def.Indexes) != 2 || def.Indexes[1].Name != "by_name" {
		t.Fatalf("indexes after reopen: %+v %v", def.Indexes, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRefusedDDLChangesNothing(t *testing.T) {
	e := newEnv(t, 32)
	d := e.create(t)
	mustCreate(t, d, "users")
	if err := d.CreateIndex("users", unique("by_email", "email")); err != nil {
		t.Fatal(err)
	}
	before := string(d.cs.bytes)
	cases := []struct {
		name string
		err  error
		want error
	}{}
	add := func(name string, err, want error) {
		cases = append(cases, struct {
			name string
			err  error
			want error
		}{name, err, want})
	}
	_, err := d.CreateTable("users", userCols, []string{"id"})
	add("duplicate table", err, catalog.ErrDuplicateName)
	_, err = d.CreateTable("bad name", userCols, []string{"id"})
	add("bad name", err, catalog.ErrBadName)
	_, err = d.CreateTable("t2", userCols, []string{"email"})
	add("nullable primary key", err, catalog.ErrNullablePrimaryKey)
	add("drop unknown table", d.DropTable("nope"), catalog.ErrNoTable)
	add("index on unknown table", d.CreateIndex("nope", unique("x", "id")), catalog.ErrNoTable)
	add("index on unknown column", d.CreateIndex("users", unique("x", "zzz")), catalog.ErrUnknownColumn)
	add("duplicate index name", d.CreateIndex("users", unique("BY_EMAIL", "name")), catalog.ErrDuplicateName)
	add("unique bitmap index", d.CreateIndex("users", catalog.IndexSpec{Name: "x", Columns: []string{"name"}, Unique: true, Kind: catalog.Bitmap}), catalog.ErrBadIndex)
	add("no kind", d.CreateIndex("users", catalog.IndexSpec{Name: "x", Columns: []string{"name"}, Unique: true}), catalog.ErrBadIndex)
	add("drop primary", d.DropIndex("users", "primary"), catalog.ErrPrimaryIndex)
	add("drop unknown index", d.DropIndex("users", "nope"), catalog.ErrNoIndex)
	add("drop index of unknown table", d.DropIndex("nope", "x"), catalog.ErrNoTable)
	_, err = d.Table("nope")
	add("unknown table", err, catalog.ErrNoTable)
	for _, c := range cases {
		if !errors.Is(c.err, c.want) {
			t.Fatalf("%s: got %v, want %v", c.name, c.err, c.want)
		}
	}
	if string(d.cs.bytes) != before {
		t.Fatal("a refused DDL changed the catalog")
	}
	mustCheck(t, d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAClosedDatabaseRefusesEverything(t *testing.T) {
	e := newEnv(t, 32)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	fill(t, tb, 0, 10, 0)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("a second Close: %v", err)
	}
	_, err1 := d.CreateTable("x", userCols, []string{"id"})
	_, err2 := d.Table("users")
	_, err3 := d.Lookup("users")
	for i, err := range []error{err1, err2, err3, d.DropTable("users"), d.CreateIndex("users", unique("x", "name")),
		d.DropIndex("users", "x"), d.Checkpoint(), d.Check()} {
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("call %d after Close: %v", i, err)
		}
	}
	if _, err := tb.Get(nil, pk(1)); !errors.Is(err, table.ErrClosed) {
		t.Fatalf("a table of a closed database: %v", err)
	}
	if names := d.Tables(); len(names) != 1 {
		t.Fatalf("tables %v", names)
	}
}

func TestOpenRejectsFilesThatAreNotScuteDatabases(t *testing.T) {
	dir := t.TempDir()
	if _, err := Open(filepath.Join(dir, "missing.db")); err == nil {
		t.Fatal("a missing file opened")
	}
	bare := filepath.Join(dir, "bare.db")
	s, err := pagestore.Create(bare)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(bare); !errors.Is(err, ErrNoCatalog) || !errors.Is(err, core.ErrCorrupt) {
		t.Fatalf("a store with no root: %v", err)
	}
	other := filepath.Join(dir, "other.db")
	s, err = pagestore.Create(other)
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.Allocate(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetRoot(p.ID()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(other); !errors.Is(err, ErrNoLog) || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a store that holds pages but has no log beside it: %v", err)
	}
	l, err := wal.Create(fileio.OS, LogPath(other))
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(other); !errors.Is(err, ErrBadCatalog) {
		t.Fatalf("a store whose root is a tree page: %v", err)
	}
	if _, err := Create(other); err == nil {
		t.Fatal("Create over an existing file succeeded")
	}
	if _, err := CreateWith(filepath.Join(dir, "x.db"), Options{Frames: -1}); err == nil {
		t.Fatal("a pool of -1 frames was accepted")
	}
	if _, err := OpenWith(filepath.Join(dir, "x.db"), Options{Frames: -1}); err == nil {
		t.Fatal("a pool of -1 frames was accepted on open")
	}
}

func TestOpenRejectsADamagedCatalog(t *testing.T) {
	cases := []struct {
		name string
		edit func(t *testing.T, d *DB)
	}{
		{"a chunk with a bad checksum", func(t *testing.T, d *DB) {
			rec := encodeChunks(d.cs.bytes)[0]
			rec[len(rec)-1] ^= 0xFF
			if _, err := d.cs.heap.Update(d.cs.rows[0], rec); err != nil {
				t.Fatal(err)
			}
		}},
		{"a second copy of chunk 0", func(t *testing.T, d *DB) {
			if _, err := d.cs.heap.Insert(encodeChunks(d.cs.bytes)[0]); err != nil {
				t.Fatal(err)
			}
		}},
		{"no chunk at all", func(t *testing.T, d *DB) {
			if err := d.cs.heap.Delete(d.cs.rows[0]); err != nil {
				t.Fatal(err)
			}
		}},
		{"bytes that are not a catalog", func(t *testing.T, d *DB) {
			if _, err := d.cs.heap.Update(d.cs.rows[0], encodeChunks([]byte("SCAT but not really"))[0]); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, c := range cases {
		e := newEnv(t, 32)
		d := e.create(t)
		mustCreate(t, d, "users")
		c.edit(t, d)
		if err := d.Check(); err == nil {
			t.Fatalf("%s: Check passed", c.name)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenWith(e.path, e.opts); !errors.Is(err, ErrBadCatalog) {
			t.Fatalf("%s: open gave %v", c.name, err)
		}
	}
}

func TestOpenRejectsACatalogThatNamesAMissingTable(t *testing.T) {
	e := newEnv(t, 32)
	d := e.create(t)
	mustCreate(t, d, "users")
	if err := d.cat.SetHeapHead("users", d.CatalogHead()); err != nil {
		t.Fatal(err)
	}
	if err := d.persist(); err != nil {
		t.Fatal(err)
	}
	if err := d.Check(); !errors.Is(err, ErrMismatch) {
		t.Fatalf("check: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWith(e.path, e.opts); !errors.Is(err, ErrBadCatalog) {
		t.Fatalf("a table whose heap is the catalog heap: %v", err)
	}
	e = newEnv(t, 32)
	d = e.create(t)
	tb := mustCreate(t, d, "users")
	fill(t, tb, 0, 400, 30)
	pages, err := tb.Pages()
	if err != nil {
		t.Fatal(err)
	}
	def := tb.Def()
	second := core.PageID(0)
	for _, id := range pages {
		if id != def.HeapHead && id != def.Indexes[0].Root {
			img, err := d.pool.Fetch(id)
			if err != nil {
				t.Fatal(err)
			}
			kind := img.Page().Kind()
			if err := d.pool.Unpin(img, false); err != nil {
				t.Fatal(err)
			}
			if kind == 2 {
				second = id
				break
			}
		}
	}
	if second == 0 {
		t.Fatal("the heap has one page")
	}
	if err := d.cat.SetHeapHead("users", second); err != nil {
		t.Fatal(err)
	}
	if err := d.persist(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWith(e.path, e.opts); !errors.Is(err, heap.ErrCorrupt) {
		t.Fatalf("a table whose heap head is the second page of its heap: %v", err)
	}
}

func TestCheckFindsLeakedPagesAndTablesMissingFromMemory(t *testing.T) {
	e := newEnv(t, 32)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	fill(t, tb, 0, 50, 0)
	f, err := d.pool.NewPage(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.pool.Unpin(f, false); err != nil {
		t.Fatal(err)
	}
	if err := d.Check(); !errors.Is(err, ErrMismatch) || !strings.Contains(err.Error(), "allocated") {
		t.Fatalf("a leaked page: %v", err)
	}
	if err := d.pool.Free(f.ID()); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, d)
	delete(d.tables, tb.ID())
	if err := d.Check(); !errors.Is(err, ErrMismatch) {
		t.Fatalf("a table missing from memory: %v", err)
	}
	if _, err := d.Table("users"); !errors.Is(err, ErrMismatch) {
		t.Fatalf("Table: %v", err)
	}
	d.tables[tb.ID()] = tb
	mustCheck(t, d)
	if err := checkOwners([]core.PageID{1, 2, 2}, []core.PageID{1, 2, 2}); !errors.Is(err, ErrMismatch) {
		t.Fatalf("a page owned twice: %v", err)
	}
	if err := checkOwners([]core.PageID{1, 3}, []core.PageID{1, 2}); !errors.Is(err, ErrMismatch) {
		t.Fatalf("a page owned but not allocated: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTheFileOnDiskIsAPageStoreWhoseRootIsTheCatalogHeap(t *testing.T) {
	e := newEnv(t, 32)
	d := e.create(t)
	mustCreate(t, d, "users")
	head := d.CatalogHead()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := pagestore.Open(e.path)
	if err != nil {
		t.Fatal(err)
	}
	if s.Root() != head {
		t.Fatalf("store root %d, catalog head %d", s.Root(), head)
	}
	p, err := s.Read(head)
	if err != nil {
		t.Fatal(err)
	}
	if p.Kind() != 2 {
		t.Fatalf("the head page is a %s page", p.Kind())
	}
	if err := s.Verify(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(e.path)
	if err != nil || info.Size()%4096 != 0 {
		t.Fatalf("file size %v %v", info, err)
	}
}
