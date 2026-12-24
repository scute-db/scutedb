package db

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

type ddlOp struct {
	name string
	run  func(d *DB) error
}

func ddlOps() []ddlOp {
	return []ddlOp{
		{"create table", func(d *DB) error {
			_, err := d.CreateTable("extra", []catalog.ColumnSpec{{Name: "k", Type: record.Text}}, []string{"k"})
			return err
		}},
		{"drop table", func(d *DB) error { return d.DropTable("orders") }},
		{"create index", func(d *DB) error { return d.CreateIndex("users", unique("by_name", "name", "code")) }},
		{"create index refused", func(d *DB) error { return d.CreateIndex("users", unique("by_name", "name")) }},
		{"drop index", func(d *DB) error { return d.DropIndex("users", "by_email") }},
	}
}

func fakeEnv(t testing.TB, fsys *faultfs.FS, frames int, name string) *env {
	t.Helper()
	e := newEnv(t, frames)
	e.path = name
	e.opts.FS = fsys
	return e
}

func seedFile(t testing.TB, fsys *faultfs.FS) string {
	t.Helper()
	e := fakeEnv(t, fsys, 64, "seed.db")
	d := e.create(t)
	users := mustCreate(t, d, "users")
	if err := d.CreateIndex("users", unique("by_email", "email")); err != nil {
		t.Fatal(err)
	}
	fill(t, users, 0, 150, 120)
	orders := mustCreate(t, d, "orders")
	fill(t, orders, 0, 60, 300)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	return e.path
}

func copyFile(t testing.TB, fsys *faultfs.FS, from, to string) {
	t.Helper()
	for _, pair := range [][2]string{{from, to}, {LogPath(from), LogPath(to)}} {
		b, ok := fsys.Durable(pair[0])
		if !ok {
			t.Fatalf("%s is not on the disk", pair[0])
		}
		fsys.Remove(pair[1])
		f, err := fsys.Create(pair[1])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(b, 0); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := fsys.SyncDir("."); err != nil {
		t.Fatal(err)
	}
}

func TestEveryDDLCutShortAtEachDiskCallLeavesTheDatabaseBeforeOrAfter(t *testing.T) {
	fsys := faultfs.New()
	seed := seedFile(t, fsys)
	for _, op := range ddlOps() {
		e := fakeEnv(t, fsys, 10, "ref.db")
		copyFile(t, fsys, seed, e.path)
		d := e.open(t)
		before := state(t, d)
		refErr := op.run(d)
		after := state(t, d)
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		copyFile(t, fsys, seed, e.path)
		d = e.open(t)
		e.src.arm(1<<30, false)
		op.run(d)
		total, _ := e.src.disarm()
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if total == 0 {
			t.Fatalf("%s made no disk call", op.name)
		}
		points, failed, notDurable := 0, 0, 0
		for k := 1; k <= total; k++ {
			if total > 40 && k > 12 && k < total-12 && k%9 != 0 {
				continue
			}
			points++
			e := fakeEnv(t, fsys, 10, fmt.Sprintf("k%d.db", k))
			copyFile(t, fsys, seed, e.path)
			d := e.open(t)
			e.src.arm(k, false)
			err := op.run(d)
			_, tripped := e.src.disarm()
			if !tripped {
				t.Fatalf("%s: the fault at call %d of %d never fired", op.name, k, total)
			}
			if errors.Is(err, ErrBroken) {
				t.Fatalf("%s, fault at call %d: one failed call broke the database: %v", op.name, k, err)
			}
			if p := d.pool.Pinned(); p != 0 {
				t.Fatalf("%s, fault at call %d: %d frames pinned", op.name, k, p)
			}
			if cerr := d.Check(); cerr != nil {
				t.Fatalf("%s, fault at call %d (err %v): check: %v", op.name, k, err, cerr)
			}
			got := state(t, d)
			switch {
			case err == nil || errors.Is(err, ErrNotDurable):
				if got != after {
					t.Fatalf("%s, fault at call %d: %v, but the database is not in its after state", op.name, k, err)
				}
				if err != nil {
					notDurable++
				}
			case !errors.Is(err, errInjected) && !errors.Is(err, table.ErrDuplicate):
				t.Fatalf("%s, fault at call %d: unexpected error %v", op.name, k, err)
			case got != before:
				t.Fatalf("%s, fault at call %d: %v, but the database is not in its before state", op.name, k, err)
			default:
				failed++
			}
			if err := d.Close(); err != nil {
				t.Fatalf("%s, fault at call %d: close: %v", op.name, k, err)
			}
			d = e.open(t)
			if cerr := d.Check(); cerr != nil {
				t.Fatalf("%s, fault at call %d: check after reopen: %v", op.name, k, cerr)
			}
			if state(t, d) != got {
				t.Fatalf("%s, fault at call %d: the reopened database differs from the one closed", op.name, k)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(fsys.Remove(e.path), fsys.Remove(LogPath(e.path))); err != nil {
				t.Fatal(err)
			}
		}
		if (refErr == nil) == (op.name == "create index refused") {
			t.Fatalf("%s: reference run gave %v", op.name, refErr)
		}
		t.Logf("%-22s %3d disk calls, %3d cut points tried: %3d refused cleanly, %2d done but not checkpointed", op.name, total, points, failed, notDurable)
	}
}

func TestAPersistentFaultDuringDDLFailsLoudlyAndNeverPanics(t *testing.T) {
	fsys := faultfs.New()
	seed := seedFile(t, fsys)
	broken := 0
	for _, op := range ddlOps() {
		for k := 1; k < 80; k += 4 {
			e := fakeEnv(t, fsys, 8, "p.db")
			copyFile(t, fsys, seed, e.path)
			d := e.open(t)
			e.src.arm(k, true)
			err := op.run(d)
			_, tripped := e.src.disarm()
			if tripped && err == nil {
				t.Fatalf("%s: every call from %d failed, yet it succeeded", op.name, k)
			}
			if errors.Is(err, ErrBroken) {
				broken++
				if _, err := d.Table("users"); !errors.Is(err, ErrBroken) {
					t.Fatalf("a broken database still serves: %v", err)
				}
				if err := d.Begin().Commit(); !errors.Is(err, ErrBroken) {
					t.Fatalf("a broken database still commits: %v", err)
				}
				if err := d.Close(); !errors.Is(err, ErrBroken) {
					t.Fatalf("close of a broken database: %v", err)
				}
			} else if cerr := d.Close(); err == nil && cerr != nil {
				t.Fatal(cerr)
			}
			if err := errors.Join(fsys.Remove(e.path), fsys.Remove(LogPath(e.path))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if broken == 0 {
		t.Fatal("no persistent fault hit a catalog write")
	}
	t.Logf("%d runs ended with ErrBroken", broken)
}

func TestCreateReportsAFailureAtEachOfItsDiskCalls(t *testing.T) {
	dir := t.TempDir()
	for k := 1; ; k++ {
		var src *faultSource
		path := filepath.Join(dir, fmt.Sprintf("c%d.db", k))
		d, err := CreateWith(path, Options{Frames: 8, source: func(s bufpool.Source) bufpool.Source {
			src = &faultSource{inner: s}
			src.arm(k, false)
			return src
		}})
		_, tripped := src.disarm()
		if !tripped {
			if err != nil {
				t.Fatal(err)
			}
			if d.Pool() == nil || d.Pool().Pinned() != 0 {
				t.Fatal("no pool, or frames left pinned")
			}
			mustCheck(t, d)
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			if k == 1 {
				t.Fatal("Create made no disk call")
			}
			return
		}
		if err == nil {
			t.Fatalf("fault at call %d: Create succeeded", k)
		}
		if !errors.Is(err, errInjected) {
			t.Fatalf("fault at call %d: %v", k, err)
		}
	}
}
