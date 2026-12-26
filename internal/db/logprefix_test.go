package db

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
	"github.com/scute-db/scutedb/internal/wal"
)

type frozen struct {
	data, log []byte
	cuts      []wal.LSN
}

func recordStarts(t testing.TB, d *DB, from wal.LSN) []wal.LSN {
	t.Helper()
	var out []wal.LSN
	r := d.Log().Reader(from)
	for {
		_, lsn, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, lsn)
	}
}

func freezeInsideACheckpoint(t testing.TB, k *disk, d *DB, from wal.LSN, run func() error) frozen {
	t.Helper()
	syncs := k.fs.SyncCount(diskName)
	gate := k.fs.GateSync(diskName)
	done := make(chan error, 1)
	go func() { done <- run() }()
	<-gate.Waiting()
	if got := k.fs.SyncCount(diskName); got != syncs+1 && got != syncs {
		t.Fatalf("the data file was synced %d times before the gate; the frozen image would not be the one from before the work", got-syncs)
	}
	var img frozen
	var ok bool
	if img.data, ok = k.fs.Durable(diskName); !ok {
		t.Fatal("the data file is not on the disk")
	}
	if img.log, ok = k.fs.Durable(LogPath(diskName)); !ok {
		t.Fatal("the log file is not on the disk")
	}
	gate.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, lsn := range recordStarts(t, d, from) {
		if lsn > from && int(lsn) <= len(img.log) {
			img.cuts = append(img.cuts, lsn)
		}
	}
	return img
}

func thaw(t testing.TB, img frozen, end wal.LSN, frames int) *disk {
	t.Helper()
	k := newDisk(frames)
	for name, b := range map[string][]byte{diskName: img.data, LogPath(diskName): img.log[:end]} {
		f, err := k.fs.FS.Create(name)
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
	if err := k.fs.FS.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	return k
}

func rowsBetween(t testing.TB, d *DB, what string, before, after map[int64][]record.Value) {
	t.Helper()
	it, err := mustTable(t, d, "users").Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int64]bool{}
	for it.Next() {
		id, got := it.Row().Values[0].Int(), rowText(it.Row().Values)
		old, hadOld := before[id]
		fresh, hasFresh := after[id]
		if !(hadOld && rowText(old) == got) && !(hasFresh && rowText(fresh) == got) {
			t.Fatalf("%s: row %d reads %s, which is neither its value before the cut operation nor after it", what, id, got)
		}
		if seen[id] {
			t.Fatalf("%s: the scan returned row %d twice", what, id)
		}
		seen[id] = true
	}
	if err := it.Err(); err != nil {
		t.Fatalf("%s: every structure validates, yet the scan failed: %v", what, err)
	}
	for id, old := range before {
		if fresh, ok := after[id]; ok && rowText(fresh) == rowText(old) && !seen[id] {
			t.Fatalf("%s: row %d, which the cut operation never touched, is gone", what, id)
		}
	}
}

func TestALogCutAtEveryRecordReopensAndMatchesTheModelAtEveryOperationBoundary(t *testing.T) {
	c := newCrashRun(t, 2048)
	for i := 0; i < 24; i++ {
		c.insert(40+i*9, int64(i%5))
	}
	c.checkpoint()
	from := c.marks[0].lsn
	for step := 0; step < 14; step++ {
		switch step % 7 {
		case 0, 3:
			c.insert(30+step*11, int64(step))
		case 1:
			c.update(step*5, 380, int64(100+step))
		case 2:
			c.remove(step * 3)
		case 4:
			c.rename(step, 'z')
		case 5:
			c.update(step*7, 10, int64(step%3))
		case 6:
			c.insert(250, 3)
		}
	}
	marks := c.marks
	if c.d.Pool().Stats().Evictions != 0 {
		t.Fatal("the pool evicted a page, so the data file is no longer the one from the checkpoint")
	}
	img := freezeInsideACheckpoint(t, c.k, c.d, from, c.d.Checkpoint)
	if err := c.d.Close(); err != nil {
		t.Fatal(err)
	}
	if len(img.cuts) < 3*len(marks) {
		t.Fatalf("%d operations left only %d records to cut at", len(marks)-1, len(img.cuts))
	}
	at := map[wal.LSN]int{}
	for i, m := range marks {
		at[m.lsn] = i
	}
	whole, inside, failedCheck := 0, 0, 0
	for _, cut := range append([]wal.LSN{from}, img.cuts...) {
		if cut > marks[len(marks)-1].lsn {
			continue
		}
		what := fmt.Sprintf("the log cut at %d", cut)
		k := thaw(t, img, cut, 64)
		d, err := OpenWith(diskName, k.opts)
		if err != nil {
			t.Fatalf("%s: the database does not open: %v", what, err)
		}
		if got := d.Recovery().End; got != cut {
			t.Fatalf("%s: restart read the log to %d", what, got)
		}
		if err := d.Validate(); err != nil {
			t.Fatalf("%s: a structure does not validate on its own: %v", what, err)
		}
		if i, ok := at[cut]; ok {
			if err := d.Check(); err != nil {
				t.Fatalf("%s, which is the end of operation %d: check: %v", what, i, err)
			}
			wantRows(t, d, marks[i].rows)
			whole++
		} else {
			i := 0
			for marks[i+1].lsn < cut {
				i++
			}
			rowsBetween(t, d, what+fmt.Sprintf(", inside operation %d", i+1), marks[i].rows, marks[i+1].rows)
			if err := d.Check(); err != nil {
				if !errors.Is(err, table.ErrInconsistent) {
					t.Fatalf("%s, inside operation %d: Check failed with something other than rows and index entries that disagree: %v", what, i+1, err)
				}
				failedCheck++
			}
			inside++
		}
		if err := d.Close(); err != nil {
			t.Fatalf("%s: close: %v", what, err)
		}
		if n := k.fs.handles(); n != 0 {
			t.Fatalf("%s: %d handles open at the end", what, n)
		}
	}
	if whole != len(marks) {
		t.Fatalf("%d of the %d operation boundaries were cut at", whole, len(marks))
	}
	if inside == 0 || failedCheck == 0 {
		t.Fatalf("%d cuts fell inside an operation and %d of them failed the full Check: the test did not reach the limit this step documents", inside, failedCheck)
	}
	t.Logf("the log cut at each of %d records: %d cuts at an operation boundary reopened exactly as the model stood there and passed Check; %d cuts inside an operation reopened, every structure validated on its own and no row held an unwritten value, and %d of those failed the full Check because a row and its index entries are separate records", whole+inside, whole, inside, failedCheck)
}

func ddlPrefixOps() []ddlOp {
	return []ddlOp{
		{"create table", func(d *DB) error {
			_, err := d.CreateTable("extra", []catalog.ColumnSpec{{Name: "k", Type: record.Text}}, []string{"k"})
			return err
		}},
		{"drop table", func(d *DB) error { return d.DropTable("orders") }},
		{"create index", func(d *DB) error { return d.CreateIndex("users", unique("by_name_code", "name", "code")) }},
		{"drop index", func(d *DB) error { return d.DropIndex("users", "by_email") }},
	}
}

func TestALogCutInsideDDLReopensBeforeOrAfterItAndTheOnlyComplaintIsLeakedPages(t *testing.T) {
	leaks, clean := 0, 0
	for _, op := range ddlPrefixOps() {
		k := newDisk(2048)
		d := k.seeded(t, 150)
		orders := mustCreate(t, d, "orders")
		fill(t, orders, 0, 40, 200)
		if err := d.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		pre := state(t, d)
		from := d.Log().Tail()
		img := freezeInsideACheckpoint(t, k, d, from, func() error { return op.run(d) })
		post := state(t, d)
		if post == pre {
			t.Fatalf("%s changed nothing", op.name)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if len(img.cuts) < 2 {
			t.Fatalf("%s wrote only %d records", op.name, len(img.cuts))
		}
		last := img.cuts[len(img.cuts)-1]
		for _, cut := range append([]wal.LSN{from}, img.cuts...) {
			what := fmt.Sprintf("%s, the log cut at %d", op.name, cut)
			back, err := OpenWith(diskName, thaw(t, img, cut, 64).opts)
			if err != nil {
				t.Fatalf("%s: the database does not open: %v", what, err)
			}
			if err := back.Validate(); err != nil {
				t.Fatalf("%s: a structure does not validate on its own: %v", what, err)
			}
			got := state(t, back)
			if got != pre && got != post {
				t.Fatalf("%s: the database shows neither the state before the DDL nor the one after it:\n%s", what, got)
			}
			if cut == from && got != pre {
				t.Fatalf("%s: nothing of the DDL is in the log, yet the database changed", what)
			}
			if cut == last && got != post {
				t.Fatalf("%s: every record of the DDL is in the log, yet the database is not at the state after it", what)
			}
			wantRows(t, back, killRows(150))
			switch err := back.Check(); {
			case err == nil:
				clean++
			case errors.Is(err, ErrLeaked):
				if cut == from || cut == last {
					t.Fatalf("%s: with none or all of the DDL in the log no page may be left over: %v", what, err)
				}
				leaks++
			default:
				t.Fatalf("%s: Check complained about more than leaked pages: %v", what, err)
			}
			if err := back.Close(); err != nil {
				t.Fatalf("%s: close: %v", what, err)
			}
		}
	}
	if leaks == 0 || clean == 0 {
		t.Fatalf("%d cuts left leaked pages and %d left none: the test did not reach both", leaks, clean)
	}
	t.Logf("4 kinds of DDL, the log cut at every record of each: every cut reopened with the tables and rows of before or after the DDL and every structure validated; %d cuts passed Check, %d left pages that nothing owns", clean, leaks)
}

func TestKnownLimitALogCutBetweenTheChunksOfACatalogLargerThanOneRecordLeavesADatabaseThatDoesNotOpen(t *testing.T) {
	k := newDisk(2048)
	d := k.create(t)
	wide := make([]catalog.ColumnSpec, 0, 40)
	for i := 0; i < 40; i++ {
		wide = append(wide, catalog.ColumnSpec{Name: fmt.Sprintf("column_%02d_%s", i, strings.Repeat("x", 40)), Type: record.Int64, Nullable: i > 0})
	}
	for i := 0; d.CatalogSize() <= ChunkDataSize+200; i++ {
		if _, err := d.CreateTable(fmt.Sprintf("wide_%d", i), wide, []string{wide[0].Name}); err != nil {
			t.Fatal(err)
		}
	}
	if len(d.cs.rows) < 2 {
		t.Fatalf("a %d-byte catalog is stored in %d records", d.CatalogSize(), len(d.cs.rows))
	}
	from := d.Log().Tail()
	img := freezeInsideACheckpoint(t, k, d, from, func() error {
		_, err := d.CreateTable("one_more", userCols, []string{"id"})
		return err
	})
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	opened, refused := 0, 0
	for _, cut := range append([]wal.LSN{from}, img.cuts...) {
		back, err := OpenWith(diskName, thaw(t, img, cut, 64).opts)
		if err != nil {
			if !errors.Is(err, ErrBadCatalog) {
				t.Fatalf("the log cut at %d: open failed with %v, want the catalog reader's own error", cut, err)
			}
			refused++
			continue
		}
		opened++
		if err := back.Validate(); err != nil {
			t.Fatalf("the log cut at %d: %v", cut, err)
		}
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if refused == 0 || opened < 2 {
		t.Fatalf("%d cuts opened and %d were refused: the test did not reach the limit it pins", opened, refused)
	}
	t.Logf("a %d-record catalog rewritten by one CREATE TABLE: of %d places to cut the log, %d open and %d stop at a catalog whose records disagree", len(d.cs.rows), opened+refused, opened, refused)
}

func TestWorkCommittedAfterARestartSurvivesTheNextCrashToo(t *testing.T) {
	k := newDisk(16)
	d := k.seeded(t, 60)
	want := killRows(60)
	for round := int64(0); round < 6; round++ {
		tx := d.Begin()
		for i := int64(0); i < 25; i++ {
			id := 1000*(round+1) + i
			if _, err := tx.Insert("users", killRow(id)); err != nil {
				t.Fatal(err)
			}
			want[id] = killRow(id)
		}
		if n, err := tx.Delete("users", exec.Eq("id", iv(round))); err != nil || n != 1 {
			t.Fatalf("round %d: delete: %d rows, %v", round, n, err)
		}
		delete(want, round)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if round%2 == 0 {
			k.fs.Crash(faultfs.RandomPlan(round))
		} else {
			k.fs.Restart()
		}
		if err := d.Close(); err == nil {
			t.Fatalf("round %d: the dead database closed without an error", round)
		}
		d = k.open(t)
		mustCheck(t, d)
		wantRows(t, d, want)
		if err := d.store.Verify(); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open at the end", n)
	}
}
