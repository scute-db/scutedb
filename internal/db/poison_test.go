package db

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/table"
)

var (
	errExtra1Write = errors.New("injected write failure")
	errExtra1Close = errors.New("injected close failure")
	errExtra1Free  = errors.New("injected free failure")
)

type extra1FS struct {
	fileio.FS
	mu        sync.Mutex
	armed     bool
	afterSync bool
	failedAt  []int64
	failClose bool
}

type extra1File struct {
	fileio.File
	fs *extra1FS
}

func (x *extra1FS) Create(name string) (fileio.File, error) {
	f, err := x.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &extra1File{File: f, fs: x}, nil
}

func (x *extra1FS) OpenExisting(name string) (fileio.File, error) {
	f, err := x.FS.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	return &extra1File{File: f, fs: x}, nil
}

func (x *extra1FS) failTheFirstWriteAfterTheNextSync() {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.armed, x.afterSync, x.failedAt = true, false, nil
}

func (x *extra1FS) failed() []int64 {
	x.mu.Lock()
	defer x.mu.Unlock()
	return append([]int64(nil), x.failedAt...)
}

func (x *extra1FS) failEveryClose() {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.failClose = true
}

func (f *extra1File) Sync() error {
	err := f.File.Sync()
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.armed && err == nil {
		f.fs.afterSync = true
	}
	return err
}

func (f *extra1File) WriteAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	fail := f.fs.armed && f.fs.afterSync
	if fail {
		f.fs.armed, f.fs.afterSync = false, false
		f.fs.failedAt = append(f.fs.failedAt, off)
	}
	f.fs.mu.Unlock()
	if fail {
		return 0, errExtra1Write
	}
	return f.File.WriteAt(p, off)
}

func (f *extra1File) Close() error {
	err := f.File.Close()
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.failClose {
		return errors.Join(err, errExtra1Close)
	}
	return err
}

type extra1Source struct {
	bufpool.Source
	mu      sync.Mutex
	refuse  bool
	refused []core.PageID
}

func (s *extra1Source) refuseFrees() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refuse = true
}

func (s *extra1Source) refusals() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.refused)
}

func (s *extra1Source) Free(id core.PageID) error {
	s.mu.Lock()
	refuse := s.refuse
	if refuse {
		s.refused = append(s.refused, id)
	}
	s.mu.Unlock()
	if refuse {
		return errExtra1Free
	}
	return s.Source.Free(id)
}

func extra1Disk(frames int) (*disk, *extra1FS) {
	k := newDisk(frames)
	x := &extra1FS{FS: k.fs}
	k.opts.FS = x
	return k, x
}

func extra1Poisoned(t *testing.T, k *disk, d *DB) {
	t.Helper()
	k.fs.FailSyncs(diskName, 1)
	if err := d.Checkpoint(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Checkpoint with a failing fsync returned %v", err)
	}
}

func TestACheckpointThatFailsOnAFreeListPageWriteDoesNotPoisonAndTheNextOneSucceeds(t *testing.T) {
	k, x := extra1Disk(2048)
	d := k.seeded(t, 120)
	if err := d.DropIndex("users", "by_code"); err != nil {
		t.Fatal(err)
	}
	if _, err := killLateWork(d, killPlan{before: 120, after: 200}); err != nil {
		t.Fatal(err)
	}
	post := state(t, d)

	syncs := k.fs.SyncCount(diskName)
	x.failTheFirstWriteAfterTheNextSync()
	err := d.Checkpoint()
	if !errors.Is(err, errExtra1Write) {
		t.Fatalf("Checkpoint whose free-list page write failed returned %v", err)
	}
	if errors.Is(err, ErrPoisoned) || errors.Is(err, pagestore.ErrPoisoned) {
		t.Fatalf("a failed page write is not a failed fsync, yet Checkpoint reported poison: %v", err)
	}
	failed := x.failed()
	if len(failed) != 1 || failed[0] < int64(page.Size) || failed[0]%int64(page.Size) != 0 {
		t.Fatalf("the injected failure hit writes at %v, want exactly one page write past the meta page", failed)
	}
	if got := k.fs.SyncCount(diskName) - syncs; got != 1 {
		t.Fatalf("the failed checkpoint made %d fsyncs, want 1: it must stop at the failed write", got)
	}

	if _, err := d.Table("users"); err != nil {
		t.Fatalf("the database refuses work after a checkpoint that failed without an fsync failure: %v", err)
	}
	if _, err := d.Lookup("users"); err != nil {
		t.Fatalf("Lookup after the failed checkpoint: %v", err)
	}
	if _, err := d.Begin().Insert("users", killRow(9000)); err != nil {
		t.Fatalf("an insert after the failed checkpoint: %v", err)
	}
	if _, err := d.Begin().Delete("users", exec.Eq("id", iv(9000))); err != nil {
		t.Fatalf("a delete after the failed checkpoint: %v", err)
	}
	mustCheck(t, d)
	if got := state(t, d); got != post {
		t.Fatalf("the failed checkpoint changed what the database shows:\n%s", got)
	}

	syncs = k.fs.SyncCount(diskName)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("the checkpoint after the failed one: %v", err)
	}
	if got := k.fs.SyncCount(diskName) - syncs; got != 6 {
		t.Fatalf("the retried checkpoint made %d fsyncs of the data file, want 6: three to write the pages and the free list, three more to put its own restart point on the disk", got)
	}
	if len(x.failed()) != 1 {
		t.Fatalf("the injected failure fired again: %v", x.failed())
	}
	k.fs.Crash(faultfs.KeepNone())
	back := k.open(t)
	mustCheck(t, back)
	if got := state(t, back); got != post {
		t.Fatalf("after the retried checkpoint and a power cut the database is not what it was:\n%s", got)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointOfAPoisonedDatabaseRefusesWithThePoisonEvenWhenPagesChangedSince(t *testing.T) {
	k := newDisk(256)
	d := k.seeded(t, 50)
	tb := mustTable(t, d, "users")
	if err := killInsert(d, 50, 60); err != nil {
		t.Fatal(err)
	}
	extra1Poisoned(t, k, d)
	for i := int64(900); i < 905; i++ {
		if _, err := tb.Insert(nil, killRow(i)); err != nil {
			t.Fatalf("a table handle from before the failure, changing pages in memory: %v", err)
		}
	}
	syncs := k.fs.SyncCount(diskName)
	writes := d.Pool().Stats().Writes
	pending := len(k.pending(t))
	for round := 0; round < 2; round++ {
		err := d.Checkpoint()
		if !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("Checkpoint %d of a poisoned database with changed pages returned %v, want the poison and the fsync failure behind it", round+1, err)
		}
	}
	if got := k.fs.SyncCount(diskName); got != syncs {
		t.Fatalf("Checkpoint tried %d more fsyncs on a poisoned database", got-syncs)
	}
	if got := d.Pool().Stats().Writes; got != writes {
		t.Fatalf("Checkpoint of a poisoned database tried to write %d pages", got-writes)
	}
	if got := len(k.pending(t)); got != pending {
		t.Fatalf("Checkpoint of a poisoned database sent %d writes to the file", got-pending)
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close returned %v", err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
}

func TestCloseOfAPoisonedDatabaseStillReportsThatTheFileDidNotClose(t *testing.T) {
	k, x := extra1Disk(256)
	d := k.seeded(t, 50)
	if err := killInsert(d, 50, 60); err != nil {
		t.Fatal(err)
	}
	extra1Poisoned(t, k, d)
	x.failEveryClose()
	syncs := k.fs.SyncCount(diskName)
	err := d.Close()
	if !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Close of a poisoned database returned %v, want the poison and the fsync failure behind it", err)
	}
	if !errors.Is(err, errExtra1Close) {
		t.Fatalf("the file refused to close, yet Close of the poisoned database only said: %v", err)
	}
	if got := k.fs.SyncCount(diskName); got != syncs {
		t.Fatalf("Close tried %d more fsyncs on a poisoned database", got-syncs)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("a second Close returned %v", err)
	}
}

func TestCloseOfAPoisonedDatabaseStillReportsThePagesItCouldNotFree(t *testing.T) {
	k := newDisk(256)
	var src *extra1Source
	k.opts.source = func(s bufpool.Source) bufpool.Source {
		src = &extra1Source{Source: s}
		return src
	}
	d := k.seeded(t, 50)
	src.refuseFrees()
	err := d.DropIndex("users", "by_code")
	if !errors.Is(err, errExtra1Free) || errors.Is(err, ErrBroken) || errors.Is(err, ErrPoisoned) {
		t.Fatalf("DropIndex whose pages could not be freed returned %v", err)
	}
	left := src.refusals()
	if left == 0 {
		t.Fatal("DropIndex never tried to free a page")
	}
	extra1Poisoned(t, k, d)
	if got := src.refusals(); got != left {
		t.Fatalf("the poisoning checkpoint tried %d frees", got-left)
	}
	err = d.Close()
	if !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Close of a poisoned database returned %v, want the poison and the fsync failure behind it", err)
	}
	if !errors.Is(err, errExtra1Free) {
		t.Fatalf("pages of the dropped index were still waiting to be freed and could not be, yet Close only said: %v", err)
	}
	if src.refusals() == left {
		t.Fatal("Close never tried to free the pages the dropped index left behind")
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
	k.fs.Crash(faultfs.KeepNone())
	back := k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(50))
	if rep := back.Recovery(); rep.Freed == 0 {
		t.Fatalf("the drop's FREE records were durable in the log, yet restart freed no page: %+v", rep)
	}
	if _, err := mustTable(t, back, "users").IndexPages("by_code"); !errors.Is(err, table.ErrNoIndex) {
		t.Fatalf("the index drop was logged and the failed checkpoint had already flushed the log, yet after restart IndexPages(by_code) returned %v, want ErrNoIndex", err)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAPoisonedDatabaseRefusesLookupAndEveryDDLWithThePoisonAndChangesNothing(t *testing.T) {
	k := newDisk(256)
	d := k.seeded(t, 50)
	if _, err := d.CreateTable("orders", userCols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	users := mustTable(t, d, "users")
	shape := func() string {
		var b strings.Builder
		b.WriteString(strings.Join(d.Tables(), ","))
		for _, ix := range users.Def().Indexes {
			b.WriteString(" " + ix.Name)
		}
		return b.String()
	}
	before := shape()
	if err := killInsert(d, 50, 60); err != nil {
		t.Fatal(err)
	}
	extra1Poisoned(t, k, d)
	syncs := k.fs.SyncCount(diskName)
	stats := d.Pool().Stats()
	pending := len(k.pending(t))

	refused := []struct {
		name string
		run  func() error
	}{
		{"Lookup", func() error {
			def, err := d.Lookup("users")
			if err != nil && (def.Name != "" || len(def.Indexes) != 0) {
				t.Fatalf("Lookup failed with %v and still returned a definition: %+v", err, def)
			}
			return err
		}},
		{"CreateIndex of a tree index", func() error { return d.CreateIndex("users", unique("by_name_code", "name", "code")) }},
		{"CreateIndex of a bitmap index", func() error {
			return d.CreateIndex("users", catalog.IndexSpec{Name: "by_name_bits", Columns: []string{"name"}, Kind: catalog.Bitmap})
		}},
		{"DropIndex", func() error { return d.DropIndex("users", "by_email") }},
		{"DropTable", func() error { return d.DropTable("orders") }},
		{"DropTable of the other table", func() error { return d.DropTable("users") }},
	}
	for _, r := range refused {
		err := r.run()
		if !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("%s on a poisoned database returned %v, want the poison and the fsync failure behind it", r.name, err)
		}
		if errors.Is(err, ErrNotDurable) || errors.Is(err, ErrBroken) {
			t.Fatalf("%s on a poisoned database went ahead and failed later: %v", r.name, err)
		}
		if got := shape(); got != before {
			t.Fatalf("%s on a poisoned database changed its tables and indexes from %q to %q", r.name, before, got)
		}
		if got := d.Pool().Stats(); got != stats {
			t.Fatalf("%s on a poisoned database touched pages: pool stats went from %+v to %+v", r.name, stats, got)
		}
		if got := k.fs.SyncCount(diskName); got != syncs {
			t.Fatalf("%s on a poisoned database tried %d fsyncs", r.name, got-syncs)
		}
		if got := len(k.pending(t)); got != pending {
			t.Fatalf("%s on a poisoned database sent %d writes to the file", r.name, got-pending)
		}
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close returned %v", err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
	k.fs.Crash(faultfs.KeepNone())
	back := k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(60))
	if got := strings.Join(back.Tables(), ","); got != "users,orders" {
		t.Fatalf("after the power cut the database has the tables %q", got)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}
