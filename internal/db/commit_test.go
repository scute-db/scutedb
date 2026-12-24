package db

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
	"github.com/scute-db/scutedb/internal/wal"
)

func logSyncs(k *disk) int { return k.fs.SyncCount(LogPath(diskName)) }

func TestCommitMakesTheLogDurableWithOneFsyncAndWritesNoPage(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 40)
	tx := d.Begin()
	for i := int64(40); i < 140; i++ {
		if _, err := tx.Insert("users", killRow(i)); err != nil {
			t.Fatal(err)
		}
	}
	flushed, tail := d.Log().FlushedLSN(), d.Log().Tail()
	if flushed >= tail {
		t.Fatalf("100 inserts left the log durable to %d with its tail at %d: nothing is waiting for the commit", flushed, tail)
	}
	if n := len(k.pendingLog(t)); n != 0 {
		t.Fatalf("%d log writes reached the file before any commit", n)
	}
	dataSyncs, syncs, writes := k.fs.SyncCount(diskName), logSyncs(k), d.Pool().Stats().Writes
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := d.Log().FlushedLSN(); got != tail {
		t.Fatalf("after Commit the log is durable to %d, want its tail %d", got, tail)
	}
	if got := logSyncs(k) - syncs; got != 1 {
		t.Fatalf("one Commit made %d fsyncs of the log, want 1", got)
	}
	if got := k.fs.SyncCount(diskName) - dataSyncs; got != 0 {
		t.Fatalf("Commit made %d fsyncs of the data file; the log is all a commit needs", got)
	}
	if got := d.Pool().Stats().Writes - writes; got != 0 {
		t.Fatalf("Commit wrote %d pages", got)
	}
	if n := len(k.pendingLog(t)); n != 0 {
		t.Fatalf("%d log writes are unsynced after Commit returned", n)
	}
	if err := d.Begin().Commit(); err != nil {
		t.Fatal(err)
	}
	if got := logSyncs(k) - syncs; got != 1 {
		t.Fatalf("a Commit with nothing new to make durable made %d more fsyncs", got-1)
	}
	if err := tx.Commit(); !errors.Is(err, ErrTxDone) {
		t.Fatalf("a second Commit returned %v", err)
	}
	k.fs.Crash(faultfs.KeepNone())
	if err := d.Close(); err == nil {
		t.Fatal("Close after the power cut returned nil")
	}
	back := k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(140))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCommittersThatArriveDuringOneLogFsyncShareTheNextOne(t *testing.T) {
	for _, n := range []int{1, 2, 16, 48} {
		t.Run(fmt.Sprintf("%d committers", n), func(t *testing.T) {
			k := newDisk(2048)
			d := k.seeded(t, 0)
			waits := make(chan wal.LSN, n+1)
			d.Log().SetWaitHook(func(end wal.LSN) { waits <- end })
			before := logSyncs(k)
			gate := k.fs.GateSync(LogPath(diskName))
			defer gate.Release()
			put := func(i int64) error {
				tx := d.Begin()
				if _, err := tx.Insert("users", killRow(i)); err != nil {
					return err
				}
				return tx.Commit()
			}
			first := make(chan error, 1)
			go func() { first <- put(0) }()
			<-waits
			<-gate.Waiting()
			errs := make(chan error, n)
			for i := 1; i <= n; i++ {
				go func(i int64) { errs <- put(i) }(int64(i))
			}
			for i := 0; i < n; i++ {
				<-waits
			}
			gate.Release()
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			for i := 0; i < n; i++ {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
			d.Log().SetWaitHook(nil)
			if got := logSyncs(k) - before; got != 2 {
				t.Fatalf("%d commits, %d of them waiting behind one fsync, took %d fsyncs of the log, want 2", n+1, n, got)
			}
			k.fs.Crash(faultfs.KeepNone())
			if err := d.Close(); err == nil {
				t.Fatal("Close after the power cut returned nil")
			}
			back := k.open(t)
			mustCheck(t, back)
			wantRows(t, back, killRows(int64(n)+1))
			if err := back.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func poisonedByTheLog(t *testing.T) (*disk, *DB, *Tx) {
	t.Helper()
	k := newDisk(2048)
	d := k.seeded(t, 30)
	tx := d.Begin()
	for i := int64(30); i < 50; i++ {
		if _, err := tx.Insert("users", killRow(i)); err != nil {
			t.Fatal(err)
		}
	}
	k.fs.FailSyncs(LogPath(diskName), 1)
	err := tx.Commit()
	if !errors.Is(err, ErrPoisoned) || !errors.Is(err, wal.ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("a Commit whose log fsync failed returned %v, want the poison, the log's own poison and the fsync failure", err)
	}
	return k, d, tx
}

func TestAFailedLogFsyncDuringCommitPoisonsTheDatabaseAndLeavesTheTransactionOpen(t *testing.T) {
	k, d, tx := poisonedByTheLog(t)
	syncs, dataSyncs := logSyncs(k), k.fs.SyncCount(diskName)
	for try := 1; try <= 2; try++ {
		if err := tx.Commit(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) || errors.Is(err, ErrTxDone) {
			t.Fatalf("try %d: Commit of the transaction whose rows never became durable returned %v", try, err)
		}
	}
	if _, err := tx.Insert("users", killRow(900)); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("an insert through the refused transaction returned %v", err)
	}
	if err := d.Begin().Commit(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("a new transaction's Commit returned %v", err)
	}
	if err := d.Checkpoint(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Checkpoint returned %v", err)
	}
	if err := d.Check(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Check returned %v", err)
	}
	if err := d.Validate(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Validate returned %v", err)
	}
	if _, err := d.CreateTable("later", userCols, []string{"id"}); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("DDL returned %v", err)
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Close returned %v", err)
	}
	if got := logSyncs(k) - syncs; got != 0 {
		t.Fatalf("%d more fsyncs of the log were tried after the failed one; a failed fsync must never be retried", got)
	}
	if got := k.fs.SyncCount(diskName) - dataSyncs; got != 0 {
		t.Fatalf("%d fsyncs of the data file were tried on the poisoned database", got)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
	if err := tx.Commit(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Commit after Close returned %v", err)
	}
}

func TestAfterAFailedCommitARestartShowsAllOfItsRowsOrNoneNeverAHalf(t *testing.T) {
	k, d, _ := poisonedByTheLog(t)
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close returned %v", err)
	}
	k.fs.Restart()
	back := k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(50))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}

	k, d, _ = poisonedByTheLog(t)
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close returned %v", err)
	}
	k.fs.Crash(faultfs.KeepNone())
	back = k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(30))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestADataFileWhoseLogIsMissingIsRefusedAndNothingIsWritten(t *testing.T) {
	k := newDisk(64)
	d := k.seeded(t, 25)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	before := k.onDisk(t)
	if err := k.fs.Remove(LogPath(diskName)); err != nil {
		t.Fatal(err)
	}
	if err := k.fs.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	created := len(k.fs.created)
	back, err := OpenWith(diskName, k.opts)
	if !errors.Is(err, ErrNoLog) || !errors.Is(err, fs.ErrNotExist) {
		if back != nil {
			back.Close()
		}
		t.Fatalf("opening a database whose log file is gone returned %v, want ErrNoLog", err)
	}
	if len(k.fs.created) != created {
		t.Fatalf("the refused open created %v", k.fs.created[created:])
	}
	if _, ok := k.fs.Durable(LogPath(diskName)); ok {
		t.Fatal("the refused open left a new log file on the disk")
	}
	if !bytes.Equal(k.onDisk(t), before) || !bytes.Equal(k.cache(t), before) {
		t.Fatal("the refused open changed the data file")
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after the refused open", n)
	}
	if _, err := OpenWith("nothing-here.db", k.opts); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, ErrNoLog) {
		t.Fatalf("opening a name that holds no data file returned %v, want only the missing file", err)
	}
}

func TestRestartReportsWhatRedoDidAndACheckpointMovesTheRestartPoint(t *testing.T) {
	k := newDisk(2048)
	d := k.create(t)
	if rep := d.Recovery(); rep.Records != 0 || rep.End != 0 {
		t.Fatalf("a database that was just created reports a restart: %+v", rep)
	}
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	if err := killInsert(d, 0, 60); err != nil {
		t.Fatal(err)
	}
	tail := d.Log().Tail()
	k.fs.Restart()
	if err := d.Close(); err == nil {
		t.Fatal("the killed database closed without an error")
	}
	d = k.open(t)
	rep := d.Recovery()
	if rep.End != tail || rep.MTRs == 0 || rep.Images == 0 || rep.Diffs == 0 {
		t.Fatalf("60 committed inserts and a kill: restart reports %+v, want the log read to %d with images and diffs applied", rep, tail)
	}
	if rep.Final.EndLSN == 0 || d.Log().FlushedLSN() != d.Log().Tail() {
		t.Fatalf("restart did not end with a durable checkpoint: %+v", rep.Final)
	}
	mustCheck(t, d)
	wantRows(t, d, killRows(60))

	if err := killInsert(d, 60, 90); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if got, want := wal.LSN(d.store.Durable().RedoLSN), d.Log().Tail(); got == 0 || got >= want {
		t.Fatalf("after Checkpoint the data file on disk says restart begins at %d, the log ends at %d", got, want)
	}
	point := wal.LSN(d.store.Durable().RedoLSN)
	if err := killInsert(d, 90, 95); err != nil {
		t.Fatal(err)
	}
	k.fs.Crash(faultfs.KeepNone())
	if err := d.Close(); err == nil {
		t.Fatal("Close after the power cut returned nil")
	}
	d = k.open(t)
	rep = d.Recovery()
	if rep.Start != point || rep.RedoFrom != point {
		t.Fatalf("restart read the log from %d and redid from %d, want both at the last checkpoint's point %d", rep.Start, rep.RedoFrom, point)
	}
	if rep.MTRs == 0 || rep.MTRs > 5*8 {
		t.Fatalf("5 inserts were committed after the checkpoint; restart replayed %d records", rep.MTRs)
	}
	mustCheck(t, d)
	wantRows(t, d, killRows(95))
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = k.open(t)
	if rep := d.Recovery(); rep.MTRs != 0 || rep.Images != 0 || rep.Diffs != 0 {
		t.Fatalf("after a clean close restart replayed something: %+v", rep)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBitmapIndexesAreRebuiltFromTheRowsThatRedoBroughtBack(t *testing.T) {
	k := newDisk(256)
	d := k.create(t)
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	if err := d.CreateIndex("users", bitmapSpec("bm_name", "name")); err != nil {
		t.Fatal(err)
	}
	if err := killInsert(d, 0, 200); err != nil {
		t.Fatal(err)
	}
	want := matchIDs(t, mustTable(t, d, "users"), table.Eq("bm_name", record.TextValue("name-7")))
	if want == "" {
		t.Fatal("no row has the name the test looks for")
	}
	k.fs.Crash(faultfs.RandomPlan(3))
	if err := d.Close(); err == nil {
		t.Fatal("Close after the power cut returned nil")
	}
	back := k.open(t)
	if back.Recovery().MTRs == 0 {
		t.Fatal("the rows were only in the log, yet restart replayed nothing")
	}
	mustCheck(t, back)
	if got := matchIDs(t, mustTable(t, back, "users"), table.Eq("bm_name", record.TextValue("name-7"))); got != want {
		t.Fatalf("after restart the bitmap index answers %s, want %s", got, want)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestARowWrittenThroughATableHandleBecomesDurableWithTheNextCommit(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 10)
	tb := mustTable(t, d, "users")
	for i := int64(10); i < 20; i++ {
		if _, err := tb.Insert(nil, killRow(i)); err != nil {
			t.Fatal(err)
		}
	}
	if d.Log().FlushedLSN() == d.Log().Tail() {
		t.Fatal("a write through a table handle forced the log out on its own")
	}
	if err := d.Begin().Commit(); err != nil {
		t.Fatal(err)
	}
	k.fs.Crash(faultfs.KeepNone())
	if err := d.Close(); err == nil {
		t.Fatal("Close after the power cut returned nil")
	}
	back := k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(20))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateChecksEveryStructureOnItsOwnAndCheckNamesLeakedPages(t *testing.T) {
	k := newDisk(64)
	d := k.seeded(t, 80)
	if err := d.Validate(); err != nil {
		t.Fatalf("Validate of a healthy database: %v", err)
	}
	m := d.Pool().Begin()
	lost, err := m.Alloc(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("a page that nothing owns breaks no structure, yet Validate says %v", err)
	}
	err = d.Check()
	if !errors.Is(err, ErrLeaked) || !errors.Is(err, ErrMismatch) || !errors.Is(err, core.ErrCorrupt) {
		t.Fatalf("Check with page %d allocated and owned by nothing returned %v, want ErrLeaked", lost, err)
	}
	if err := table.FreePage(d.Pool(), lost); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, d)
	if err := checkOwners([]core.PageID{1, 2, 4}, []core.PageID{1, 2, 3, 4, 5}); !errors.Is(err, ErrLeaked) {
		t.Fatalf("two allocated pages nothing owns: %v", err)
	}
	if err := checkOwners([]core.PageID{1, 2, 9}, []core.PageID{1, 2, 3}); !errors.Is(err, ErrMismatch) || errors.Is(err, ErrLeaked) {
		t.Fatalf("a page that is owned but not allocated is worse than a leak, got %v", err)
	}
	if err := checkOwners([]core.PageID{2, 2}, []core.PageID{1, 2}); !errors.Is(err, ErrMismatch) || errors.Is(err, ErrLeaked) {
		t.Fatalf("a page owned twice: %v", err)
	}
	if err := checkOwners([]core.PageID{3, 1, 2}, []core.PageID{1, 2, 3}); err != nil {
		t.Fatalf("every page owned once: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Validate(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Validate after Close returned %v", err)
	}
}

func TestConcurrentWritersLoseNothingTheyCommittedWhenThePowerFailsUnderThem(t *testing.T) {
	rounds := 6
	if testing.Short() {
		rounds = 2
	}
	const writers, each = 6, 40
	whole, half := 0, 0
	for round := 0; round < rounds; round++ {
		k := newDisk(24)
		d := k.seeded(t, 0)
		if _, err := d.CreateTable("orders", userCols, []string{"id"}); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		committed := map[string][]int64{}
		progress := make(chan struct{}, writers*each)
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				name := []string{"users", "orders"}[w%2]
				for i := 0; i < each; i++ {
					id := int64(w*1000 + i)
					tx := d.Begin()
					if _, err := tx.Insert(name, killRow(id)); err != nil {
						return
					}
					if i%3 == 2 {
						if _, err := tx.Update(name, []exec.Pred{exec.Eq("id", iv(id-1))}, exec.Set("code", iv(-id))); err != nil {
							return
						}
					}
					if err := tx.Commit(); err != nil {
						return
					}
					mu.Lock()
					committed[name] = append(committed[name], id)
					mu.Unlock()
					progress <- struct{}{}
				}
			}(w)
		}
		for i := 0; i < writers*each/3+round*17; i++ {
			<-progress
		}
		k.fs.Crash(faultfs.RandomPlan(int64(round)))
		wg.Wait()
		if err := d.Close(); err == nil {
			t.Fatal("Close after the power cut returned nil")
		}
		back := k.open(t)
		if err := back.Validate(); err != nil {
			t.Fatalf("round %d: after the power cut a structure does not validate on its own: %v", round, err)
		}
		mu.Lock()
		for name, ids := range committed {
			tb := mustTable(t, back, name)
			for _, id := range ids {
				row, err := tb.Get(nil, pk(id))
				if err != nil {
					t.Fatalf("round %d: row %d of %s was committed before the power cut and is gone: %v", round, id, name, err)
				}
				if got := row.Values[1].Text(); got != killRow(id)[1].Text() {
					t.Fatalf("round %d: committed row %d of %s reads %s", round, id, name, rowText(row.Values))
				}
			}
		}
		mu.Unlock()
		if err := back.Check(); err == nil {
			whole++
		} else if errors.Is(err, table.ErrInconsistent) {
			half++
		} else {
			t.Fatalf("round %d: Check after the power cut failed with something other than an operation cut in half: %v", round, err)
		}
		if err := back.s.Discard(); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("%d power cuts under %d writers: every committed row was there and every structure validated; %d times the whole database also passed Check, %d times an uncommitted operation had been cut in half", rounds, writers, whole, half)
}

func scribbleOver(t *testing.T, d *DB, id core.PageID) {
	t.Helper()
	m := d.Pool().Begin()
	f, err := m.Fetch(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	f.Page()[6], f.Page()[7], f.Page()[8], f.Page()[9] = 0xFF, 0xFF, 0xFF, 0xF0
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateNamesTheStructureThatIsBroken(t *testing.T) {
	k := newDisk(64)
	d := k.seeded(t, 80)
	def, err := d.Lookup("users")
	if err != nil {
		t.Fatal(err)
	}
	scribbleOver(t, d, def.Primary().Root)
	if err := d.Validate(); err == nil || !strings.Contains(err.Error(), `index "primary" of "users"`) {
		t.Fatalf("Validate with a damaged primary index returned %v", err)
	}
	if err := d.s.Discard(); err != nil {
		t.Fatal(err)
	}

	k = newDisk(64)
	d = k.seeded(t, 80)
	scribbleOver(t, d, d.CatalogHead())
	if err := d.Validate(); !errors.Is(err, ErrBadCatalog) {
		t.Fatalf("Validate with a damaged catalog page returned %v, want ErrBadCatalog", err)
	}
	if err := d.s.Discard(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseOfABrokenDatabaseWritesNothingMoreSoTheHalfDoneWorkNeverBecomesDurable(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 20)
	for i := int64(20); i < 30; i++ {
		if _, err := d.Begin().Insert("users", killRow(i)); err != nil {
			t.Fatal(err)
		}
	}
	flushed := d.Log().FlushedLSN()
	if d.Log().Tail() == flushed {
		t.Fatal("ten inserts appended nothing to the log")
	}
	d.mu.Lock()
	d.broken = ErrBroken
	d.mu.Unlock()
	syncs, dataSyncs, writes := logSyncs(k), k.fs.SyncCount(diskName), d.Pool().Stats().Writes
	if err := d.Close(); !errors.Is(err, ErrBroken) {
		t.Fatalf("Close of a broken database returned %v", err)
	}
	if got := logSyncs(k) - syncs; got != 0 {
		t.Fatalf("Close of a broken database made %d fsyncs of the log", got)
	}
	if got := k.fs.SyncCount(diskName) - dataSyncs; got != 0 {
		t.Fatalf("Close of a broken database made %d fsyncs of the data file", got)
	}
	if got := d.Pool().Stats().Writes - writes; got != 0 {
		t.Fatalf("Close of a broken database wrote %d pages", got)
	}
	if n := len(k.pendingLog(t)); n != 0 {
		t.Fatalf("Close of a broken database sent %d writes to the log", n)
	}
	if img, ok := k.fs.Durable(LogPath(diskName)); !ok || len(img) != int(flushed) {
		t.Fatalf("after Close the log on the disk is %d bytes long, want the %d that were durable before", len(img), flushed)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
	back := k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(20))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}
