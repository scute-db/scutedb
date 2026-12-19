package db

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

func TestRowsThatWereNeverCheckpointedAreGoneAfterAPowerCut(t *testing.T) {
	for _, frames := range []int{8, 2048} {
		k := newDisk(frames)
		d := k.seeded(t, 300)
		atCheckpoint := state(t, d)
		if n := len(k.pending(t)); n != 0 {
			t.Fatalf("%d frames: %d writes are still unsynced right after a checkpoint", frames, n)
		}
		seen, err := killLateWork(d, killPlan{before: 300, after: 500})
		if err != nil {
			t.Fatal(err)
		}
		if seen != 650 {
			t.Fatalf("%d frames: before the power cut a scan read %d rows, want 650: every write returned nil", frames, seen)
		}
		if len(k.pending(t)) == 0 {
			t.Fatalf("%d frames: 500 inserts left no unsynced write in the cache", frames)
		}
		if bytes.Equal(k.cache(t), k.onDisk(t)) {
			t.Fatalf("%d frames: the cache and the disk hold the same bytes, so nothing is waiting to be lost", frames)
		}
		k.fs.Crash(faultfs.KeepNone())
		if err := d.Checkpoint(); !errors.Is(err, faultfs.ErrCrashed) {
			t.Fatalf("%d frames: a checkpoint after the power cut gave %v", frames, err)
		}
		if err := d.Close(); err == nil {
			t.Fatalf("%d frames: closing a database whose disk lost power reported success", frames)
		}
		back := k.open(t)
		mustCheck(t, back)
		if got := state(t, back); got != atCheckpoint {
			t.Fatalf("%d frames: after the power cut the database is not at its last checkpoint:\n%s\nwant\n%s", frames, got, atCheckpoint)
		}
		wantRows(t, back, killRows(300))
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func crashPlans() map[string]faultfs.CrashPlan {
	plans := map[string]faultfs.CrashPlan{
		"keep none": faultfs.KeepNone(),
		"keep all":  faultfs.KeepAll(),
	}
	for _, n := range []int{1, 2, 5, 17, 60} {
		plans[fmt.Sprintf("keep the first %d", n)] = faultfs.KeepPrefix(n)
	}
	for sectors := 0; sectors < page.Size/faultfs.SectorSize; sectors++ {
		sectors := sectors
		plans[fmt.Sprintf("keep all, each torn after %d sectors", sectors)] = faultfs.CrashPlan{
			Keep: func(string, int) bool { return true },
			Tear: func(string, int) int { return sectors },
		}
	}
	for seed := int64(1); seed <= 40; seed++ {
		plans[fmt.Sprintf("random %d", seed)] = faultfs.RandomPlan(seed)
	}
	return plans
}

func TestCheckpointedRowsSurviveEveryCrashPlan(t *testing.T) {
	plans := crashPlans()
	for _, late := range []bool{false, true} {
		for name, plan := range plans {
			k := newDisk(2048)
			d := k.seeded(t, 200)
			atCheckpoint := state(t, d)
			clean := d.Pool().Stats().Writes
			if late {
				if _, err := killLateWork(d, killPlan{before: 200, after: 300}); err != nil {
					t.Fatal(err)
				}
				if stole(d, clean) {
					t.Fatalf("%s: a 2048-frame pool wrote pages between checkpoints", name)
				}
				if len(k.pending(t)) == 0 {
					t.Fatalf("%s: the late work left nothing unsynced for the plan to choose from", name)
				}
			}
			k.fs.Crash(plan)
			back := k.open(t)
			if err := back.Check(); err != nil {
				t.Fatalf("%s (late work %v): check after the power cut: %v", name, late, err)
			}
			if got := state(t, back); got != atCheckpoint {
				t.Fatalf("%s (late work %v): the database is not at its last checkpoint", name, late)
			}
			wantRows(t, back, killRows(200))
			if err := back.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestAKillLosesNothingTheCacheHoldsButStillFallsBackToTheCheckpoint(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 150)
	atCheckpoint := state(t, d)
	clean := d.Pool().Stats().Writes
	if _, err := killLateWork(d, killPlan{before: 150, after: 400}); err != nil {
		t.Fatal(err)
	}
	if stole(d, clean) {
		t.Fatal("the pool wrote pages between checkpoints")
	}
	before := k.cache(t)
	k.fs.Restart()
	if err := d.Checkpoint(); err == nil {
		t.Fatal("a killed process checkpointed")
	}
	if !bytes.Equal(k.cache(t), before) {
		t.Fatal("a kill changed what the page cache holds")
	}
	if bytes.Equal(k.onDisk(t), before) {
		t.Fatal("the disk already held every late write, so the kill proved nothing")
	}
	back := k.open(t)
	mustCheck(t, back)
	if got := state(t, back); got != atCheckpoint {
		t.Fatal("after a kill the database is not at its last checkpoint")
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestANewDatabaseAndItsNameSurviveAPowerCutRightAfterCreate(t *testing.T) {
	k := newDisk(64)
	d := k.create(t)
	if len(k.fs.dirs) != 1 || k.fs.dirs[0] != "." {
		t.Fatalf("Create synced the directories %v, want exactly the one holding %s", k.fs.dirs, diskName)
	}
	if len(k.fs.created) != 1 || k.fs.created[0] != diskName || len(k.fs.opened) != 0 {
		t.Fatalf("Create made %v and opened %v through the file system", k.fs.created, k.fs.opened)
	}
	k.fs.Crash(faultfs.KeepNone())
	if err := d.Close(); err == nil {
		t.Fatal("close after the power cut reported success")
	}
	back := k.open(t)
	if len(k.fs.dirs) != 2 || k.fs.dirs[1] != "." {
		t.Fatalf("Open synced the directories %v", k.fs.dirs[1:])
	}
	if len(k.fs.opened) != 1 || k.fs.opened[0] != diskName || len(k.fs.created) != 1 {
		t.Fatalf("Open made %v and opened %v through the file system", k.fs.created[1:], k.fs.opened)
	}
	mustCheck(t, back)
	if got := back.Tables(); len(got) != 0 {
		t.Fatalf("a new database lists the tables %v", got)
	}
	if err := killSchema(back); err != nil {
		t.Fatal(err)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d file handles are still open after Close", n)
	}
}

func TestATableCreatedAndCheckpointedByDDLSurvivesAPowerCutWithoutAnExplicitCheckpoint(t *testing.T) {
	k := newDisk(64)
	d := k.create(t)
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	want := state(t, d)
	if err := killInsert(d, 0, 90); err != nil {
		t.Fatal(err)
	}
	k.fs.Crash(faultfs.RandomPlan(7))
	back := k.open(t)
	mustCheck(t, back)
	if got := state(t, back); got != want {
		t.Fatalf("after the power cut:\n%s\nwant the empty table and its indexes:\n%s", got, want)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateAndOpenGoThroughTheGivenFileSystemAndLeakNoHandleWhenTheyFail(t *testing.T) {
	k := newDisk(16)
	if _, err := OpenWith(diskName, k.opts); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("opening a name the fake disk does not hold gave %v", err)
	}
	if _, err := CreateWith("", k.opts); !errors.Is(err, faultfs.ErrInvalid) {
		t.Fatalf("creating a database with no name gave %v", err)
	}
	if len(k.fs.dirs) != 0 {
		t.Fatalf("a Create and an Open that made no file still synced the directories %v", k.fs.dirs)
	}
	junk, err := k.fs.FS.Create("junk")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := junk.WriteAt(bytes.Repeat([]byte("not a database "), 400), 0); err != nil {
		t.Fatal(err)
	}
	if err := junk.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateWith("junk", k.opts); err == nil {
		t.Fatal("Create over a file that is not a database succeeded")
	}
	if _, err := OpenWith("junk", k.opts); !errors.Is(err, pagestore.ErrNotScuteDB) {
		t.Fatalf("opening a file that is not a database gave %v", err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles left open by a refused Create and a refused Open", n)
	}
	if _, err := CreateWith(diskName, Options{Frames: -1, FS: k.fs}); err == nil {
		t.Fatal("a pool of -1 frames was accepted")
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles left open by a Create that failed after its file was made", n)
	}

	k = newDisk(16)
	k.fs.failDirs = 1
	if _, err := CreateWith(diskName, k.opts); !errors.Is(err, errDirSync) {
		t.Fatalf("Create with a failing directory sync gave %v", err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles left open after a failed directory sync in Create", n)
	}
	k = newDisk(16)
	d := k.create(t)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	k.fs.failDirs = 1
	if _, err := OpenWith(diskName, k.opts); !errors.Is(err, errDirSync) {
		t.Fatalf("Open with a failing directory sync gave %v", err)
	}
	if _, err := OpenWith(diskName, Options{Frames: -1, FS: k.fs}); err == nil {
		t.Fatal("a pool of -1 frames was accepted on open")
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles left open after two failed opens", n)
	}
	d = k.open(t)
	mustCheck(t, d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

type parentFS struct {
	*countedFS
	parents []string
}

func (p *parentFS) SyncParent(path string) error {
	p.parents = append(p.parents, path)
	return p.countedFS.FS.SyncDir(filepath.Dir(path))
}

func TestAFileSystemThatCanSyncAParentIsAskedByPathSoSymlinksStaySafe(t *testing.T) {
	inner := &countedFS{FS: faultfs.New()}
	pfs := &parentFS{countedFS: inner}
	d, err := CreateWith("sub/"+diskName, Options{Frames: 16, FS: pfs})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = OpenWith("sub/"+diskName, Options{Frames: 16, FS: pfs})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(pfs.parents) != fmt.Sprint([]string{"sub/" + diskName, "sub/" + diskName}) || len(inner.dirs) != 0 {
		t.Fatalf("SyncParent was called with %v and SyncDir with %v", pfs.parents, inner.dirs)
	}
	plain := &countedFS{FS: faultfs.New()}
	d, err = CreateWith("sub/"+diskName, Options{Frames: 16, FS: plain})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if len(plain.dirs) != 1 || plain.dirs[0] != "sub" {
		t.Fatalf("a plain file system was asked to sync %v, want the directory sub", plain.dirs)
	}
}

func TestThePathFormsStillUseTheRealFileSystem(t *testing.T) {
	e := newEnv(t, 32)
	d, err := Create(e.path)
	if err != nil {
		t.Fatal(err)
	}
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	if err := killInsert(d, 0, 40); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(e.path); err == nil {
		t.Fatal("Create over an existing database succeeded")
	}
	for _, open := range []func() (*DB, error){
		func() (*DB, error) { return Open(e.path) },
		func() (*DB, error) { return OpenWith(e.path, Options{Frames: 32}) },
		func() (*DB, error) { return OpenWith(e.path, Options{Frames: 32, FS: nil}) },
	} {
		d, err := open()
		if err != nil {
			t.Fatal(err)
		}
		mustCheck(t, d)
		wantRows(t, d, killRows(40))
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Open(e.path + ".missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("opening a missing path gave %v", err)
	}
}

type tornCase struct {
	op      int
	sectors int
}

func tornPage(t *testing.T, k *disk, before []byte, c tornCase) (id int, real bool, fresh bool) {
	t.Helper()
	ops := k.pending(t)
	if c.op >= len(ops) || ops[c.op].Truncate || ops[c.op].Len != page.Size || int(ops[c.op].Off)+page.Size > len(before) {
		t.Fatalf("pending write %d is not the page write the first run saw", c.op)
	}
	op := ops[c.op]
	now := k.cache(t)
	lo, hi := int(op.Off), int(op.Off)+op.Len
	cut := c.sectors * faultfs.SectorSize
	torn := append(append([]byte(nil), now[lo:lo+cut]...), before[lo+cut:hi]...)
	return lo / page.Size, !bytes.Equal(torn, before[lo:hi]) && !bytes.Equal(torn, now[lo:hi]), bytes.Equal(torn, now[lo:hi])
}

func TestATornPageInsideADatabaseFileIsReportedWhenReadAndNeverReturnsWrongRows(t *testing.T) {
	const rows = 240
	probe := newDisk(2048)
	d := probe.seeded(t, rows)
	checkpointed := int(d.store.Durable().NextPage) * page.Size
	if _, err := killLateWork(d, killPlan{before: rows, after: 260}); err != nil {
		t.Fatal(err)
	}
	gate := probe.fs.GateSync(diskName)
	done := make(chan error, 1)
	go func() { done <- d.Checkpoint() }()
	<-gate.Waiting()
	var victims []int
	for i, op := range probe.pending(t) {
		if !op.Truncate && op.Len == page.Size && op.Off > 0 && int(op.Off) < checkpointed {
			victims = append(victims, i)
		}
	}
	gate.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(victims) < 6 {
		t.Fatalf("only %d page writes of the checkpoint overwrite a checkpointed page", len(victims))
	}

	detected, wholeOld, wholeNew, atOpen := 0, 0, 0, 0
	for vi := 0; vi < len(victims); vi += 1 + len(victims)/9 {
		for sectors := 1; sectors < page.Size/faultfs.SectorSize; sectors++ {
			k := newDisk(2048)
			d := k.seeded(t, rows)
			atCheckpoint := state(t, d)
			before := k.onDisk(t)
			if _, err := killLateWork(d, killPlan{before: rows, after: 260}); err != nil {
				t.Fatal(err)
			}
			gate := k.fs.GateSync(diskName)
			done := make(chan error, 1)
			go func() { done <- d.Checkpoint() }()
			<-gate.Waiting()
			c := tornCase{op: victims[vi], sectors: sectors}
			id, torn, fresh := tornPage(t, k, before, c)
			k.fs.Crash(faultfs.CrashPlan{
				Keep: func(_ string, op int) bool { return op == c.op },
				Tear: func(string, int) int { return c.sectors },
			})
			gate.Release()
			if err := <-done; !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrCrashed) {
				t.Fatalf("page %d, %d sectors: the checkpoint cut short by the power failure returned %v", id, sectors, err)
			}
			what := fmt.Sprintf("page %d torn after %d sectors", id, sectors)
			back, err := OpenWith(diskName, k.opts)
			if err != nil {
				if !torn {
					t.Fatalf("%s is a whole page, yet the database does not open: %v", what, err)
				}
				if !errors.Is(err, pagestore.ErrCorrupt) || !errors.Is(err, page.ErrChecksum) {
					t.Fatalf("%s: open failed with %v, want the checksum error wrapped as ErrCorrupt", what, err)
				}
				detected++
				atOpen++
				continue
			}
			checkErr := back.Check()
			tb := mustTable(t, back, "users")
			it, err := tb.Scan(nil)
			if err != nil {
				t.Fatal(err)
			}
			for it.Next() {
				id := it.Row().Values[0].Int()
				if got := rowText(it.Row().Values); !fresh && (id >= rows || got != rowText(killRow(id))) {
					t.Fatalf("%s: the scan returned the row %s, which the checkpoint never held", what, got)
				}
			}
			switch {
			case torn:
				if !errors.Is(checkErr, pagestore.ErrCorrupt) || !errors.Is(checkErr, page.ErrChecksum) {
					t.Fatalf("%s: Check gave %v, want the checksum error wrapped as ErrCorrupt", what, checkErr)
				}
				detected++
			case !fresh:
				if checkErr != nil || it.Err() != nil || state(t, back) != atCheckpoint {
					t.Fatalf("%s left the old page whole, yet the database is not at its checkpoint: %v %v", what, checkErr, it.Err())
				}
				wholeOld++
			default:
				wholeNew++
			}
			back.store.Discard()
		}
	}
	if detected < 20 || atOpen == 0 || atOpen == detected {
		t.Fatalf("%d torn pages detected, %d of them at open: the test did not reach both ways of finding one", detected, atOpen)
	}
	t.Logf("%d torn pages reported as ErrCorrupt (%d at open, %d on a later read), %d tears that left the old page whole, %d the new page whole", detected, atOpen, detected-atOpen, wholeOld, wholeNew)
}

func failSyncNumber(k *disk, n int, run func() error) error {
	if n == 1 {
		k.fs.FailSyncs(diskName, 1)
		return run()
	}
	gates := make([]*faultfs.Gate, n-1)
	for i := range gates {
		gates[i] = k.fs.GateSync(diskName)
	}
	done := make(chan error, 1)
	go func() { done <- run() }()
	for i, g := range gates {
		<-g.Waiting()
		if i == len(gates)-1 {
			k.fs.FailSyncs(diskName, 1)
		}
		g.Release()
	}
	return <-done
}

func poisonSetup(t *testing.T) (*disk, *DB, string, string) {
	t.Helper()
	k := newDisk(2048)
	d := k.seeded(t, 120)
	if err := d.DropIndex("users", "by_code"); err != nil {
		t.Fatal(err)
	}
	pre := state(t, d)
	if _, err := killLateWork(d, killPlan{before: 120, after: 200}); err != nil {
		t.Fatal(err)
	}
	return k, d, pre, state(t, d)
}

func syncsOfACheckpoint(t *testing.T) int {
	t.Helper()
	k, d, _, _ := poisonSetup(t)
	before := k.fs.SyncCount(diskName)
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	return k.fs.SyncCount(diskName) - before
}

func settled(t *testing.T, k *disk, what, pre, post string) string {
	t.Helper()
	back, err := OpenWith(diskName, k.opts)
	if err != nil {
		return "open: " + err.Error()
	}
	defer back.store.Discard()
	if err := back.Check(); err != nil {
		return "check: " + err.Error()
	}
	got := state(t, back)
	if got != pre && got != post {
		t.Fatalf("%s: the database opens and checks, yet it is neither the state before the failed checkpoint nor the state it was writing:\n%s", what, got)
	}
	return got
}

func TestAFailedFsyncDuringCheckpointPoisonsTheDatabase(t *testing.T) {
	syncs := syncsOfACheckpoint(t)
	if syncs != 3 {
		t.Fatalf("a checkpoint with free pages made %d fsyncs, the test expects 3", syncs)
	}
	for n := 1; n <= syncs; n++ {
		what := fmt.Sprintf("fsync %d of %d fails", n, syncs)
		k, d, pre, post := poisonSetup(t)
		err := failSyncNumber(k, n, d.Checkpoint)
		if !errors.Is(err, ErrPoisoned) || !errors.Is(err, pagestore.ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("%s: Checkpoint returned %v", what, err)
		}
		made := k.fs.SyncCount(diskName)
		if err := d.Checkpoint(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("%s: the next Checkpoint returned %v", what, err)
		}
		if _, err := d.Begin().Insert("users", killRow(9000)); !errors.Is(err, ErrPoisoned) {
			t.Fatalf("%s: an insert into the poisoned database returned %v", what, err)
		}
		if err := d.Begin().Commit(); !errors.Is(err, ErrPoisoned) {
			t.Fatalf("%s: a Commit on the poisoned database returned %v", what, err)
		}
		if err := d.Check(); !errors.Is(err, ErrPoisoned) {
			t.Fatalf("%s: Check of the poisoned database returned %v", what, err)
		}
		if _, err := d.CreateTable("later", userCols, []string{"id"}); !errors.Is(err, ErrPoisoned) {
			t.Fatalf("%s: DDL on the poisoned database returned %v", what, err)
		}
		if err := d.Close(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, pagestore.ErrPoisoned) {
			t.Fatalf("%s: Close returned %v", what, err)
		}
		if got := k.fs.SyncCount(diskName); got != made {
			t.Fatalf("%s: %d more fsyncs were tried after the failure; a failed fsync must never be retried", what, got-made)
		}
		if n := k.fs.handles(); n != 0 {
			t.Fatalf("%s: %d handles open after Close", what, n)
		}

		k.fs.Restart()
		shown := settled(t, k, what+", then a kill and a reopen", pre, post)
		k.fs.Crash(faultfs.KeepNone())
		if again := settled(t, k, what+", then a kill, a reopen and a power cut", pre, post); again != shown && (shown == pre || shown == post) {
			t.Fatalf("%s: the reopened database showed one state, and a power cut straight after it another", what)
		}

		k, d, pre, post = poisonSetup(t)
		if err := failSyncNumber(k, n, d.Checkpoint); !errors.Is(err, ErrPoisoned) {
			t.Fatal(err)
		}
		k.fs.Crash(faultfs.KeepNone())
		cut := settled(t, k, what+", then a power cut", pre, post)
		if n == 1 && cut != pre {
			t.Fatalf("%s: nothing of the failed checkpoint reached the disk, yet after a power cut the database is not at the checkpoint before it: %s", what, cut)
		}
	}
}

func TestCloseReportsAFailedFsyncOfItsOwnCheckpoint(t *testing.T) {
	syncs := syncsOfACheckpoint(t)
	for n := 1; n <= syncs; n++ {
		k, d, _, _ := poisonSetup(t)
		if err := failSyncNumber(k, n, d.Close); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("fsync %d fails inside Close: it returned %v", n, err)
		}
		if err := d.Checkpoint(); !errors.Is(err, ErrClosed) {
			t.Fatalf("a checkpoint after the failed Close returned %v", err)
		}
		if n := k.fs.handles(); n != 0 {
			t.Fatalf("%d handles open after the failed Close", n)
		}
	}
}

func TestDDLWhoseCheckpointFsyncFailsSaysNotDurableAndPoisons(t *testing.T) {
	k := newDisk(256)
	d := k.seeded(t, 50)
	k.fs.FailSyncs(diskName, 1)
	err := d.CreateIndex("users", unique("by_name_code", "name", "code"))
	if !errors.Is(err, ErrNotDurable) || !errors.Is(err, ErrPoisoned) {
		t.Fatalf("CreateIndex whose checkpoint lost its fsync returned %v", err)
	}
	if _, err := d.Table("users"); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("the poisoned database still hands out tables: %v", err)
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close returned %v", err)
	}
}

func TestAnErrorThatIsNotAFailedFsyncDoesNotPoison(t *testing.T) {
	e := newEnv(t, 16)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	fill(t, tb, 0, 30, 10)
	e.src.arm(1, false)
	if err := d.Checkpoint(); !errors.Is(err, errInjected) || errors.Is(err, ErrPoisoned) {
		t.Fatalf("a failed page write during Checkpoint returned %v", err)
	}
	e.src.disarm()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("the checkpoint after a failed page write: %v", err)
	}
	mustCheck(t, d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseOfAPoisonedDatabaseSaysPoisonedEvenWhenAnOlderTableHandleKeptWriting(t *testing.T) {
	k := newDisk(256)
	d := k.seeded(t, 50)
	tb := mustTable(t, d, "users")
	if err := killInsert(d, 50, 60); err != nil {
		t.Fatal(err)
	}
	k.fs.FailSyncs(diskName, 1)
	if err := d.Checkpoint(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Checkpoint with a failing fsync returned %v", err)
	}
	if _, err := d.Table("users"); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("the poisoned database handed out a table: %v", err)
	}
	for i := int64(900); i < 905; i++ {
		if _, err := tb.Insert(nil, killRow(i)); err != nil {
			t.Fatalf("a table handle from before the failure, changing pages in memory: %v", err)
		}
	}
	syncs := k.fs.SyncCount(diskName)
	if err := d.Close(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Close returned %v, want the poison and the fsync failure behind it", err)
	}
	if got := k.fs.SyncCount(diskName); got != syncs {
		t.Fatalf("Close tried %d more fsyncs on a poisoned database", got-syncs)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
	k.fs.Crash(faultfs.KeepNone())
	back := k.open(t)
	mustCheck(t, back)
	wantRows(t, back, killRows(50))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}
