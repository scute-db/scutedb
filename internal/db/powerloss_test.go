package db

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

func TestRowsCommittedButNeverCheckpointedSurviveAPowerCutThatKeepsNoUnsyncedWrite(t *testing.T) {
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
		committed := state(t, d)
		if committed == atCheckpoint {
			t.Fatalf("%d frames: the late work changed nothing", frames)
		}
		if got, tail := d.Log().FlushedLSN(), d.Log().Tail(); got != tail {
			t.Fatalf("%d frames: after Commit the log is durable to %d, its tail is %d", frames, got, tail)
		}
		if len(k.pending(t)) == 0 {
			t.Fatalf("%d frames: 500 inserts left no unsynced write in the cache", frames)
		}
		if bytes.Equal(k.cache(t), k.onDisk(t)) {
			t.Fatalf("%d frames: the cache and the disk hold the same data file, so nothing of it is waiting to be lost", frames)
		}
		if n := len(k.pendingLog(t)); n != 0 {
			t.Fatalf("%d frames: %d log writes are still unsynced after Commit returned", frames, n)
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
		if got := state(t, back); got != committed {
			t.Fatalf("%d frames: after the power cut the database does not hold every committed change:\n%s\nwant\n%s", frames, got, committed)
		}
		wantRows(t, back, killLateRows(killPlan{before: 300, after: 500}))
		if rep := back.Recovery(); rep.MTRs == 0 || rep.Images == 0 {
			t.Fatalf("%d frames: the committed rows came back, yet restart says it replayed nothing: %+v", frames, rep)
		}
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRowsThatWereNeverCommittedAreGoneAfterAPowerCutWhenNothingForcedTheLogOut(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 300)
	atCheckpoint := state(t, d)
	flushed := d.Log().FlushedLSN()
	tx := d.Begin()
	for i := int64(300); i < 800; i++ {
		if _, err := tx.Insert("users", killRow(i)); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(selectAll(t, d.Begin(), exec.Query{})); got != 800 {
		t.Fatalf("before the power cut a scan read %d rows, want 800: every write returned nil", got)
	}
	if st := d.Pool().Stats(); st.Evictions != 0 {
		t.Fatalf("a 2048-frame pool evicted %d pages, so the log may have been forced out", st.Evictions)
	}
	if got := d.Log().FlushedLSN(); got != flushed {
		t.Fatalf("nothing committed, yet the durable end of the log moved from %d to %d", flushed, got)
	}
	if d.Log().Tail() == flushed {
		t.Fatal("500 inserts appended nothing to the log")
	}
	k.fs.Crash(faultfs.KeepNone())
	if err := tx.Commit(); err == nil {
		t.Fatal("a commit after the power cut reported success")
	}
	if err := d.Close(); err == nil {
		t.Fatal("closing a database whose disk lost power reported success")
	}
	back := k.open(t)
	mustCheck(t, back)
	if got := state(t, back); got != atCheckpoint {
		t.Fatalf("rows that were never committed came back after the power cut:\n%s\nwant\n%s", got, atCheckpoint)
	}
	wantRows(t, back, killRows(300))
	if err := back.Close(); err != nil {
		t.Fatal(err)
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

func TestCheckpointedAndCommittedRowsSurviveEveryCrashPlan(t *testing.T) {
	plans := crashPlans()
	for _, late := range []bool{false, true} {
		for name, plan := range plans {
			k := newDisk(2048)
			d := k.seeded(t, 60)
			want, rows := state(t, d), killRows(60)
			if late {
				if _, err := killLateWork(d, killPlan{before: 60, after: 50}); err != nil {
					t.Fatal(err)
				}
				if len(k.pending(t)) == 0 {
					t.Fatalf("%s: the late work left nothing unsynced for the plan to choose from", name)
				}
				want, rows = state(t, d), killLateRows(killPlan{before: 60, after: 50})
			}
			k.fs.Crash(plan)
			back := k.open(t)
			if err := back.Check(); err != nil {
				t.Fatalf("%s (late work %v): check after the power cut: %v", name, late, err)
			}
			if got := state(t, back); got != want {
				t.Fatalf("%s (late work %v): the database does not hold exactly what was checkpointed and committed", name, late)
			}
			wantRows(t, back, rows)
			if err := back.store.Verify(); err != nil {
				t.Fatalf("%s (late work %v): a page on the disk is still damaged after restart: %v", name, late, err)
			}
			if err := back.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestAKillLosesNothingTheCacheHoldsAndRedoBringsBackEveryCommittedRow(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 150)
	atCheckpoint := state(t, d)
	if _, err := killLateWork(d, killPlan{before: 150, after: 400}); err != nil {
		t.Fatal(err)
	}
	committed := state(t, d)
	if committed == atCheckpoint {
		t.Fatal("the late work changed nothing")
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
	if got := state(t, back); got != committed {
		t.Fatalf("after a kill the database does not hold every committed change:\n%s\nwant\n%s", got, committed)
	}
	wantRows(t, back, killLateRows(killPlan{before: 150, after: 400}))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestANewDatabaseAndItsNameSurviveAPowerCutRightAfterCreate(t *testing.T) {
	k := newDisk(64)
	d := k.create(t)
	if fmt.Sprint(k.fs.dirs) != "[. .]" {
		t.Fatalf("Create synced the directories %v, want the one holding %s once for the data file and once for the log", k.fs.dirs, diskName)
	}
	if fmt.Sprint(k.fs.created) != fmt.Sprint([]string{diskName, LogPath(diskName)}) || len(k.fs.opened) != 0 {
		t.Fatalf("Create made %v and opened %v through the file system", k.fs.created, k.fs.opened)
	}
	k.fs.Crash(faultfs.KeepNone())
	if err := d.Close(); err == nil {
		t.Fatal("close after the power cut reported success")
	}
	back := k.open(t)
	if len(k.fs.dirs) != 3 || k.fs.dirs[2] != "." {
		t.Fatalf("Open synced the directories %v", k.fs.dirs[2:])
	}
	if fmt.Sprint(k.fs.opened) != fmt.Sprint([]string{diskName, LogPath(diskName)}) || len(k.fs.created) != 2 {
		t.Fatalf("Open made %v and opened %v through the file system", k.fs.created[2:], k.fs.opened)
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

func TestATableCreatedByDDLAndTheRowsCommittedAfterItSurviveAPowerCutWithoutAnExplicitCheckpoint(t *testing.T) {
	k := newDisk(64)
	d := k.create(t)
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	empty := state(t, d)
	if err := killInsert(d, 0, 90); err != nil {
		t.Fatal(err)
	}
	want := state(t, d)
	if want == empty {
		t.Fatal("90 inserts changed nothing")
	}
	k.fs.Crash(faultfs.RandomPlan(7))
	back := k.open(t)
	mustCheck(t, back)
	if got := state(t, back); got != want {
		t.Fatalf("after the power cut:\n%s\nwant the table, its indexes and the 90 committed rows:\n%s", got, want)
	}
	wantRows(t, back, killRows(90))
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
	if fmt.Sprint(pfs.parents) != fmt.Sprint([]string{"sub/" + diskName, "sub/" + diskName, "sub/" + diskName}) || len(inner.dirs) != 0 {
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
	if fmt.Sprint(plain.dirs) != "[sub sub]" {
		t.Fatalf("a plain file system was asked to sync %v, want the directory sub for the data file and for the log", plain.dirs)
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

func TestATornPageInsideADatabaseFileIsRepairedFromTheLogAndNeverReturnsWrongRows(t *testing.T) {
	const rows = 120
	plan := killPlan{before: rows, after: 120}
	probe := newDisk(2048)
	d := probe.seeded(t, rows)
	checkpointed := int(d.store.Durable().NextPage) * page.Size
	if _, err := killLateWork(d, plan); err != nil {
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

	repaired, wholeOld, wholeNew, images := 0, 0, 0, 0
	for vi := 0; vi < len(victims); vi += 1 + len(victims)/9 {
		for sectors := 1; sectors < page.Size/faultfs.SectorSize; sectors++ {
			k := newDisk(2048)
			d := k.seeded(t, rows)
			before := k.onDisk(t)
			if _, err := killLateWork(d, plan); err != nil {
				t.Fatal(err)
			}
			committed := state(t, d)
			gate := k.fs.GateSync(diskName)
			done := make(chan error, 1)
			go func() { done <- d.Checkpoint() }()
			<-gate.Waiting()
			c := tornCase{op: victims[vi], sectors: sectors}
			id, torn, fresh := tornPage(t, k, before, c)
			k.fs.Crash(faultfs.CrashPlan{
				Keep: func(name string, op int) bool { return name == diskName && op == c.op },
				Tear: func(string, int) int { return c.sectors },
			})
			gate.Release()
			if err := <-done; !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrCrashed) {
				t.Fatalf("page %d, %d sectors: the checkpoint cut short by the power failure returned %v", id, sectors, err)
			}
			if err := d.Close(); err == nil {
				t.Fatalf("page %d, %d sectors: Close after the power failure returned nil", id, sectors)
			}
			what := fmt.Sprintf("page %d torn after %d sectors", id, sectors)
			if torn {
				raw := k.onDisk(t)
				if err := page.Page(raw[id*page.Size : (id+1)*page.Size]).Verify(); !errors.Is(err, page.ErrChecksum) {
					t.Fatalf("%s: before restart the page on the disk verifies with %v, want a checksum error", what, err)
				}
			}
			back, err := OpenWith(diskName, k.opts)
			if err != nil {
				t.Fatalf("%s: the log holds a full image of the page, yet the database does not open: %v", what, err)
			}
			if err := back.Check(); err != nil {
				t.Fatalf("%s: check after restart: %v", what, err)
			}
			if got := state(t, back); got != committed {
				t.Fatalf("%s: after restart the database does not hold every committed change:\n%s", what, got)
			}
			wantRows(t, back, killLateRows(plan))
			if err := back.store.Verify(); err != nil {
				t.Fatalf("%s: after restart a page on the disk still fails: %v", what, err)
			}
			if rep := back.Recovery(); rep.Reads != 0 {
				t.Fatalf("%s: redo read %d pages from the disk; every page's first record is an image or an allocation", what, rep.Reads)
			} else {
				images += rep.Images
			}
			switch {
			case torn:
				repaired++
			case fresh:
				wholeNew++
			default:
				wholeOld++
			}
			if err := back.Close(); err != nil {
				t.Fatal(err)
			}
			if n := k.fs.handles(); n != 0 {
				t.Fatalf("%s: %d handles open at the end", what, n)
			}
		}
	}
	if repaired < 20 {
		t.Fatalf("only %d of the power cuts left a torn page for restart to repair", repaired)
	}
	t.Logf("%d torn pages repaired from full-page images in the log (%d images installed in all), %d tears that left the old page whole, %d the new page whole; every restart held every committed row", repaired, images, wholeOld, wholeNew)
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

func settled(t *testing.T, k *disk, what, pre, post string) {
	t.Helper()
	back, err := OpenWith(diskName, k.opts)
	if err != nil {
		t.Fatalf("%s: the database does not open: %v", what, err)
	}
	defer back.s.Discard()
	if err := back.Check(); err != nil {
		t.Fatalf("%s: check: %v", what, err)
	}
	if got := state(t, back); got != post {
		if got == pre {
			t.Fatalf("%s: the database fell back to the checkpoint before the failed one and lost the committed late work", what)
		}
		t.Fatalf("%s: the database does not hold exactly the committed work:\n%s", what, got)
	}
	if err := back.store.Verify(); err != nil {
		t.Fatalf("%s: a page on the disk fails after restart: %v", what, err)
	}
}

func TestAFailedFsyncDuringCheckpointPoisonsTheDatabase(t *testing.T) {
	syncs := syncsOfACheckpoint(t)
	if syncs != 6 {
		t.Fatalf("a checkpoint with free pages made %d fsyncs of the data file, the test expects 6: three to write the pages and the free list, three more to put its own restart point on the disk", syncs)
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
		settled(t, k, what+", then a kill and a reopen", pre, post)
		k.fs.Crash(faultfs.KeepNone())
		settled(t, k, what+", then a kill, a reopen and a power cut", pre, post)

		k, d, pre, post = poisonSetup(t)
		if err := failSyncNumber(k, n, d.Checkpoint); !errors.Is(err, ErrPoisoned) {
			t.Fatal(err)
		}
		if err := d.Close(); !errors.Is(err, ErrPoisoned) {
			t.Fatalf("%s: Close returned %v", what, err)
		}
		k.fs.Crash(faultfs.RandomPlan(int64(n)))
		settled(t, k, what+", then a power cut that keeps a random half of the unsynced writes", pre, post)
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
	wantRows(t, back, killRows(60))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}
