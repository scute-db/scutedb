package faultfs_test

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestAFailedSyncDropsItsWritesFromTheDiskButNotFromTheCache(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("old"))
	mustSync(t, f)
	mustWrite(t, f, 0, []byte("new"))
	d.FailSyncs("a", 1)
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("the injected sync gave %v, want ErrSyncFailed", err)
	}
	expectBytes(t, "the cache after a failed sync", readAll(t, f), []byte("new"))
	expectBytes(t, "the disk after a failed sync", durable(t, d, "a"), []byte("old"))
	if ops, _ := d.Pending("a"); len(ops) != 0 {
		t.Fatalf("the failed sync's writes are still pending: %+v; fsyncgate marks them clean", ops)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("the retry gave %v; the error is reported once and the retry succeeds", err)
	}
	expectBytes(t, "the disk after the retry", durable(t, d, "a"), []byte("old"))
	expectBytes(t, "the cache after the retry", readAll(t, f), []byte("new"))
	d.Crash(faultfs.KeepAll())
	expectBytes(t, "after a power cut", reopenAndRead(t, d, "a"), []byte("old"))
	if got := d.SyncCount("a"); got != 4 {
		t.Fatalf("SyncCount = %d, want 4: setup, old, the failed sync, the retry", got)
	}
}

func TestFailSyncsFailsExactlyTheNextNSyncsOfThatFileOnly(t *testing.T) {
	d := newSynced(t, "a", "b")
	a, b := mustOpen(t, d, "a"), mustOpen(t, d, "b")
	d.FailSyncs("a", 2)
	if err := b.Sync(); err != nil {
		t.Fatalf("a sync of another file failed: %v", err)
	}
	if err := a.Datasync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Datasync 1 gave %v, want ErrSyncFailed", err)
	}
	if err := a.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("sync 2 gave %v, want ErrSyncFailed", err)
	}
	if err := a.Sync(); err != nil {
		t.Fatalf("sync 3 gave %v, want success", err)
	}
}

func TestFailSyncsWithZeroOrLessClearsTheFailures(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	d.FailSyncs("a", 3)
	d.FailSyncs("a", 0)
	mustSync(t, f)
	d.FailSyncs("a", 1)
	d.FailSyncs("a", -4)
	mustSync(t, f)
}

func TestFailSyncsCanBeArmedBeforeTheFileExists(t *testing.T) {
	d := faultfs.New()
	d.FailSyncs("later", 1)
	f := mustCreate(t, d, "later")
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("a failure armed before Create gave %v", err)
	}
}

func TestAFailedSyncStillKeepsWhatTheOSHadAlreadyEvicted(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("aa"))
	mustWrite(t, f, 2, []byte("bb"))
	if err := d.Evict("a", 0); err != nil {
		t.Fatal(err)
	}
	d.FailSyncs("a", 1)
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepAll())
	expectBytes(t, "after evict, failed sync, crash", reopenAndRead(t, d, "a"), []byte("aa"))
}

func TestWritesAfterAFailedSyncCanStillBeMadeDurable(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("lost"))
	d.FailSyncs("a", 1)
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatal(err)
	}
	mustWrite(t, f, 4, []byte("kept"))
	mustSync(t, f)
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after a failed sync then a good one", reopenAndRead(t, d, "a"), []byte("\x00\x00\x00\x00kept"))
}

func TestFailSyncsSetsTheCountRatherThanAddingToIt(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	d.FailSyncs("a", 2)
	d.FailSyncs("a", 1)
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("sync 1 gave %v, want ErrSyncFailed", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync 2 gave %v; FailSyncs(a, 1) after FailSyncs(a, 2) arms exactly one failure", err)
	}
}

func TestArmedSyncFailuresOutliveAPowerCutAndAProcessKill(t *testing.T) {
	d := newSynced(t, "a")
	d.FailSyncs("a", 3)
	d.Crash(faultfs.KeepNone())
	f := mustOpen(t, d, "a")
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("the first sync after a power cut gave %v; a failure armed before the cut must still fire", err)
	}
	d.Restart()
	f = mustOpen(t, d, "a")
	if err := f.Datasync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("the first sync after a process kill gave %v; a failure armed before the kill must still fire", err)
	}
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("the third armed failure gave %v, want ErrSyncFailed", err)
	}
	mustSync(t, f)
}
