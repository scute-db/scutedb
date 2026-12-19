package faultfs_test

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

func syncAsync(f fileio.File) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f.Sync() }()
	return done
}

func TestAGatedSyncBlocksUntilReleased(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	mustWrite(t, f, 0, []byte("commit"))
	g := d.GateSync("log")
	done := syncAsync(f)
	<-g.Waiting()
	select {
	case err := <-done:
		t.Fatalf("the gated sync returned %v before Release", err)
	default:
	}
	expectBytes(t, "durable while the sync is blocked", durable(t, d, "log"), nil)
	g.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	expectBytes(t, "durable after release", durable(t, d, "log"), []byte("commit"))
	g.Release()
}

func TestAGatedSyncCoversOnlyWritesMadeBeforeItWasCalled(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	mustWrite(t, f, 0, []byte("A"))
	g := d.GateSync("log")
	done := syncAsync(f)
	<-g.Waiting()
	other := mustOpen(t, d, "log")
	mustWrite(t, other, 1, []byte("B"))
	g.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	ops, _ := d.Pending("log")
	if len(ops) != 1 || ops[0].Off != 1 {
		t.Fatalf("pending after the gated sync = %+v; the write made during it must stay pending", ops)
	}
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after the crash", reopenAndRead(t, d, "log"), []byte("A"))
}

func TestOnlyTheNextSyncIsGatedAndOthersPassWhileItBlocks(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	g := d.GateSync("log")
	first := syncAsync(f)
	<-g.Waiting()
	mustWrite(t, f, 0, []byte("x"))
	if err := f.Sync(); err != nil {
		t.Fatalf("a second sync while the first is gated: %v", err)
	}
	expectBytes(t, "durable after the ungated sync", durable(t, d, "log"), []byte("x"))
	mustWrite(t, f, 1, []byte("y"))
	g.Release()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	expectBytes(t, "durable after the gated one finished", durable(t, d, "log"), []byte("x"))
	if got := d.SyncCount("log"); got != 3 {
		t.Fatalf("SyncCount = %d, want 3", got)
	}
}

func TestGatesQueueUpOneSyncEach(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	g1, g2 := d.GateSync("log"), d.GateSync("log")
	first := syncAsync(f)
	<-g1.Waiting()
	select {
	case <-g2.Waiting():
		t.Fatal("the second gate was taken by the first sync")
	default:
	}
	second := syncAsync(f)
	<-g2.Waiting()
	g2.Release()
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	g1.Release()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	mustSync(t, f)
}

func TestAGateReleasedEarlyLetsItsSyncStraightThrough(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	g := d.GateSync("log")
	g.Release()
	mustSync(t, f)
	<-g.Waiting()
}

func TestAGateOnOneFileDoesNotBlockAnother(t *testing.T) {
	d := newSynced(t, "log", "data")
	d.GateSync("log")
	mustSync(t, mustOpen(t, d, "data"))
}

func TestAGatedSyncThatOutlivesACrashReturnsErrCrashedAndPersistsNothing(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	mustWrite(t, f, 0, []byte("x"))
	g := d.GateSync("log")
	done := syncAsync(f)
	<-g.Waiting()
	d.Crash(faultfs.KeepNone())
	g.Release()
	if err := <-done; !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("a sync blocked across a crash gave %v, want ErrCrashed", err)
	}
	expectBytes(t, "after the crash", reopenAndRead(t, d, "log"), nil)
}

func TestAGatedSyncThatOutlivesARestartReturnsErrClosedAndLeavesItsWritesPending(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	mustWrite(t, f, 0, []byte("x"))
	g := d.GateSync("log")
	done := syncAsync(f)
	<-g.Waiting()
	d.Restart()
	g.Release()
	if err := <-done; !errors.Is(err, faultfs.ErrClosed) {
		t.Fatalf("a sync blocked across a restart gave %v, want ErrClosed", err)
	}
	if ops, _ := d.Pending("log"); len(ops) != 1 {
		t.Fatalf("pending after the killed sync = %+v, want the write still pending", ops)
	}
}

func TestAGatedSyncCanAlsoFail(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	mustWrite(t, f, 0, []byte("x"))
	d.FailSyncs("log", 1)
	g := d.GateSync("log")
	done := syncAsync(f)
	<-g.Waiting()
	g.Release()
	if err := <-done; !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("a failing gated sync gave %v", err)
	}
	expectBytes(t, "durable", durable(t, d, "log"), nil)
	expectBytes(t, "cache", readAll(t, f), []byte("x"))
}

func TestAGatedSyncDoesNotPersistWritesThatArrivedAfterAnotherSyncFinished(t *testing.T) {
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	mustWrite(t, f, 0, []byte("A"))
	g := d.GateSync("log")
	first := syncAsync(f)
	<-g.Waiting()
	mustWrite(t, f, 1, []byte("B"))
	mustSync(t, f)
	mustWrite(t, f, 2, []byte("C"))
	g.Release()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after the crash", reopenAndRead(t, d, "log"), []byte("AB"))
}

func TestGroupCommitShapeBlockTheFirstFsyncThenOneMoreCoversEveryWaiter(t *testing.T) {
	const writers = 8
	d := newSynced(t, "log")
	f := mustOpen(t, d, "log")
	before := d.SyncCount("log")
	mustWrite(t, f, 0, []byte{0})
	g := d.GateSync("log")
	leader := syncAsync(f)
	<-g.Waiting()
	wrote := make(chan struct{}, writers)
	for i := 1; i <= writers; i++ {
		go func(i int) {
			if _, err := f.WriteAt([]byte{byte(i)}, int64(i)); err != nil {
				t.Error(err)
			}
			wrote <- struct{}{}
		}(i)
	}
	for i := 0; i < writers; i++ {
		<-wrote
	}
	g.Release()
	if err := <-leader; err != nil {
		t.Fatal(err)
	}
	mustSync(t, f)
	if got := d.SyncCount("log") - before; got != 2 {
		t.Fatalf("%d fsyncs for %d writers, want exactly 2", got, writers+1)
	}
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after the crash", reopenAndRead(t, d, "log"), []byte{0, 1, 2, 3, 4, 5, 6, 7, 8})
}

func TestAQueuedGateOutlivesAPowerCutAndAProcessKill(t *testing.T) {
	d := newSynced(t, "log")
	first, second := d.GateSync("log"), d.GateSync("log")
	d.Crash(faultfs.KeepNone())
	f := mustOpen(t, d, "log")
	done := syncAsync(f)
	select {
	case err := <-done:
		t.Fatalf("the first sync after a power cut returned %v without stopping at the gate armed before the cut", err)
	case <-first.Waiting():
	}
	first.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	d.Restart()
	f = mustOpen(t, d, "log")
	done = syncAsync(f)
	select {
	case err := <-done:
		t.Fatalf("the first sync after a process kill returned %v without stopping at the gate armed before the kill", err)
	case <-second.Waiting():
	}
	second.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	mustSync(t, f)
}
