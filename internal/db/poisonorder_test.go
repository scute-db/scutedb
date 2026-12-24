package db

import (
	"errors"
	"runtime"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestACommitThatArrivesWhileACheckpointIsFailingWaitsForItAndReportsThePoison(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 30)
	tx := d.Begin()
	if _, err := tx.Insert("users", killRow(30)); err != nil {
		t.Fatal(err)
	}
	k.fs.FailSyncs(diskName, 1)
	gate := k.fs.GateSync(diskName)
	defer gate.Release()
	ckpt := make(chan error, 1)
	go func() { ckpt <- d.Checkpoint() }()
	<-gate.Waiting()
	commit := make(chan error, 1)
	go func() { commit <- tx.Commit() }()
	gate.Release()
	ckptErr, commitErr := <-ckpt, <-commit
	if !errors.Is(ckptErr, ErrPoisoned) || !errors.Is(ckptErr, pagestore.ErrPoisoned) || !errors.Is(ckptErr, faultfs.ErrSyncFailed) {
		t.Fatalf("the checkpoint whose fsync failed returned %v", ckptErr)
	}
	if !errors.Is(commitErr, ErrPoisoned) || !errors.Is(commitErr, faultfs.ErrSyncFailed) {
		t.Fatalf("a Commit that began while the failing checkpoint held the database returned %v, want the poison that checkpoint left", commitErr)
	}
	if err := tx.Commit(); !errors.Is(err, ErrPoisoned) || errors.Is(err, ErrTxDone) {
		t.Fatalf("the refused transaction is not open any more: a second Commit returned %v", err)
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close returned %v", err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
}

func TestWhenACheckpointAndACommitBothHitTheFailedLogEveryCallReportsTheSameFirstCause(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 30)
	waits := make(chan wal.LSN, 8)
	d.Log().SetWaitHook(func(end wal.LSN) { waits <- end })
	tx := d.Begin()
	if _, err := tx.Insert("users", killRow(30)); err != nil {
		t.Fatal(err)
	}
	k.fs.FailSyncs(LogPath(diskName), 1)
	gate := k.fs.GateSync(LogPath(diskName))
	defer gate.Release()
	commit := make(chan error, 1)
	go func() { commit <- tx.Commit() }()
	<-waits
	<-gate.Waiting()
	ckpt := make(chan error, 1)
	go func() { ckpt <- d.Checkpoint() }()
	for d.mu.TryRLock() {
		d.mu.RUnlock()
		runtime.Gosched()
	}
	gate.Release()
	commitErr, ckptErr := <-commit, <-ckpt
	d.Log().SetWaitHook(nil)
	for what, err := range map[string]error{"the Commit whose log fsync failed": commitErr, "the Checkpoint that queued behind it": ckptErr} {
		if !errors.Is(err, ErrPoisoned) || !errors.Is(err, wal.ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("%s returned %v, want the poison, the log's own poison and the fsync failure", what, err)
		}
	}
	if commitErr.Error() != ckptErr.Error() {
		t.Fatalf("the database was poisoned once, yet two calls name two causes:\n  Commit:     %v\n  Checkpoint: %v", commitErr, ckptErr)
	}
	_, tableErr := d.Table("users")
	later := map[string]error{
		"Table":             tableErr,
		"Checkpoint":        d.Checkpoint(),
		"Check":             d.Check(),
		"a second Commit":   tx.Commit(),
		"a new transaction": d.Begin().Commit(),
	}
	for what, err := range later {
		if err == nil || err.Error() != ckptErr.Error() {
			t.Fatalf("%s after the poisoning returned %v, want the first cause again: %v", what, err, ckptErr)
		}
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Close returned %v", err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
}
