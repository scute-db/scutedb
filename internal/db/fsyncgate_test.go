package db

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func afterAFailedLogFsyncAndAClose(t *testing.T) *disk {
	t.Helper()
	k := newDisk(64)
	d := k.create(t)
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	if err := killInsert(d, 0, 20); err != nil {
		t.Fatal(err)
	}
	k.fs.FailSyncs(LogPath(diskName), 1)
	if err := killInsert(d, 20, 25); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("a commit whose log fsync failed returned %v, want ErrPoisoned", err)
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("closing the poisoned database returned %v, want ErrPoisoned", err)
	}
	return k
}

func expectRows(t *testing.T, d *DB, from, to int64) {
	t.Helper()
	tb := mustTable(t, d, "users")
	missing := 0
	for i := from; i < to; i++ {
		if _, err := tb.Get(nil, pk(i)); err != nil {
			missing++
		}
	}
	if missing != 0 {
		t.Fatalf("%d of the %d rows whose Commit returned nil are gone", missing, to-from)
	}
}

func TestRowsCommittedAfterReopeningFromAFailedLogFsyncSurviveALaterPowerCut(t *testing.T) {
	k := afterAFailedLogFsyncAndAClose(t)
	d := k.open(t)
	mustCheck(t, d)
	if err := killInsert(d, 100, 130); err != nil {
		t.Fatalf("the reopened database refused a commit: %v", err)
	}
	if err := killInsert(d, 130, 160); err != nil {
		t.Fatalf("the reopened database refused a second commit: %v", err)
	}
	k.fs.Crash(faultfs.KeepAll())
	d.Close()
	back := k.open(t)
	defer back.Close()
	if err := back.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	expectRows(t, back, 0, 20)
	expectRows(t, back, 100, 160)
	mustCheck(t, back)
}

func TestACheckpointAfterReopeningFromAFailedLogFsyncDoesNotLeaveAFileThatAPowerCutMakesUnopenable(t *testing.T) {
	k := afterAFailedLogFsyncAndAClose(t)
	d := k.open(t)
	if err := killInsert(d, 100, 130); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("the reopened database refused a checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("the reopened database did not close cleanly: %v", err)
	}
	k.fs.Crash(faultfs.KeepAll())
	back, err := OpenWith(diskName, k.opts)
	if err != nil {
		t.Fatalf("a database that was checkpointed and closed cleanly does not open after a power cut: %v", err)
	}
	defer back.Close()
	expectRows(t, back, 0, 20)
	expectRows(t, back, 100, 130)
	mustCheck(t, back)
}

func TestRowsCommittedAfterAKillThatFollowedAFailedLogFsyncSurviveALaterPowerCut(t *testing.T) {
	k := newDisk(64)
	d := k.seeded(t, 20)
	k.fs.FailSyncs(LogPath(diskName), 1)
	if err := killInsert(d, 20, 25); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("a commit whose log fsync failed returned %v, want ErrPoisoned", err)
	}
	k.fs.Restart()
	d.Close()
	again := k.open(t)
	if err := killInsert(again, 100, 140); err != nil {
		t.Fatalf("the reopened database refused a commit: %v", err)
	}
	k.fs.Crash(faultfs.KeepAll())
	again.Close()
	back := k.open(t)
	defer back.Close()
	expectRows(t, back, 0, 20)
	expectRows(t, back, 100, 140)
	mustCheck(t, back)
}

func TestRowsCommittedAfterRetryingAnOpenWhoseLogFsyncFailedSurviveALaterPowerCut(t *testing.T) {
	for nth := 1; nth <= 2; nth++ {
		k := newDisk(64)
		d := k.seeded(t, 20)
		if err := killInsert(d, 20, 40); err != nil {
			t.Fatal(err)
		}
		k.fs.Restart()
		d.Close()
		opened := make(chan error, 1)
		open := func() {
			again, err := OpenWith(diskName, k.opts)
			if err == nil {
				again.Close()
			}
			opened <- err
		}
		if nth == 1 {
			k.fs.FailSyncs(LogPath(diskName), 1)
			go open()
		} else {
			gate := k.fs.GateSync(LogPath(diskName))
			go open()
			<-gate.Waiting()
			k.fs.FailSyncs(LogPath(diskName), 1)
			gate.Release()
		}
		if err := <-opened; !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("an Open whose log fsync %d fails returned %v", nth, err)
		}
		again := k.open(t)
		if err := killInsert(again, 100, 140); err != nil {
			t.Fatalf("after log fsync %d of an Open failed, the next Open gave a database that refused a commit: %v", nth, err)
		}
		k.fs.Crash(faultfs.KeepAll())
		again.Close()
		back, err := OpenWith(diskName, k.opts)
		if err != nil {
			t.Fatalf("after log fsync %d of an Open failed, a retry and a power cut, the database does not open: %v", nth, err)
		}
		expectRows(t, back, 0, 40)
		expectRows(t, back, 100, 140)
		mustCheck(t, back)
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
