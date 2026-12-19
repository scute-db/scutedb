package db

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestExactlyOneOfSeveralCommitsRacingOnOneTransactionSucceeds(t *testing.T) {
	_, d := txWorld(t)
	defer d.Close()
	const rounds, racers = 2000, 4
	for r := 0; r < rounds; r++ {
		tx := d.Begin()
		var start atomic.Bool
		var ready, won, late atomic.Int32
		var wg sync.WaitGroup
		for g := 0; g < racers; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ready.Add(1)
				for spins := 1; !start.Load(); spins++ {
					if spins%4096 == 0 {
						runtime.Gosched()
					}
				}
				switch err := tx.Commit(); {
				case err == nil:
					won.Add(1)
				case errors.Is(err, ErrTxDone):
					late.Add(1)
				}
			}()
		}
		for ready.Load() < racers {
			runtime.Gosched()
		}
		start.Store(true)
		wg.Wait()
		if won.Load() != 1 || late.Load() != racers-1 {
			t.Fatalf("round %d: %d commits succeeded and %d saw ErrTxDone, want 1 and %d", r, won.Load(), late.Load(), racers-1)
		}
		if err := tx.Commit(); !errors.Is(err, ErrTxDone) {
			t.Fatalf("round %d: a commit after the race: %v", r, err)
		}
	}
}

func TestCommitOnAPoisonedDatabaseReturnsThePoisonAndLeavesTheTransactionOpen(t *testing.T) {
	k, d, _, _ := poisonSetup(t)
	finished := d.Begin()
	if _, err := finished.Insert("users", killRow(8000)); err != nil {
		t.Fatal(err)
	}
	if err := finished.Commit(); err != nil {
		t.Fatalf("a commit before the failed fsync returned %v", err)
	}
	early := d.Begin()
	if _, err := early.Insert("users", killRow(9000)); err != nil {
		t.Fatal(err)
	}
	if err := failSyncNumber(k, 1, d.Checkpoint); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Checkpoint returned %v, want ErrPoisoned", err)
	}
	for try := 1; try <= 2; try++ {
		if err := early.Commit(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("try %d: Commit of a transaction whose insert never reached the disk returned %v, want the poison and the failed fsync behind it", try, err)
		}
	}
	if _, err := early.Insert("users", killRow(9001)); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("an insert through the refused transaction returned %v, want ErrPoisoned and not ErrTxDone", err)
	}
	if err := d.Begin().Commit(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Commit of a transaction begun after the failed fsync returned %v, want ErrPoisoned", err)
	}
	if err := finished.Commit(); !errors.Is(err, ErrTxDone) || errors.Is(err, ErrPoisoned) {
		t.Fatalf("a second Commit of a transaction that committed before the failure returned %v, want only ErrTxDone", err)
	}
	if err := d.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close returned %v", err)
	}
	if err := early.Commit(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Commit after Close returned %v, want ErrClosed", err)
	}
}

func TestCommitOnAClosedOrBrokenDatabaseIsRefusedLikeEveryOtherCall(t *testing.T) {
	_, d := txWorld(t)
	open := d.Begin()
	if _, err := open.Insert("users", user(1, "a", "b", 2)); err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	d.broken = ErrBroken
	d.mu.Unlock()
	if err := open.Commit(); !errors.Is(err, ErrBroken) {
		t.Fatalf("Commit on a broken database returned %v, want ErrBroken", err)
	}
	d.mu.Lock()
	d.broken = nil
	d.mu.Unlock()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := open.Commit(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Commit after a clean Close returned %v, want ErrClosed", err)
	}
	if err := d.Begin().Commit(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Commit of a transaction begun after Close returned %v, want ErrClosed", err)
	}
}
