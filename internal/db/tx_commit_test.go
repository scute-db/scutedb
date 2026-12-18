package db

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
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
