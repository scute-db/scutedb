package wal

import (
	"errors"
	"runtime"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestAFlushParkedBeforeTheFlusherPicksItUpIsWokenWhenTheLogIsDiscarded(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	const rounds = 40
	refused := 0
	for round := 0; round < rounds; round++ {
		d := faultfs.New()
		l, err := Create(d, logName)
		if err != nil {
			t.Fatalf("round %d: Create: %v", round, err)
		}
		mustAppend(t, l, rec(1, 0, "appended, then discarded or flushed"))
		discarded := make(chan error, 1)
		l.mu.Lock()
		l.onWait = func(LSN) { go func() { discarded <- l.Discard() }() }
		l.mu.Unlock()
		flushed := make(chan error, 1)
		go func() { flushed <- l.FlushAll() }()
		if err := <-discarded; err != nil {
			t.Fatalf("round %d: Discard: %v", round, err)
		}
		var ferr error
		woken := false
		for spin := 0; spin < 1<<20 && !woken; spin++ {
			select {
			case ferr = <-flushed:
				woken = true
			default:
				runtime.Gosched()
			}
		}
		if !woken {
			t.Fatalf("round %d: Discard returned and the flush that was waiting is still parked; nothing will ever wake it", round)
		}
		switch {
		case errors.Is(ferr, ErrClosed):
			refused++
			if got := l.FlushedLSN(); got != HeaderSize {
				t.Fatalf("round %d: the flush was told the log closed, yet the log is durable to %d", round, got)
			}
		case ferr == nil:
			if got := l.FlushedLSN(); got != l.Tail() {
				t.Fatalf("round %d: the flush succeeded with the log durable to %d of %d", round, got, l.Tail())
			}
		default:
			t.Fatalf("round %d: the waiting flush returned %v, want nil or ErrClosed", round, ferr)
		}
		expectNothingPending(t, d, "after the discard")
	}
	if refused == 0 {
		t.Fatalf("in %d rounds the discard never got in before the flusher; the test did not reach the case it is for", rounds)
	}
	t.Logf("the discard got in before the flusher in %d of %d rounds", refused, rounds)
}
