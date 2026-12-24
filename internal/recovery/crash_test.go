package recovery

import (
	"testing"
)

func runCrashSweep(t *testing.T, seeds, steps, crashes int) *stats {
	st := &stats{plans: map[string]int{}}
	for seed := int64(1); seed <= int64(seeds); seed++ {
		w := newWorld(t, seed, 20, st)
		st.runs++
		for c := 0; c < crashes; c++ {
			n := steps/2 + w.rng.Intn(steps)
			for i := 0; i < n; i++ {
				w.step()
			}
			w.check("before the crash")
			w.crash()
		}
		if err := w.s.Close(); err != nil {
			t.Fatalf("seed %d: Close: %v", seed, err)
		}
		w.s, _ = mustOpen(t, w.d, w.frames)
		w.reopen()
		w.check("after a clean Close")
		if err := w.s.Close(); err != nil {
			t.Fatalf("seed %d: Close after the reopen: %v", seed, err)
		}
	}
	return st
}

func TestEveryDurableMiniTransactionSurvivesPowerCutsAtRandomPoints(t *testing.T) {
	seeds, steps, crashes := 20, 200, 4
	if !testing.Short() {
		seeds, steps, crashes = 200, 250, 5
	}
	st := runCrashSweep(t, seeds, steps, crashes)
	t.Logf("%d runs, %d operations, %d crashes (%v), %d inside a checkpoint's data fsync, %d after it but before CKPT_END was durable, %d after a clean Close, %d inside a log flush, %d during restart, %d torn data pages after the cuts, %d page frees; redo: %d images, %d diffs, %d formats, %d skipped, %d pages read; %d unflushed operations lost as allowed",
		st.runs, st.ops, st.crashes, st.plans, st.midCheckpoint, st.midCkptEnd, st.closes, st.midFlush, st.restartCrashes, st.torn, st.frees, st.images, st.diffs, st.formats, st.skipped, st.reads, st.lost)
}
