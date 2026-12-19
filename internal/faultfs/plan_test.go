package faultfs_test

import (
	"math"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestTheFixedPlansAnswerAsNamed(t *testing.T) {
	none, all, prefix := faultfs.KeepNone(), faultfs.KeepAll(), faultfs.KeepPrefix(3)
	for i := 0; i < 10; i++ {
		if none.Keep("f", i) || !all.Keep("f", i) || prefix.Keep("g", i) != (i < 3) {
			t.Fatalf("op %d: KeepNone=%v KeepAll=%v KeepPrefix(3)=%v", i, none.Keep("f", i), all.Keep("f", i), prefix.Keep("g", i))
		}
	}
	if none.Tear != nil || all.Tear != nil || prefix.Tear != nil {
		t.Fatal("the fixed plans must not tear")
	}
}

func TestRandomPlanIsAPureFunctionOfSeedFileAndOp(t *testing.T) {
	p, q := faultfs.RandomPlan(7), faultfs.RandomPlan(7)
	other := faultfs.RandomPlan(8)
	kept, torn, differs, fileDiffers := 0, 0, 0, 0
	const n = 2000
	for i := n - 1; i >= 0; i-- {
		k := p.Keep("data", i)
		if k != q.Keep("data", i) || p.Tear("data", i) != q.Tear("data", i) {
			t.Fatalf("op %d: two plans from one seed disagree", i)
		}
		if k != p.Keep("data", i) {
			t.Fatalf("op %d: the plan changed its answer when asked again", i)
		}
		if k {
			kept++
		}
		if k != other.Keep("data", i) {
			differs++
		}
		if k != p.Keep("log", i) {
			fileDiffers++
		}
		switch s := p.Tear("data", i); {
		case s == math.MaxInt:
		case s >= 0 && s < 8:
			torn++
		default:
			t.Fatalf("op %d: Tear gave %d, want 0..7 or MaxInt", i, s)
		}
	}
	if kept < n*2/5 || kept > n*3/5 {
		t.Errorf("seed 7 kept %d of %d ops; the plan should keep about half", kept, n)
	}
	if torn < n/8 || torn > n*3/8 {
		t.Errorf("seed 7 tore %d of %d ops; the plan should tear about a quarter", torn, n)
	}
	if differs < n/4 || fileDiffers < n/4 {
		t.Errorf("another seed differed on %d ops and another file on %d of %d; the plan ignores its inputs", differs, fileDiffers, n)
	}
}

func TestRandomPlanAsksForEveryTearFromZeroToSevenAndTearsSomeKeptWrites(t *testing.T) {
	p := faultfs.RandomPlan(7)
	seen := map[int]int{}
	keptAndTorn := 0
	const n = 2000
	for i := 0; i < n; i++ {
		s := p.Tear("data", i)
		if s == math.MaxInt {
			continue
		}
		seen[s]++
		if p.Keep("data", i) {
			keptAndTorn++
		}
	}
	for s := 0; s < 8; s++ {
		if seen[s] == 0 {
			t.Errorf("seed 7 never asked for a tear of %d sectors in %d ops", s, n)
		}
	}
	if keptAndTorn < n/16 {
		t.Errorf("seed 7 tore only %d kept ops of %d; whether an op is kept and whether it is torn must be independent", keptAndTorn, n)
	}
}
