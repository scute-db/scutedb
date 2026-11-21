package bitmap

import (
	"math"
	"math/rand"
	"testing"
)

func TestAnIteratorOverAnEmptyBitmapIsDoneAtOnce(t *testing.T) {
	it := New().Iterator()
	if v, ok := it.Next(); ok {
		t.Fatalf("Next on empty = %d", v)
	}
	it.Seek(0)
	if v, ok := it.Next(); ok {
		t.Fatalf("Next after Seek(0) on empty = %d", v)
	}
}

func TestIteratorAndSeekMatchASortedModel(t *testing.T) {
	r := rand.New(rand.NewSource(0x5eec))
	keys := []uint64{0, 1, 4, 5, 1<<48 - 1}
	trials := 12
	if testing.Short() {
		trials = 4
	}
	for trial := 0; trial < trials; trial++ {
		b, m := randomSet(r, keys)
		want := m.sorted()
		if got := iterateAll(b); !equalSlices(got, want) {
			t.Fatalf("trial %d: full iteration gave %d values, want %d", trial, len(got), len(want))
		}
		var targets []uint64
		for _, v := range want {
			if r.Intn(40) == 0 {
				targets = append(targets, v, v+1, v-1, v|63, v&^63, v&^0xFFFF, v|0xFFFF)
			}
		}
		for i := 0; i < 200; i++ {
			targets = append(targets, keys[r.Intn(len(keys))]<<16|uint64(r.Intn(65536)))
		}
		targets = append(targets, 0, 2<<16, 3<<16|7, 6<<16, 1<<47, math.MaxUint64)
		it := b.Iterator()
		for n, target := range targets {
			it.Seek(target)
			at := lowerBound(want, target)
			steps := 1 + r.Intn(70)
			for s := 0; s < steps; s++ {
				v, ok := it.Next()
				if at+s >= len(want) {
					if ok {
						t.Fatalf("trial %d target %d (#%d): step %d returned %d past the end", trial, target, n, s, v)
					}
					break
				}
				if !ok || v != want[at+s] {
					t.Fatalf("trial %d target %d (#%d): step %d = (%d, %v), want %d", trial, target, n, s, v, ok, want[at+s])
				}
			}
		}
	}
}

func TestSeekCanMoveBackwardsAndPastTheEnd(t *testing.T) {
	b := New()
	for _, v := range span(2, 10, MaxArray+20) {
		b.Add(v)
	}
	b.Add(7)
	b.Add(9<<16 | 3)
	it := b.Iterator()
	for {
		if _, ok := it.Next(); !ok {
			break
		}
	}
	if _, ok := it.Next(); ok {
		t.Fatalf("an exhausted iterator produced another value")
	}
	it.Seek(0)
	if v, ok := it.Next(); !ok || v != 7 {
		t.Fatalf("Seek(0) after the end then Next = (%d, %v), want 7", v, ok)
	}
	it.Seek(2<<16 | 64)
	if v, ok := it.Next(); !ok || v != 2<<16|64 {
		t.Fatalf("Seek to a word boundary = (%d, %v)", v, ok)
	}
	it.Seek(2<<16 | 5)
	if v, ok := it.Next(); !ok || v != 2<<16|10 {
		t.Fatalf("Seek before the first bit of a bitmap container = (%d, %v)", v, ok)
	}
	it.Seek(2<<16 | (MaxArray + 20))
	if v, ok := it.Next(); !ok || v != 9<<16|3 {
		t.Fatalf("Seek past the last bit of a bitmap container = (%d, %v), want the next container", v, ok)
	}
	it.Seek(9<<16 | 4)
	if v, ok := it.Next(); ok {
		t.Fatalf("Seek past the maximum then Next = %d", v)
	}
	it.Seek(8 << 16)
	if v, ok := it.Next(); !ok || v != 9<<16|3 {
		t.Fatalf("Seek into a gap between containers = (%d, %v)", v, ok)
	}
}

func TestIteratingADenseContainerVisitsEveryBitOfEveryWord(t *testing.T) {
	b := New()
	for _, v := range span(0, 0, 65536) {
		b.Add(v)
	}
	b.Add(1 << 16)
	got := iterateAll(b)
	if len(got) != 65537 {
		t.Fatalf("iterated %d values, want 65537", len(got))
	}
	for i, v := range got[:65536] {
		if v != uint64(i) {
			t.Fatalf("value %d is %d", i, v)
		}
	}
	it := b.Iterator()
	it.Seek(65535)
	if v, ok := it.Next(); !ok || v != 65535 {
		t.Fatalf("Seek(65535) = (%d, %v)", v, ok)
	}
	if v, ok := it.Next(); !ok || v != 1<<16 {
		t.Fatalf("Next after the top bit = (%d, %v)", v, ok)
	}
}
