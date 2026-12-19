package bitmap

import (
	"math/rand"
	"testing"
)

func TestRandomAddsAndRemovesMatchAMapAsContainersCrossTheThresholdBothWays(t *testing.T) {
	r := rand.New(rand.NewSource(0x11c0))
	keys := []uint64{0, 1 << 20, 1<<48 - 1}
	const window, offset = 4700, 65536 - 2000
	low := func() uint64 { return uint64(uint16(offset + r.Intn(window))) }
	b, m := New(), model{}
	toBitmap, toArray := 0, 0
	phases, steps := 10, 40000
	if testing.Short() {
		phases = 4
	}
	for phase := 0; phase < phases; phase++ {
		addPercent := 95
		if phase%2 == 1 {
			addPercent = 5
		}
		for step := 0; step < steps; step++ {
			key := keys[r.Intn(len(keys))]
			v := key<<16 | low()
			before := kindOf(b, key)
			if r.Intn(100) < addPercent {
				if got, want := b.Add(v), !m[v]; got != want {
					t.Fatalf("phase %d step %d: Add(%d) = %v, model says %v", phase, step, v, got, want)
				}
				m[v] = true
			} else {
				if got, want := b.Remove(v), m[v]; got != want {
					t.Fatalf("phase %d step %d: Remove(%d) = %v, model says %v", phase, step, v, got, want)
				}
				delete(m, v)
			}
			after := kindOf(b, key)
			switch {
			case before == 1 && after == 2:
				toBitmap++
			case before == 2 && after == 1:
				toArray++
			}
			i, _ := b.find(key)
			if after != 0 {
				c := &b.cs[i]
				if (c.card() > MaxArray) != (c.words != nil) {
					t.Fatalf("phase %d step %d: container of %d values has the wrong kind", phase, step, c.card())
				}
			}
			probe := keys[r.Intn(len(keys))]<<16 | low()
			if b.Contains(probe) != m[probe] {
				t.Fatalf("phase %d step %d: Contains(%d) = %v, model says %v", phase, step, probe, !m[probe], m[probe])
			}
			if step%5000 == 0 && b.Cardinality() != uint64(len(m)) {
				t.Fatalf("phase %d step %d: Cardinality %d, model %d", phase, step, b.Cardinality(), len(m))
			}
		}
		assertMatches(t, b, m)
	}
	if toBitmap < len(keys) || toArray < len(keys) {
		t.Fatalf("containers switched array->bitmap %d times and bitmap->array %d times; the test did not exercise both directions for every key", toBitmap, toArray)
	}
	t.Logf("kind switches: %d array->bitmap, %d bitmap->array", toBitmap, toArray)
}

func TestRandomOperationsIncludingSetOperationsMatchAMap(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	keys := []uint64{0, 2, 3}
	a, ma := New(), model{}
	o, mo := New(), model{}
	rounds := 400
	if testing.Short() {
		rounds = 150
	}
	for round := 0; round < rounds; round++ {
		target, tm := a, ma
		if r.Intn(2) == 0 {
			target, tm = o, mo
		}
		key := keys[r.Intn(len(keys))]
		start := r.Intn(65536)
		n := 1 + r.Intn(3000)
		stride := 1 + r.Intn(3)
		switch r.Intn(6) {
		case 0, 1:
			for i := 0; i < n; i++ {
				v := key<<16 | uint64(uint16(start+i*stride))
				target.Add(v)
				tm[v] = true
			}
		case 2:
			for i := 0; i < n; i++ {
				v := key<<16 | uint64(uint16(start+i*stride))
				target.Remove(v)
				delete(tm, v)
			}
		case 3:
			a.AndWith(o)
			ma = ma.and(mo)
		case 4:
			a.OrWith(o)
			ma = ma.or(mo)
		case 5:
			a.AndNotWith(o)
			ma = ma.andNot(mo)
		}
		if round%25 == 0 {
			assertMatches(t, a, ma)
			assertMatches(t, o, mo)
		}
	}
	assertMatches(t, a, ma)
	assertMatches(t, o, mo)
}
