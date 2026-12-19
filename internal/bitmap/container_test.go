package bitmap

import "testing"

func TestEqualNoticesADifferenceAtEitherEndOfAContainer(t *testing.T) {
	denseWith := func(extra uint64) *Bitmap {
		b := of(span(0, 10, 4200)...)
		b.Add(extra)
		return b
	}
	cases := []struct {
		name string
		a, b *Bitmap
		kind int
	}{
		{"bitmaps that differ only in word 0", denseWith(1), denseWith(2), 2},
		{"bitmaps that differ only in the last word", denseWith(65534), denseWith(65535), 2},
		{"arrays that differ only in the first value", of(1, 5, 9), of(2, 5, 9), 1},
		{"arrays that differ only in the last value", of(1, 5, 9), of(1, 5, 8), 1},
	}
	for _, c := range cases {
		if kindOf(c.a, 0) != c.kind || kindOf(c.b, 0) != c.kind || c.a.Cardinality() != c.b.Cardinality() {
			t.Fatalf("%s: both sides must be kind %d with the same count", c.name, c.kind)
		}
		if c.a.Equal(c.b) || c.b.Equal(c.a) {
			t.Fatalf("%s: Equal reported true", c.name)
		}
	}
}

func TestSwitchingShapeAtTheThresholdAllocatesTheNewShapeOnlyOnce(t *testing.T) {
	b := of(span(0, 0, MaxArray+1)...)
	edge := uint64(MaxArray)
	b.Remove(edge)
	if kindOf(b, 0) != 1 {
		t.Fatalf("Remove down to %d values did not make an array", MaxArray)
	}
	b.Add(edge)
	if kindOf(b, 0) != 2 {
		t.Fatalf("Add up to %d values did not make a bitmap", MaxArray+1)
	}
	allocs := testing.AllocsPerRun(50, func() {
		b.Remove(edge)
		b.Add(edge)
	})
	if allocs > 2 {
		t.Fatalf("a Remove and an Add across the threshold made %.0f allocations, want 2 (one array, one bitmap)", allocs)
	}
	assertMatches(t, b, toModel(span(0, 0, MaxArray+1)))
}
