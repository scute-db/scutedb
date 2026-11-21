package bitmap

import (
	"math"
	"testing"
)

func TestANewBitmapAndTheZeroValueAreBothEmpty(t *testing.T) {
	var zero Bitmap
	for _, b := range []*Bitmap{New(), &zero} {
		assertMatches(t, b, model{})
		if b.Contains(0) || b.Contains(math.MaxUint64) {
			t.Fatalf("an empty bitmap claims to contain a value")
		}
		if b.Remove(7) {
			t.Fatalf("Remove on an empty bitmap reported a removal")
		}
		if got := len(b.Encode()); got != headerBytes {
			t.Fatalf("empty encoding is %d bytes, want %d", got, headerBytes)
		}
	}
}

func TestAddAndRemoveReportWhetherTheyChangedAnything(t *testing.T) {
	b := New()
	if !b.Add(42) {
		t.Fatalf("first Add(42) reported no change")
	}
	if b.Add(42) {
		t.Fatalf("second Add(42) reported a change")
	}
	if !b.Contains(42) || b.Contains(41) || b.Contains(43) {
		t.Fatalf("Contains is wrong around 42")
	}
	if b.Remove(41) {
		t.Fatalf("Remove(41) reported a removal of an absent value")
	}
	if !b.Remove(42) {
		t.Fatalf("Remove(42) reported nothing removed")
	}
	if b.Remove(42) {
		t.Fatalf("second Remove(42) reported a removal")
	}
	assertMatches(t, b, model{})
}

func TestValuesAtTheExtremesOfUint64RoundTrip(t *testing.T) {
	edges := []uint64{
		0, 1, 0xFFFF, 0x10000, 0x10001, 1 << 32, 1<<48 - 1, 1 << 48,
		1 << 63, math.MaxUint64 - 0xFFFF, math.MaxUint64 - 1, math.MaxUint64,
	}
	b, m := New(), model{}
	for i := len(edges) - 1; i >= 0; i-- {
		if !b.Add(edges[i]) {
			t.Fatalf("Add(%d) reported no change", edges[i])
		}
		m[edges[i]] = true
	}
	assertMatches(t, b, m)
	if lo, _ := b.Min(); lo != 0 {
		t.Fatalf("Min = %d, want 0", lo)
	}
	if hi, _ := b.Max(); hi != math.MaxUint64 {
		t.Fatalf("Max = %d, want MaxUint64", hi)
	}
	if got := b.Stats().Containers; got != 7 {
		t.Fatalf("%d containers, want 7 (keys 0, 1, 1<<16, 1<<32-1, 1<<32, 1<<47, 1<<48-1)", got)
	}
	it := b.Iterator()
	it.Seek(math.MaxUint64)
	if v, ok := it.Next(); !ok || v != math.MaxUint64 {
		t.Fatalf("Seek(MaxUint64) then Next = (%d, %v)", v, ok)
	}
	if v, ok := it.Next(); ok {
		t.Fatalf("Next after MaxUint64 returned %d", v)
	}
	for _, v := range edges {
		if !b.Remove(v) {
			t.Fatalf("Remove(%d) reported nothing removed", v)
		}
		delete(m, v)
		assertMatches(t, b, m)
	}
}

func TestAnArrayHoldsExactly4096ValuesAndTheNextAddMakesABitmap(t *testing.T) {
	b, m := New(), model{}
	for _, v := range span(3, 0, MaxArray) {
		b.Add(v)
		m[v] = true
	}
	if a, bm := kinds(b); a != 1 || bm != 0 {
		t.Fatalf("at 4096 values: %d arrays, %d bitmaps; want 1 array", a, bm)
	}
	assertMatches(t, b, m)

	next := uint64(3)<<16 | 60000
	b.Add(next)
	m[next] = true
	if a, bm := kinds(b); a != 0 || bm != 1 {
		t.Fatalf("at 4097 values: %d arrays, %d bitmaps; want 1 bitmap", a, bm)
	}
	assertMatches(t, b, m)

	if b.Add(next) {
		t.Fatalf("re-adding into a bitmap container reported a change")
	}
	b.Remove(next)
	delete(m, next)
	if a, bm := kinds(b); a != 1 || bm != 0 {
		t.Fatalf("back at 4096 values: %d arrays, %d bitmaps; want 1 array", a, bm)
	}
	assertMatches(t, b, m)

	b.Remove(3 << 16)
	delete(m, 3<<16)
	if a, bm := kinds(b); a != 1 || bm != 0 {
		t.Fatalf("at 4095 values: %d arrays, %d bitmaps; want 1 array", a, bm)
	}
	assertMatches(t, b, m)
}

func TestRemovingFromABitmapContainerAboveTheThresholdKeepsItABitmap(t *testing.T) {
	b, m := New(), model{}
	for _, v := range span(0, 0, MaxArray+2) {
		b.Add(v)
		m[v] = true
	}
	if b.Remove(70000) {
		t.Fatalf("Remove of an absent value in another container reported a removal")
	}
	if b.Remove(MaxArray + 5) {
		t.Fatalf("Remove of an absent value inside a bitmap container reported a removal")
	}
	b.Remove(0)
	delete(m, 0)
	if kindOf(b, 0) != 2 {
		t.Fatalf("a container of 4097 values is not a bitmap")
	}
	assertMatches(t, b, m)
}

func TestRemovingTheLastValueOfAContainerDropsTheContainer(t *testing.T) {
	b := of(5, 1<<16|5, 2<<16|5)
	b.Remove(1<<16 | 5)
	if got := b.Stats().Containers; got != 2 {
		t.Fatalf("%d containers after emptying the middle one, want 2", got)
	}
	assertMatches(t, b, model{5: true, 2<<16 | 5: true})
	b.Remove(5)
	b.Remove(2<<16 | 5)
	if !b.IsEmpty() || b.Stats().Containers != 0 {
		t.Fatalf("bitmap not empty after removing every value: %+v", b.Stats())
	}
}

func TestAFullContainerHoldsAll65536ValuesAndEncodesItsCount(t *testing.T) {
	b, m := New(), model{}
	key := uint64(1<<48 - 1)
	for _, v := range span(key, 0, 65536) {
		b.Add(v)
		m[v] = true
	}
	if b.Cardinality() != 65536 {
		t.Fatalf("Cardinality = %d, want 65536", b.Cardinality())
	}
	assertMatches(t, b, m)
	enc := b.Encode()
	if enc[headerBytes+7] != 0xFF || enc[headerBytes+8] != 0xFF {
		t.Fatalf("cardinality field is % X, want FF FF (65536 - 1)", enc[headerBytes+7:headerBytes+9])
	}
	b.Remove(math.MaxUint64)
	delete(m, math.MaxUint64)
	assertMatches(t, b, m)
	if hi, _ := b.Max(); hi != math.MaxUint64-1 {
		t.Fatalf("Max = %d after removing MaxUint64", hi)
	}
}

func TestMinAndMaxFindTheEdgesInsideBitmapContainers(t *testing.T) {
	b, m := New(), model{}
	for _, v := range span(9, 200, 200+MaxArray+1) {
		b.Add(v)
		m[v] = true
	}
	b.Add(9<<16 | 65000)
	m[9<<16|65000] = true
	assertMatches(t, b, m)
	if lo, _ := b.Min(); lo != 9<<16|200 {
		t.Fatalf("Min = %d", lo)
	}
	if hi, _ := b.Max(); hi != 9<<16|65000 {
		t.Fatalf("Max = %d", hi)
	}
	small, sm := New(), model{}
	for _, v := range span(0, 0, MaxArray+1) {
		small.Add(v)
		sm[v] = true
	}
	assertMatches(t, small, sm)
	if hi, _ := small.Max(); hi != MaxArray {
		t.Fatalf("Max of a bitmap that ends in word 64 = %d, want %d", hi, MaxArray)
	}
}

func TestHeapRowIDsPackSixtyFourPagesIntoOneContainer(t *testing.T) {
	b := New()
	for p := uint64(0); p < 128; p++ {
		for s := uint64(0); s < 100; s++ {
			b.Add(p<<10 | s)
		}
	}
	s := b.Stats()
	if s.Containers != 2 || s.BitmapContainers != 2 {
		t.Fatalf("128 pages x 100 slots gave %+v, want 2 bitmap containers", s)
	}
	if b.Cardinality() != 12800 {
		t.Fatalf("Cardinality = %d, want 12800", b.Cardinality())
	}
	if !b.Contains(63<<10|99) || !b.Contains(64<<10) || b.Contains(64<<10|100) {
		t.Fatalf("page 63 / page 64 boundary lookups are wrong")
	}
}

func TestEqualComparesContentsNotHistory(t *testing.T) {
	a := of(1, 2, 3, 1<<16|9)
	b := New()
	for _, v := range span(0, 0, MaxArray+10) {
		b.Add(v)
	}
	for _, v := range span(0, 0, MaxArray+10) {
		if v != 1 && v != 2 && v != 3 {
			b.Remove(v)
		}
	}
	b.Add(1<<16 | 9)
	if !a.Equal(b) || !b.Equal(a) {
		t.Fatalf("same contents built two ways are not Equal")
	}
	cases := map[string]*Bitmap{
		"one value fewer":          of(1, 2, 1<<16|9),
		"one value different":      of(1, 2, 4, 1<<16|9),
		"same values other key":    of(1, 2, 3, 2<<16|9),
		"an extra container":       of(1, 2, 3, 1<<16|9, 5<<16),
		"same count other low key": of(1<<16|1, 1<<16|2, 1<<16|3, 1<<16|9),
	}
	for name, o := range cases {
		if a.Equal(o) || o.Equal(a) {
			t.Fatalf("%s: Equal reported true", name)
		}
	}
	big1, big2 := New(), New()
	for _, v := range span(0, 0, MaxArray+1) {
		big1.Add(v)
		big2.Add(v)
	}
	if !big1.Equal(big2) {
		t.Fatalf("identical bitmap containers are not Equal")
	}
	big2.Remove(77)
	big2.Add(MaxArray + 1)
	if big1.Equal(big2) {
		t.Fatalf("bitmap containers with the same count but different bits are Equal")
	}
	small := New()
	for _, v := range span(0, 0, MaxArray) {
		small.Add(v)
	}
	if big1.Equal(small) || small.Equal(big1) {
		t.Fatalf("a 4097-value bitmap equals a 4096-value array")
	}
}

func TestCloneIsDeep(t *testing.T) {
	a := New()
	for _, v := range span(0, 0, MaxArray+1) {
		a.Add(v)
	}
	a.Add(1<<16 | 3)
	want := a.ToSlice()
	c := a.Clone()
	if !c.Equal(a) {
		t.Fatalf("Clone is not Equal to the original")
	}
	c.Remove(5)
	c.Remove(1<<16 | 3)
	c.Add(1<<16 | 4)
	c.Add(7 << 16)
	if !equalSlices(a.ToSlice(), want) {
		t.Fatalf("changing a clone changed the original")
	}
}

func TestForEachVisitsInOrderAndStopsWhenTheCallbackSaysSo(t *testing.T) {
	b := New()
	for _, v := range span(0, 0, MaxArray+3) {
		b.Add(v)
	}
	b.Add(1<<16 | 1)
	var seen []uint64
	b.ForEach(func(v uint64) bool {
		seen = append(seen, v)
		return len(seen) < 3
	})
	if !equalSlices(seen, []uint64{0, 1, 2}) {
		t.Fatalf("ForEach in a bitmap container visited %v, want [0 1 2]", seen)
	}
	arr := of(9, 1<<16|1, 1<<16|2, 2<<16)
	seen = seen[:0]
	arr.ForEach(func(v uint64) bool {
		seen = append(seen, v)
		return v != 1<<16|1
	})
	if !equalSlices(seen, []uint64{9, 1<<16 | 1}) {
		t.Fatalf("ForEach in array containers visited %v", seen)
	}
}

func TestStatsCountContainerKindsAndEncodedBytes(t *testing.T) {
	b := of(1, 2, 3)
	for _, v := range span(4, 0, MaxArray+1) {
		b.Add(v)
	}
	s := b.Stats()
	want := Stats{
		Containers:       2,
		ArrayContainers:  1,
		BitmapContainers: 1,
		Bytes:            headerBytes + (containerBytes + 3*2) + (containerBytes + 8192),
	}
	if s != want {
		t.Fatalf("Stats = %+v, want %+v", s, want)
	}
	if s.Bytes != len(b.Encode()) {
		t.Fatalf("Stats.Bytes = %d, Encode wrote %d", s.Bytes, len(b.Encode()))
	}
}

func TestRemovingAValueWhoseContainerIsMissingLeavesTheOtherContainersAlone(t *testing.T) {
	b := of(1<<16|5, 3<<16|7)
	for _, v := range []uint64{5, 2<<16 | 7, 4<<16 | 7} {
		if b.Remove(v) {
			t.Fatalf("Remove(%d) reported a removal, but no container holds its key", v)
		}
	}
	assertMatches(t, b, model{1<<16 | 5: true, 3<<16 | 7: true})

	dense, m := New(), model{}
	for _, v := range span(1, 0, MaxArray+1) {
		dense.Add(v)
		m[v] = true
	}
	if dense.Remove(7) {
		t.Fatalf("Remove(7) reported a removal, but only key 1 has a container")
	}
	assertMatches(t, dense, m)
}

func TestToSliceAllocatesItsResultOnce(t *testing.T) {
	b := of(span(0, 0, MaxArray+4)...)
	b.Add(1<<16 | 3)
	var out []uint64
	allocs := testing.AllocsPerRun(20, func() { out = b.ToSlice() })
	if len(out) != MaxArray+5 {
		t.Fatalf("ToSlice gave %d values, want %d", len(out), MaxArray+5)
	}
	if allocs > 1 {
		t.Fatalf("ToSlice of %d values made %.0f allocations, want 1", len(out), allocs)
	}
}
