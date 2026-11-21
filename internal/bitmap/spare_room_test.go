package bitmap

import "testing"

func exact(t testing.TB, vs ...uint64) *Bitmap {
	t.Helper()
	b, err := Decode(of(vs...).Encode())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func oneValueEach(keys int) []uint64 {
	out := make([]uint64, keys)
	for k := range out {
		out[k] = uint64(k)<<16 | 1
	}
	return out
}

func TestAnArrayGivesBackItsRoomOnlyOnceItDropsBelowHalf(t *testing.T) {
	cases := []struct {
		keep    int
		wantCap int
	}{
		{40, 40},
		{49, 49},
		{50, 100},
		{60, 100},
	}
	for _, c := range cases {
		b := exact(t, span(0, 0, 100)...)
		if cap(b.cs[0].array) != 100 {
			t.Fatalf("setup: the array starts with room for %d values", cap(b.cs[0].array))
		}
		b.AndWith(of(span(0, 0, c.keep)...))
		assertMatches(t, b, toModel(span(0, 0, c.keep)))
		if got := cap(b.cs[0].array); got != c.wantCap {
			t.Fatalf("100 values ANDed down to %d keep room for %d, want %d", c.keep, got, c.wantCap)
		}
	}
}

func TestATrimmedArrayMovesToANewSmallerBackingArray(t *testing.T) {
	b := exact(t, span(0, 0, 100)...)
	before := &b.cs[0].array[0]
	b.AndWith(of(span(0, 0, 10)...))
	if &b.cs[0].array[0] == before {
		t.Fatal("the trimmed array still uses its old backing array, so the old room stays allocated")
	}
	if cap(b.cs[0].array) != 10 {
		t.Fatalf("room for %d values after trimming to 10", cap(b.cs[0].array))
	}
	untouched := exact(t, span(0, 0, 100)...)
	kept := &untouched.cs[0].array[0]
	untouched.AndWith(of(span(0, 0, 80)...))
	if &untouched.cs[0].array[0] != kept {
		t.Fatal("an array that stayed above half was copied for nothing")
	}
}

func TestTheContainerListGivesBackItsRoomOnlyOnceItDropsBelowHalf(t *testing.T) {
	cases := []struct {
		keep    int
		wantCap int
	}{
		{4, 4},
		{5, 10},
		{6, 10},
	}
	for _, c := range cases {
		b := exact(t, oneValueEach(10)...)
		if cap(b.cs) != 10 {
			t.Fatalf("setup: room for %d containers", cap(b.cs))
		}
		b.AndWith(of(oneValueEach(c.keep)...))
		assertMatches(t, b, toModel(oneValueEach(c.keep)))
		if got := cap(b.cs); got != c.wantCap {
			t.Fatalf("10 containers ANDed down to %d keep room for %d, want %d", c.keep, got, c.wantCap)
		}
	}
}

func TestATrimmedContainerListMovesToANewSmallerBackingArray(t *testing.T) {
	b := exact(t, oneValueEach(10)...)
	before := &b.cs[0]
	b.AndWith(of(oneValueEach(3)...))
	if &b.cs[0] == before {
		t.Fatal("the trimmed container list still uses its old backing array")
	}
	if cap(b.cs) != 3 {
		t.Fatalf("room for %d containers after trimming to 3", cap(b.cs))
	}
}

func TestABitmapContainerANDedWithAnArrayKeepsExactlyTheMatches(t *testing.T) {
	dense := of(span(0, 0, 5000)...)
	if kindOf(dense, 0) != 2 {
		t.Fatal("setup: the container should be a bitmap")
	}
	probe := append(span(0, 0, 60), span(0, 10000, 10040)...)
	dense.AndWith(of(probe...))
	assertMatches(t, dense, toModel(span(0, 0, 60)))
	if got := cap(dense.cs[0].array); got != 60 {
		t.Fatalf("60 matches out of 100 probes left room for %d values", got)
	}
}

func TestDecodeSizesTheContainerListExactly(t *testing.T) {
	for _, n := range []int{0, 1, 7, 300} {
		b := exact(t, oneValueEach(n)...)
		if len(b.cs) != n || cap(b.cs) != n {
			t.Fatalf("%d encoded containers decode to len %d, cap %d", n, len(b.cs), cap(b.cs))
		}
	}
}
