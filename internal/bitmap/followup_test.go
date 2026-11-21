package bitmap

import (
	"errors"
	"math"
	"testing"
)

func manyOneValueContainers(n int) []byte {
	b := New()
	for key := uint64(0); key < uint64(n); key++ {
		b.Add(key<<16 | 7)
	}
	return b.Encode()
}

func TestDecodeRefusesALateFlawWithoutBuildingTheContainersBeforeIt(t *testing.T) {
	const containers = 2000
	good := manyOneValueContainers(containers)
	if _, err := Decode(good); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		data []byte
		want error
	}{
		{"trailing byte", append(append([]byte(nil), good...), 0), ErrTrailing},
		{"last kind unknown", func() []byte {
			d := append([]byte(nil), good...)
			d[len(d)-2-3] = 9
			return d
		}(), ErrCorrupt},
		{"last key repeated", func() []byte {
			d := append([]byte(nil), good...)
			copy(d[len(d)-11:len(d)-5], d[len(d)-22:len(d)-16])
			return d
		}(), ErrCorrupt},
	}
	for _, c := range cases {
		var err error
		allocs := testing.AllocsPerRun(10, func() {
			var b *Bitmap
			b, err = Decode(c.data)
			if b != nil {
				t.Fatal("a refused Decode returned a bitmap")
			}
		})
		if !errors.Is(err, c.want) {
			t.Fatalf("%s: got %v, want %v", c.name, err, c.want)
		}
		if allocs > 6 {
			t.Fatalf("%s: Decode made %.0f allocations before refusing %d containers with a flaw at the end; only the error should allocate", c.name, allocs, containers)
		}
	}
}

func arrayCap(b *Bitmap, i int) int { return cap(b.cs[i].array) }

func TestAndAndAndNotGiveBackTheSpareRoomOfAShrunkArray(t *testing.T) {
	full := span(0, 0, MaxArray)
	two := of(5, 900)
	assertTight := func(name string, b *Bitmap, want model) {
		t.Helper()
		assertMatches(t, b, want)
		for i := range b.cs {
			if b.cs[i].words == nil && cap(b.cs[i].array) > 2*len(b.cs[i].array) {
				t.Fatalf("%s: container %d keeps room for %d values but holds %d", name, i, cap(b.cs[i].array), len(b.cs[i].array))
			}
		}
		if cap(b.cs) > 2*len(b.cs) {
			t.Fatalf("%s: the container slice keeps room for %d containers but holds %d", name, cap(b.cs), len(b.cs))
		}
	}
	pair := model{5: true, 900: true}

	inPlace := of(full...)
	if arrayCap(inPlace, 0) < MaxArray {
		t.Fatal("setup: the array should start at full size")
	}
	inPlace.AndWith(two)
	assertTight("AndWith", inPlace, pair)

	assertTight("And array x array", And(of(full...), two), pair)
	assertTight("And array x bitmap", And(two, of(span(0, 0, MaxArray+1)...)), pair)
	assertTight("And bitmap x array", And(of(span(0, 0, MaxArray+1)...), two), pair)

	cut := of(full...)
	rest := AndNot(of(full...), two)
	cut.AndNotWith(rest)
	assertTight("AndNotWith", cut, pair)
	assertTight("AndNot", AndNot(of(full...), rest), pair)

	againstBitmap := of(full...)
	dense := of(span(0, 0, MaxArray+2)...)
	dense.Remove(5)
	dense.Remove(900)
	againstBitmap.AndNotWith(dense)
	assertTight("AndNotWith a bitmap", againstBitmap, pair)

	wide := New()
	for key := uint64(0); key < 100; key++ {
		wide.Add(key<<16 | 1)
	}
	wide.AndWith(of(42<<16 | 1))
	assertTight("AndWith dropping 99 containers", wide, model{42<<16 | 1: true})
	wide2 := New()
	for key := uint64(0); key < 100; key++ {
		wide2.Add(key<<16 | 1)
	}
	keep := New()
	for key := uint64(1); key < 100; key++ {
		keep.Add(key<<16 | 1)
	}
	wide2.AndNotWith(keep)
	assertTight("AndNotWith dropping 99 containers", wide2, model{1: true})
}

func resumeAll(b *Bitmap, limit int) []uint64 {
	var out []uint64
	var last uint64
	for len(out) < limit {
		it := b.Iterator()
		if len(out) > 0 {
			it.SeekAfter(last)
		}
		v, ok := it.Next()
		if !ok {
			break
		}
		out, last = append(out, v), v
	}
	return out
}

func TestSeekAfterTheLargestValueEndsTheIterationInsteadOfWrapping(t *testing.T) {
	b := of(0, 5, math.MaxUint64-1, math.MaxUint64)
	got := resumeAll(b, 10)
	if !equalSlices(got, []uint64{0, 5, math.MaxUint64 - 1, math.MaxUint64}) {
		t.Fatalf("resuming one value at a time gave %v", got)
	}
	it := b.Iterator()
	it.SeekAfter(math.MaxUint64)
	if v, ok := it.Next(); ok {
		t.Fatalf("SeekAfter(MaxUint64) then Next gave %d", v)
	}
	it.SeekAfter(5)
	if v, ok := it.Next(); !ok || v != math.MaxUint64-1 {
		t.Fatalf("SeekAfter(5) then Next gave %d, %v", v, ok)
	}
}

func TestResumingAfterTheLastValueSurvivesChangesBetweenSteps(t *testing.T) {
	b := of(span(3, 0, MaxArray-10)...)
	var got []uint64
	var last uint64
	added := false
	for step := 0; step < 70000; step++ {
		it := b.Iterator()
		if step > 0 {
			it.SeekAfter(last)
		}
		v, ok := it.Next()
		if !ok {
			break
		}
		got, last = append(got, v), v
		if step == 100 && !added {
			for x := 0; x < 65536; x += 2 {
				b.Add(3<<16 | uint64(x))
			}
			b.Remove(3<<16 | 50)
			b.Remove(3<<16 | 102)
			added = true
			if kindOf(b, 3) != 2 {
				t.Fatal("setup: the container should have become a bitmap")
			}
		}
	}
	want := toModel(span(3, 0, 101))
	for _, v := range b.ToSlice() {
		if v > 3<<16|100 {
			want[v] = true
		}
	}
	if !equalSlices(got, want.sorted()) {
		t.Fatalf("resumed iteration gave %d values, want %d", len(got), len(want))
	}
}

func TestNilBitmapsActAsEmptySetsAndNeverPanic(t *testing.T) {
	var n *Bitmap
	x := of(1, 2, 70000)
	empty := New()
	if n.Contains(1) || n.Cardinality() != 0 || !n.IsEmpty() {
		t.Fatal("a nil bitmap is not empty")
	}
	if _, ok := n.Min(); ok {
		t.Fatal("nil Min")
	}
	if _, ok := n.Max(); ok {
		t.Fatal("nil Max")
	}
	c := n.Clone()
	if c == nil || !c.IsEmpty() {
		t.Fatal("Clone of nil must be a new empty bitmap")
	}
	c.Add(9)
	if !c.Contains(9) {
		t.Fatal("the clone of nil cannot be written")
	}
	if !n.Equal(empty) || !empty.Equal(n) || n.Equal(x) || x.Equal(n) {
		t.Fatal("Equal with nil")
	}
	n.ForEach(func(uint64) bool { t.Fatal("ForEach on nil visited a value"); return false })
	if len(n.ToSlice()) != 0 || n.Stats() != empty.Stats() || string(n.Encode()) != string(empty.Encode()) {
		t.Fatal("nil ToSlice, Stats or Encode")
	}
	it := n.Iterator()
	it.Seek(5)
	it.SeekAfter(5)
	if _, ok := it.Next(); ok {
		t.Fatal("iterator over nil")
	}
	for name, got := range map[string]*Bitmap{
		"And(nil, x)": And(n, x), "And(x, nil)": And(x, n), "AndNot(nil, x)": AndNot(n, x),
	} {
		if got == nil || !got.IsEmpty() {
			t.Fatalf("%s = %v", name, got)
		}
	}
	for name, got := range map[string]*Bitmap{"Or(nil, x)": Or(n, x), "Or(x, nil)": Or(x, n), "AndNot(x, nil)": AndNot(x, n)} {
		if !got.Equal(x) || got == x {
			t.Fatalf("%s is not a fresh copy of x", name)
		}
	}
	a, o, d := x.Clone(), x.Clone(), x.Clone()
	a.AndWith(n)
	o.OrWith(n)
	d.AndNotWith(n)
	if !a.IsEmpty() || !o.Equal(x) || !d.Equal(x) {
		t.Fatal("in-place operations with a nil argument")
	}
}
