package bitmap

import (
	"math/rand"
	"testing"
)

func TestSetOperationsMatchTheModelAndObeyTheAlgebraOfSets(t *testing.T) {
	r := rand.New(rand.NewSource(0x5e7))
	keys := []uint64{0, 1, 2, 9, 1<<48 - 1}
	trials := 24
	if testing.Short() {
		trials = 8
	}
	empty := New()
	for trial := 0; trial < trials; trial++ {
		a, ma := randomSet(r, keys)
		b, mb := randomSet(r, keys)
		c, mc := randomSet(r, keys)
		aWas, bWas, cWas := a.Clone(), b.Clone(), c.Clone()

		assertMatches(t, And(a, b), ma.and(mb))
		assertMatches(t, Or(a, b), ma.or(mb))
		assertMatches(t, AndNot(a, b), ma.andNot(mb))
		assertMatches(t, AndNot(b, a), mb.andNot(ma))

		same := func(name string, x, y *Bitmap) {
			t.Helper()
			checkCanonical(t, x)
			checkCanonical(t, y)
			if !x.Equal(y) {
				t.Fatalf("trial %d: %s does not hold (%d vs %d values)", trial, name, x.Cardinality(), y.Cardinality())
			}
		}
		same("A AND A = A", And(a, a), a)
		same("A OR A = A", Or(a, a), a)
		same("A OR empty = A", Or(a, empty), a)
		same("empty OR A = A", Or(empty, a), a)
		same("A AND empty = empty", And(a, empty), empty)
		same("empty AND A = empty", And(empty, a), empty)
		same("A ANDNOT A = empty", AndNot(a, a), empty)
		same("A ANDNOT empty = A", AndNot(a, empty), a)
		same("empty ANDNOT A = empty", AndNot(empty, a), empty)
		same("A AND B = B AND A", And(a, b), And(b, a))
		same("A OR B = B OR A", Or(a, b), Or(b, a))
		same("(A AND B) AND C = A AND (B AND C)", And(And(a, b), c), And(a, And(b, c)))
		same("(A OR B) OR C = A OR (B OR C)", Or(Or(a, b), c), Or(a, Or(b, c)))
		same("A AND (B OR C) = (A AND B) OR (A AND C)", And(a, Or(b, c)), Or(And(a, b), And(a, c)))
		same("A OR (B AND C) = (A OR B) AND (A OR C)", Or(a, And(b, c)), And(Or(a, b), Or(a, c)))
		same("A ANDNOT B = A AND (A ANDNOT (A AND B))", AndNot(a, b), AndNot(a, And(a, b)))

		u, mu := randomSet(r, keys)
		u.OrWith(Or(Or(a, b), c))
		mu = mu.or(ma).or(mb).or(mc)
		assertMatches(t, u, mu)
		same("U - (A OR B) = (U - A) AND (U - B)", AndNot(u, Or(a, b)), And(AndNot(u, a), AndNot(u, b)))
		same("U - (A AND B) = (U - A) OR (U - B)", AndNot(u, And(a, b)), Or(AndNot(u, a), AndNot(u, b)))
		same("U - (U - A) = A", AndNot(u, AndNot(u, a)), a)
		assertMatches(t, AndNot(u, Or(a, b)), mu.andNot(ma.or(mb)))

		inPlace := func(name string, op func(x, y *Bitmap), pure func(x, y *Bitmap) *Bitmap, x, y *Bitmap) {
			t.Helper()
			want := pure(x, y)
			got := x.Clone()
			op(got, y)
			if !got.Equal(want) {
				t.Fatalf("trial %d: %s in place differs from the pure form", trial, name)
			}
			checkCanonical(t, got)
		}
		andWith := func(x, y *Bitmap) { x.AndWith(y) }
		orWith := func(x, y *Bitmap) { x.OrWith(y) }
		andNotWith := func(x, y *Bitmap) { x.AndNotWith(y) }
		for _, pair := range [][2]*Bitmap{{a, b}, {b, a}, {a, c}, {c, u}, {u, c}, {a, empty}, {empty, a}} {
			inPlace("AndWith", andWith, And, pair[0], pair[1])
			inPlace("OrWith", orWith, Or, pair[0], pair[1])
			inPlace("AndNotWith", andNotWith, AndNot, pair[0], pair[1])
		}

		self := a.Clone()
		self.AndWith(self)
		same("A.AndWith(A) = A", self, a)
		self.OrWith(self)
		same("A.OrWith(A) = A", self, a)
		self.AndNotWith(self)
		same("A.AndNotWith(A) = empty", self, empty)

		if !a.Equal(aWas) || !b.Equal(bWas) || !c.Equal(cWas) {
			t.Fatalf("trial %d: a pure set operation changed one of its inputs", trial)
		}
		if !empty.IsEmpty() {
			t.Fatalf("trial %d: the shared empty bitmap stopped being empty", trial)
		}
	}
}

func TestResultsOfSetOperationsShareNoMemoryWithTheirInputs(t *testing.T) {
	a, b := New(), New()
	for _, v := range span(0, 0, MaxArray+50) {
		a.Add(v)
	}
	for _, v := range span(1, 0, 10) {
		a.Add(v)
	}
	for _, v := range span(2, 0, MaxArray+50) {
		b.Add(v)
	}
	for _, v := range span(3, 0, 10) {
		b.Add(v)
	}
	for _, v := range span(0, 100, 200) {
		b.Add(v)
	}
	aWas, bWas := a.Clone(), b.Clone()
	results := map[string]*Bitmap{"Or": Or(a, b), "And": And(a, b), "AndNot": AndNot(a, b)}
	viaWith := a.Clone()
	viaWith.OrWith(b)
	results["OrWith"] = viaWith
	for name, res := range results {
		for _, v := range res.ToSlice() {
			res.Remove(v)
		}
		for _, key := range []uint64{0, 1, 2, 3} {
			for _, v := range span(key, 0, MaxArray+60) {
				res.Add(v)
			}
		}
		if !a.Equal(aWas) || !b.Equal(bWas) {
			t.Fatalf("changing the result of %s changed an input", name)
		}
	}
}

func TestSetOperationsSwitchContainerKindExactlyAtTheThreshold(t *testing.T) {
	build := func(ranges ...[2]int) *Bitmap {
		b := New()
		for _, rg := range ranges {
			for _, v := range span(5, rg[0], rg[1]) {
				b.Add(v)
			}
		}
		return b
	}
	type tc struct {
		name string
		got  *Bitmap
		card uint64
		kind int
	}
	small := build([2]int{0, 2048})
	cases := []tc{
		{"array OR array = 4096", Or(small, build([2]int{2048, 4096})), 4096, 1},
		{"array OR array = 4097", Or(small, build([2]int{2048, 4097})), 4097, 2},
		{"bitmap AND bitmap = 4096", And(build([2]int{0, 5000}), build([2]int{0, 4096}, [2]int{5000, 6000})), 4096, 1},
		{"bitmap AND bitmap = 4097", And(build([2]int{0, 5000}), build([2]int{0, 4097}, [2]int{5000, 6000})), 4097, 2},
		{"bitmap AND array = 4096", And(build([2]int{0, 5000}), build([2]int{904, 5000})), 4096, 1},
		{"bitmap ANDNOT array = 4096", AndNot(build([2]int{0, 5000}), build([2]int{4096, 5000})), 4096, 1},
		{"bitmap ANDNOT array = 4097", AndNot(build([2]int{0, 5000}), build([2]int{4097, 5000})), 4097, 2},
		{"bitmap ANDNOT bitmap = 4096", AndNot(build([2]int{0, 9192}), build([2]int{4096, 9192})), 4096, 1},
		{"bitmap ANDNOT bitmap = 4097", AndNot(build([2]int{0, 9192}), build([2]int{4097, 9192})), 4097, 2},
		{"array OR bitmap = 4097+", Or(small, build([2]int{1000, 5097})), 5097, 2},
		{"bitmap OR array", Or(build([2]int{1000, 5097}), small), 5097, 2},
		{"bitmap OR bitmap", Or(build([2]int{0, 5000}), build([2]int{4000, 9000})), 9000, 2},
		{"array AND array", And(small, build([2]int{1000, 3000})), 1048, 1},
		{"array AND bitmap", And(small, build([2]int{1000, 6000})), 1048, 1},
		{"array ANDNOT array", AndNot(small, build([2]int{1000, 3000})), 1000, 1},
		{"array ANDNOT bitmap", AndNot(small, build([2]int{1000, 6000})), 1000, 1},
	}
	for _, c := range cases {
		checkCanonical(t, c.got)
		if c.got.Cardinality() != c.card || kindOf(c.got, 5) != c.kind {
			t.Fatalf("%s: %d values, kind %d; want %d values, kind %d", c.name, c.got.Cardinality(), kindOf(c.got, 5), c.card, c.kind)
		}
	}
	inPlace := build([2]int{0, 5000})
	inPlace.AndNotWith(build([2]int{4096, 5000}))
	if kindOf(inPlace, 5) != 1 || inPlace.Cardinality() != 4096 {
		t.Fatalf("AndNotWith down to 4096 left kind %d", kindOf(inPlace, 5))
	}
	inPlace.OrWith(build([2]int{4096, 4097}))
	if kindOf(inPlace, 5) != 2 || inPlace.Cardinality() != 4097 {
		t.Fatalf("OrWith up to 4097 left kind %d", kindOf(inPlace, 5))
	}
	inPlace.AndWith(build([2]int{1, 4097}))
	if kindOf(inPlace, 5) != 1 || inPlace.Cardinality() != 4096 {
		t.Fatalf("AndWith down to 4096 left kind %d", kindOf(inPlace, 5))
	}
}

func TestSetOperationsDropContainersThatBecomeEmpty(t *testing.T) {
	a := of(1, 2, 1<<16|1, 2<<16|7)
	big := New()
	for _, v := range span(1, 0, MaxArray+1) {
		big.Add(v)
	}
	b := of(3, 2<<16|7)
	b.OrWith(big)
	cases := map[string]*Bitmap{
		"And":        And(a, of(1<<16|1)),
		"AndNot":     AndNot(a, of(1, 2, 2<<16|7)),
		"And bitmap": And(of(2<<16|7, 1<<16|50000), big),
	}
	for name, got := range cases {
		checkCanonical(t, got)
		if name == "And bitmap" {
			if !got.IsEmpty() {
				t.Fatalf("%s: want empty, got %v", name, got.ToSlice())
			}
			continue
		}
		if got.Cardinality() != 1 || got.Stats().Containers != 1 {
			t.Fatalf("%s: %v (%d containers), want one value in one container", name, got.ToSlice(), got.Stats().Containers)
		}
	}
	x := a.Clone()
	x.AndWith(b)
	assertMatches(t, x, model{1<<16 | 1: true, 2<<16 | 7: true})
	x.AndNotWith(b)
	assertMatches(t, x, model{})
	y := big.Clone()
	y.AndNotWith(big.Clone())
	assertMatches(t, y, model{})
}

func TestDroppedContainersDoNotStayReachableFromTheBackingArray(t *testing.T) {
	dense := span(1, 0, MaxArray+1)
	five := func() (*Bitmap, model) {
		b, m := of(dense...), toModel(dense)
		for _, key := range []uint64{0, 2, 3, 4} {
			b.Add(key<<16 | 1)
			m[key<<16|1] = true
		}
		if b.Stats().Containers != 5 || kindOf(b, 1) != 2 {
			t.Fatalf("setup: want five containers with a bitmap at key 1, got %+v", b.Stats())
		}
		return b, m
	}
	removed, rm := five()
	removed.Remove(2<<16 | 1)
	delete(rm, 2<<16|1)
	assertNoStaleContainers(t, removed)
	assertMatches(t, removed, rm)

	lastRemoved, lm := five()
	lastRemoved.Remove(4<<16 | 1)
	delete(lm, 4<<16|1)
	assertNoStaleContainers(t, lastRemoved)
	assertMatches(t, lastRemoved, lm)

	anded, _ := five()
	anded.AndWith(of(3<<16 | 1))
	assertNoStaleContainers(t, anded)
	assertMatches(t, anded, model{3<<16 | 1: true})

	subtracted, sm := five()
	cut := of(append([]uint64{1, 2<<16 | 1}, dense...)...)
	subtracted.AndNotWith(cut)
	sm = sm.andNot(toModel(cut.ToSlice()))
	assertNoStaleContainers(t, subtracted)
	assertMatches(t, subtracted, sm)

	self, _ := five()
	self.AndNotWith(self)
	assertNoStaleContainers(t, self)
	assertMatches(t, self, model{})
}

func TestAndOfABitmapAndASmallArrayCopiesOnlyTheArray(t *testing.T) {
	big := of(span(0, 0, MaxArray+1)...)
	small := of(1, 2, 3)
	cases := []struct {
		name string
		and  func() *Bitmap
	}{
		{"bitmap AND array", func() *Bitmap { return And(big, small) }},
		{"array AND bitmap", func() *Bitmap { return And(small, big) }},
	}
	for _, c := range cases {
		var got *Bitmap
		allocs := testing.AllocsPerRun(20, func() { got = c.and() })
		assertMatches(t, got, model{1: true, 2: true, 3: true})
		if allocs > 3 {
			t.Fatalf("%s made %.0f allocations, want at most 3 (the result, its container slice, a copy of the 3-value array)", c.name, allocs)
		}
	}
}
