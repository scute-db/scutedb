package bitmap

import (
	"bytes"
	"math/bits"
	"math/rand"
	"sort"
	"testing"
)

type model map[uint64]bool

func (m model) sorted() []uint64 {
	out := make([]uint64, 0, len(m))
	for v := range m {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (m model) clone() model {
	out := make(model, len(m))
	for v := range m {
		out[v] = true
	}
	return out
}

func (m model) and(o model) model {
	out := model{}
	for v := range m {
		if o[v] {
			out[v] = true
		}
	}
	return out
}

func (m model) or(o model) model {
	out := m.clone()
	for v := range o {
		out[v] = true
	}
	return out
}

func (m model) andNot(o model) model {
	out := model{}
	for v := range m {
		if !o[v] {
			out[v] = true
		}
	}
	return out
}

func toModel(vs []uint64) model {
	out := make(model, len(vs))
	for _, v := range vs {
		out[v] = true
	}
	return out
}

func assertNoStaleContainers(t testing.TB, b *Bitmap) {
	t.Helper()
	for i, c := range b.cs[len(b.cs):cap(b.cs)] {
		if c.array != nil || c.words != nil {
			t.Fatalf("slot %d past the last container still holds a dropped container's memory", len(b.cs)+i)
		}
	}
}

func lowerBound(sorted []uint64, v uint64) int {
	return sort.Search(len(sorted), func(i int) bool { return sorted[i] >= v })
}

func of(vs ...uint64) *Bitmap {
	b := New()
	for _, v := range vs {
		b.Add(v)
	}
	return b
}

func span(key uint64, lo, hi int) []uint64 {
	out := make([]uint64, 0, hi-lo)
	for v := lo; v < hi; v++ {
		out = append(out, key<<16|uint64(v))
	}
	return out
}

func checkCanonical(t testing.TB, b *Bitmap) {
	t.Helper()
	assertNoStaleContainers(t, b)
	for i := range b.cs {
		c := &b.cs[i]
		if i > 0 && c.key <= b.cs[i-1].key {
			t.Fatalf("container %d has key %d after key %d", i, c.key, b.cs[i-1].key)
		}
		if c.key >= 1<<48 {
			t.Fatalf("container %d has key %d, wider than 48 bits", i, c.key)
		}
		if c.words != nil {
			if c.array != nil {
				t.Fatalf("container %d is a bitmap that still holds an array", i)
			}
			if len(c.words) != bitmapWords {
				t.Fatalf("container %d has %d words, want %d", i, len(c.words), bitmapWords)
			}
			if got := onesIn(c.words); got != c.n {
				t.Fatalf("container %d says %d values, its bits hold %d", i, c.n, got)
			}
			if c.n <= MaxArray {
				t.Fatalf("container %d is a bitmap of %d values, must be an array at <= %d", i, c.n, MaxArray)
			}
			continue
		}
		if len(c.array) == 0 {
			t.Fatalf("container %d (key %d) is empty and should have been removed", i, c.key)
		}
		if len(c.array) > MaxArray {
			t.Fatalf("container %d is an array of %d values, must be a bitmap above %d", i, len(c.array), MaxArray)
		}
		for k := 1; k < len(c.array); k++ {
			if c.array[k] <= c.array[k-1] {
				t.Fatalf("container %d array value %d is %d after %d", i, k, c.array[k], c.array[k-1])
			}
		}
	}
}

func equalSlices(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func iterateAll(b *Bitmap) []uint64 {
	var out []uint64
	it := b.Iterator()
	for {
		v, ok := it.Next()
		if !ok {
			return out
		}
		out = append(out, v)
	}
}

func assertMatches(t testing.TB, b *Bitmap, m model) {
	t.Helper()
	checkCanonical(t, b)
	want := m.sorted()
	if got := b.Cardinality(); got != uint64(len(want)) {
		t.Fatalf("Cardinality = %d, model has %d", got, len(want))
	}
	if b.IsEmpty() != (len(want) == 0) {
		t.Fatalf("IsEmpty = %v with %d values", b.IsEmpty(), len(want))
	}
	if got := b.ToSlice(); !equalSlices(got, want) {
		t.Fatalf("ToSlice differs from the model: got %d values, want %d", len(got), len(want))
	}
	if got := iterateAll(b); !equalSlices(got, want) {
		t.Fatalf("Iterator differs from the model: got %d values, want %d", len(got), len(want))
	}
	lo, okLo := b.Min()
	hi, okHi := b.Max()
	if len(want) == 0 {
		if okLo || okHi {
			t.Fatalf("Min/Max report a value on an empty bitmap")
		}
		return
	}
	if !okLo || lo != want[0] {
		t.Fatalf("Min = (%d, %v), want %d", lo, okLo, want[0])
	}
	if !okHi || hi != want[len(want)-1] {
		t.Fatalf("Max = (%d, %v), want %d", hi, okHi, want[len(want)-1])
	}
	s := b.Stats()
	if s.Containers != len(b.cs) || s.ArrayContainers+s.BitmapContainers != s.Containers {
		t.Fatalf("Stats do not add up: %+v with %d containers", s, len(b.cs))
	}
	enc := b.Encode()
	if s.Bytes != len(enc) {
		t.Fatalf("Stats.Bytes = %d, Encode wrote %d", s.Bytes, len(enc))
	}
	back, err := Decode(enc)
	if err != nil {
		t.Fatalf("Decode(Encode()) failed: %v", err)
	}
	if !back.Equal(b) {
		t.Fatalf("Decode(Encode()) is not Equal to the original")
	}
	if again := back.Encode(); !bytes.Equal(again, enc) {
		t.Fatalf("re-encoding changed the bytes")
	}
}

func randomSet(r *rand.Rand, keys []uint64) (*Bitmap, model) {
	b, m := New(), model{}
	for _, key := range keys {
		var window, count int
		switch r.Intn(7) {
		case 0:
			continue
		case 1:
			window, count = 65536, 1+r.Intn(40)
		case 2:
			window, count = 8192, 4800+r.Intn(800)
		case 3:
			window, count = 8192, 7000+r.Intn(3000)
		case 4:
			window, count = 65536, 4100+r.Intn(1500)
		case 5:
			window, count = 6000, 2000+r.Intn(2500)
		case 6:
			window, count = 512, 1+r.Intn(600)
		}
		for i := 0; i < count; i++ {
			v := key<<16 | uint64(r.Intn(window))
			b.Add(v)
			m[v] = true
		}
	}
	return b, m
}

func kinds(b *Bitmap) (arrays, bitmaps int) {
	s := b.Stats()
	return s.ArrayContainers, s.BitmapContainers
}

func kindOf(b *Bitmap, key uint64) int {
	i, ok := b.find(key)
	if !ok {
		return 0
	}
	if b.cs[i].words == nil {
		return 1
	}
	return 2
}

func onesIn(words []uint64) int {
	n := 0
	for _, w := range words {
		n += bits.OnesCount64(w)
	}
	return n
}
