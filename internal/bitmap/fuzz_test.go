package bitmap

import (
	"bytes"
	"errors"
	"testing"
)

func FuzzDecodeNeverPanicsAndAcceptsOnlyCanonicalBytes(f *testing.F) {
	f.Add([]byte{})
	f.Add(rawEncoding(0))
	f.Add(of(1, 2, 1<<16|5).Encode())
	f.Add(of(0, 1<<63, 1<<64-1).Encode())
	dense := New()
	for _, v := range span(7, 0, MaxArray+1) {
		dense.Add(v)
	}
	dense.Add(9<<16 | 3)
	f.Add(dense.Encode())
	f.Add(rawEncoding(1, rawArray(0, 2, 5, 3)))
	f.Add(rawEncoding(1, rawBitmap(0, 4999, lowsUpTo(5000)...)))
	f.Add(rawEncoding(1<<40, rawArray(0, 1, 1)))

	f.Fuzz(func(t *testing.T, data []byte) {
		b, err := Decode(data)
		if err != nil {
			if b != nil {
				t.Fatalf("Decode returned a bitmap alongside %v", err)
			}
			if !errors.Is(err, ErrTruncated) && !errors.Is(err, ErrBadVersion) && !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrTrailing) {
				t.Fatalf("Decode failed with an error that is not one of the package sentinels: %v", err)
			}
			return
		}
		checkCanonical(t, b)
		if again := b.Encode(); !bytes.Equal(again, data) {
			t.Fatalf("accepted %d bytes that re-encode to %d different bytes", len(data), len(again))
		}
		if b.Stats().Bytes != len(data) {
			t.Fatalf("Stats.Bytes = %d for a %d-byte encoding", b.Stats().Bytes, len(data))
		}
		vals := b.ToSlice()
		if uint64(len(vals)) != b.Cardinality() {
			t.Fatalf("ToSlice has %d values, Cardinality says %d", len(vals), b.Cardinality())
		}
		for i := 1; i < len(vals); i++ {
			if vals[i] <= vals[i-1] {
				t.Fatalf("values not strictly ascending at %d", i)
			}
		}
	})
}

func fuzzKey(sel byte) uint64 {
	return []uint64{0, 1, 2, 1<<48 - 1}[sel&3]
}

func FuzzOperationsMatchAMapModel(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 0, 0, 0, 2, 2, 1, 0, 3, 7, 0, 0, 0})
	f.Add([]byte{4, 0xFC, 0, 0, 6, 0xF8, 0, 0x40, 7, 1, 0, 0, 5, 0x80, 0, 0x10, 8, 0, 0, 7, 9, 0, 0, 0})
	f.Add([]byte{4, 0xFF, 0xFF, 0x00, 6, 0xFF, 0xFF, 0x80, 7, 2, 0, 0, 7, 3, 0, 0, 7, 4, 0, 0, 8, 3, 0xFF, 0xFF})
	f.Add([]byte{4, 0xFE, 0, 0, 4, 0xFE, 0x50, 0, 5, 0xFE, 0x20, 0, 9, 0, 0, 0, 7, 5, 0, 0})
	f.Add([]byte{0, 1, 0, 5, 1, 0, 0, 5})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 4*64 {
			ops = ops[:4*64]
		}
		a, ma := New(), model{}
		o, mo := New(), model{}
		for len(ops) >= 4 {
			op, sel, hi, lo := ops[0], ops[1], ops[2], ops[3]
			ops = ops[4:]
			key := fuzzKey(sel)
			low := uint16(hi)<<8 | uint16(lo)
			v := key<<16 | uint64(low)
			n := (int(sel>>2) + 1) * 80
			switch op % 10 {
			case 0:
				if a.Add(v) == ma[v] {
					t.Fatalf("Add(%d) result disagrees with the model", v)
				}
				ma[v] = true
			case 1:
				if a.Remove(v) != ma[v] {
					t.Fatalf("Remove(%d) result disagrees with the model", v)
				}
				delete(ma, v)
			case 2:
				o.Add(v)
				mo[v] = true
			case 3:
				o.Remove(v)
				delete(mo, v)
			case 4:
				for i := 0; i < n; i++ {
					w := key<<16 | uint64(low+uint16(i))
					a.Add(w)
					ma[w] = true
				}
			case 5:
				for i := 0; i < n; i++ {
					w := key<<16 | uint64(low+uint16(i))
					a.Remove(w)
					delete(ma, w)
				}
			case 6:
				for i := 0; i < n; i++ {
					w := key<<16 | uint64(low+uint16(i))
					o.Add(w)
					mo[w] = true
				}
			case 7:
				switch sel % 6 {
				case 0:
					a = And(a, o)
				case 1:
					a = Or(a, o)
				case 2:
					a = AndNot(a, o)
				case 3:
					a.AndWith(o)
				case 4:
					a.OrWith(o)
				case 5:
					a.AndNotWith(o)
				}
				switch sel % 3 {
				case 0:
					ma = ma.and(mo)
				case 1:
					ma = ma.or(mo)
				case 2:
					ma = ma.andNot(mo)
				}
				checkCanonical(t, a)
				checkCanonical(t, o)
			case 8:
				want := ma.sorted()
				at := lowerBound(want, v)
				it := a.Iterator()
				it.Seek(v)
				got, ok := it.Next()
				if at == len(want) {
					if ok {
						t.Fatalf("Seek(%d) found %d past the maximum", v, got)
					}
				} else if !ok || got != want[at] {
					t.Fatalf("Seek(%d) then Next = (%d, %v), want %d", v, got, ok, want[at])
				}
			case 9:
				back, err := Decode(a.Encode())
				if err != nil {
					t.Fatalf("Decode(Encode()) failed: %v", err)
				}
				if !back.Equal(a) || !a.Clone().Equal(a) {
					t.Fatalf("round trip or clone is not Equal")
				}
			}
			if a.Cardinality() != uint64(len(ma)) || o.Cardinality() != uint64(len(mo)) {
				t.Fatalf("cardinality drifted from the model after op %d", op%10)
			}
		}
		assertMatches(t, a, ma)
		assertMatches(t, o, mo)
	})
}
