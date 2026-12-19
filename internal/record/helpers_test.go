package record

import (
	"math"
	"math/rand"
	"testing"
)

var allTypes = []Type{Int64, Float64, Bool, Text, Bytes}

var edgeInts = []int64{0, 1, -1, 2, -2, 127, 128, -128, 255, 256, math.MaxInt32, math.MinInt32,
	math.MaxInt64, math.MinInt64, math.MaxInt64 - 1, math.MinInt64 + 1}

var edgeFloats = []float64{0, math.Copysign(0, -1), 1, -1, 0.5, -0.5, math.MaxFloat64, -math.MaxFloat64,
	math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.Inf(1), math.Inf(-1), math.NaN(), 1e-300, -1e300}

var edgeStrings = []string{"", "\x00", "\x00\x00", "\x00\xff", "\xff", "\xff\x00", "a", "a\x00", "a\x00b",
	"a\x01", "ab", "abc", "b", "\x01", "zz\x00\x00zz"}

func randString(r *rand.Rand) string {
	if r.Intn(3) == 0 {
		return edgeStrings[r.Intn(len(edgeStrings))]
	}
	b := make([]byte, r.Intn(6))
	alphabet := []byte{0x00, 0x01, 'a', 'b', 0xfe, 0xff}
	for i := range b {
		b[i] = alphabet[r.Intn(len(alphabet))]
	}
	return string(b)
}

func randValue(r *rand.Rand, t Type, nullable bool) Value {
	if nullable && r.Intn(5) == 0 {
		return Null(t)
	}
	switch t {
	case Int64:
		if r.Intn(2) == 0 {
			return IntValue(edgeInts[r.Intn(len(edgeInts))])
		}
		return IntValue(int64(r.Intn(7)) - 3)
	case Float64:
		if r.Intn(2) == 0 {
			return FloatValue(edgeFloats[r.Intn(len(edgeFloats))])
		}
		return FloatValue(float64(r.Intn(7)-3) / 2)
	case Bool:
		return BoolValue(r.Intn(2) == 0)
	case Text:
		return TextValue(randString(r))
	}
	return BytesValue([]byte(randString(r)))
}

func randTuple(r *rand.Rand, types []Type) []Value {
	out := make([]Value, len(types))
	for i, t := range types {
		out[i] = randValue(r, t, true)
	}
	return out
}

func usersV1() Schema {
	return Schema{Version: 1, Columns: []Column{
		{ID: 1, Name: "id", Type: Int64},
		{ID: 2, Name: "name", Type: Text, Nullable: true},
		{ID: 3, Name: "age", Type: Int64, Nullable: true},
		{ID: 4, Name: "score", Type: Float64, Nullable: true},
		{ID: 5, Name: "active", Type: Bool},
		{ID: 6, Name: "avatar", Type: Bytes, Nullable: true},
	}}
}

func mustEncode(t *testing.T, s Schema, vals []Value) []byte {
	t.Helper()
	row, err := Encode(s, vals)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return row
}

func sameValues(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func resolverOf(schemas ...Schema) Resolver {
	return func(v uint16) (Schema, error) {
		for _, s := range schemas {
			if s.Version == v {
				return s, nil
			}
		}
		return Schema{}, ErrUnknownVersion
	}
}

func sign(c int) int {
	switch {
	case c < 0:
		return -1
	case c > 0:
		return 1
	}
	return 0
}
