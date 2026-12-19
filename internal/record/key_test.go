package record

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/codec"
)

func mustKey(t *testing.T, types []Type, vals []Value) []byte {
	t.Helper()
	k, err := EncodeKey(types, vals)
	if err != nil {
		t.Fatalf("EncodeKey(%v): %v", vals, err)
	}
	return k
}

func TestKeyBytesMatchTheDocumentedFormat(t *testing.T) {
	cases := []struct {
		types []Type
		vals  []Value
		want  string
	}{
		{[]Type{Text, Int64}, []Value{TextValue("a\x00b"), IntValue(-1)}, "01" + "6100ff620000" + "01" + "7fffffffffffffff"},
		{[]Type{Text, Int64}, []Value{Null(Text), IntValue(5)}, "00" + "01" + "8000000000000005"},
		{[]Type{Bool, Float64}, []Value{BoolValue(true), FloatValue(1)}, "0101" + "01" + "bff0000000000000"},
		{[]Type{Bytes}, []Value{BytesValue(nil)}, "01" + "0000"},
		{[]Type{Float64}, []Value{FloatValue(math.Copysign(0, -1))}, "01" + "8000000000000000"},
		{nil, nil, ""},
	}
	for _, c := range cases {
		if got := hex.EncodeToString(mustKey(t, c.types, c.vals)); got != c.want {
			t.Errorf("%v: got %s, want %s", c.vals, got, c.want)
		}
	}
	k, err := AppendKey([]byte("prefix"), []Type{Bool}, []Value{BoolValue(false)})
	if err != nil || string(k) != "prefix\x01\x00" {
		t.Errorf("AppendKey must append: %q %v", k, err)
	}
}

func TestNullSortsBeforeEveryValueOfEveryType(t *testing.T) {
	for _, typ := range allTypes {
		null := mustKey(t, []Type{typ}, []Value{Null(typ)})
		r := rand.New(rand.NewSource(int64(typ)))
		for i := 0; i < 200; i++ {
			v := mustKey(t, []Type{typ}, []Value{randValue(r, typ, false)})
			if bytes.Compare(null, v) >= 0 {
				t.Fatalf("%s: NULL key % x does not sort before % x", typ, null, v)
			}
		}
	}
}

func TestStringEscapingKeepsPrefixesAndZeroBytesInOrder(t *testing.T) {
	ordered := []string{"", "\x00", "\x00\x00", "\x00\x01", "\x00\xff", "\x01", "a", "a\x00", "a\x00\x00", "a\x00b", "a\x01", "ab", "ab\x00", "b", "\xff", "\xff\x00", "\xff\xff"}
	for _, typ := range []Type{Text, Bytes} {
		var keys [][]byte
		for _, s := range ordered {
			v := TextValue(s)
			if typ == Bytes {
				v = BytesValue([]byte(s))
			}
			keys = append(keys, mustKey(t, []Type{typ, Int64}, []Value{v, IntValue(0)}))
		}
		for i := 1; i < len(keys); i++ {
			if bytes.Compare(keys[i-1], keys[i]) >= 0 {
				t.Errorf("%s: %q should sort before %q:\n% x\n% x", typ, ordered[i-1], ordered[i], keys[i-1], keys[i])
			}
		}
	}
}

func TestNaiveConcatenationWouldMisorderCompositeKeysButEncodeKeyDoesNot(t *testing.T) {
	a := []Value{TextValue("a"), IntValue(9)}
	b := []Value{TextValue("ab"), IntValue(1)}
	if CompareTuples(a, b) >= 0 {
		t.Fatal("(a, 9) comes before (ab, 1) by value")
	}
	naive := func(vals []Value) []byte {
		return codec.AppendKeyInt64([]byte(vals[0].Text()), vals[1].Int())
	}
	if bytes.Compare(naive(a), naive(b)) <= 0 {
		t.Fatal("the naive encoding was expected to get this pair wrong")
	}
	types := []Type{Text, Int64}
	if bytes.Compare(mustKey(t, types, a), mustKey(t, types, b)) >= 0 {
		t.Fatal("EncodeKey must order (a, 9) before (ab, 1)")
	}
}

func TestKeyOrderEqualsValueOrderForRandomTuples(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	pairs := 0
	for round := 0; round < 300; round++ {
		types := make([]Type, 1+r.Intn(4))
		for i := range types {
			types[i] = allTypes[r.Intn(len(allTypes))]
		}
		tuples := make([][]Value, 30)
		keys := make([][]byte, len(tuples))
		for i := range tuples {
			tuples[i] = randTuple(r, types)
			if i > 0 && r.Intn(3) == 0 {
				copy(tuples[i], tuples[r.Intn(i)][:r.Intn(len(types))])
			}
			keys[i] = mustKey(t, types, tuples[i])
		}
		for i := range tuples {
			for j := range tuples {
				pairs++
				want := sign(CompareTuples(tuples[i], tuples[j]))
				if got := sign(bytes.Compare(keys[i], keys[j])); got != want {
					t.Fatalf("types %v\n%v vs %v\nvalue order %d, key order %d\n% x\n% x", types, tuples[i], tuples[j], want, got, keys[i], keys[j])
				}
			}
		}
	}
	t.Logf("checked %d ordered pairs", pairs)
}

func TestEncodedKeysArePrefixFreeSoARowIDSuffixKeepsTheOrder(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	for round := 0; round < 200; round++ {
		types := make([]Type, 1+r.Intn(3))
		for i := range types {
			types[i] = allTypes[r.Intn(len(allTypes))]
		}
		type entry struct {
			vals []Value
			full []byte
		}
		var entries []entry
		for i := 0; i < 25; i++ {
			vals := randTuple(r, types)
			k := mustKey(t, types, vals)
			suffix := make([]byte, 6)
			r.Read(suffix)
			entries = append(entries, entry{vals, append(k, suffix...)})
			for _, other := range entries[:len(entries)-1] {
				ok := mustKey(t, types, other.vals)
				if !bytes.Equal(k, ok) && (bytes.HasPrefix(k, ok) || bytes.HasPrefix(ok, k)) {
					t.Fatalf("% x and % x: one key is a prefix of the other", k, ok)
				}
			}
		}
		sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].full, entries[j].full) < 0 })
		for i := 1; i < len(entries); i++ {
			if CompareTuples(entries[i-1].vals, entries[i].vals) > 0 {
				t.Fatalf("with row id suffixes, %v sorted after %v", entries[i-1].vals, entries[i].vals)
			}
		}
	}
}

func TestDecodeKeyRoundTripsAndReportsHowManyBytesItUsed(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	for i := 0; i < 2000; i++ {
		types := make([]Type, r.Intn(5))
		for j := range types {
			types[j] = allTypes[r.Intn(len(allTypes))]
		}
		vals := randTuple(r, types)
		key := mustKey(t, types, vals)
		withRowID := append(append([]byte(nil), key...), 0, 0, 0, 7, 0, 3)
		got, n, err := DecodeKey(types, withRowID)
		if err != nil || n != len(key) {
			t.Fatalf("DecodeKey(% x) = n %d, err %v; want n %d", withRowID, n, err, len(key))
		}
		for j := range vals {
			if types[j] == Float64 {
				if Compare(got[j], vals[j]) != 0 || got[j].IsNull() != vals[j].IsNull() {
					t.Fatalf("float %v came back as %v", vals[j], got[j])
				}
				continue
			}
			if !Equal(got[j], vals[j]) {
				t.Fatalf("column %d: %v came back as %v", j, vals[j], got[j])
			}
		}
	}
}

func TestDecodeKeyRejectsCorruptKeys(t *testing.T) {
	cases := []struct {
		name  string
		types []Type
		key   []byte
	}{
		{"empty", []Type{Int64}, nil},
		{"bad tag", []Type{Int64}, []byte{2}},
		{"short int", []Type{Int64}, []byte{1, 1, 2, 3}},
		{"short float", []Type{Float64}, []byte{1, 1}},
		{"bool 2", []Type{Bool}, []byte{1, 2}},
		{"no bool byte", []Type{Bool}, []byte{1}},
		{"no terminator", []Type{Text}, []byte{1, 'a'}},
		{"ends after zero", []Type{Text}, []byte{1, 'a', 0}},
		{"bad escape", []Type{Bytes}, []byte{1, 0, 5, 0, 0}},
		{"second column missing", []Type{Bool, Int64}, []byte{1, 1}},
	}
	for _, c := range cases {
		if _, _, err := DecodeKey(c.types, c.key); !errors.Is(err, ErrBadKey) {
			t.Errorf("%s: got %v, want ErrBadKey", c.name, err)
		}
	}
	if _, _, err := DecodeKey([]Type{0}, []byte{0}); !errors.Is(err, ErrBadType) {
		t.Errorf("bad type: %v", err)
	}
}

func TestEncodeKeyRejectsBadInput(t *testing.T) {
	if _, err := EncodeKey([]Type{Int64}, nil); !errors.Is(err, ErrArity) {
		t.Errorf("arity: %v", err)
	}
	if _, err := EncodeKey([]Type{Int64}, []Value{TextValue("1")}); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("type: %v", err)
	}
	if _, err := EncodeKey([]Type{Int64}, []Value{Null(Text)}); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("null of another type: %v", err)
	}
	if _, err := EncodeKey([]Type{9}, []Value{{}}); !errors.Is(err, ErrBadType) {
		t.Errorf("bad type: %v", err)
	}
}

func TestEncodeKeyRejectsExtraValuesInsteadOfDroppingThem(t *testing.T) {
	if _, err := EncodeKey([]Type{Int64}, []Value{IntValue(1), IntValue(2)}); !errors.Is(err, ErrArity) {
		t.Errorf("EncodeKey with an extra value: %v", err)
	}
	if _, err := AppendKey([]byte{7}, nil, []Value{BoolValue(true)}); !errors.Is(err, ErrArity) {
		t.Errorf("AppendKey with a value and no types: %v", err)
	}
}

func TestDecodeKeyRejectsEveryTagOtherThanNullAndPresent(t *testing.T) {
	for tag := 2; tag <= 0xFF; tag++ {
		if _, _, err := DecodeKey([]Type{Bool}, []byte{byte(tag), 1}); !errors.Is(err, ErrBadKey) {
			t.Errorf("tag %#02x: got %v, want ErrBadKey", tag, err)
		}
	}
	if v, n, err := DecodeKey([]Type{Bool}, []byte{KeyNull}); err != nil || n != 1 || !v[0].IsNull() {
		t.Errorf("NULL tag: %v %d %v", v, n, err)
	}
	if v, n, err := DecodeKey([]Type{Bool}, []byte{KeyPresent, 1}); err != nil || n != 2 || !v[0].Bool() {
		t.Errorf("present tag: %v %d %v", v, n, err)
	}
}
