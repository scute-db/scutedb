package record

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

func fuzzSchemas() []Schema {
	return []Schema{
		usersV1(),
		usersV2(),
		{Version: 3, Columns: []Column{
			{ID: 1, Name: "i", Type: Int64, Nullable: true},
			{ID: 2, Name: "t", Type: Text, Nullable: true},
			{ID: 3, Name: "b", Type: Bool, Nullable: true},
			{ID: 4, Name: "y", Type: Bytes, Nullable: true},
			{ID: 5, Name: "f", Type: Float64, Nullable: true},
		}},
		{Version: 4},
		{Version: 5, Columns: []Column{{ID: 2, Name: "t", Type: Text}, {ID: 9, Name: "n", Type: Int64, Default: IntValue(1)}}},
	}
}

func FuzzDecodeNeverPanicsAndAcceptsOnlyCanonicalRows(f *testing.F) {
	schemas := fuzzSchemas()
	for i, s := range schemas {
		vals := make([]Value, len(s.Columns))
		for j, c := range s.Columns {
			vals[j] = Null(c.Type)
			if !c.Nullable {
				vals[j] = Value{typ: c.Type, str: ""}
			}
		}
		row, err := Encode(s, vals)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(uint8(i), row)
	}
	row, _ := Encode(usersV1(), goldenUsersRow())
	f.Add(uint8(0), row)
	f.Add(uint8(1), row)
	f.Add(uint8(4), []byte{0, 1, 0, 6, 0xff, 0xff, 0xff})
	f.Add(uint8(2), []byte{0, 3, 0, 5, 0x1f})

	resolve := resolverOf(schemas...)
	f.Fuzz(func(t *testing.T, sel uint8, row []byte) {
		target := schemas[int(sel)%len(schemas)]
		vals, err := Decode(resolve, target, row)
		for i := range target.Columns {
			fv, ferr := Field(resolve, target, row, i)
			if err == nil && (ferr != nil || !Equal(fv, vals[i])) {
				t.Fatalf("Decode gave %v for column %d, Field gave %v (%v)", vals[i], i, fv, ferr)
			}
		}
		if err != nil {
			return
		}
		if ver, _ := RowVersion(row); ver != target.Version {
			return
		}
		again, err := Encode(target, vals)
		if err != nil {
			t.Fatalf("a decoded row does not re-encode: %v", err)
		}
		if !bytes.Equal(again, row) {
			t.Fatalf("Decode accepted a non-canonical row:\n in % x\nout % x", row, again)
		}
	})
}

func FuzzRowRoundTrip(f *testing.F) {
	f.Add(int64(0), 0.0, false, "", []byte{}, uint8(0))
	f.Add(int64(math.MinInt64), math.Inf(-1), true, "a\x00b", []byte{0xff}, uint8(0x1f))
	f.Add(int64(-1), math.NaN(), true, "suhail", []byte(nil), uint8(0x0a))
	s := fuzzSchemas()[2]
	s.Columns = append(s.Columns, Column{ID: 6, Name: "nn", Type: Text}, Column{ID: 7, Name: "ni", Type: Int64})
	f.Fuzz(func(t *testing.T, i int64, fl float64, b bool, str string, by []byte, nulls uint8) {
		vals := []Value{IntValue(i), TextValue(str), BoolValue(b), BytesValue(by), FloatValue(fl), TextValue(str), IntValue(^i)}
		for k := 0; k < 5; k++ {
			if nulls&(1<<k) != 0 {
				vals[k] = Null(vals[k].Type())
			}
		}
		row, err := Encode(s, vals)
		if errors.Is(err, ErrRowTooLarge) && 36+2*len(str)+len(by) > MaxRowSize {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(nil, s, row)
		if err != nil || !sameValues(got, vals) {
			t.Fatalf("got %v (%v), want %v", got, err, vals)
		}
		for k := range vals {
			fv, err := Field(nil, s, row, k)
			if err != nil || !Equal(fv, vals[k]) {
				t.Fatalf("Field %d = %v (%v), want %v", k, fv, err, vals[k])
			}
		}
	})
}

func fuzzKeyTypes(sel uint8) []Type {
	n := int(sel>>6) + 1
	types := make([]Type, n)
	for i := range types {
		types[i] = allTypes[int(sel>>(2*i))%len(allTypes)]
	}
	return types
}

func FuzzDecodeKeyNeverPanicsAndIsStable(f *testing.F) {
	f.Add(uint8(0x43), []byte{1, 'a', 0, 0xff, 0, 0, 1, 0x80, 0, 0, 0, 0, 0, 0, 1})
	f.Add(uint8(0x00), []byte{0})
	f.Add(uint8(0xc0), []byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2})
	f.Add(uint8(0x03), []byte{1, 0, 5})
	f.Fuzz(func(t *testing.T, sel uint8, key []byte) {
		types := fuzzKeyTypes(sel)
		vals, n, err := DecodeKey(types, key)
		if err != nil {
			return
		}
		if n > len(key) {
			t.Fatalf("used %d of %d bytes", n, len(key))
		}
		enc, err := EncodeKey(types, vals)
		if err != nil {
			t.Fatalf("decoded values do not re-encode: %v", err)
		}
		hasFloat := false
		for _, typ := range types {
			hasFloat = hasFloat || typ == Float64
		}
		if !hasFloat && !bytes.Equal(enc, key[:n]) {
			t.Fatalf("non-canonical key accepted:\n in % x\nout % x", key[:n], enc)
		}
		again, n2, err := DecodeKey(types, enc)
		if err != nil || n2 != len(enc) || CompareTuples(again, vals) != 0 {
			t.Fatalf("second round trip: %v %d %v", again, n2, err)
		}
	})
}

func FuzzKeyOrderMatchesValueOrder(f *testing.F) {
	f.Add(int64(1), "a", 1.0, int64(1), "ab", 1.0, uint8(0))
	f.Add(int64(-1), "a\x00", -0.0, int64(-1), "a", 0.0, uint8(0x09))
	f.Add(int64(5), "", math.NaN(), int64(5), "", math.Inf(1), uint8(0x22))
	types := []Type{Int64, Text, Float64}
	f.Fuzz(func(t *testing.T, a1 int64, a2 string, a3 float64, b1 int64, b2 string, b3 float64, nulls uint8) {
		a := []Value{IntValue(a1), TextValue(a2), FloatValue(a3)}
		b := []Value{IntValue(b1), TextValue(b2), FloatValue(b3)}
		for k := 0; k < 3; k++ {
			if nulls&(1<<k) != 0 {
				a[k] = Null(types[k])
			}
			if nulls&(1<<(k+3)) != 0 {
				b[k] = Null(types[k])
			}
		}
		ka, err := EncodeKey(types, a)
		if err != nil {
			t.Fatal(err)
		}
		kb, err := EncodeKey(types, b)
		if err != nil {
			t.Fatal(err)
		}
		if want, got := sign(CompareTuples(a, b)), sign(bytes.Compare(ka, kb)); want != got {
			t.Fatalf("%v vs %v: value order %d, key order %d", a, b, want, got)
		}
	})
}
