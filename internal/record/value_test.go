package record

import (
	"math"
	"testing"
)

func TestEachTypeHasANameAWidthAndAFixedFlag(t *testing.T) {
	cases := []struct {
		typ   Type
		name  string
		width int
		fixed bool
	}{
		{Int64, "int64", 8, true},
		{Float64, "float64", 8, true},
		{Bool, "bool", 1, true},
		{Text, "text", 0, false},
		{Bytes, "bytes", 0, false},
	}
	for _, c := range cases {
		if !c.typ.Valid() || c.typ.String() != c.name || c.typ.Width() != c.width || c.typ.Fixed() != c.fixed {
			t.Errorf("%d: valid=%v name=%q width=%d fixed=%v", c.typ, c.typ.Valid(), c.typ.String(), c.typ.Width(), c.typ.Fixed())
		}
	}
	for _, bad := range []Type{0, 6, 255} {
		if bad.Valid() || bad.Fixed() || bad.Width() != 0 {
			t.Errorf("type %d should be invalid", bad)
		}
	}
	if Type(9).String() != "type(9)" {
		t.Errorf("got %q", Type(9).String())
	}
}

func TestValueAccessorsReturnTheStoredValueAndZeroForOtherTypes(t *testing.T) {
	if v := IntValue(-7); v.Int() != -7 || v.Type() != Int64 || v.IsNull() || !v.Valid() || v.Float() != 0 || v.Text() != "" {
		t.Errorf("int accessors: %v", v)
	}
	if v := FloatValue(2.5); v.Float() != 2.5 || v.Int() != 0 || v.Bool() {
		t.Errorf("float accessors: %v", v)
	}
	if v := BoolValue(true); !v.Bool() || v.Int() != 0 {
		t.Errorf("bool accessors: %v", v)
	}
	if v := BoolValue(false); v.Bool() {
		t.Errorf("false came back true")
	}
	if v := TextValue("hi"); v.Text() != "hi" || v.Bytes() != nil {
		t.Errorf("text accessors: %v", v)
	}
	if v := BytesValue([]byte{1, 2}); string(v.Bytes()) != "\x01\x02" || v.Text() != "" {
		t.Errorf("bytes accessors: %v", v)
	}
	for _, typ := range allTypes {
		n := Null(typ)
		if !n.IsNull() || n.Type() != typ || !n.Valid() || n.Int() != 0 || n.Float() != 0 || n.Bool() || n.Text() != "" || n.Bytes() != nil {
			t.Errorf("Null(%s) accessors leak a value", typ)
		}
	}
	var zero Value
	if zero.Valid() {
		t.Error("the zero Value must not be valid")
	}
}

func TestBytesValueCopiesItsInputAndItsOutput(t *testing.T) {
	in := []byte("abc")
	v := BytesValue(in)
	in[0] = 'X'
	out := v.Bytes()
	out[1] = 'Y'
	if string(v.Bytes()) != "abc" {
		t.Fatalf("value changed through an alias: %q", v.Bytes())
	}
}

func TestValueStringShowsReadableLiterals(t *testing.T) {
	cases := map[string]Value{
		"42":        IntValue(42),
		"-2.5":      FloatValue(-2.5),
		"true":      BoolValue(true),
		`"a\x00b"`:  TextValue("a\x00b"),
		"x'00ff'":   BytesValue([]byte{0, 0xff}),
		"NULL":      Null(Text),
		"<invalid>": {},
	}
	for want, v := range cases {
		if got := v.String(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

func TestEqualIsExactWhileCompareTreatsNegativeZeroAsZero(t *testing.T) {
	negZero := FloatValue(math.Copysign(0, -1))
	if Equal(negZero, FloatValue(0)) {
		t.Error("Equal must compare float bits exactly")
	}
	if Compare(negZero, FloatValue(0)) != 0 {
		t.Error("Compare must treat -0 and +0 as the same number")
	}
	if !Equal(FloatValue(math.NaN()), FloatValue(math.NaN())) {
		t.Error("the same NaN bits must be Equal")
	}
	if Equal(Null(Int64), Null(Text)) || !Equal(Null(Bool), Null(Bool)) || Equal(Null(Int64), IntValue(0)) {
		t.Error("NULL equality is by type")
	}
	if Equal(TextValue("a"), BytesValue([]byte("a"))) {
		t.Error("text and bytes with the same content are different values")
	}
}

func TestCompareOrdersNullFirstThenByValue(t *testing.T) {
	ordered := [][]Value{
		{Null(Int64), IntValue(math.MinInt64), IntValue(-1), IntValue(0), IntValue(1), IntValue(math.MaxInt64)},
		{Null(Float64), FloatValue(math.Inf(-1)), FloatValue(-1), FloatValue(-math.SmallestNonzeroFloat64), FloatValue(0),
			FloatValue(math.SmallestNonzeroFloat64), FloatValue(1), FloatValue(math.Inf(1)), FloatValue(math.NaN())},
		{Null(Bool), BoolValue(false), BoolValue(true)},
		{Null(Text), TextValue(""), TextValue("\x00"), TextValue("a"), TextValue("a\x00"), TextValue("ab"), TextValue("b")},
		{Null(Bytes), BytesValue(nil), BytesValue([]byte{0}), BytesValue([]byte{0xff})},
	}
	for _, list := range ordered {
		for i := range list {
			for j := range list {
				want := sign(i - j)
				if got := Compare(list[i], list[j]); got != want {
					t.Errorf("Compare(%v, %v) = %d, want %d", list[i], list[j], got, want)
				}
			}
		}
	}
	if Compare(FloatValue(math.NaN()), FloatValue(-math.NaN())) != 0 {
		t.Error("every NaN compares equal to every other NaN")
	}
	if Compare(IntValue(5), TextValue("")) >= 0 || Compare(TextValue(""), IntValue(5)) <= 0 {
		t.Error("values of different types order by type")
	}
}

func TestCompareTuplesIsLexicographicWithShorterPrefixFirst(t *testing.T) {
	a := []Value{IntValue(1), TextValue("b")}
	b := []Value{IntValue(1), TextValue("c")}
	c := []Value{IntValue(2)}
	prefix := []Value{IntValue(1)}
	if CompareTuples(a, b) != -1 || CompareTuples(b, a) != 1 || CompareTuples(a, a) != 0 {
		t.Error("second column decides when the first ties")
	}
	if CompareTuples(b, c) != -1 {
		t.Error("first column decides first")
	}
	if CompareTuples(prefix, a) != -1 || CompareTuples(a, prefix) != 1 {
		t.Error("a proper prefix sorts first")
	}
}

func TestEqualTellsApartDifferentValuesOfTheSameType(t *testing.T) {
	different := [][2]Value{
		{TextValue("a"), TextValue("b")},
		{TextValue(""), TextValue("\x00")},
		{TextValue("ab"), TextValue("a")},
		{BytesValue([]byte{1}), BytesValue([]byte{2})},
		{BytesValue(nil), BytesValue([]byte{0})},
		{IntValue(1), IntValue(2)},
		{BoolValue(true), BoolValue(false)},
		{FloatValue(1), FloatValue(2)},
	}
	for _, p := range different {
		if Equal(p[0], p[1]) || Equal(p[1], p[0]) {
			t.Errorf("Equal(%v, %v) is true", p[0], p[1])
		}
	}
	if !Equal(TextValue("a\x00b"), TextValue("a\x00b")) || !Equal(BytesValue([]byte{9, 0}), BytesValue([]byte{9, 0})) {
		t.Error("equal strings must be Equal")
	}
}
