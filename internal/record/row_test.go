package record

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"math/rand"
	"strings"
	"testing"
)

func goldenUsersRow() []Value {
	return []Value{IntValue(42), TextValue("suhail"), Null(Int64), FloatValue(9.1), BoolValue(true), BytesValue([]byte{0xCA, 0xFE})}
}

const goldenUsersHex = "0001" + "0006" + "04" +
	"000000000000002a" + "0000000000000000" + "4022333333333333" + "01" +
	"0006" + "0008" +
	"73756861696c" + "cafe"

func TestRowLayoutMatchesTheDocumentedBytes(t *testing.T) {
	row := mustEncode(t, usersV1(), goldenUsersRow())
	if got := hex.EncodeToString(row); got != goldenUsersHex {
		t.Fatalf("row bytes drifted:\n got %s\nwant %s", got, goldenUsersHex)
	}
	if len(row) != 42 {
		t.Fatalf("row is %d bytes, want 42", len(row))
	}
}

func TestEveryTypeRoundTripsIncludingNullsAndEmptyStrings(t *testing.T) {
	s := Schema{Version: 4, Columns: []Column{
		{ID: 1, Name: "i", Type: Int64, Nullable: true},
		{ID: 2, Name: "f", Type: Float64, Nullable: true},
		{ID: 3, Name: "b", Type: Bool, Nullable: true},
		{ID: 4, Name: "t", Type: Text, Nullable: true},
		{ID: 5, Name: "y", Type: Bytes, Nullable: true},
		{ID: 6, Name: "i2", Type: Int64},
		{ID: 7, Name: "t2", Type: Text},
		{ID: 8, Name: "y2", Type: Bytes},
	}}
	rows := [][]Value{
		{Null(Int64), Null(Float64), Null(Bool), Null(Text), Null(Bytes), IntValue(0), TextValue(""), BytesValue(nil)},
		{IntValue(math.MinInt64), FloatValue(math.Copysign(0, -1)), BoolValue(false), TextValue(""), BytesValue([]byte{}),
			IntValue(math.MaxInt64), TextValue("\x00"), BytesValue([]byte{0})},
		{IntValue(-1), FloatValue(math.NaN()), BoolValue(true), TextValue("héllo"), BytesValue([]byte{0xff, 0}),
			IntValue(1), TextValue(strings.Repeat("z", 300)), BytesValue([]byte("x"))},
		{IntValue(7), FloatValue(math.Inf(-1)), Null(Bool), Null(Text), BytesValue(nil), IntValue(8), TextValue("a"), BytesValue(nil)},
	}
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		vals := make([]Value, len(s.Columns))
		for j, c := range s.Columns {
			vals[j] = randValue(r, c.Type, c.Nullable)
		}
		rows = append(rows, vals)
	}
	for _, vals := range rows {
		row := mustEncode(t, s, vals)
		got, err := Decode(nil, s, row)
		if err != nil {
			t.Fatalf("Decode(%v): %v", vals, err)
		}
		if !sameValues(got, vals) {
			t.Fatalf("round trip:\n got %v\nwant %v", got, vals)
		}
		for j := range s.Columns {
			f, err := Field(nil, s, row, j)
			if err != nil || !Equal(f, vals[j]) {
				t.Fatalf("Field %d = %v (%v), want %v", j, f, err, vals[j])
			}
		}
		if v, err := RowVersion(row); err != nil || v != 4 {
			t.Fatalf("RowVersion = %d (%v)", v, err)
		}
	}
	if got, err := Decode(nil, s, mustEncode(t, s, rows[0])); err != nil || got[6].IsNull() || got[6].Text() != "" {
		t.Fatalf("an empty string must decode as an empty string, not NULL: %v %v", got, err)
	}
}

func TestZeroColumnSchemaEncodesToAFourByteHeader(t *testing.T) {
	s := Schema{Version: 0x0102}
	row := mustEncode(t, s, nil)
	if !bytes.Equal(row, []byte{1, 2, 0, 0}) {
		t.Fatalf("got % x", row)
	}
	got, err := Decode(nil, s, row)
	if err != nil || len(got) != 0 {
		t.Fatalf("got %v %v", got, err)
	}
}

func TestFixedColumnsSitAtTheSameOffsetWhateverTheStrings(t *testing.T) {
	s := usersV1()
	short := mustEncode(t, s, []Value{IntValue(5), TextValue(""), IntValue(30), FloatValue(1.5), BoolValue(true), Null(Bytes)})
	long := mustEncode(t, s, []Value{IntValue(5), TextValue(strings.Repeat("q", 1000)), IntValue(30), FloatValue(1.5), BoolValue(true), BytesValue(make([]byte, 500))})
	const fixedStart, fixedEnd = 5, 5 + 25
	if !bytes.Equal(short[fixedStart:fixedEnd], long[fixedStart:fixedEnd]) {
		t.Fatalf("fixed area moved:\n% x\n% x", short[fixedStart:fixedEnd], long[fixedStart:fixedEnd])
	}
	withNull := mustEncode(t, s, []Value{IntValue(5), TextValue("zz"), Null(Int64), FloatValue(1.5), BoolValue(true), Null(Bytes)})
	if !bytes.Equal(withNull[13:21], make([]byte, 8)) {
		t.Fatalf("a NULL int64 must keep its 8 bytes, zeroed: % x", withNull[13:21])
	}
	if !bytes.Equal(withNull[21:30], short[21:30]) {
		t.Fatal("a NULL in an earlier column moved a later fixed column")
	}
}

func TestEncodeRejectsBadInput(t *testing.T) {
	s := usersV1()
	good := goldenUsersRow()
	swap := func(i int, v Value) []Value {
		out := append([]Value(nil), good...)
		out[i] = v
		return out
	}
	tooMany := Schema{}
	for i := 0; i <= MaxColumns; i++ {
		tooMany.Columns = append(tooMany.Columns, Column{ID: uint16(i + 1), Type: Bool})
	}
	cases := []struct {
		name   string
		schema Schema
		vals   []Value
		want   error
	}{
		{"too few values", s, good[:5], ErrArity},
		{"too many values", s, append(append([]Value(nil), good...), IntValue(1)), ErrArity},
		{"wrong type", s, swap(0, TextValue("42")), ErrTypeMismatch},
		{"zero value", s, swap(1, Value{}), ErrTypeMismatch},
		{"typed null of another type", s, swap(2, Null(Text)), ErrTypeMismatch},
		{"null in not null", s, swap(0, Null(Int64)), ErrNullNotAllowed},
		{"null bool in not null", s, swap(4, Null(Bool)), ErrNullNotAllowed},
		{"unknown column type", Schema{Columns: []Column{{ID: 1, Type: 42}}}, []Value{IntValue(1)}, ErrBadType},
		{"too many columns", tooMany, nil, ErrBadSchema},
	}
	for _, c := range cases {
		if _, err := Encode(c.schema, c.vals); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
}

func TestRowAtExactlyMaxRowSizeEncodesAndOneMoreByteDoesNot(t *testing.T) {
	s := Schema{Version: 1, Columns: []Column{{ID: 1, Name: "t", Type: Text}, {ID: 2, Name: "u", Type: Text}}}
	overhead := HeaderSize + 1 + 2*2
	fits := strings.Repeat("a", MaxRowSize-overhead-1)
	row, err := Encode(s, []Value{TextValue(fits), TextValue("b")})
	if err != nil || len(row) != MaxRowSize {
		t.Fatalf("len %d, err %v", len(row), err)
	}
	got, err := Decode(nil, s, row)
	if err != nil || got[0].Text() != fits || got[1].Text() != "b" {
		t.Fatalf("max-size row did not round trip: %v", err)
	}
	if f, err := Field(nil, s, row, 1); err != nil || f.Text() != "b" {
		t.Fatalf("Field on the last column of a max-size row: %v %v", f, err)
	}
	if _, err := Encode(s, []Value{TextValue(fits), TextValue("bc")}); !errors.Is(err, ErrRowTooLarge) {
		t.Fatalf("one byte over: %v", err)
	}
}

func TestDecodeRejectsEveryCorruptOrNonCanonicalRow(t *testing.T) {
	s := usersV1()
	golden := mustEncode(t, s, goldenUsersRow())
	mutate := func(f func(b []byte) []byte) []byte {
		return f(append([]byte(nil), golden...))
	}
	cases := map[string][]byte{
		"empty":                    {},
		"three bytes":              golden[:3],
		"column count 7":           mutate(func(b []byte) []byte { b[3] = 7; return b }),
		"cut inside fixed area":    golden[:20],
		"padding null bit":         mutate(func(b []byte) []byte { b[4] |= 0x80; return b }),
		"null bit on not null id":  mutate(func(b []byte) []byte { b[4] |= 0x01; return b }),
		"null int with bytes":      mutate(func(b []byte) []byte { b[20] = 1; return b }),
		"bool byte 2":              mutate(func(b []byte) []byte { b[29] = 2; return b }),
		"var end goes backwards":   mutate(func(b []byte) []byte { b[33] = 5; return b }),
		"var end past the row":     mutate(func(b []byte) []byte { b[31] = 0xff; return b }),
		"null text with bytes":     mutate(func(b []byte) []byte { b[4] |= 0x02; return b }),
		"one trailing byte":        mutate(func(b []byte) []byte { return append(b, 0) }),
		"last byte missing":        golden[:len(golden)-1],
		"null float with bytes":    mutate(func(b []byte) []byte { b[4] |= 0x08; return b }),
		"null bytes col has bytes": mutate(func(b []byte) []byte { b[4] |= 0x20; return b }),
	}
	for name, row := range cases {
		if _, err := Decode(nil, s, row); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: got %v, want ErrCorrupt", name, err)
		}
		for i := range s.Columns {
			_, _ = Field(nil, s, row, i)
		}
	}
	zeroed := mustEncode(t, s, []Value{IntValue(0), TextValue(""), Null(Int64), Null(Float64), BoolValue(false), Null(Bytes)})
	for _, bit := range []byte{0x01, 0x10} {
		row := append([]byte(nil), zeroed...)
		row[4] |= bit
		if _, err := Decode(nil, s, row); !errors.Is(err, ErrCorrupt) {
			t.Errorf("null bit %#x on a zeroed NOT NULL column: %v", bit, err)
		}
	}
	text := Schema{Version: 1, Columns: []Column{{ID: 1, Name: "t", Type: Text}}}
	if _, err := Decode(nil, text, []byte{0, 1, 0, 1, 1, 0, 0}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("null bit on an empty NOT NULL text column: %v", err)
	}
	nb := Schema{Version: 1, Columns: []Column{{ID: 1, Name: "b", Type: Bool, Nullable: true}}}
	if _, err := Decode(nil, nb, []byte{0, 1, 0, 1, 0, 1, 1}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("bool row with a trailing byte: %v", err)
	}
	if _, err := Decode(nil, nb, []byte{0, 1, 0, 1, 1, 1}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("null bool with a non-zero byte: %v", err)
	}
	if got, err := Decode(nil, nb, []byte{0, 1, 0, 1, 1, 0}); err != nil || !got[0].IsNull() {
		t.Errorf("canonical null bool: %v %v", got, err)
	}
	if _, err := Decode(nil, Schema{Version: 1, Columns: []Column{{ID: 1, Type: 99}}}, []byte{0, 1, 0, 1, 0}); !errors.Is(err, ErrBadSchema) {
		t.Errorf("a schema with a bad type: %v", err)
	}
	if _, err := RowVersion([]byte{1}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("RowVersion of one byte: %v", err)
	}
}

func TestFieldReadsOnlyTheBytesOfItsOwnColumn(t *testing.T) {
	s := usersV1()
	row := mustEncode(t, s, goldenUsersRow())
	row[31] = 0xff
	if _, err := Decode(nil, s, row); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("whole-row decode must see the damage: %v", err)
	}
	for _, i := range []int{0, 2, 3, 4} {
		v, err := Field(nil, s, row, i)
		if err != nil || !Equal(v, goldenUsersRow()[i]) {
			t.Errorf("Field %d = %v (%v) despite damage only in column 1", i, v, err)
		}
	}
	if _, err := Field(nil, s, row, 1); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Field 1 should see its own broken end offset: %v", err)
	}
	if _, err := Field(nil, s, row, 5); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Field 5 starts where column 1 claims to end: %v", err)
	}
}

func TestFieldRejectsOutOfRangeIndexesAndCorruptBytes(t *testing.T) {
	s := usersV1()
	row := mustEncode(t, s, goldenUsersRow())
	for _, i := range []int{-1, 6, 100} {
		if _, err := Field(nil, s, row, i); !errors.Is(err, ErrNoColumn) {
			t.Errorf("Field(%d): %v", i, err)
		}
	}
	if _, err := Field(nil, s, row[:2], 0); !errors.Is(err, ErrCorrupt) {
		t.Errorf("short header: %v", err)
	}
	if _, err := Field(nil, s, row[:25], 5); !errors.Is(err, ErrCorrupt) {
		t.Errorf("short fixed area: %v", err)
	}
	bad := append([]byte(nil), row...)
	bad[3] = 9
	if _, err := Field(nil, s, bad, 0); !errors.Is(err, ErrCorrupt) {
		t.Errorf("wrong column count: %v", err)
	}
	bad = append([]byte(nil), row...)
	bad[29] = 7
	if _, err := Field(nil, s, bad, 4); !errors.Is(err, ErrCorrupt) {
		t.Errorf("bool byte 7: %v", err)
	}
	bad = append([]byte(nil), row...)
	bad[4] |= 0x01
	if _, err := Field(nil, s, bad, 0); !errors.Is(err, ErrCorrupt) {
		t.Errorf("null bit on a NOT NULL column: %v", err)
	}
	badSchema := Schema{Version: 1, Columns: []Column{{ID: 1, Type: Int64}, {ID: 2, Type: 0}}}
	if _, err := Field(nil, badSchema, []byte{0, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0}, 0); !errors.Is(err, ErrBadSchema) {
		t.Errorf("schema with a bad type: %v", err)
	}
}

func TestASchemaWithExactlyMaxColumnsValidatesEncodesAndDecodes(t *testing.T) {
	s := Schema{Version: 1}
	vals := make([]Value, MaxColumns)
	for i := range vals {
		s.Columns = append(s.Columns, Column{ID: uint16(i + 1), Name: "c", Type: Bool, Nullable: true})
		switch i % 3 {
		case 0:
			vals[i] = BoolValue(true)
		case 1:
			vals[i] = Null(Bool)
		default:
			vals[i] = BoolValue(false)
		}
	}
	if err := s.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	row := mustEncode(t, s, vals)
	if want := HeaderSize + (MaxColumns+7)/8 + MaxColumns; len(row) != want {
		t.Fatalf("row is %d bytes, want %d", len(row), want)
	}
	got, err := Decode(nil, s, row)
	if err != nil || !sameValues(got, vals) {
		t.Fatalf("Decode: %v", err)
	}
	for _, i := range []int{0, 1, MaxColumns - 1} {
		if v, err := Field(nil, s, row, i); err != nil || !Equal(v, vals[i]) {
			t.Fatalf("Field %d = %v (%v), want %v", i, v, err, vals[i])
		}
	}
}

func TestARowThatClaimsFewerColumnsThanItsSchemaIsCorrupt(t *testing.T) {
	s := usersV1()
	golden := mustEncode(t, s, goldenUsersRow())
	for _, n := range []byte{0, 1, 5} {
		row := append([]byte(nil), golden...)
		row[3] = n
		if _, err := Decode(nil, s, row); !errors.Is(err, ErrCorrupt) {
			t.Errorf("count %d: Decode gave %v, want ErrCorrupt", n, err)
		}
		for i := range s.Columns {
			if _, err := Field(nil, s, row, i); !errors.Is(err, ErrCorrupt) {
				t.Errorf("count %d: Field %d gave %v, want ErrCorrupt", n, i, err)
			}
		}
	}
}

func TestEveryPaddingBitOfTheNullBitmapIsChecked(t *testing.T) {
	cases := []struct {
		s    Schema
		vals []Value
	}{
		{usersV1(), goldenUsersRow()},
		{Schema{Version: 1, Columns: []Column{{ID: 1, Name: "b", Type: Bool, Nullable: true}}}, []Value{Null(Bool)}},
	}
	for _, tc := range cases {
		golden := mustEncode(t, tc.s, tc.vals)
		for bit := len(tc.s.Columns); bit < 8; bit++ {
			row := append([]byte(nil), golden...)
			row[HeaderSize] |= 1 << bit
			if _, err := Decode(nil, tc.s, row); !errors.Is(err, ErrCorrupt) {
				t.Errorf("%d columns, padding bit %d: got %v, want ErrCorrupt", len(tc.s.Columns), bit, err)
			}
		}
	}
}

func TestFieldRejectsEveryBoolByteAboveOne(t *testing.T) {
	s := usersV1()
	golden := mustEncode(t, s, goldenUsersRow())
	for b := 2; b <= 0xFF; b++ {
		row := append([]byte(nil), golden...)
		row[29] = byte(b)
		if _, err := Field(nil, s, row, 4); !errors.Is(err, ErrCorrupt) {
			t.Errorf("bool byte %d: Field gave %v, want ErrCorrupt", b, err)
		}
		if _, err := Decode(nil, s, row); !errors.Is(err, ErrCorrupt) {
			t.Errorf("bool byte %d: Decode gave %v, want ErrCorrupt", b, err)
		}
	}
}

func TestEveryTruncationOfARowIsRejectedWithoutPanicking(t *testing.T) {
	cases := []struct {
		s    Schema
		vals []Value
	}{
		{usersV1(), goldenUsersRow()},
		{Schema{Version: 1, Columns: []Column{{ID: 1, Name: "n", Type: Int64}, {ID: 2, Name: "b", Type: Bool}}},
			[]Value{IntValue(-5), BoolValue(true)}},
		{Schema{Version: 1, Columns: []Column{{ID: 1, Name: "n", Type: Int64}, {ID: 2, Name: "t", Type: Text}}},
			[]Value{IntValue(9), TextValue("xyz")}},
	}
	for _, tc := range cases {
		row := mustEncode(t, tc.s, tc.vals)
		for i := 0; i < len(row); i++ {
			cut := row[:i:i]
			if _, err := Decode(nil, tc.s, cut); !errors.Is(err, ErrCorrupt) {
				t.Errorf("%d of %d bytes: Decode gave %v, want ErrCorrupt", i, len(row), err)
			}
			for j := range tc.s.Columns {
				v, err := Field(nil, tc.s, cut, j)
				if err != nil && !errors.Is(err, ErrCorrupt) {
					t.Errorf("%d of %d bytes: Field %d gave %v", i, len(row), j, err)
				}
				if err == nil && !Equal(v, tc.vals[j]) {
					t.Errorf("%d of %d bytes: Field %d = %v, want %v", i, len(row), j, v, tc.vals[j])
				}
			}
		}
	}
}
