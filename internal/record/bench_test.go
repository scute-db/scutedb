package record

import (
	"strconv"
	"testing"
)

func wideSchema() (Schema, []Value) {
	s := Schema{Version: 1}
	var vals []Value
	for i := 0; i < 64; i++ {
		c := Column{ID: uint16(i + 1), Name: "c" + strconv.Itoa(i), Nullable: true}
		switch i % 4 {
		case 0:
			c.Type = Int64
			vals = append(vals, IntValue(int64(i)))
		case 1:
			c.Type = Text
			vals = append(vals, TextValue("value number "+strconv.Itoa(i)))
		case 2:
			c.Type = Float64
			vals = append(vals, FloatValue(float64(i)/3))
		default:
			c.Type = Bytes
			vals = append(vals, BytesValue([]byte("blob-"+strconv.Itoa(i))))
		}
		s.Columns = append(s.Columns, c)
	}
	return s, vals
}

func BenchmarkEncodeUsersRow(b *testing.B) {
	s, vals := usersV1(), goldenUsersRow()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Encode(s, vals); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeUsersRow(b *testing.B) {
	s := usersV1()
	row, _ := Encode(s, goldenUsersRow())
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Decode(nil, s, row); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeOldRowUnderNewSchema(b *testing.B) {
	row, _ := Encode(usersV1(), goldenUsersRow())
	resolve := resolverOf(usersV1())
	target := usersV2()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Decode(resolve, target, row); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWideRow(b *testing.B) {
	s, vals := wideSchema()
	row, _ := Encode(s, vals)
	b.Run("Decode all 64 columns", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := Decode(nil, s, row); err != nil {
				b.Fatal(err)
			}
		}
	})
	for _, col := range []int{0, 62, 63} {
		b.Run("Field "+strconv.Itoa(col)+" "+s.Columns[col].Type.String(), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := Field(nil, s, row, col); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkEncodeKeyTextInt64(b *testing.B) {
	types := []Type{Text, Int64}
	vals := []Value{TextValue("bengaluru"), IntValue(31)}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := EncodeKey(types, vals); err != nil {
			b.Fatal(err)
		}
	}
}
