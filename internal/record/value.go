package record

import (
	"encoding/hex"
	"math"
	"strconv"
	"strings"
)

type Type uint8

const (
	Int64 Type = iota + 1
	Float64
	Bool
	Text
	Bytes
)

func (t Type) Valid() bool { return t >= Int64 && t <= Bytes }

func (t Type) Fixed() bool { return t == Int64 || t == Float64 || t == Bool }

func (t Type) Width() int {
	switch t {
	case Int64, Float64:
		return 8
	case Bool:
		return 1
	}
	return 0
}

func (t Type) String() string {
	switch t {
	case Int64:
		return "int64"
	case Float64:
		return "float64"
	case Bool:
		return "bool"
	case Text:
		return "text"
	case Bytes:
		return "bytes"
	}
	return "type(" + strconv.Itoa(int(t)) + ")"
}

type Value struct {
	typ  Type
	null bool
	bits uint64
	str  string
}

func IntValue(v int64) Value { return Value{typ: Int64, bits: uint64(v)} }

func FloatValue(f float64) Value { return Value{typ: Float64, bits: math.Float64bits(f)} }

func BoolValue(b bool) Value {
	v := Value{typ: Bool}
	if b {
		v.bits = 1
	}
	return v
}

func TextValue(s string) Value { return Value{typ: Text, str: s} }

func BytesValue(b []byte) Value { return Value{typ: Bytes, str: string(b)} }

func Null(t Type) Value { return Value{typ: t, null: true} }

func (v Value) Type() Type { return v.typ }

func (v Value) Valid() bool { return v.typ.Valid() }

func (v Value) IsNull() bool { return v.null }

func (v Value) Int() int64 {
	if v.typ != Int64 || v.null {
		return 0
	}
	return int64(v.bits)
}

func (v Value) Float() float64 {
	if v.typ != Float64 || v.null {
		return 0
	}
	return math.Float64frombits(v.bits)
}

func (v Value) Bool() bool { return v.typ == Bool && !v.null && v.bits == 1 }

func (v Value) Text() string {
	if v.typ != Text || v.null {
		return ""
	}
	return v.str
}

func (v Value) Bytes() []byte {
	if v.typ != Bytes || v.null {
		return nil
	}
	return []byte(v.str)
}

func (v Value) String() string {
	if !v.typ.Valid() {
		return "<invalid>"
	}
	if v.null {
		return "NULL"
	}
	switch v.typ {
	case Int64:
		return strconv.FormatInt(int64(v.bits), 10)
	case Float64:
		return strconv.FormatFloat(math.Float64frombits(v.bits), 'g', -1, 64)
	case Bool:
		return strconv.FormatBool(v.bits == 1)
	case Text:
		return strconv.Quote(v.str)
	}
	return "x'" + hex.EncodeToString([]byte(v.str)) + "'"
}

func Equal(a, b Value) bool {
	if a.typ != b.typ || a.null != b.null {
		return false
	}
	return a.null || (a.bits == b.bits && a.str == b.str)
}

func Compare(a, b Value) int {
	if a.typ != b.typ {
		return compareOrdered(a.typ, b.typ)
	}
	if a.null || b.null {
		switch {
		case a.null && b.null:
			return 0
		case a.null:
			return -1
		}
		return 1
	}
	switch a.typ {
	case Int64:
		return compareOrdered(int64(a.bits), int64(b.bits))
	case Float64:
		return compareFloat(math.Float64frombits(a.bits), math.Float64frombits(b.bits))
	case Bool:
		return compareOrdered(a.bits, b.bits)
	}
	return strings.Compare(a.str, b.str)
}

func CompareTuples(a, b []Value) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if c := Compare(a[i], b[i]); c != 0 {
			return c
		}
	}
	return compareOrdered(len(a), len(b))
}

type ordered interface {
	~int | ~int64 | ~uint64 | ~uint8
}

func compareOrdered[T ordered](x, y T) int {
	switch {
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}

func compareFloat(x, y float64) int {
	xn, yn := math.IsNaN(x), math.IsNaN(y)
	switch {
	case xn && yn:
		return 0
	case xn:
		return 1
	case yn:
		return -1
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}
