package record

import (
	"fmt"
	"math"

	"github.com/scute-db/scutedb/internal/codec"
)

const (
	KeyNull    byte = 0x00
	KeyPresent byte = 0x01
)

func EncodeKey(types []Type, vals []Value) ([]byte, error) {
	return AppendKey(nil, types, vals)
}

func AppendKey(dst []byte, types []Type, vals []Value) ([]byte, error) {
	if len(types) != len(vals) {
		return nil, fmt.Errorf("%w: key has %d columns, got %d values", ErrArity, len(types), len(vals))
	}
	for i, t := range types {
		v := vals[i]
		if !t.Valid() {
			return nil, fmt.Errorf("key column %d: %w", i, ErrBadType)
		}
		if v.typ != t {
			return nil, fmt.Errorf("%w: key column %d is %s, value is %s", ErrTypeMismatch, i, t, v.typ)
		}
		if v.null {
			dst = append(dst, KeyNull)
			continue
		}
		dst = append(dst, KeyPresent)
		switch t {
		case Int64:
			dst = codec.AppendKeyInt64(dst, int64(v.bits))
		case Float64:
			dst = codec.AppendKeyFloat64(dst, math.Float64frombits(v.bits))
		case Bool:
			dst = append(dst, byte(v.bits))
		default:
			dst = appendEscaped(dst, v.str)
		}
	}
	return dst, nil
}

func appendEscaped(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if s[i] == 0x00 {
			dst = append(dst, 0x00, 0xFF)
			continue
		}
		dst = append(dst, s[i])
	}
	return append(dst, 0x00, 0x00)
}

func DecodeKey(types []Type, key []byte) ([]Value, int, error) {
	vals := make([]Value, len(types))
	off := 0
	for i, t := range types {
		if !t.Valid() {
			return nil, 0, fmt.Errorf("key column %d: %w", i, ErrBadType)
		}
		if off >= len(key) {
			return nil, 0, fmt.Errorf("%w: key ends before column %d", ErrBadKey, i)
		}
		tag := key[off]
		off++
		switch tag {
		case KeyNull:
			vals[i] = Null(t)
			continue
		case KeyPresent:
		default:
			return nil, 0, fmt.Errorf("%w: column %d has tag %#02x", ErrBadKey, i, tag)
		}
		var n int
		var err error
		vals[i], n, err = decodeKeyValue(t, key[off:])
		if err != nil {
			return nil, 0, fmt.Errorf("%w: column %d: %w", ErrBadKey, i, err)
		}
		off += n
	}
	return vals, off, nil
}

func decodeKeyValue(t Type, src []byte) (Value, int, error) {
	switch t {
	case Int64:
		v, n, err := codec.KeyInt64(src)
		return IntValue(v), n, err
	case Float64:
		f, n, err := codec.KeyFloat64(src)
		return FloatValue(f), n, err
	case Bool:
		if len(src) < 1 {
			return Value{}, 0, codec.ErrTruncated
		}
		if src[0] > 1 {
			return Value{}, 0, fmt.Errorf("bool byte is %d", src[0])
		}
		return BoolValue(src[0] == 1), 1, nil
	}
	buf := make([]byte, 0, len(src))
	for i := 0; i < len(src); i++ {
		if src[i] != 0x00 {
			buf = append(buf, src[i])
			continue
		}
		if i+1 >= len(src) {
			break
		}
		switch src[i+1] {
		case 0x00:
			return Value{typ: t, str: string(buf)}, i + 2, nil
		case 0xFF:
			buf = append(buf, 0x00)
			i++
		default:
			return Value{}, 0, fmt.Errorf("byte %#02x after an escape", src[i+1])
		}
	}
	return Value{}, 0, codec.ErrTruncated
}
