package record

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/scute-db/scutedb/internal/nullbits"
)

type shape struct {
	bitmap   int
	fixed    int
	vars     int
	varStart int
}

func shapeOf(s Schema) (shape, error) {
	n := len(s.Columns)
	if n > MaxColumns {
		return shape{}, fmt.Errorf("%w: %d columns, the limit is %d", ErrBadSchema, n, MaxColumns)
	}
	sh := shape{bitmap: nullbits.Size(n)}
	for _, c := range s.Columns {
		switch {
		case c.Type.Fixed():
			sh.fixed += c.Type.Width()
		case c.Type.Valid():
			sh.vars++
		default:
			return shape{}, fmt.Errorf("%w: column %q: %w", ErrBadSchema, c.Name, ErrBadType)
		}
	}
	sh.varStart = HeaderSize + sh.bitmap + sh.fixed + 2*sh.vars
	return sh, nil
}

func Encode(s Schema, vals []Value) ([]byte, error) {
	sh, err := shapeOf(s)
	if err != nil {
		return nil, err
	}
	if len(vals) != len(s.Columns) {
		return nil, fmt.Errorf("%w: schema version %d has %d columns, got %d values",
			ErrArity, s.Version, len(s.Columns), len(vals))
	}
	size := sh.varStart
	for i, c := range s.Columns {
		v := vals[i]
		if v.typ != c.Type {
			return nil, fmt.Errorf("%w: column %q is %s, value is %s", ErrTypeMismatch, c.Name, c.Type, v.typ)
		}
		if v.null && !c.Nullable {
			return nil, fmt.Errorf("%w: column %q", ErrNullNotAllowed, c.Name)
		}
		if !c.Type.Fixed() && !v.null {
			size += len(v.str)
		}
	}
	if size > MaxRowSize {
		return nil, fmt.Errorf("%w: row needs more than %d bytes", ErrRowTooLarge, MaxRowSize)
	}
	row := make([]byte, size)
	binary.BigEndian.PutUint16(row[0:], s.Version)
	binary.BigEndian.PutUint16(row[2:], uint16(len(s.Columns)))
	bm := nullbits.Bitmap(row[HeaderSize : HeaderSize+sh.bitmap])
	fo := HeaderSize + sh.bitmap
	oo := fo + sh.fixed
	end := 0
	for i, c := range s.Columns {
		v := vals[i]
		if v.null {
			bm.SetNull(i)
		}
		switch c.Type {
		case Int64, Float64:
			if !v.null {
				binary.BigEndian.PutUint64(row[fo:], v.bits)
			}
			fo += 8
		case Bool:
			if !v.null {
				row[fo] = byte(v.bits)
			}
			fo++
		default:
			if !v.null {
				end += copy(row[sh.varStart+end:], v.str)
			}
			binary.BigEndian.PutUint16(row[oo:], uint16(end))
			oo += 2
		}
	}
	return row, nil
}

func RowVersion(row []byte) (uint16, error) {
	if len(row) < HeaderSize {
		return 0, fmt.Errorf("%w: row is %d bytes, the header needs %d", ErrCorrupt, len(row), HeaderSize)
	}
	return binary.BigEndian.Uint16(row), nil
}

func writerOf(resolve Resolver, target Schema, row []byte) (Schema, bool, error) {
	ver, err := RowVersion(row)
	if err != nil {
		return Schema{}, false, err
	}
	if ver == target.Version {
		return target, true, nil
	}
	if resolve == nil {
		return Schema{}, false, fmt.Errorf("%w: row is version %d, target is version %d and there is no resolver",
			ErrUnknownVersion, ver, target.Version)
	}
	w, err := resolve(ver)
	if err != nil {
		return Schema{}, false, fmt.Errorf("%w: version %d: %w", ErrUnknownVersion, ver, err)
	}
	if w.Version != ver {
		return Schema{}, false, fmt.Errorf("%w: resolver returned version %d for version %d",
			ErrSchemaMismatch, w.Version, ver)
	}
	return w, false, nil
}

func checkCount(w Schema, row []byte) error {
	if n := int(binary.BigEndian.Uint16(row[2:])); n != len(w.Columns) {
		return fmt.Errorf("%w: row says %d columns, schema version %d has %d",
			ErrCorrupt, n, w.Version, len(w.Columns))
	}
	return nil
}

func Decode(resolve Resolver, target Schema, row []byte) ([]Value, error) {
	w, same, err := writerOf(resolve, target, row)
	if err != nil {
		return nil, err
	}
	vals, err := decodeAll(w, row)
	if err != nil {
		return nil, err
	}
	if same {
		return vals, nil
	}
	pos := make(map[uint16]int, len(w.Columns))
	for i, c := range w.Columns {
		pos[c.ID] = i
	}
	out := make([]Value, len(target.Columns))
	for j, tc := range target.Columns {
		p, ok := pos[tc.ID]
		if !ok {
			if out[j], err = fillMissing(tc, w.Version); err != nil {
				return nil, err
			}
			continue
		}
		if out[j], err = adopt(w.Columns[p], tc, vals[p]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func adopt(wc, tc Column, v Value) (Value, error) {
	if wc.Type != tc.Type {
		return Value{}, fmt.Errorf("%w: column id %d is %s in the row but %s in the target",
			ErrSchemaMismatch, tc.ID, wc.Type, tc.Type)
	}
	if v.null && !tc.Nullable {
		return Value{}, fmt.Errorf("%w: column %q is NOT NULL but the row holds NULL", ErrSchemaMismatch, tc.Name)
	}
	return v, nil
}

func decodeAll(w Schema, row []byte) ([]Value, error) {
	sh, err := shapeOf(w)
	if err != nil {
		return nil, err
	}
	if err := checkCount(w, row); err != nil {
		return nil, err
	}
	if len(row) < sh.varStart {
		return nil, fmt.Errorf("%w: row is %d bytes, its fixed part needs %d", ErrCorrupt, len(row), sh.varStart)
	}
	n := len(w.Columns)
	bm := nullbits.Bitmap(row[HeaderSize : HeaderSize+sh.bitmap])
	for i := n; i < bm.Fields(); i++ {
		if bm.IsNull(i) {
			return nil, fmt.Errorf("%w: padding bit %d of the null bitmap is set", ErrCorrupt, i)
		}
	}
	vals := make([]Value, n)
	fo := HeaderSize + sh.bitmap
	oo := fo + sh.fixed
	prev := 0
	for i, c := range w.Columns {
		null := bm.IsNull(i)
		if null && !c.Nullable {
			return nil, fmt.Errorf("%w: column %q is NOT NULL but its null bit is set", ErrCorrupt, c.Name)
		}
		switch c.Type {
		case Int64, Float64:
			raw := binary.BigEndian.Uint64(row[fo:])
			fo += 8
			switch {
			case null && raw != 0:
				return nil, fmt.Errorf("%w: NULL column %q has non-zero bytes", ErrCorrupt, c.Name)
			case null:
				vals[i] = Null(c.Type)
			case c.Type == Int64:
				vals[i] = IntValue(int64(raw))
			default:
				vals[i] = FloatValue(math.Float64frombits(raw))
			}
		case Bool:
			b := row[fo]
			fo++
			switch {
			case null && b != 0:
				return nil, fmt.Errorf("%w: NULL column %q has a non-zero byte", ErrCorrupt, c.Name)
			case b > 1:
				return nil, fmt.Errorf("%w: bool column %q holds %d", ErrCorrupt, c.Name, b)
			case null:
				vals[i] = Null(Bool)
			default:
				vals[i] = BoolValue(b == 1)
			}
		default:
			end := int(binary.BigEndian.Uint16(row[oo:]))
			oo += 2
			if end < prev || sh.varStart+end > len(row) {
				return nil, fmt.Errorf("%w: column %q ends at %d, after %d, in a %d-byte var area",
					ErrCorrupt, c.Name, end, prev, len(row)-sh.varStart)
			}
			switch {
			case null && end != prev:
				return nil, fmt.Errorf("%w: NULL column %q has %d bytes", ErrCorrupt, c.Name, end-prev)
			case null:
				vals[i] = Null(c.Type)
			default:
				vals[i] = Value{typ: c.Type, str: string(row[sh.varStart+prev : sh.varStart+end])}
			}
			prev = end
		}
	}
	if sh.varStart+prev != len(row) {
		return nil, fmt.Errorf("%w: %d trailing bytes after the last column", ErrCorrupt, len(row)-sh.varStart-prev)
	}
	return vals, nil
}

func Field(resolve Resolver, target Schema, row []byte, i int) (Value, error) {
	if i < 0 || i >= len(target.Columns) {
		return Value{}, fmt.Errorf("%w: %d, target has %d columns", ErrNoColumn, i, len(target.Columns))
	}
	w, same, err := writerOf(resolve, target, row)
	if err != nil {
		return Value{}, err
	}
	tc := target.Columns[i]
	p := i
	if !same {
		if p = w.Position(tc.ID); p < 0 {
			return fillMissing(tc, w.Version)
		}
	}
	if err := checkCount(w, row); err != nil {
		return Value{}, err
	}
	wc := w.Columns[p]
	sh := shape{bitmap: nullbits.Size(len(w.Columns))}
	at := 0
	for k, c := range w.Columns {
		if k == p {
			at = sh.fixed
			if !c.Type.Fixed() {
				at = sh.vars
			}
		}
		switch {
		case c.Type.Fixed():
			sh.fixed += c.Type.Width()
		case c.Type.Valid():
			sh.vars++
		default:
			return Value{}, fmt.Errorf("%w: column %q: %w", ErrBadSchema, c.Name, ErrBadType)
		}
	}
	sh.varStart = HeaderSize + sh.bitmap + sh.fixed + 2*sh.vars
	if len(row) < sh.varStart {
		return Value{}, fmt.Errorf("%w: row is %d bytes, its fixed part needs %d", ErrCorrupt, len(row), sh.varStart)
	}
	if nullbits.Bitmap(row[HeaderSize : HeaderSize+sh.bitmap]).IsNull(p) {
		if !wc.Nullable {
			return Value{}, fmt.Errorf("%w: column %q is NOT NULL but its null bit is set", ErrCorrupt, wc.Name)
		}
		return adopt(wc, tc, Null(wc.Type))
	}
	off := HeaderSize + sh.bitmap + at
	var v Value
	switch wc.Type {
	case Int64:
		v = IntValue(int64(binary.BigEndian.Uint64(row[off:])))
	case Float64:
		v = FloatValue(math.Float64frombits(binary.BigEndian.Uint64(row[off:])))
	case Bool:
		if row[off] > 1 {
			return Value{}, fmt.Errorf("%w: bool column %q holds %d", ErrCorrupt, wc.Name, row[off])
		}
		v = BoolValue(row[off] == 1)
	default:
		oo := HeaderSize + sh.bitmap + sh.fixed + 2*at
		end := int(binary.BigEndian.Uint16(row[oo:]))
		start := 0
		if at > 0 {
			start = int(binary.BigEndian.Uint16(row[oo-2:]))
		}
		if start > end || sh.varStart+end > len(row) {
			return Value{}, fmt.Errorf("%w: column %q spans %d..%d in a %d-byte var area",
				ErrCorrupt, wc.Name, start, end, len(row)-sh.varStart)
		}
		v = Value{typ: wc.Type, str: string(row[sh.varStart+start : sh.varStart+end])}
	}
	return adopt(wc, tc, v)
}
