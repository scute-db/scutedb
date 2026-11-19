package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/scute-db/scutedb/internal/codec"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

const (
	Magic         = "SCAT"
	FormatVersion = 1
)

const (
	colNullable    = 1
	colHasDefault  = 2
	colDefaultNull = 4
	ixUnique       = 1
	ixPrimary      = 2
)

const (
	minTable  = 4 + 1 + 4 + 2 + 1 + 1 + 1
	minSchema = 2 + 1
	minColumn = 2 + 1 + 1 + 1
	minIndex  = 4 + 1 + 1 + 1 + 4 + 1
)

func appendString(b []byte, s string) []byte {
	b = codec.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendIDs(b []byte, ids []uint16) []byte {
	b = codec.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		b = binary.BigEndian.AppendUint16(b, id)
	}
	return b
}

func appendColumn(b []byte, c record.Column) []byte {
	b = binary.BigEndian.AppendUint16(b, c.ID)
	b = appendString(b, c.Name)
	b = append(b, byte(c.Type))
	var flags byte
	if c.Nullable {
		flags |= colNullable
	}
	if c.Default.Valid() {
		flags |= colHasDefault
		if c.Default.IsNull() {
			flags |= colDefaultNull
		}
	}
	b = append(b, flags)
	if flags&colHasDefault == 0 || flags&colDefaultNull != 0 {
		return b
	}
	switch c.Type {
	case record.Int64:
		return binary.BigEndian.AppendUint64(b, uint64(c.Default.Int()))
	case record.Float64:
		return binary.BigEndian.AppendUint64(b, math.Float64bits(c.Default.Float()))
	case record.Bool:
		if c.Default.Bool() {
			return append(b, 1)
		}
		return append(b, 0)
	case record.Text:
		return appendString(b, c.Default.Text())
	}
	return appendString(b, string(c.Default.Bytes()))
}

func (c *Catalog) Encode() []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	b := append([]byte(Magic), FormatVersion)
	b = binary.BigEndian.AppendUint32(b, c.nextTableID)
	b = binary.BigEndian.AppendUint32(b, c.nextIndexID)
	b = codec.AppendUvarint(b, uint64(len(c.tables)))
	for _, t := range c.tables {
		b = binary.BigEndian.AppendUint32(b, t.ID)
		b = appendString(b, t.Name)
		b = binary.BigEndian.AppendUint32(b, uint32(t.HeapHead))
		b = binary.BigEndian.AppendUint16(b, t.NextColumnID)
		b = appendIDs(b, t.PrimaryKey)
		b = codec.AppendUvarint(b, uint64(len(t.Schemas)))
		for _, s := range t.Schemas {
			b = binary.BigEndian.AppendUint16(b, s.Version)
			b = codec.AppendUvarint(b, uint64(len(s.Columns)))
			for _, col := range s.Columns {
				b = appendColumn(b, col)
			}
		}
		b = codec.AppendUvarint(b, uint64(len(t.Indexes)))
		for _, ix := range t.Indexes {
			b = binary.BigEndian.AppendUint32(b, ix.ID)
			b = appendString(b, ix.Name)
			b = append(b, byte(ix.Kind))
			var flags byte
			if ix.Unique {
				flags |= ixUnique
			}
			if ix.Primary {
				flags |= ixPrimary
			}
			b = append(b, flags)
			b = binary.BigEndian.AppendUint32(b, uint32(ix.Root))
			b = appendIDs(b, ix.Columns)
		}
	}
	return b
}

type reader struct {
	b   []byte
	off int
	err error
}

func (r *reader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: at byte %d: %s", ErrCorrupt, r.off, fmt.Sprintf(format, args...))
	}
}

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n > len(r.b)-r.off {
		r.fail("need %d bytes, %d left", n, len(r.b)-r.off)
		return nil
	}
	out := r.b[r.off : r.off+n]
	r.off += n
	return out
}

func (r *reader) u8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *reader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}

func (r *reader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

func (r *reader) count(min int) int {
	if r.err != nil {
		return 0
	}
	v, n, err := codec.Uvarint(r.b[r.off:])
	if err != nil {
		r.fail("bad length: %v", err)
		return 0
	}
	if n != codec.UvarintLen(v) {
		r.fail("length %d is not minimally encoded", v)
		return 0
	}
	r.off += n
	if v > uint64((len(r.b)-r.off)/min) {
		r.fail("length %d cannot fit in %d bytes", v, len(r.b)-r.off)
		return 0
	}
	return int(v)
}

func (r *reader) str() string {
	return string(r.take(r.count(1)))
}

func (r *reader) ids() []uint16 {
	n := r.count(2)
	out := make([]uint16, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, r.u16())
	}
	return out
}

func (r *reader) column() record.Column {
	c := record.Column{ID: r.u16(), Name: r.str(), Type: record.Type(r.u8())}
	flags := r.u8()
	if r.err != nil {
		return c
	}
	if flags&^(colNullable|colHasDefault|colDefaultNull) != 0 || (flags&colDefaultNull != 0 && flags&colHasDefault == 0) {
		r.fail("column %q has flags %#02x", c.Name, flags)
		return c
	}
	if !c.Type.Valid() {
		r.fail("column %q has type %d", c.Name, c.Type)
		return c
	}
	c.Nullable = flags&colNullable != 0
	switch {
	case flags&colHasDefault == 0:
	case flags&colDefaultNull != 0:
		c.Default = record.Null(c.Type)
	case c.Type == record.Int64:
		c.Default = record.IntValue(int64(r.u64()))
	case c.Type == record.Float64:
		c.Default = record.FloatValue(math.Float64frombits(r.u64()))
	case c.Type == record.Bool:
		v := r.u8()
		if v > 1 {
			r.fail("bool default of %q is %d", c.Name, v)
		}
		c.Default = record.BoolValue(v == 1)
	case c.Type == record.Text:
		c.Default = record.TextValue(r.str())
	default:
		c.Default = record.BytesValue([]byte(r.str()))
	}
	return c
}

func (r *reader) table() TableDef {
	t := TableDef{ID: r.u32(), Name: r.str(), HeapHead: core.PageID(r.u32()), NextColumnID: r.u16(), PrimaryKey: r.ids()}
	n := r.count(minSchema)
	for i := 0; i < n && r.err == nil; i++ {
		s := record.Schema{Version: r.u16()}
		m := r.count(minColumn)
		for j := 0; j < m && r.err == nil; j++ {
			s.Columns = append(s.Columns, r.column())
		}
		t.Schemas = append(t.Schemas, s)
	}
	n = r.count(minIndex)
	for i := 0; i < n && r.err == nil; i++ {
		ix := IndexDef{ID: r.u32(), Name: r.str(), Kind: IndexKind(r.u8())}
		flags := r.u8()
		if flags&^(ixUnique|ixPrimary) != 0 {
			r.fail("index %q has flags %#02x", ix.Name, flags)
		}
		ix.Unique = flags&ixUnique != 0
		ix.Primary = flags&ixPrimary != 0
		ix.Root = core.PageID(r.u32())
		ix.Columns = r.ids()
		t.Indexes = append(t.Indexes, ix)
	}
	return t
}

func Decode(b []byte) (*Catalog, error) {
	r := &reader{b: b}
	if m := r.take(len(Magic)); r.err != nil || string(m) != Magic {
		return nil, fmt.Errorf("%w: missing the %q magic", ErrCorrupt, Magic)
	}
	if v := r.u8(); v != FormatVersion {
		return nil, fmt.Errorf("%w: format version %d, this build reads %d", ErrCorrupt, v, FormatVersion)
	}
	c := &Catalog{nextTableID: r.u32(), nextIndexID: r.u32()}
	n := r.count(minTable)
	for i := 0; i < n && r.err == nil; i++ {
		c.tables = append(c.tables, r.table())
	}
	if r.err != nil {
		return nil, r.err
	}
	if r.off != len(b) {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrCorrupt, len(b)-r.off)
	}
	if err := c.check(); err != nil {
		if errors.Is(err, ErrCorrupt) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	return c, nil
}
