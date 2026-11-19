package record

import (
	"errors"
	"fmt"
)

const (
	MaxColumns = 1600
	MaxRowSize = 65535
	HeaderSize = 4
)

var (
	ErrBadType        = errors.New("scutedb/record: unknown column type")
	ErrBadSchema      = errors.New("scutedb/record: invalid schema")
	ErrArity          = errors.New("scutedb/record: wrong number of values")
	ErrTypeMismatch   = errors.New("scutedb/record: value type does not match column type")
	ErrNullNotAllowed = errors.New("scutedb/record: NULL in a NOT NULL column")
	ErrRowTooLarge    = errors.New("scutedb/record: row larger than MaxRowSize")
	ErrCorrupt        = errors.New("scutedb/record: corrupt row")
	ErrUnknownVersion = errors.New("scutedb/record: unknown schema version")
	ErrSchemaMismatch = errors.New("scutedb/record: row does not fit the target schema")
	ErrNoColumn       = errors.New("scutedb/record: column index out of range")
	ErrBadKey         = errors.New("scutedb/record: corrupt key")
)

type Column struct {
	ID       uint16
	Name     string
	Type     Type
	Nullable bool
	Default  Value
}

type Schema struct {
	Version uint16
	Columns []Column
}

type Resolver func(version uint16) (Schema, error)

func (s Schema) Position(id uint16) int {
	for i, c := range s.Columns {
		if c.ID == id {
			return i
		}
	}
	return -1
}

func (s Schema) Types() []Type {
	out := make([]Type, len(s.Columns))
	for i, c := range s.Columns {
		out[i] = c.Type
	}
	return out
}

func (s Schema) Validate() error {
	if len(s.Columns) > MaxColumns {
		return fmt.Errorf("%w: %d columns, the limit is %d", ErrBadSchema, len(s.Columns), MaxColumns)
	}
	seen := make(map[uint16]bool, len(s.Columns))
	for i, c := range s.Columns {
		if c.ID == 0 {
			return fmt.Errorf("%w: column %d (%q) has id 0", ErrBadSchema, i, c.Name)
		}
		if seen[c.ID] {
			return fmt.Errorf("%w: column id %d appears twice", ErrBadSchema, c.ID)
		}
		seen[c.ID] = true
		if !c.Type.Valid() {
			return fmt.Errorf("%w: column %q: %w", ErrBadSchema, c.Name, ErrBadType)
		}
		if err := checkDefault(c); err != nil {
			return fmt.Errorf("%w: %w", ErrBadSchema, err)
		}
	}
	return nil
}

func checkDefault(c Column) error {
	if !c.Default.Valid() {
		return nil
	}
	if c.Default.Type() != c.Type {
		return fmt.Errorf("column %q is %s but its default is %s", c.Name, c.Type, c.Default.Type())
	}
	if c.Default.IsNull() && !c.Nullable {
		return fmt.Errorf("column %q is NOT NULL but its default is NULL", c.Name)
	}
	return nil
}

func fillMissing(c Column, version uint16) (Value, error) {
	if c.Default.Valid() {
		if err := checkDefault(c); err != nil {
			return Value{}, fmt.Errorf("%w: %w", ErrBadSchema, err)
		}
		return c.Default, nil
	}
	if c.Nullable {
		return Null(c.Type), nil
	}
	return Value{}, fmt.Errorf("%w: column %q (id %d) is not in row version %d and has no default",
		ErrSchemaMismatch, c.Name, c.ID, version)
}
