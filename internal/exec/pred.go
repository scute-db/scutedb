package exec

import (
	"errors"
	"fmt"
	"strings"

	"github.com/scute-db/scutedb/internal/record"
)

var (
	ErrBadPredicate = errors.New("scutedb/exec: invalid predicate")
	ErrNoColumn     = errors.New("scutedb/exec: no such column")
	ErrBadRange     = errors.New("scutedb/exec: invalid index range")
	ErrBadQuery     = errors.New("scutedb/exec: invalid query")
)

type Op uint8

const (
	EQ Op = iota + 1
	LT
	LTE
	GT
	GTE
)

func (o Op) String() string {
	switch o {
	case EQ:
		return "="
	case LT:
		return "<"
	case LTE:
		return "<="
	case GT:
		return ">"
	case GTE:
		return ">="
	}
	return fmt.Sprintf("op(%d)", uint8(o))
}

func (o Op) valid() bool { return o >= EQ && o <= GTE }

func (o Op) lower() bool { return o == GT || o == GTE }

func (o Op) upper() bool { return o == LT || o == LTE }

type Pred struct {
	Column string
	Op     Op
	Value  record.Value
}

func Eq(col string, v record.Value) Pred  { return Pred{Column: col, Op: EQ, Value: v} }
func Lt(col string, v record.Value) Pred  { return Pred{Column: col, Op: LT, Value: v} }
func Lte(col string, v record.Value) Pred { return Pred{Column: col, Op: LTE, Value: v} }
func Gt(col string, v record.Value) Pred  { return Pred{Column: col, Op: GT, Value: v} }
func Gte(col string, v record.Value) Pred { return Pred{Column: col, Op: GTE, Value: v} }

func (p Pred) String() string { return p.Column + " " + p.Op.String() + " " + p.Value.String() }

func (p Pred) Holds(v record.Value) bool {
	if v.IsNull() || p.Value.IsNull() || v.Type() != p.Value.Type() {
		return false
	}
	c := record.Compare(v, p.Value)
	switch p.Op {
	case EQ:
		return c == 0
	case LT:
		return c < 0
	case LTE:
		return c <= 0
	case GT:
		return c > 0
	case GTE:
		return c >= 0
	}
	return false
}

func describe(preds []Pred) string {
	parts := make([]string, len(preds))
	for i, p := range preds {
		parts[i] = p.String()
	}
	return strings.Join(parts, " AND ")
}

type Assign struct {
	Column string
	Value  record.Value
}

func Set(col string, v record.Value) Assign { return Assign{Column: col, Value: v} }

type schema struct {
	table string
	cols  []record.Column
}

func position(cols []record.Column, name string) int {
	for i, c := range cols {
		if foldEqual(c.Name, name) {
			return i
		}
	}
	return -1
}

func foldEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if lowerASCII(a[i]) != lowerASCII(b[i]) {
			return false
		}
	}
	return true
}

func lowerASCII(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

func (s schema) column(name string) (int, error) {
	if p := position(s.cols, name); p >= 0 {
		return p, nil
	}
	return -1, fmt.Errorf("%w: %q in table %q", ErrNoColumn, name, s.table)
}

type bound struct {
	pos  int
	pred Pred
}

func (s schema) bind(preds []Pred) ([]bound, error) {
	out := make([]bound, len(preds))
	for i, p := range preds {
		if !p.Op.valid() {
			return nil, fmt.Errorf("%w: %s uses an unknown operator", ErrBadPredicate, p)
		}
		pos, err := s.column(p.Column)
		if err != nil {
			return nil, err
		}
		col := s.cols[pos]
		if p.Value.Type() != col.Type {
			return nil, fmt.Errorf("%w: %s compares %s column %q with a %s value", ErrBadPredicate, p, col.Type, col.Name, p.Value.Type())
		}
		p.Column = col.Name
		out[i] = bound{pos: pos, pred: p}
	}
	return out, nil
}

func holdsAll(bs []bound, vals []record.Value) bool {
	for _, b := range bs {
		if b.pos >= len(vals) || !b.pred.Holds(vals[b.pos]) {
			return false
		}
	}
	return true
}
