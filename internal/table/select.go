package table

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/scute-db/scutedb/internal/bitmap"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
)

type exprOp uint8

const (
	opEq exprOp = iota + 1
	opAnd
	opOr
	opAndNot
)

type Expr struct {
	op     exprOp
	index  string
	values []record.Value
	args   []Expr
}

func Eq(index string, values ...record.Value) Expr {
	return Expr{op: opEq, index: index, values: append([]record.Value(nil), values...)}
}

func In(index string, values ...record.Value) Expr {
	args := make([]Expr, len(values))
	for i, v := range values {
		args[i] = Eq(index, v)
	}
	return Or(args...)
}

func And(args ...Expr) Expr { return Expr{op: opAnd, args: append([]Expr(nil), args...)} }

func Or(args ...Expr) Expr { return Expr{op: opOr, args: append([]Expr(nil), args...)} }

func AndNot(a, b Expr) Expr { return Expr{op: opAndNot, args: []Expr{a, b}} }

func (e Expr) String() string {
	switch e.op {
	case opEq:
		vs := make([]string, len(e.values))
		for i, v := range e.values {
			vs[i] = v.String()
		}
		return e.index + " = " + strings.Join(vs, ",")
	case opAnd, opOr, opAndNot:
		word := map[exprOp]string{opAnd: " AND ", opOr: " OR ", opAndNot: " AND NOT "}[e.op]
		parts := make([]string, len(e.args))
		for i, a := range e.args {
			parts[i] = a.String()
			if a.op != opEq {
				parts[i] = "(" + parts[i] + ")"
			}
		}
		return strings.Join(parts, word)
	}
	return "<empty>"
}

type node struct {
	op    exprOp
	ix    *index
	bound []byte
	n     int
	args  []*node
}

func (t *Table) compile(e Expr) (*node, error) {
	switch e.op {
	case opEq:
		ix, err := t.find(e.index)
		if err != nil {
			return nil, err
		}
		if len(e.values) == 0 {
			return nil, fmt.Errorf("%w: %s compares index %q with no values", ErrBadExpr, e, ix.def.Name)
		}
		bound, err := ix.bound(e.values)
		if err != nil {
			return nil, err
		}
		return &node{op: opEq, ix: ix, bound: bound, n: len(e.values)}, nil
	case opAnd, opOr, opAndNot:
		if len(e.args) == 0 {
			return nil, fmt.Errorf("%w: an AND or OR needs at least one argument", ErrBadExpr)
		}
		n := &node{op: e.op, args: make([]*node, len(e.args))}
		for i, a := range e.args {
			c, err := t.compile(a)
			if err != nil {
				return nil, err
			}
			n.args[i] = c
		}
		return n, nil
	}
	return nil, fmt.Errorf("%w: the zero Expr", ErrBadExpr)
}

func (t *Table) rowsFor(ix *index, bound []byte, exact bool) (*bitmap.Bitmap, error) {
	if ix.isBitmap() {
		if exact {
			return ix.bits[string(bound)].Clone(), nil
		}
		out := bitmap.New()
		for k, b := range ix.bits {
			if strings.HasPrefix(k, string(bound)) {
				out.OrWith(b)
			}
		}
		return out, nil
	}
	out := bitmap.New()
	it := ix.tree.Scan(bound, successor(bound))
	defer it.Close()
	for it.Next() {
		if _, err := splitEntry(it.Key(), it.RowID()); err != nil {
			return nil, fmt.Errorf("index %q: %w", ix.def.Name, err)
		}
		v, err := bitOf(it.RowID())
		if err != nil {
			return nil, err
		}
		out.Add(v)
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (t *Table) eval(n *node) (*bitmap.Bitmap, error) {
	if n.op == opEq {
		return t.rowsFor(n.ix, n.bound, n.n == len(n.ix.types))
	}
	acc, err := t.eval(n.args[0])
	if err != nil {
		return nil, err
	}
	for _, a := range n.args[1:] {
		if n.op != opOr && acc.IsEmpty() {
			break
		}
		b, err := t.eval(a)
		if err != nil {
			return nil, err
		}
		switch n.op {
		case opAnd:
			acc.AndWith(b)
		case opOr:
			acc.OrWith(b)
		default:
			acc.AndNotWith(b)
		}
	}
	return acc, nil
}

func (n *node) matches(vals []record.Value) (bool, error) {
	switch n.op {
	case opEq:
		sub := make([]record.Value, n.n)
		for i := range sub {
			sub[i] = vals[n.ix.pos[i]]
		}
		enc, err := record.EncodeKey(n.ix.types[:n.n], sub)
		if err != nil {
			return false, fmt.Errorf("%w: index %q: %w", ErrBadKey, n.ix.def.Name, err)
		}
		return bytes.Equal(enc, n.bound), nil
	case opAnd, opAndNot:
		for i, a := range n.args {
			ok, err := a.matches(vals)
			if err != nil {
				return false, err
			}
			if n.op == opAndNot && i > 0 {
				ok = !ok
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	default:
		for _, a := range n.args {
			ok, err := a.matches(vals)
			if err != nil || ok {
				return ok, err
			}
		}
		return false, nil
	}
}

func (t *Table) Match(ctx *Ctx, e Expr) (*bitmap.Bitmap, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	n, err := t.compile(e)
	if err != nil {
		return nil, err
	}
	return t.eval(n)
}

func (t *Table) MatchIDs(ctx *Ctx, e Expr) ([]core.RowID, error) {
	set, err := t.Match(ctx, e)
	if err != nil {
		return nil, err
	}
	out := make([]core.RowID, 0, set.Cardinality())
	var bad error
	set.ForEach(func(v uint64) bool {
		rid, err := RowAt(v)
		if err != nil {
			bad = err
			return false
		}
		out = append(out, rid)
		return true
	})
	if bad != nil {
		return nil, bad
	}
	return out, nil
}

type selection struct {
	set  *bitmap.Bitmap
	it   *bitmap.Iterator
	expr *node
}

func (t *Table) Select(ctx *Ctx, e Expr) (*Iterator, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return nil, err
	}
	n, err := t.compile(e)
	if err != nil {
		return nil, err
	}
	set, err := t.eval(n)
	if err != nil {
		return nil, err
	}
	return &Iterator{t: t, sel: &selection{set: set, it: set.Iterator(), expr: n}}, nil
}

func (it *Iterator) nextSelected() bool {
	s := it.sel
	for {
		v, ok := s.it.Next()
		if !ok {
			return it.fail(nil)
		}
		rid, err := RowAt(v)
		if err != nil {
			return it.fail(err)
		}
		hdr, rec, err := it.t.heap.ReadTuple(rid)
		if errors.Is(err, heap.ErrNoRow) {
			continue
		}
		if err != nil {
			return it.fail(err)
		}
		vals, err := it.t.decode(rec)
		if err != nil {
			return it.fail(err)
		}
		match, err := s.expr.matches(vals)
		if err != nil {
			return it.fail(err)
		}
		if match {
			it.row, it.key = Row{ID: rid, Header: hdr, Values: vals}, nil
			return true
		}
	}
}

type IndexInfo struct {
	Name             string
	Kind             catalog.IndexKind
	Unique           bool
	Values           int
	Entries          uint64
	Pages            int
	Bytes            int
	ArrayContainers  int
	BitmapContainers int
}

func (t *Table) IndexInfo(name string) (IndexInfo, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if err := t.usable(); err != nil {
		return IndexInfo{}, err
	}
	ix, err := t.find(name)
	if err != nil {
		return IndexInfo{}, err
	}
	info := IndexInfo{Name: ix.def.Name, Kind: ix.def.Kind, Unique: ix.def.Unique}
	if ix.isBitmap() {
		info.Values = len(ix.bits)
		for _, b := range ix.bits {
			st := b.Stats()
			info.Entries += b.Cardinality()
			info.Bytes += st.Bytes
			info.ArrayContainers += st.ArrayContainers
			info.BitmapContainers += st.BitmapContainers
		}
		return info, nil
	}
	ids, err := treePages(t.pool, ix.def.Root)
	if err != nil {
		return IndexInfo{}, err
	}
	info.Pages, info.Bytes = len(ids), len(ids)*page.Size
	it := ix.tree.Scan(nil, nil)
	defer it.Close()
	var prev []byte
	for it.Next() {
		prefix, err := splitEntry(it.Key(), it.RowID())
		if err != nil {
			return IndexInfo{}, fmt.Errorf("index %q: %w", ix.def.Name, err)
		}
		if prev == nil || !bytes.Equal(prev, prefix) {
			info.Values++
			prev = append(prev[:0], prefix...)
		}
		info.Entries++
	}
	return info, it.Err()
}
