package exec

import (
	"fmt"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

type Query struct {
	Where   []Pred
	Columns []string
	Limit   int
}

type access struct {
	index   catalog.IndexDef
	rng     Range
	used    []int
	class   int
	eqCols  int
	ranged  bool
	bitmaps []IndexEq
}

func (a access) better(b access) bool {
	if a.class != b.class {
		return a.class > b.class
	}
	if a.eqCols != b.eqCols {
		return a.eqCols > b.eqCols
	}
	if a.ranged != b.ranged {
		return a.ranged
	}
	ak, bk := a.index.Kind == catalog.BTree, b.index.Kind == catalog.BTree
	if ak != bk {
		return ak
	}
	return a.index.Unique && !b.index.Unique
}

func indexColumns(def catalog.TableDef, ixd catalog.IndexDef) ([]int, bool) {
	cur := def.Current()
	out := make([]int, len(ixd.Columns))
	for i, id := range ixd.Columns {
		p := cur.Position(id)
		if p < 0 {
			return nil, false
		}
		out[i] = p
	}
	return out, true
}

func tighter(cur *Bound, v record.Value, inclusive, lower bool) *Bound {
	if cur == nil {
		return &Bound{Value: v, Inclusive: inclusive}
	}
	c := record.Compare(v, cur.Value)
	if lower {
		c = -c
	}
	if c < 0 || (c == 0 && !inclusive) {
		return &Bound{Value: v, Inclusive: inclusive}
	}
	return cur
}

func candidate(def catalog.TableDef, ixd catalog.IndexDef, bs []bound) (access, bool) {
	cols, ok := indexColumns(def, ixd)
	if !ok {
		return access{}, false
	}
	a := access{index: ixd}
	for _, pos := range cols {
		hit := -1
		for i, b := range bs {
			if b.pos == pos && b.pred.Op == EQ && !b.pred.Value.IsNull() {
				hit = i
				break
			}
		}
		if hit < 0 {
			break
		}
		a.rng.Prefix = append(a.rng.Prefix, bs[hit].pred.Value)
		a.used = append(a.used, hit)
	}
	a.eqCols = len(a.rng.Prefix)
	if a.eqCols < len(cols) {
		pos := cols[a.eqCols]
		for i, b := range bs {
			if b.pos != pos || b.pred.Value.IsNull() {
				continue
			}
			switch {
			case b.pred.Op.lower():
				a.rng.Lo = tighter(a.rng.Lo, b.pred.Value, b.pred.Op == GTE, true)
			case b.pred.Op.upper():
				a.rng.Hi = tighter(a.rng.Hi, b.pred.Value, b.pred.Op == LTE, false)
			default:
				continue
			}
			a.used = append(a.used, i)
		}
		a.ranged = a.rng.Lo != nil || a.rng.Hi != nil
	}
	switch {
	case a.eqCols == len(cols) && ixd.Unique:
		a.class = 3
	case a.eqCols > 0:
		a.class = 2
	case a.ranged:
		a.class = 1
	default:
		return access{}, false
	}
	return a, true
}

func bitmapTerms(def catalog.TableDef, bs []bound) (access, bool) {
	var a access
	seen := map[int]bool{}
	hasBitmap := false
	for i, b := range bs {
		if b.pred.Op != EQ || b.pred.Value.IsNull() || seen[b.pos] {
			continue
		}
		var pick *catalog.IndexDef
		for j := range def.Indexes {
			ixd := &def.Indexes[j]
			cols, ok := indexColumns(def, *ixd)
			if !ok || cols[0] != b.pos {
				continue
			}
			if pick == nil || (ixd.Kind == catalog.Bitmap && pick.Kind != catalog.Bitmap) {
				pick = ixd
			}
		}
		if pick == nil {
			continue
		}
		seen[b.pos] = true
		hasBitmap = hasBitmap || pick.Kind == catalog.Bitmap
		a.bitmaps = append(a.bitmaps, IndexEq{Index: pick.Name, Value: b.pred.Value})
		a.used = append(a.used, i)
	}
	return a, hasBitmap && len(a.bitmaps) >= 2
}

func choose(def catalog.TableDef, bs []bound) (access, bool) {
	var best access
	found := false
	for _, ixd := range def.Indexes {
		a, ok := candidate(def, ixd, bs)
		if ok && (!found || a.better(best)) {
			best, found = a, true
		}
	}
	if found && best.class == 3 {
		return best, true
	}
	if found && best.eqCols > 1 {
		return best, true
	}
	if bm, ok := bitmapTerms(def, bs); ok {
		return bm, true
	}
	return best, found
}

func Plan(ctx *Ctx, t *table.Table, q Query) (Operator, error) {
	def := t.Def()
	sc := schema{table: def.Name, cols: def.Current().Columns}
	bs, err := sc.bind(q.Where)
	if err != nil {
		return nil, err
	}
	if q.Limit < 0 {
		return nil, fmt.Errorf("%w: limit %d is negative", ErrBadQuery, q.Limit)
	}
	var op Operator
	used := map[int]bool{}
	a, ok := choose(def, bs)
	switch {
	case ok && a.bitmaps != nil:
		op, err = NewBitmapAnd(ctx, t, a.bitmaps)
	case ok:
		op, err = NewIndexScan(ctx, t, a.index.Name, a.rng)
	default:
		op = NewSeqScan(ctx, t)
	}
	if err != nil {
		return nil, err
	}
	if ok {
		for _, i := range a.used {
			used[i] = true
		}
	}
	var rest []Pred
	for i, b := range bs {
		if !used[i] {
			rest = append(rest, b.pred)
		}
	}
	if len(rest) > 0 {
		if op, err = NewFilter(op, t, rest); err != nil {
			return nil, err
		}
	}
	if len(q.Columns) > 0 {
		if op, err = NewProject(op, q.Columns); err != nil {
			return nil, err
		}
	}
	if q.Limit > 0 {
		if op, err = NewLimit(op, q.Limit); err != nil {
			return nil, err
		}
	}
	return op, nil
}

func ExplainQuery(t *table.Table, q Query) (string, error) {
	op, err := Plan(nil, t, q)
	if err != nil {
		return "", err
	}
	return Explain(op), nil
}
