package exec

import (
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

func Get(ctx *Ctx, t *table.Table, pk []record.Value) (Row, error) {
	def := t.Def()
	pix := def.Primary()
	if types, err := def.ColumnTypes(pix.Columns); err == nil {
		if lo, err := record.EncodeKey(types, pk); err == nil {
			if err := ctx.onRead(def.Name, pix.Name, lo, successor(lo)); err != nil {
				return Row{}, err
			}
		}
	}
	r, err := t.Get(ctx.tableCtx(), pk)
	if err != nil {
		return Row{}, err
	}
	if !ctx.visible(r) {
		return Row{}, table.ErrNotFound
	}
	return r, nil
}

func matching(ctx *Ctx, t *table.Table, where []Pred) ([]core.RowID, []bound, error) {
	def := t.Def()
	bs, err := schema{table: def.Name, cols: def.Current().Columns}.bind(where)
	if err != nil {
		return nil, nil, err
	}
	op, err := Plan(ctx, t, Query{Where: where})
	if err != nil {
		return nil, nil, err
	}
	var ids []core.RowID
	for op.Next() {
		ids = append(ids, op.Row().ID)
	}
	if err := errors.Join(op.Err(), op.Close()); err != nil {
		return nil, nil, err
	}
	return ids, bs, nil
}

func Update(ctx *Ctx, t *table.Table, where []Pred, set []Assign) (int, error) {
	if len(set) == 0 {
		return 0, fmt.Errorf("%w: an update needs at least one assignment", ErrBadQuery)
	}
	def := t.Def()
	sc := schema{table: def.Name, cols: def.Current().Columns}
	pos := make([]int, len(set))
	for i, a := range set {
		p, err := sc.column(a.Column)
		if err != nil {
			return 0, err
		}
		if a.Value.Type() != sc.cols[p].Type {
			return 0, fmt.Errorf("%w: column %q is %s, the new value is %s", ErrBadQuery, sc.cols[p].Name, sc.cols[p].Type, a.Value.Type())
		}
		pos[i] = p
	}
	ids, bs, err := matching(ctx, t, where)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, rid := range ids {
		changed, err := t.UpdateRow(ctx.tableCtx(), rid, func(r Row) ([]record.Value, bool, error) {
			if !ctx.visible(r) || !holdsAll(bs, r.Values) {
				return nil, false, nil
			}
			vals := append([]record.Value(nil), r.Values...)
			for i, a := range set {
				vals[pos[i]] = a.Value
			}
			return vals, true, nil
		})
		if err != nil {
			return n, err
		}
		if changed {
			n++
		}
	}
	return n, nil
}

func Delete(ctx *Ctx, t *table.Table, where []Pred) (int, error) {
	ids, bs, err := matching(ctx, t, where)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, rid := range ids {
		gone, err := t.DeleteRow(ctx.tableCtx(), rid, func(r Row) (bool, error) {
			return ctx.visible(r) && holdsAll(bs, r.Values), nil
		})
		if gone {
			n++
		}
		if err != nil {
			return n, err
		}
	}
	return n, nil
}
