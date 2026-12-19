package exec

import (
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/table"
)

type Ctx struct {
	Table   *table.Ctx
	OnRead  func(table, index string, lo, hi []byte) error
	Visible func(rid core.RowID, header heap.TupleHeader) bool
}

func (c *Ctx) tableCtx() *table.Ctx {
	if c == nil {
		return nil
	}
	return c.Table
}

func (c *Ctx) onRead(tbl, index string, lo, hi []byte) error {
	if c == nil || c.OnRead == nil {
		return nil
	}
	return c.OnRead(tbl, index, lo, hi)
}

func (c *Ctx) visible(r table.Row) bool {
	if c == nil || c.Visible == nil {
		return true
	}
	return c.Visible(r.ID, r.Header)
}
