package db

import (
	"errors"
	"sync/atomic"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

var (
	ErrNotSupported = errors.New("scutedb/db: not supported yet: abort arrives with the write-ahead log and undo")
	ErrTxDone       = errors.New("scutedb/db: the transaction has already committed")
)

type Tx struct {
	d    *DB
	ctx  exec.Ctx
	done atomic.Bool
}

func (d *DB) Begin() *Tx { return &Tx{d: d} }

func (tx *Tx) table(name string) (*table.Table, error) {
	if tx.done.Load() {
		return nil, ErrTxDone
	}
	return tx.d.Table(name)
}

func (tx *Tx) Insert(name string, vals []record.Value) (core.RowID, error) {
	t, err := tx.table(name)
	if err != nil {
		return core.RowID{}, err
	}
	return t.Insert(tx.ctx.Table, vals)
}

func (tx *Tx) Get(name string, pk ...record.Value) (table.Row, error) {
	t, err := tx.table(name)
	if err != nil {
		return table.Row{}, err
	}
	return exec.Get(&tx.ctx, t, pk)
}

func (tx *Tx) Select(name string, q exec.Query) (exec.Operator, error) {
	t, err := tx.table(name)
	if err != nil {
		return nil, err
	}
	return exec.Plan(&tx.ctx, t, q)
}

func (tx *Tx) Explain(name string, q exec.Query) (string, error) {
	t, err := tx.table(name)
	if err != nil {
		return "", err
	}
	op, err := exec.Plan(&tx.ctx, t, q)
	if err != nil {
		return "", err
	}
	return exec.Explain(op), nil
}

func (tx *Tx) Update(name string, where []exec.Pred, set ...exec.Assign) (int, error) {
	t, err := tx.table(name)
	if err != nil {
		return 0, err
	}
	return exec.Update(&tx.ctx, t, where, set)
}

func (tx *Tx) Delete(name string, where ...exec.Pred) (int, error) {
	t, err := tx.table(name)
	if err != nil {
		return 0, err
	}
	return exec.Delete(&tx.ctx, t, where)
}

func (tx *Tx) Commit() error {
	if tx.done.Load() {
		return ErrTxDone
	}
	tx.d.mu.RLock()
	defer tx.d.mu.RUnlock()
	if err := tx.d.usable(); err != nil {
		return err
	}
	if tx.done.Swap(true) {
		return ErrTxDone
	}
	return nil
}

func (tx *Tx) Abort() error {
	if tx.done.Load() {
		return ErrTxDone
	}
	return ErrNotSupported
}
