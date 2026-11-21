package db

import (
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/table"
)

func (d *DB) restore(err error, rewrite bool) error {
	cat, derr := catalog.Decode(d.cs.bytes)
	if derr != nil {
		d.broken = fmt.Errorf("%w: %w", ErrBroken, derr)
		return errors.Join(err, d.broken)
	}
	d.cat = cat
	if !rewrite {
		return err
	}
	if werr := d.cs.write(d.cs.bytes); werr != nil {
		d.broken = fmt.Errorf("%w: %w", ErrBroken, werr)
		return errors.Join(err, d.broken)
	}
	return err
}

func (d *DB) persist() error { return d.cs.write(d.cat.Encode()) }

func (d *DB) reap() error {
	var left []core.PageID
	var errs []error
	for _, id := range d.orphans {
		if err := d.pool.Free(id); err != nil {
			left, errs = append(left, id), append(errs, err)
		}
	}
	d.orphans = left
	return errors.Join(errs...)
}

func orphaned(err error, pages []core.PageID) error {
	var fe *table.FreeError
	if err == nil || errors.As(err, &fe) {
		return err
	}
	return &table.FreeError{Pages: pages, Err: err}
}

func (d *DB) settle(err error) error {
	var fe *table.FreeError
	if !errors.As(err, &fe) {
		return err
	}
	d.orphans = append(d.orphans, fe.Pages...)
	if rerr := d.reap(); rerr != nil {
		return errors.Join(err, rerr)
	}
	if err == error(fe) {
		return nil
	}
	return err
}

func (d *DB) durable(what string) error {
	if err := d.checkpoint(); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrNotDurable, what, err)
	}
	return nil
}

func (d *DB) CreateTable(name string, cols []catalog.ColumnSpec, primaryKey []string) (*table.Table, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.usable(); err != nil {
		return nil, err
	}
	def, err := d.cat.CreateTable(name, cols, primaryKey)
	if err != nil {
		return nil, err
	}
	t, def, err := table.Create(d.pool, def)
	if err != nil {
		return nil, d.restore(d.settle(err), false)
	}
	err = errors.Join(d.cat.SetHeapHead(def.Name, def.HeapHead),
		d.cat.SetIndexRoot(def.Name, catalog.PrimaryIndexName, def.Primary().Root))
	if err == nil {
		err = d.persist()
	}
	if err != nil {
		return nil, d.restore(d.settle(errors.Join(err, orphaned(t.Drop(), []core.PageID{def.HeapHead, def.Primary().Root}))), true)
	}
	d.tables[def.ID] = t
	return t, d.durable("create table " + def.Name)
}

func (d *DB) DropTable(name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.usable(); err != nil {
		return err
	}
	t, def, err := d.lookup(name)
	if err != nil {
		return err
	}
	pages, err := t.Pages()
	if err != nil {
		return err
	}
	if _, err := d.cat.DropTable(def.Name); err != nil {
		return err
	}
	if err := d.persist(); err != nil {
		return d.restore(err, true)
	}
	delete(d.tables, def.ID)
	if err := d.settle(orphaned(t.Drop(), pages)); err != nil {
		return fmt.Errorf("scutedb/db: table %q is dropped, but freeing its pages failed: %w", def.Name, err)
	}
	return d.durable("drop table " + def.Name)
}

func (d *DB) CreateIndex(tableName string, spec catalog.IndexSpec) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.usable(); err != nil {
		return err
	}
	if spec.Kind == catalog.Bitmap || (spec.Kind == catalog.BTree && !spec.Unique) {
		return fmt.Errorf("%w: index %q is a %s index with unique=%v", table.ErrUnsupported, spec.Name, spec.Kind, spec.Unique)
	}
	t, def, err := d.lookup(tableName)
	if err != nil {
		return err
	}
	ixd, err := d.cat.CreateIndex(def.Name, spec)
	if err != nil {
		return err
	}
	if ixd, err = t.AddIndex(nil, ixd); err != nil {
		return d.restore(d.settle(err), false)
	}
	err = d.cat.SetIndexRoot(def.Name, ixd.Name, ixd.Root)
	if err == nil {
		err = d.persist()
	}
	if err != nil {
		return d.restore(d.settle(errors.Join(err, t.DropIndex(nil, ixd.Name))), true)
	}
	return d.durable("create index " + ixd.Name)
}

func (d *DB) DropIndex(tableName, index string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.usable(); err != nil {
		return err
	}
	t, def, err := d.lookup(tableName)
	if err != nil {
		return err
	}
	pages, err := t.IndexPages(index)
	if err != nil && !errors.Is(err, table.ErrNoIndex) {
		return err
	}
	ixd, err := d.cat.DropIndex(def.Name, index)
	if err != nil {
		return err
	}
	if err := d.persist(); err != nil {
		return d.restore(err, true)
	}
	if err := d.settle(orphaned(t.DropIndex(nil, ixd.Name), pages)); err != nil {
		return fmt.Errorf("scutedb/db: index %q is dropped, but freeing its pages failed: %w", ixd.Name, err)
	}
	return d.durable("drop index " + ixd.Name)
}
