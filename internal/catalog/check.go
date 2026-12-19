package catalog

import (
	"fmt"
	"strings"

	"github.com/scute-db/scutedb/internal/record"
)

func (c *Catalog) Check() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.check()
}

func (c *Catalog) check() error {
	if c.nextTableID == 0 || c.nextIndexID == 0 {
		return fmt.Errorf("%w: next ids are %d and %d, ids start at 1", ErrCorrupt, c.nextTableID, c.nextIndexID)
	}
	names := map[string]bool{}
	indexIDs := map[uint32]bool{}
	var prev uint32
	for _, t := range c.tables {
		if t.ID <= prev || t.ID >= c.nextTableID {
			return fmt.Errorf("%w: table id %d after %d with next id %d", ErrCorrupt, t.ID, prev, c.nextTableID)
		}
		prev = t.ID
		if err := checkName("table", t.Name); err != nil {
			return err
		}
		if names[strings.ToLower(t.Name)] {
			return fmt.Errorf("%w: table %q", ErrDuplicateName, t.Name)
		}
		names[strings.ToLower(t.Name)] = true
		if err := checkTable(t, c.nextIndexID, indexIDs); err != nil {
			return fmt.Errorf("table %q: %w", t.Name, err)
		}
	}
	return nil
}

func sameColumn(a, b record.Column) bool {
	return a.ID == b.ID && a.Name == b.Name && a.Type == b.Type && a.Nullable == b.Nullable &&
		record.Equal(a.Default, b.Default)
}

func checkSchemas(t TableDef) error {
	if len(t.Schemas) == 0 {
		return fmt.Errorf("%w: no schema", ErrCorrupt)
	}
	seen := map[uint16]record.Column{}
	var maxID uint16
	for k, s := range t.Schemas {
		if k > 0 && s.Version <= t.Schemas[k-1].Version {
			return fmt.Errorf("%w: schema version %d follows %d", ErrCorrupt, s.Version, t.Schemas[k-1].Version)
		}
		if len(s.Columns) == 0 {
			return fmt.Errorf("%w: version %d", ErrNoColumns, s.Version)
		}
		if err := s.Validate(); err != nil {
			return err
		}
		colNames := map[string]bool{}
		for _, col := range s.Columns {
			if err := checkName("column", col.Name); err != nil {
				return err
			}
			if colNames[strings.ToLower(col.Name)] {
				return fmt.Errorf("%w: column %q in version %d", ErrDuplicateName, col.Name, s.Version)
			}
			colNames[strings.ToLower(col.Name)] = true
			if col.ID >= t.NextColumnID {
				return fmt.Errorf("%w: column id %d is not below NextColumnID %d", ErrCorrupt, col.ID, t.NextColumnID)
			}
			old, ok := seen[col.ID]
			switch {
			case ok && !sameColumn(old, col):
				return fmt.Errorf("%w: column id %d changed in version %d", ErrCorrupt, col.ID, s.Version)
			case ok && t.Schemas[k-1].Position(col.ID) < 0:
				return fmt.Errorf("%w: column id %d was dropped and came back in version %d", ErrCorrupt, col.ID, s.Version)
			case !ok && k > 0 && col.ID <= maxID:
				return fmt.Errorf("%w: new column id %d in version %d is not above %d", ErrCorrupt, col.ID, s.Version, maxID)
			case !ok && k > 0 && !col.Nullable && !col.Default.Valid():
				return fmt.Errorf("%w: column %q added in version %d", ErrNotNullWithoutDefault, col.Name, s.Version)
			}
		}
		for _, col := range s.Columns {
			seen[col.ID] = col
			if col.ID > maxID {
				maxID = col.ID
			}
		}
	}
	return nil
}

func checkColumns(cur record.Schema, ids []uint16) error {
	used := map[uint16]bool{}
	for _, id := range ids {
		if cur.Position(id) < 0 {
			return fmt.Errorf("%w: id %d", ErrUnknownColumn, id)
		}
		if used[id] {
			return fmt.Errorf("%w: id %d", ErrDuplicateColumn, id)
		}
		used[id] = true
	}
	return nil
}

func sameIDs(a, b []uint16) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func checkTable(t TableDef, nextIndexID uint32, indexIDs map[uint32]bool) error {
	if err := checkSchemas(t); err != nil {
		return err
	}
	cur := t.Current()
	if len(t.PrimaryKey) == 0 {
		return ErrNoPrimaryKey
	}
	if err := checkColumns(cur, t.PrimaryKey); err != nil {
		return fmt.Errorf("primary key: %w", err)
	}
	for _, id := range t.PrimaryKey {
		if col := cur.Columns[cur.Position(id)]; col.Nullable {
			return fmt.Errorf("%w: %q", ErrNullablePrimaryKey, col.Name)
		}
		for _, s := range t.Schemas {
			if s.Position(id) < 0 {
				return fmt.Errorf("%w: primary key column id %d is missing from version %d", ErrUnknownColumn, id, s.Version)
			}
		}
	}
	primaries := 0
	ixNames := map[string]bool{}
	var prev uint32
	for _, ix := range t.Indexes {
		if ix.ID <= prev || ix.ID >= nextIndexID || indexIDs[ix.ID] {
			return fmt.Errorf("%w: index id %d after %d with next id %d", ErrCorrupt, ix.ID, prev, nextIndexID)
		}
		prev = ix.ID
		indexIDs[ix.ID] = true
		if err := checkName("index", ix.Name); err != nil {
			return err
		}
		if ixNames[strings.ToLower(ix.Name)] {
			return fmt.Errorf("%w: index %q", ErrDuplicateName, ix.Name)
		}
		ixNames[strings.ToLower(ix.Name)] = true
		if !ix.Kind.Valid() || (ix.Unique && ix.Kind == Bitmap) {
			return fmt.Errorf("%w: index %q is a %s index with unique=%v", ErrBadIndex, ix.Name, ix.Kind, ix.Unique)
		}
		if len(ix.Columns) == 0 {
			return fmt.Errorf("%w: index %q", ErrNoColumns, ix.Name)
		}
		if err := checkColumns(cur, ix.Columns); err != nil {
			return fmt.Errorf("index %q: %w", ix.Name, err)
		}
		if !ix.Primary {
			continue
		}
		primaries++
		if ix.Name != PrimaryIndexName || !ix.Unique || ix.Kind != BTree || !sameIDs(ix.Columns, t.PrimaryKey) {
			return fmt.Errorf("%w: primary index %q does not match the primary key", ErrBadIndex, ix.Name)
		}
	}
	if primaries != 1 {
		return fmt.Errorf("%w: %d primary indexes", ErrBadIndex, primaries)
	}
	return nil
}
