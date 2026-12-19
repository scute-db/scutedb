package catalog

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

const (
	MaxNameLen       = 63
	PrimaryIndexName = "primary"
)

var (
	ErrBadName               = errors.New("scutedb/catalog: invalid name")
	ErrDuplicateName         = errors.New("scutedb/catalog: name already in use")
	ErrNoTable               = errors.New("scutedb/catalog: no such table")
	ErrNoIndex               = errors.New("scutedb/catalog: no such index")
	ErrUnknownColumn         = errors.New("scutedb/catalog: no such column")
	ErrDuplicateColumn       = errors.New("scutedb/catalog: column listed twice")
	ErrNoColumns             = errors.New("scutedb/catalog: at least one column is required")
	ErrTooManyColumns        = errors.New("scutedb/catalog: too many columns")
	ErrBadType               = errors.New("scutedb/catalog: unknown column type")
	ErrBadDefault            = errors.New("scutedb/catalog: default does not fit the column")
	ErrNotNullWithoutDefault = errors.New("scutedb/catalog: a NOT NULL column added later needs a default")
	ErrNoPrimaryKey          = errors.New("scutedb/catalog: a table needs a primary key")
	ErrNullablePrimaryKey    = errors.New("scutedb/catalog: primary key columns must be NOT NULL")
	ErrInPrimaryKey          = errors.New("scutedb/catalog: column is part of the primary key")
	ErrColumnInIndex         = errors.New("scutedb/catalog: column is used by an index")
	ErrPrimaryIndex          = errors.New("scutedb/catalog: the primary key index cannot be dropped")
	ErrBadIndex              = errors.New("scutedb/catalog: invalid index definition")
	ErrTooManyVersions       = errors.New("scutedb/catalog: no schema versions left")
	ErrFull                  = errors.New("scutedb/catalog: no ids left")
	ErrBadPage               = errors.New("scutedb/catalog: page 0 is the store's meta page")
	ErrCorrupt               = errors.New("scutedb/catalog: corrupt catalog")
)

type IndexKind uint8

const (
	BTree IndexKind = iota + 1
	Bitmap
)

func (k IndexKind) Valid() bool { return k == BTree || k == Bitmap }

func (k IndexKind) String() string {
	switch k {
	case BTree:
		return "btree"
	case Bitmap:
		return "bitmap"
	}
	return "kind(" + strconv.Itoa(int(k)) + ")"
}

type IndexDef struct {
	ID      uint32
	Name    string
	Columns []uint16
	Unique  bool
	Primary bool
	Kind    IndexKind
	Root    core.PageID
}

type TableDef struct {
	ID           uint32
	Name         string
	Schemas      []record.Schema
	PrimaryKey   []uint16
	Indexes      []IndexDef
	HeapHead     core.PageID
	NextColumnID uint16
}

type ColumnSpec struct {
	Name     string
	Type     record.Type
	Nullable bool
	Default  record.Value
}

type IndexSpec struct {
	Name    string
	Columns []string
	Unique  bool
	Kind    IndexKind
}

type Catalog struct {
	mu          sync.RWMutex
	nextTableID uint32
	nextIndexID uint32
	tables      []TableDef
}

func New() *Catalog { return &Catalog{nextTableID: 1, nextIndexID: 1} }

func (t TableDef) Current() record.Schema {
	if len(t.Schemas) == 0 {
		return record.Schema{}
	}
	return t.Schemas[len(t.Schemas)-1]
}

func (t TableDef) SchemaAt(version uint16) (record.Schema, error) {
	for _, s := range t.Schemas {
		if s.Version == version {
			return s, nil
		}
	}
	return record.Schema{}, fmt.Errorf("%w: table %q has no schema version %d", record.ErrUnknownVersion, t.Name, version)
}

func (t TableDef) Column(name string) (record.Column, bool) {
	for _, c := range t.Current().Columns {
		if sameName(c.Name, name) {
			return c, true
		}
	}
	return record.Column{}, false
}

func (t TableDef) Index(name string) (IndexDef, bool) {
	for _, ix := range t.Indexes {
		if sameName(ix.Name, name) {
			return ix, true
		}
	}
	return IndexDef{}, false
}

func (t TableDef) Primary() IndexDef {
	for _, ix := range t.Indexes {
		if ix.Primary {
			return ix
		}
	}
	return IndexDef{}
}

func (t TableDef) ColumnTypes(ids []uint16) ([]record.Type, error) {
	cur := t.Current()
	out := make([]record.Type, len(ids))
	for i, id := range ids {
		p := cur.Position(id)
		if p < 0 {
			return nil, fmt.Errorf("%w: table %q has no column id %d", ErrUnknownColumn, t.Name, id)
		}
		out[i] = cur.Columns[p].Type
	}
	return out, nil
}

func (t TableDef) Clone() TableDef {
	out := t
	out.Schemas = make([]record.Schema, len(t.Schemas))
	for i, s := range t.Schemas {
		out.Schemas[i] = record.Schema{Version: s.Version, Columns: append([]record.Column(nil), s.Columns...)}
	}
	out.PrimaryKey = append([]uint16(nil), t.PrimaryKey...)
	out.Indexes = make([]IndexDef, len(t.Indexes))
	for i, ix := range t.Indexes {
		out.Indexes[i] = ix
		out.Indexes[i].Columns = append([]uint16(nil), ix.Columns...)
	}
	return out
}

func lowerASCII(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

func sameName(a, b string) bool {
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

func checkName(kind, name string) error {
	if name == "" || len(name) > MaxNameLen {
		return fmt.Errorf("%w: %s name %q must be 1 to %d bytes", ErrBadName, kind, name, MaxNameLen)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		letter := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if !letter && (i == 0 || c < '0' || c > '9') {
			return fmt.Errorf("%w: %s name %q may use only letters, digits and _, and must not start with a digit",
				ErrBadName, kind, name)
		}
	}
	return nil
}

func checkSpec(c ColumnSpec) error {
	if err := checkName("column", c.Name); err != nil {
		return err
	}
	if !c.Type.Valid() {
		return fmt.Errorf("%w: column %q has type %s", ErrBadType, c.Name, c.Type)
	}
	if !c.Default.Valid() {
		return nil
	}
	if c.Default.Type() != c.Type {
		return fmt.Errorf("%w: column %q is %s, its default is %s", ErrBadDefault, c.Name, c.Type, c.Default.Type())
	}
	if c.Default.IsNull() && !c.Nullable {
		return fmt.Errorf("%w: column %q is NOT NULL, its default is NULL", ErrBadDefault, c.Name)
	}
	return nil
}

func (c *Catalog) find(name string) int {
	for i, t := range c.tables {
		if sameName(t.Name, name) {
			return i
		}
	}
	return -1
}

func (c *Catalog) table(name string) (int, error) {
	i := c.find(name)
	if i < 0 {
		return -1, fmt.Errorf("%w: %q", ErrNoTable, name)
	}
	return i, nil
}

func resolveColumns(s record.Schema, names []string) ([]uint16, error) {
	ids := make([]uint16, 0, len(names))
	seen := map[uint16]bool{}
	for _, n := range names {
		p := -1
		for i, c := range s.Columns {
			if sameName(c.Name, n) {
				p = i
				break
			}
		}
		if p < 0 {
			return nil, fmt.Errorf("%w: %q", ErrUnknownColumn, n)
		}
		id := s.Columns[p].ID
		if seen[id] {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateColumn, n)
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids, nil
}

func (c *Catalog) CreateTable(name string, cols []ColumnSpec, primaryKey []string) (TableDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := checkName("table", name); err != nil {
		return TableDef{}, err
	}
	if c.find(name) >= 0 {
		return TableDef{}, fmt.Errorf("%w: table %q", ErrDuplicateName, name)
	}
	if len(cols) == 0 {
		return TableDef{}, fmt.Errorf("%w: table %q", ErrNoColumns, name)
	}
	if len(cols) > record.MaxColumns {
		return TableDef{}, fmt.Errorf("%w: %d, the limit is %d", ErrTooManyColumns, len(cols), record.MaxColumns)
	}
	s := record.Schema{Version: 1}
	for i, spec := range cols {
		if err := checkSpec(spec); err != nil {
			return TableDef{}, err
		}
		for _, prev := range s.Columns {
			if sameName(prev.Name, spec.Name) {
				return TableDef{}, fmt.Errorf("%w: column %q", ErrDuplicateName, spec.Name)
			}
		}
		s.Columns = append(s.Columns, record.Column{ID: uint16(i + 1), Name: spec.Name, Type: spec.Type,
			Nullable: spec.Nullable, Default: spec.Default})
	}
	if len(primaryKey) == 0 {
		return TableDef{}, fmt.Errorf("%w: table %q", ErrNoPrimaryKey, name)
	}
	pk, err := resolveColumns(s, primaryKey)
	if err != nil {
		return TableDef{}, fmt.Errorf("primary key: %w", err)
	}
	for _, id := range pk {
		if col := s.Columns[s.Position(id)]; col.Nullable {
			return TableDef{}, fmt.Errorf("%w: %q", ErrNullablePrimaryKey, col.Name)
		}
	}
	if c.nextTableID == math.MaxUint32 || c.nextIndexID == math.MaxUint32 {
		return TableDef{}, fmt.Errorf("%w: table or index ids exhausted", ErrFull)
	}
	t := TableDef{
		ID:           c.nextTableID,
		Name:         name,
		Schemas:      []record.Schema{s},
		PrimaryKey:   pk,
		NextColumnID: uint16(len(cols) + 1),
		Indexes: []IndexDef{{ID: c.nextIndexID, Name: PrimaryIndexName, Columns: append([]uint16(nil), pk...),
			Unique: true, Primary: true, Kind: BTree}},
	}
	c.nextTableID++
	c.nextIndexID++
	c.tables = append(c.tables, t)
	return t.Clone(), nil
}

func (c *Catalog) DropTable(name string) (TableDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i, err := c.table(name)
	if err != nil {
		return TableDef{}, err
	}
	t := c.tables[i]
	c.tables = append(c.tables[:i:i], c.tables[i+1:]...)
	return t, nil
}

func (c *Catalog) evolve(i int, cols []record.Column) error {
	t := &c.tables[i]
	cur := t.Current()
	if cur.Version == math.MaxUint16 {
		return fmt.Errorf("%w: table %q is at version %d", ErrTooManyVersions, t.Name, cur.Version)
	}
	t.Schemas = append(t.Schemas, record.Schema{Version: cur.Version + 1, Columns: cols})
	return nil
}

func (c *Catalog) AddColumn(table string, spec ColumnSpec) (TableDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i, err := c.table(table)
	if err != nil {
		return TableDef{}, err
	}
	if err := checkSpec(spec); err != nil {
		return TableDef{}, err
	}
	t := &c.tables[i]
	if _, ok := t.Column(spec.Name); ok {
		return TableDef{}, fmt.Errorf("%w: column %q", ErrDuplicateName, spec.Name)
	}
	if !spec.Nullable && !spec.Default.Valid() {
		return TableDef{}, fmt.Errorf("%w: column %q", ErrNotNullWithoutDefault, spec.Name)
	}
	cur := t.Current()
	if len(cur.Columns) >= record.MaxColumns || t.NextColumnID == math.MaxUint16 {
		return TableDef{}, fmt.Errorf("%w: table %q", ErrTooManyColumns, t.Name)
	}
	cols := append(append([]record.Column(nil), cur.Columns...), record.Column{ID: t.NextColumnID, Name: spec.Name,
		Type: spec.Type, Nullable: spec.Nullable, Default: spec.Default})
	if err := c.evolve(i, cols); err != nil {
		return TableDef{}, err
	}
	t.NextColumnID++
	return t.Clone(), nil
}

func (c *Catalog) DropColumn(table, column string) (TableDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i, err := c.table(table)
	if err != nil {
		return TableDef{}, err
	}
	t := &c.tables[i]
	col, ok := t.Column(column)
	if !ok {
		return TableDef{}, fmt.Errorf("%w: %q in table %q", ErrUnknownColumn, column, t.Name)
	}
	for _, ix := range t.Indexes {
		for _, id := range ix.Columns {
			if id != col.ID {
				continue
			}
			if ix.Primary {
				return TableDef{}, fmt.Errorf("%w: %q", ErrInPrimaryKey, col.Name)
			}
			return TableDef{}, fmt.Errorf("%w: %q is in index %q", ErrColumnInIndex, col.Name, ix.Name)
		}
	}
	var cols []record.Column
	for _, rc := range t.Current().Columns {
		if rc.ID != col.ID {
			cols = append(cols, rc)
		}
	}
	if err := c.evolve(i, cols); err != nil {
		return TableDef{}, err
	}
	return t.Clone(), nil
}

func (c *Catalog) CreateIndex(table string, spec IndexSpec) (IndexDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i, err := c.table(table)
	if err != nil {
		return IndexDef{}, err
	}
	t := &c.tables[i]
	if err := checkName("index", spec.Name); err != nil {
		return IndexDef{}, err
	}
	if _, ok := t.Index(spec.Name); ok {
		return IndexDef{}, fmt.Errorf("%w: index %q on table %q", ErrDuplicateName, spec.Name, t.Name)
	}
	if !spec.Kind.Valid() {
		return IndexDef{}, fmt.Errorf("%w: kind %s", ErrBadIndex, spec.Kind)
	}
	if spec.Unique && spec.Kind == Bitmap {
		return IndexDef{}, fmt.Errorf("%w: a bitmap index cannot be unique", ErrBadIndex)
	}
	if len(spec.Columns) == 0 {
		return IndexDef{}, fmt.Errorf("%w: index %q", ErrNoColumns, spec.Name)
	}
	ids, err := resolveColumns(t.Current(), spec.Columns)
	if err != nil {
		return IndexDef{}, fmt.Errorf("index %q: %w", spec.Name, err)
	}
	if c.nextIndexID == math.MaxUint32 {
		return IndexDef{}, fmt.Errorf("%w: index ids exhausted", ErrFull)
	}
	ix := IndexDef{ID: c.nextIndexID, Name: spec.Name, Columns: ids, Unique: spec.Unique, Kind: spec.Kind}
	c.nextIndexID++
	t.Indexes = append(t.Indexes, ix)
	ix.Columns = append([]uint16(nil), ids...)
	return ix, nil
}

func (c *Catalog) DropIndex(table, index string) (IndexDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i, err := c.table(table)
	if err != nil {
		return IndexDef{}, err
	}
	t := &c.tables[i]
	for j, ix := range t.Indexes {
		if !sameName(ix.Name, index) {
			continue
		}
		if ix.Primary {
			return IndexDef{}, fmt.Errorf("%w: table %q", ErrPrimaryIndex, t.Name)
		}
		t.Indexes = append(t.Indexes[:j:j], t.Indexes[j+1:]...)
		return ix, nil
	}
	return IndexDef{}, fmt.Errorf("%w: %q on table %q", ErrNoIndex, index, t.Name)
}

func (c *Catalog) Lookup(name string) (TableDef, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	i, err := c.table(name)
	if err != nil {
		return TableDef{}, err
	}
	return c.tables[i].Clone(), nil
}

func (c *Catalog) LookupID(id uint32) (TableDef, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, t := range c.tables {
		if t.ID == id {
			return t.Clone(), nil
		}
	}
	return TableDef{}, fmt.Errorf("%w: id %d", ErrNoTable, id)
}

func (c *Catalog) Tables() []TableDef {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]TableDef, len(c.tables))
	for i, t := range c.tables {
		out[i] = t.Clone()
	}
	return out
}

func (c *Catalog) SetHeapHead(table string, id core.PageID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	i, err := c.table(table)
	if err != nil {
		return err
	}
	if id == 0 {
		return fmt.Errorf("%w: heap head of %q", ErrBadPage, table)
	}
	c.tables[i].HeapHead = id
	return nil
}

func (c *Catalog) SetIndexRoot(table, index string, id core.PageID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	i, err := c.table(table)
	if err != nil {
		return err
	}
	if id == 0 {
		return fmt.Errorf("%w: root of index %q", ErrBadPage, index)
	}
	for j := range c.tables[i].Indexes {
		if sameName(c.tables[i].Indexes[j].Name, index) {
			c.tables[i].Indexes[j].Root = id
			return nil
		}
	}
	return fmt.Errorf("%w: %q on table %q", ErrNoIndex, index, c.tables[i].Name)
}
