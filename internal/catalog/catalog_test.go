package catalog

import (
	"bytes"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
)

func usersCols() []ColumnSpec {
	return []ColumnSpec{
		{Name: "id", Type: record.Int64},
		{Name: "email", Type: record.Text},
		{Name: "name", Type: record.Text, Nullable: true},
		{Name: "age", Type: record.Int64, Nullable: true},
		{Name: "active", Type: record.Bool, Default: record.BoolValue(true)},
	}
}

func mustCreate(t *testing.T, c *Catalog, name string, cols []ColumnSpec, pk ...string) TableDef {
	t.Helper()
	td, err := c.CreateTable(name, cols, pk)
	if err != nil {
		t.Fatalf("CreateTable(%s): %v", name, err)
	}
	return td
}

func mustCheck(t *testing.T, c *Catalog) {
	t.Helper()
	if err := c.Check(); err != nil {
		t.Fatalf("Check: %v", err)
	}
}

func TestCreateTableAssignsIDsVersionOneAndAPrimaryIndex(t *testing.T) {
	c := New()
	users := mustCreate(t, c, "users", usersCols(), "id")
	if users.ID != 1 || users.Name != "users" || users.NextColumnID != 6 || users.HeapHead != 0 {
		t.Fatalf("table header: %+v", users)
	}
	if len(users.Schemas) != 1 || users.Schemas[0].Version != 1 {
		t.Fatalf("schemas: %+v", users.Schemas)
	}
	for i, col := range users.Current().Columns {
		if col.ID != uint16(i+1) || col.Name != usersCols()[i].Name || col.Type != usersCols()[i].Type {
			t.Fatalf("column %d: %+v", i, col)
		}
	}
	if len(users.PrimaryKey) != 1 || users.PrimaryKey[0] != 1 {
		t.Fatalf("primary key: %v", users.PrimaryKey)
	}
	pk := users.Primary()
	if len(users.Indexes) != 1 || pk.ID != 1 || pk.Name != PrimaryIndexName || !pk.Unique || !pk.Primary ||
		pk.Kind != BTree || pk.Root != 0 || len(pk.Columns) != 1 || pk.Columns[0] != 1 {
		t.Fatalf("primary index: %+v", users.Indexes)
	}
	orders := mustCreate(t, c, "orders", []ColumnSpec{{Name: "user_id", Type: record.Int64}, {Name: "n", Type: record.Int64}, {Name: "total", Type: record.Float64}}, "user_id", "n")
	if orders.ID != 2 || orders.Primary().ID != 2 || len(orders.PrimaryKey) != 2 || orders.PrimaryKey[1] != 2 {
		t.Fatalf("second table: %+v", orders)
	}
	mustCheck(t, c)
}

func TestCreateTableRejectsBadDefinitionsAndLeavesNoTrace(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	before := c.Encode()
	many := make([]ColumnSpec, record.MaxColumns+1)
	for i := range many {
		many[i] = ColumnSpec{Name: "c" + strconv.Itoa(i), Type: record.Bool}
	}
	cols := func(extra ...ColumnSpec) []ColumnSpec { return append(usersCols(), extra...) }
	cases := []struct {
		name  string
		table string
		cols  []ColumnSpec
		pk    []string
		want  error
	}{
		{"empty table name", "", usersCols(), []string{"id"}, ErrBadName},
		{"name starts with a digit", "1users", usersCols(), []string{"id"}, ErrBadName},
		{"name with a space", "my users", usersCols(), []string{"id"}, ErrBadName},
		{"name with a dash", "my-users", usersCols(), []string{"id"}, ErrBadName},
		{"non-ascii name", "naïve", usersCols(), []string{"id"}, ErrBadName},
		{"name too long", strings.Repeat("x", MaxNameLen+1), usersCols(), []string{"id"}, ErrBadName},
		{"duplicate table, other case", "USERS", usersCols(), []string{"id"}, ErrDuplicateName},
		{"no columns", "t", nil, []string{"id"}, ErrNoColumns},
		{"too many columns", "t", many, []string{"c0"}, ErrTooManyColumns},
		{"bad column name", "t", cols(ColumnSpec{Name: "a b", Type: record.Int64}), []string{"id"}, ErrBadName},
		{"duplicate column, other case", "t", cols(ColumnSpec{Name: "ID", Type: record.Int64}), []string{"id"}, ErrDuplicateName},
		{"unknown type", "t", cols(ColumnSpec{Name: "x", Type: 0}), []string{"id"}, ErrBadType},
		{"default of another type", "t", cols(ColumnSpec{Name: "x", Type: record.Int64, Default: record.TextValue("1")}), []string{"id"}, ErrBadDefault},
		{"NULL default on NOT NULL", "t", cols(ColumnSpec{Name: "x", Type: record.Int64, Default: record.Null(record.Int64)}), []string{"id"}, ErrBadDefault},
		{"no primary key", "t", usersCols(), nil, ErrNoPrimaryKey},
		{"primary key on a missing column", "t", usersCols(), []string{"nope"}, ErrUnknownColumn},
		{"primary key lists a column twice", "t", usersCols(), []string{"id", "ID"}, ErrDuplicateColumn},
		{"nullable primary key", "t", usersCols(), []string{"id", "age"}, ErrNullablePrimaryKey},
	}
	for _, tc := range cases {
		if _, err := c.CreateTable(tc.table, tc.cols, tc.pk); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
	if !bytes.Equal(before, c.Encode()) {
		t.Fatal("a rejected CreateTable changed the catalog")
	}
	mustCreate(t, c, strings.Repeat("x", MaxNameLen), []ColumnSpec{{Name: "_9", Type: record.Bytes}}, "_9")
}

func TestDropTableReturnsItsDefinitionAndNeverReusesItsID(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	if err := c.SetHeapHead("users", 7); err != nil {
		t.Fatal(err)
	}
	dropped, err := c.DropTable("Users")
	if err != nil || dropped.ID != 1 || dropped.HeapHead != 7 {
		t.Fatalf("DropTable: %+v %v", dropped, err)
	}
	if _, err := c.Lookup("users"); !errors.Is(err, ErrNoTable) {
		t.Fatalf("Lookup after drop: %v", err)
	}
	if _, err := c.DropTable("users"); !errors.Is(err, ErrNoTable) {
		t.Fatalf("second drop: %v", err)
	}
	again := mustCreate(t, c, "users", usersCols(), "id")
	if again.ID != 2 || again.Primary().ID != 2 {
		t.Fatalf("ids were reused: table %d index %d", again.ID, again.Primary().ID)
	}
	mustCheck(t, c)
}

func TestAddColumnMakesANewVersionWithAFreshColumnID(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	td, err := c.AddColumn("users", ColumnSpec{Name: "country", Type: record.Text, Default: record.TextValue("IN")})
	if err != nil {
		t.Fatal(err)
	}
	cur := td.Current()
	if len(td.Schemas) != 2 || cur.Version != 2 || len(cur.Columns) != 6 || td.NextColumnID != 7 {
		t.Fatalf("after add: %+v", td)
	}
	if col := cur.Columns[5]; col.ID != 6 || col.Name != "country" || col.Default.Text() != "IN" {
		t.Fatalf("new column: %+v", col)
	}
	if len(td.Schemas[0].Columns) != 5 {
		t.Fatal("the old version must keep its own column list")
	}
	if _, err := c.AddColumn("users", ColumnSpec{Name: "nick", Type: record.Text, Nullable: true}); err != nil {
		t.Fatalf("a nullable column needs no default: %v", err)
	}
	mustCheck(t, c)
}

func TestAddColumnRejectsBadColumns(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	before := c.Encode()
	cases := []struct {
		name  string
		table string
		spec  ColumnSpec
		want  error
	}{
		{"unknown table", "nope", ColumnSpec{Name: "x", Type: record.Int64, Nullable: true}, ErrNoTable},
		{"bad name", "users", ColumnSpec{Name: "", Type: record.Int64, Nullable: true}, ErrBadName},
		{"duplicate name", "users", ColumnSpec{Name: "Email", Type: record.Text, Nullable: true}, ErrDuplicateName},
		{"bad type", "users", ColumnSpec{Name: "x", Type: 200, Nullable: true}, ErrBadType},
		{"NOT NULL without default", "users", ColumnSpec{Name: "x", Type: record.Int64}, ErrNotNullWithoutDefault},
		{"default of another type", "users", ColumnSpec{Name: "x", Type: record.Int64, Default: record.FloatValue(1)}, ErrBadDefault},
	}
	for _, tc := range cases {
		if _, err := c.AddColumn(tc.table, tc.spec); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
	if !bytes.Equal(before, c.Encode()) {
		t.Fatal("a rejected AddColumn changed the catalog")
	}
}

func TestColumnAndVersionLimitsAreEnforced(t *testing.T) {
	c := New()
	wide := make([]ColumnSpec, record.MaxColumns)
	for i := range wide {
		wide[i] = ColumnSpec{Name: "c" + strconv.Itoa(i), Type: record.Bool}
	}
	mustCreate(t, c, "wide", wide, "c0")
	if _, err := c.AddColumn("wide", ColumnSpec{Name: "x", Type: record.Bool, Nullable: true}); !errors.Is(err, ErrTooManyColumns) {
		t.Fatalf("1601st column: %v", err)
	}
	mustCreate(t, c, "ids", usersCols(), "id")
	c.tables[1].NextColumnID = math.MaxUint16
	if _, err := c.AddColumn("ids", ColumnSpec{Name: "x", Type: record.Bool, Nullable: true}); !errors.Is(err, ErrTooManyColumns) {
		t.Fatalf("column ids exhausted: %v", err)
	}
	c.tables[1].NextColumnID = 6
	c.tables[1].Schemas[0].Version = math.MaxUint16
	if _, err := c.AddColumn("ids", ColumnSpec{Name: "x", Type: record.Bool, Nullable: true}); !errors.Is(err, ErrTooManyVersions) {
		t.Fatalf("versions exhausted on add: %v", err)
	}
	if _, err := c.DropColumn("ids", "age"); !errors.Is(err, ErrTooManyVersions) {
		t.Fatalf("versions exhausted on drop: %v", err)
	}
	if c.tables[1].NextColumnID != 6 || len(c.tables[1].Schemas) != 1 {
		t.Fatal("a failed DDL must not change the table")
	}
}

func TestDropColumnMakesANewVersionAndTheNameCanComeBackWithANewID(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	td, err := c.DropColumn("users", "AGE")
	if err != nil {
		t.Fatal(err)
	}
	if len(td.Schemas) != 2 || len(td.Current().Columns) != 4 {
		t.Fatalf("after drop: %+v", td.Current())
	}
	if _, ok := td.Column("age"); ok {
		t.Fatal("dropped column is still visible")
	}
	td, err = c.AddColumn("users", ColumnSpec{Name: "age", Type: record.Text, Nullable: true})
	if err != nil {
		t.Fatal(err)
	}
	col, _ := td.Column("age")
	if col.ID != 6 || col.Type != record.Text {
		t.Fatalf("re-added column must get a new id: %+v", col)
	}
	mustCheck(t, c)
}

func TestDropColumnRefusesKeyAndIndexedColumns(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	if _, err := c.CreateIndex("users", IndexSpec{Name: "by_email", Columns: []string{"name", "email"}, Kind: BTree}); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		table, column string
		want          error
	}{
		{"nope", "id", ErrNoTable},
		{"users", "nope", ErrUnknownColumn},
		{"users", "id", ErrInPrimaryKey},
		{"users", "email", ErrColumnInIndex},
		{"users", "name", ErrColumnInIndex},
	}
	for _, tc := range cases {
		if _, err := c.DropColumn(tc.table, tc.column); !errors.Is(err, tc.want) {
			t.Errorf("drop %s.%s: got %v, want %v", tc.table, tc.column, err, tc.want)
		}
	}
	if _, err := c.DropIndex("users", "by_email"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DropColumn("users", "email"); err != nil {
		t.Fatalf("after dropping the index: %v", err)
	}
	mustCheck(t, c)
}

func TestCreateIndexValidatesItsDefinition(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	before := c.Encode()
	cases := []struct {
		name  string
		table string
		spec  IndexSpec
		want  error
	}{
		{"unknown table", "nope", IndexSpec{Name: "i", Columns: []string{"id"}, Kind: BTree}, ErrNoTable},
		{"bad name", "users", IndexSpec{Name: "9i", Columns: []string{"id"}, Kind: BTree}, ErrBadName},
		{"name taken by the primary index", "users", IndexSpec{Name: "PRIMARY", Columns: []string{"id"}, Kind: BTree}, ErrDuplicateName},
		{"no kind", "users", IndexSpec{Name: "i", Columns: []string{"id"}}, ErrBadIndex},
		{"unknown kind", "users", IndexSpec{Name: "i", Columns: []string{"id"}, Kind: 9}, ErrBadIndex},
		{"unique bitmap", "users", IndexSpec{Name: "i", Columns: []string{"active"}, Unique: true, Kind: Bitmap}, ErrBadIndex},
		{"no columns", "users", IndexSpec{Name: "i", Kind: BTree}, ErrNoColumns},
		{"unknown column", "users", IndexSpec{Name: "i", Columns: []string{"id", "zip"}, Kind: BTree}, ErrUnknownColumn},
		{"column twice", "users", IndexSpec{Name: "i", Columns: []string{"age", "Age"}, Kind: BTree}, ErrDuplicateColumn},
	}
	for _, tc := range cases {
		if _, err := c.CreateIndex(tc.table, tc.spec); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
	if !bytes.Equal(before, c.Encode()) {
		t.Fatal("a rejected CreateIndex changed the catalog")
	}
	email, err := c.CreateIndex("users", IndexSpec{Name: "by_email", Columns: []string{"email"}, Unique: true, Kind: BTree})
	if err != nil || email.ID != 2 || !email.Unique || email.Primary || email.Kind != BTree || email.Columns[0] != 2 {
		t.Fatalf("unique btree: %+v %v", email, err)
	}
	flags, err := c.CreateIndex("users", IndexSpec{Name: "by_active_age", Columns: []string{"active", "age"}, Kind: Bitmap})
	if err != nil || flags.ID != 3 || flags.Unique || flags.Kind != Bitmap || len(flags.Columns) != 2 || flags.Columns[0] != 5 || flags.Columns[1] != 4 {
		t.Fatalf("composite bitmap: %+v %v", flags, err)
	}
	if _, err := c.CreateIndex("users", IndexSpec{Name: "BY_EMAIL", Columns: []string{"name"}, Kind: BTree}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("index names are case-insensitive: %v", err)
	}
	email.Columns[0] = 99
	td, _ := c.Lookup("users")
	if ix, _ := td.Index("by_email"); ix.Columns[0] != 2 {
		t.Fatal("the returned IndexDef aliases the catalog")
	}
	mustCheck(t, c)
}

func TestDropIndexRefusesThePrimaryIndex(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	if _, err := c.CreateIndex("users", IndexSpec{Name: "by_age", Columns: []string{"age"}, Kind: BTree}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DropIndex("users", "Primary"); !errors.Is(err, ErrPrimaryIndex) {
		t.Fatalf("primary: %v", err)
	}
	if _, err := c.DropIndex("users", "nope"); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("unknown index: %v", err)
	}
	if _, err := c.DropIndex("nope", "by_age"); !errors.Is(err, ErrNoTable) {
		t.Fatalf("unknown table: %v", err)
	}
	ix, err := c.DropIndex("users", "BY_AGE")
	if err != nil || ix.Name != "by_age" || ix.ID != 2 {
		t.Fatalf("drop: %+v %v", ix, err)
	}
	td, _ := c.Lookup("users")
	if len(td.Indexes) != 1 {
		t.Fatalf("indexes left: %+v", td.Indexes)
	}
	mustCheck(t, c)
}

func TestLookupIsCaseInsensitiveAndReturnsACopy(t *testing.T) {
	c := New()
	mustCreate(t, c, "Users", usersCols(), "id")
	td, err := c.Lookup("USERS")
	if err != nil || td.Name != "Users" {
		t.Fatalf("Lookup: %+v %v", td, err)
	}
	td.Schemas[0].Columns[0].Name = "hacked"
	td.PrimaryKey[0] = 42
	td.Indexes[0].Columns[0] = 42
	td.Indexes[0].Name = "hacked"
	again, _ := c.Lookup("users")
	if again.Current().Columns[0].Name != "id" || again.PrimaryKey[0] != 1 || again.Indexes[0].Columns[0] != 1 || again.Indexes[0].Name != PrimaryIndexName {
		t.Fatal("mutating a looked-up TableDef changed the catalog")
	}
	byID, err := c.LookupID(td.ID)
	if err != nil || byID.Name != "Users" {
		t.Fatalf("LookupID: %v", err)
	}
	if _, err := c.LookupID(99); !errors.Is(err, ErrNoTable) {
		t.Fatalf("LookupID(99): %v", err)
	}
	mustCheck(t, c)
}

func TestTablesAreListedInIDOrder(t *testing.T) {
	c := New()
	for _, n := range []string{"b", "a", "c"} {
		mustCreate(t, c, n, usersCols(), "id")
	}
	if _, err := c.DropTable("a"); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, c, "a", usersCols(), "id")
	var got []string
	for _, td := range c.Tables() {
		got = append(got, td.Name+strconv.Itoa(int(td.ID)))
	}
	if strings.Join(got, ",") != "b1,c3,a4" {
		t.Fatalf("got %v", got)
	}
}

func TestHeapHeadAndIndexRootsAreStoredAndValidated(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	if _, err := c.CreateIndex("users", IndexSpec{Name: "by_email", Columns: []string{"email"}, Unique: true, Kind: BTree}); err != nil {
		t.Fatal(err)
	}
	if err := c.SetHeapHead("users", 11); err != nil {
		t.Fatal(err)
	}
	if err := c.SetIndexRoot("users", "primary", 12); err != nil {
		t.Fatal(err)
	}
	if err := c.SetIndexRoot("USERS", "By_Email", 13); err != nil {
		t.Fatal(err)
	}
	td, _ := c.Lookup("users")
	if td.HeapHead != 11 || td.Primary().Root != 12 || td.Indexes[1].Root != 13 {
		t.Fatalf("roots: heap %d, %+v", td.HeapHead, td.Indexes)
	}
	cases := []struct {
		err  error
		want error
	}{
		{c.SetHeapHead("nope", 3), ErrNoTable},
		{c.SetHeapHead("users", 0), ErrBadPage},
		{c.SetIndexRoot("nope", "primary", 3), ErrNoTable},
		{c.SetIndexRoot("users", "nope", 3), ErrNoIndex},
		{c.SetIndexRoot("users", "primary", 0), ErrBadPage},
	}
	for i, tc := range cases {
		if !errors.Is(tc.err, tc.want) {
			t.Errorf("case %d: got %v, want %v", i, tc.err, tc.want)
		}
	}
	td, _ = c.Lookup("users")
	if td.HeapHead != 11 || td.Primary().Root != core.PageID(12) {
		t.Fatal("a rejected setter changed a page id")
	}
}

func TestTableDefHelpers(t *testing.T) {
	var empty TableDef
	if len(empty.Current().Columns) != 0 || empty.Primary().ID != 0 {
		t.Fatal("helpers on an empty TableDef")
	}
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	td, _ := c.DropColumn("users", "name")
	s1, err := td.SchemaAt(1)
	if err != nil || len(s1.Columns) != 5 {
		t.Fatalf("SchemaAt(1): %v", err)
	}
	if _, err := td.SchemaAt(3); !errors.Is(err, record.ErrUnknownVersion) {
		t.Fatalf("SchemaAt(3): %v", err)
	}
	if col, ok := td.Column("EMAIL"); !ok || col.ID != 2 {
		t.Fatalf("Column: %+v %v", col, ok)
	}
	if _, ok := td.Index("nope"); ok {
		t.Fatal("Index found a missing index")
	}
	types, err := td.ColumnTypes([]uint16{5, 1, 2})
	if err != nil || len(types) != 3 || types[0] != record.Bool || types[1] != record.Int64 || types[2] != record.Text {
		t.Fatalf("ColumnTypes: %v %v", types, err)
	}
	if _, err := td.ColumnTypes([]uint16{3}); !errors.Is(err, ErrUnknownColumn) {
		t.Fatalf("a dropped column id: %v", err)
	}
	if BTree.String() != "btree" || Bitmap.String() != "bitmap" || IndexKind(7).String() != "kind(7)" || IndexKind(0).Valid() {
		t.Fatal("IndexKind names")
	}
}

func TestIDExhaustionIsReported(t *testing.T) {
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	c.nextIndexID = math.MaxUint32
	if _, err := c.CreateIndex("users", IndexSpec{Name: "i", Columns: []string{"age"}, Kind: BTree}); !errors.Is(err, ErrFull) {
		t.Fatalf("index ids: %v", err)
	}
	if _, err := c.CreateTable("t", usersCols(), []string{"id"}); !errors.Is(err, ErrFull) {
		t.Fatalf("table needs an index id: %v", err)
	}
	c.nextIndexID = 5
	c.nextTableID = math.MaxUint32
	if _, err := c.CreateTable("t", usersCols(), []string{"id"}); !errors.Is(err, ErrFull) {
		t.Fatalf("table ids: %v", err)
	}
}

func TestNamesRejectEveryASCIINeighbourOfTheAllowedRanges(t *testing.T) {
	c := New()
	cols := []ColumnSpec{{Name: "id", Type: record.Int64}}
	for _, name := range []string{"a`b", "a{b", "a@b", "a[b", "a/b", "a:b", "`a", "{a", "@a", "[a", "/a", ":a", "0a", "9a", "a^b", "a\x7fb"} {
		if _, err := c.CreateTable(name, cols, []string{"id"}); !errors.Is(err, ErrBadName) {
			t.Errorf("CreateTable(%q): got %v, want ErrBadName", name, err)
		}
	}
	for _, name := range []string{"aAzZ_09", "Za", "_", "z9", "A0", "_0"} {
		if _, err := c.CreateTable(name, cols, []string{"id"}); err != nil {
			t.Errorf("CreateTable(%q): %v", name, err)
		}
	}
	mustCheck(t, c)
}

func TestNamesMatchWhateverTheCaseOfEveryASCIILetter(t *testing.T) {
	const lower = "abcdefghijklmnopqrstuvwxyz_0123456789"
	const upper = "ABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789"
	c := New()
	mustCreate(t, c, lower, []ColumnSpec{{Name: upper, Type: record.Int64}, {Name: "v", Type: record.Int64, Nullable: true}}, lower)
	if _, err := c.CreateIndex(upper, IndexSpec{Name: lower, Columns: []string{lower}, Kind: BTree}); err != nil {
		t.Fatal(err)
	}
	td, err := c.Lookup(upper)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := td.Column(lower); !ok {
		t.Error("Column did not fold the case")
	}
	if _, ok := td.Index(upper); !ok {
		t.Error("Index did not fold the case")
	}
	if err := c.SetIndexRoot(upper, upper, 5); err != nil {
		t.Error(err)
	}
	if _, err := c.CreateTable(upper, usersCols(), []string{"id"}); !errors.Is(err, ErrDuplicateName) {
		t.Errorf("a second table differing only in case: %v", err)
	}
	if _, err := c.CreateTable("t", []ColumnSpec{{Name: lower, Type: record.Int64}, {Name: upper, Type: record.Int64}}, []string{lower}); !errors.Is(err, ErrDuplicateName) {
		t.Errorf("two columns differing only in case: %v", err)
	}
	for _, near := range []string{lower[:len(lower)-1], lower + "0", lower[:len(lower)-1] + "8", "b" + lower[1:]} {
		if _, err := c.Lookup(near); !errors.Is(err, ErrNoTable) {
			t.Errorf("Lookup(%q) must not match %q: %v", near, lower, err)
		}
	}
	if _, err := c.DropIndex(lower, upper); err != nil {
		t.Error(err)
	}
	if _, err := c.DropTable(upper); err != nil {
		t.Error(err)
	}
	mustCheck(t, c)
}

func TestNameLookupsFoldOnlyASCIILettersSoUnicodeLookalikesMatchNothing(t *testing.T) {
	const kelvinKeys, longSize, longSizes = "Keys", "ſize", "ſizes"
	c := New()
	mustCreate(t, c, "keys", []ColumnSpec{{Name: "id", Type: record.Int64}, {Name: "size", Type: record.Int64, Nullable: true}}, "id")
	if _, err := c.CreateIndex("keys", IndexSpec{Name: "sizes", Columns: []string{"size"}, Kind: BTree}); err != nil {
		t.Fatal(err)
	}
	before := c.Encode()
	td, _ := c.Lookup("KEYS")
	if _, ok := td.Column(longSize); ok {
		t.Errorf("Column(%q) found size", longSize)
	}
	if _, ok := td.Index(longSizes); ok {
		t.Errorf("Index(%q) found sizes", longSizes)
	}
	spec := ColumnSpec{Name: "x", Type: record.Int64, Nullable: true}
	ix := IndexSpec{Name: "other", Columns: []string{"size"}, Kind: BTree}
	cases := []struct {
		name string
		run  func() error
		want error
	}{
		{"CreateTable", func() error {
			_, err := c.CreateTable(kelvinKeys, []ColumnSpec{{Name: "id", Type: record.Int64}}, []string{"id"})
			return err
		}, ErrBadName},
		{"Lookup", func() error { _, err := c.Lookup(kelvinKeys); return err }, ErrNoTable},
		{"DropTable", func() error { _, err := c.DropTable(kelvinKeys); return err }, ErrNoTable},
		{"AddColumn", func() error { _, err := c.AddColumn(kelvinKeys, spec); return err }, ErrNoTable},
		{"DropColumn on a look-alike table", func() error { _, err := c.DropColumn(kelvinKeys, "size"); return err }, ErrNoTable},
		{"DropColumn", func() error { _, err := c.DropColumn("keys", longSize); return err }, ErrUnknownColumn},
		{"CreateIndex on a look-alike table", func() error { _, err := c.CreateIndex(kelvinKeys, ix); return err }, ErrNoTable},
		{"CreateIndex on a look-alike column", func() error {
			_, err := c.CreateIndex("keys", IndexSpec{Name: "other", Columns: []string{longSize}, Kind: BTree})
			return err
		}, ErrUnknownColumn},
		{"primary key on a look-alike column", func() error {
			_, err := c.CreateTable("other", []ColumnSpec{{Name: "key", Type: record.Int64}}, []string{"Key"})
			return err
		}, ErrUnknownColumn},
		{"DropIndex on a look-alike table", func() error { _, err := c.DropIndex(kelvinKeys, "sizes"); return err }, ErrNoTable},
		{"DropIndex", func() error { _, err := c.DropIndex("keys", longSizes); return err }, ErrNoIndex},
		{"SetIndexRoot", func() error { return c.SetIndexRoot("keys", longSizes, 5) }, ErrNoIndex},
		{"SetIndexRoot on a look-alike table", func() error { return c.SetIndexRoot(kelvinKeys, "primary", 5) }, ErrNoTable},
		{"SetHeapHead", func() error { return c.SetHeapHead(kelvinKeys, 5) }, ErrNoTable},
	}
	for _, tc := range cases {
		if err := tc.run(); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
	if !bytes.Equal(before, c.Encode()) {
		t.Fatal("a look-alike name changed the catalog")
	}
}

func TestEveryReturnedTableDefIsACopy(t *testing.T) {
	c := New()
	created := mustCreate(t, c, "users", usersCols(), "id")
	created.Schemas[0].Columns[0].Name = "hacked"
	created.PrimaryKey[0] = 42
	created.Indexes[0].Columns[0] = 42
	added, err := c.AddColumn("users", ColumnSpec{Name: "nick", Type: record.Text, Nullable: true})
	if err != nil {
		t.Fatal(err)
	}
	added.Schemas[0].Columns[1].Name = "hacked"
	added.Schemas[1].Columns[5].Name = "hacked"
	added.PrimaryKey[0] = 42
	dropped, err := c.DropColumn("users", "nick")
	if err != nil {
		t.Fatal(err)
	}
	dropped.Schemas[2].Columns[2].Name = "hacked"
	dropped.Indexes[0].Columns[0] = 42
	byID, err := c.LookupID(1)
	if err != nil {
		t.Fatal(err)
	}
	byID.Schemas[0].Columns[3].Name = "hacked"
	byID.Indexes[0].Columns[0] = 42
	list := c.Tables()
	list[0].Schemas[1].Columns[4].Name = "hacked"
	list[0].PrimaryKey[0] = 42
	td, _ := c.Lookup("users")
	for _, s := range td.Schemas {
		for _, col := range s.Columns {
			if col.Name == "hacked" {
				t.Fatalf("version %d column %d was changed through a returned TableDef", s.Version, col.ID)
			}
		}
	}
	if td.PrimaryKey[0] != 1 || td.Indexes[0].Columns[0] != 1 {
		t.Fatalf("primary key %v, primary index %v", td.PrimaryKey, td.Indexes[0].Columns)
	}
	mustCheck(t, c)
}
