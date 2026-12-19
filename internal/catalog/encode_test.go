package catalog

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/scute-db/scutedb/internal/codec"
	"github.com/scute-db/scutedb/internal/record"
)

func richCatalog(t *testing.T) *Catalog {
	t.Helper()
	c := New()
	mustCreate(t, c, "users", usersCols(), "id")
	mustCreate(t, c, "events", []ColumnSpec{
		{Name: "user_id", Type: record.Int64},
		{Name: "at", Type: record.Int64},
		{Name: "weight", Type: record.Float64, Default: record.FloatValue(math.Copysign(0, -1))},
		{Name: "ratio", Type: record.Float64, Nullable: true, Default: record.FloatValue(math.NaN())},
		{Name: "payload", Type: record.Bytes, Nullable: true, Default: record.BytesValue([]byte{0, 0xff})},
		{Name: "kind", Type: record.Text, Default: record.TextValue("click")},
		{Name: "note", Type: record.Text, Nullable: true, Default: record.Null(record.Text)},
		{Name: "big", Type: record.Int64, Default: record.IntValue(math.MinInt64)},
		{Name: "off", Type: record.Bool, Default: record.BoolValue(false)},
	}, "user_id", "at")
	steps := []func() error{
		func() error {
			_, err := c.AddColumn("users", ColumnSpec{Name: "country", Type: record.Text, Default: record.TextValue("IN")})
			return err
		},
		func() error { _, err := c.DropColumn("users", "age"); return err },
		func() error {
			_, err := c.AddColumn("users", ColumnSpec{Name: "age", Type: record.Float64, Nullable: true})
			return err
		},
		func() error {
			_, err := c.CreateIndex("users", IndexSpec{Name: "by_email", Columns: []string{"email"}, Unique: true, Kind: BTree})
			return err
		},
		func() error {
			_, err := c.CreateIndex("events", IndexSpec{Name: "by_kind", Columns: []string{"kind", "off"}, Kind: Bitmap})
			return err
		},
		func() error { return c.SetHeapHead("users", 3) },
		func() error { return c.SetIndexRoot("users", "primary", 4) },
		func() error { return c.SetIndexRoot("users", "by_email", 0xFFFFFFFE) },
		func() error { return c.SetHeapHead("events", 9) },
	}
	for i, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	mustCreate(t, c, "dropped", usersCols(), "id")
	if _, err := c.DropTable("dropped"); err != nil {
		t.Fatal(err)
	}
	return c
}

func mustDecode(t *testing.T, b []byte) *Catalog {
	t.Helper()
	c, err := Decode(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	return c
}

func sameCatalog(t *testing.T, a, b *Catalog) {
	t.Helper()
	if a.nextTableID != b.nextTableID || a.nextIndexID != b.nextIndexID {
		t.Fatalf("next ids: %d/%d vs %d/%d", a.nextTableID, a.nextIndexID, b.nextTableID, b.nextIndexID)
	}
	if !reflect.DeepEqual(a.Tables(), b.Tables()) {
		t.Fatalf("tables differ:\n%+v\n%+v", a.Tables(), b.Tables())
	}
}

func TestAnEmptyCatalogHasAFixedFourteenByteEncoding(t *testing.T) {
	b := New().Encode()
	if got := hex.EncodeToString(b); got != "53434154"+"01"+"00000001"+"00000001"+"00" {
		t.Fatalf("got %s", got)
	}
	sameCatalog(t, New(), mustDecode(t, b))
}

func TestTheWholeCatalogRoundTripsThroughBytes(t *testing.T) {
	c := richCatalog(t)
	b := c.Encode()
	d := mustDecode(t, b)
	sameCatalog(t, c, d)
	if !bytes.Equal(d.Encode(), b) {
		t.Fatal("encode(decode(b)) != b")
	}
	ev, _ := d.Lookup("events")
	if col, _ := ev.Column("weight"); math.Float64bits(col.Default.Float()) != math.Float64bits(math.Copysign(0, -1)) {
		t.Fatal("-0 default lost its sign")
	}
	if col, _ := ev.Column("ratio"); !math.IsNaN(col.Default.Float()) {
		t.Fatal("NaN default lost")
	}
	if col, _ := ev.Column("note"); !col.Default.Valid() || !col.Default.IsNull() {
		t.Fatal("explicit NULL default lost")
	}
	users, _ := d.Lookup("users")
	if users.HeapHead != 3 || users.Primary().Root != 4 || users.Indexes[1].Root != 0xFFFFFFFE || len(users.Schemas) != 4 {
		t.Fatalf("users after decode: %+v", users)
	}
	if _, err := d.CreateTable("dropped", usersCols(), []string{"id"}); err != nil {
		t.Fatal(err)
	}
	if td, _ := d.Lookup("dropped"); td.ID != 4 {
		t.Fatalf("decoded catalog must keep counting ids from where it was: got %d", td.ID)
	}
}

func TestOldRowsDecodeThroughADecodedCatalog(t *testing.T) {
	c := New()
	v1 := mustCreate(t, c, "users", usersCols(), "id")
	old, err := record.Encode(v1.Current(), []record.Value{record.IntValue(7), record.TextValue("a@b.c"), record.TextValue("Asha"), record.IntValue(30), record.BoolValue(false)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddColumn("users", ColumnSpec{Name: "country", Type: record.Text, Default: record.TextValue("IN")}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DropColumn("users", "age"); err != nil {
		t.Fatal(err)
	}
	d := mustDecode(t, c.Encode())
	td, _ := d.Lookup("users")
	got, err := record.Decode(td.SchemaAt, td.Current(), old)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, v := range got {
		names = append(names, v.String())
	}
	if want := `7 "a@b.c" "Asha" false "IN"`; joinSpace(names) != want {
		t.Fatalf("got %s, want %s", joinSpace(names), want)
	}
}

func joinSpace(s []string) string {
	out := ""
	for i, x := range s {
		if i > 0 {
			out += " "
		}
		out += x
	}
	return out
}

func TestEveryTruncationOfAValidCatalogIsRejected(t *testing.T) {
	b := richCatalog(t).Encode()
	for i := 0; i < len(b); i++ {
		if _, err := Decode(b[:i]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("prefix of %d/%d bytes: %v", i, len(b), err)
		}
	}
	if _, err := Decode(append(append([]byte(nil), b...), 0)); !errors.Is(err, ErrCorrupt) {
		t.Fatal("a trailing byte was accepted")
	}
}

func TestEverySingleByteChangeIsRejectedOrStillACanonicalValidCatalog(t *testing.T) {
	b := richCatalog(t).Encode()
	accepted, rejected := 0, 0
	for i := range b {
		for _, x := range []byte{0x01, 0x02, 0x04, 0x80, 0xff} {
			m := append([]byte(nil), b...)
			m[i] ^= x
			d, err := Decode(m)
			if err != nil {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("byte %d ^ %#x: error does not match ErrCorrupt: %v", i, x, err)
				}
				rejected++
				continue
			}
			accepted++
			if err := d.Check(); err != nil {
				t.Fatalf("byte %d ^ %#x: decoded but Check fails: %v", i, x, err)
			}
			if !bytes.Equal(d.Encode(), m) {
				t.Fatalf("byte %d ^ %#x: decoded but does not re-encode to the same bytes", i, x)
			}
		}
	}
	t.Logf("%d-byte catalog: %d mutations rejected, %d decoded to another valid catalog", len(b), rejected, accepted)
}

func TestDecodeRejectsMalformedBytes(t *testing.T) {
	good := New().Encode()
	withTable := func() []byte {
		c := New()
		mustCreate(t, c, "t", []ColumnSpec{{Name: "a", Type: record.Int64}, {Name: "b", Type: record.Bool, Default: record.BoolValue(true)}}, "a")
		return c.Encode()
	}
	base := withTable()
	at := func(needle []byte) int {
		i := bytes.Index(base, needle)
		if i < 0 {
			t.Fatalf("needle % x not found", needle)
		}
		return i
	}
	patch := func(i int, v ...byte) []byte {
		m := append([]byte(nil), base...)
		copy(m[i:], v)
		return m
	}
	colB := at([]byte{0, 2, 1, 'b'})
	pkIdx := at([]byte("primary"))
	cases := map[string][]byte{
		"wrong magic":           append([]byte("SCAX"), good[4:]...),
		"format version 2":      append(append([]byte(nil), good[:4]...), append([]byte{2}, good[5:]...)...),
		"non-minimal varint":    append(append([]byte(nil), good[:13]...), 0x80, 0x00),
		"table count too large": append(append([]byte(nil), good[:13]...), 0x05),
		"varint overflow":       append(append([]byte(nil), good[:13]...), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f),
		"column type 9":         patch(colB+4, 9),
		"unknown column flag":   patch(colB+5, colHasDefault|0x40),
		"null flag without has": patch(colB+5, colDefaultNull),
		"bool default 2":        patch(colB+6, 2),
		"unknown index flag":    patch(pkIdx+len("primary")+1, ixUnique|ixPrimary|0x10),
	}
	for name, b := range cases {
		if _, err := Decode(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	if _, err := Decode(base); err != nil {
		t.Fatalf("the unpatched catalog must decode: %v", err)
	}
}

func TestDecodeRejectsCatalogsThatBreakAnInvariant(t *testing.T) {
	type breaker func(c *Catalog)
	tbl := func(c *Catalog) *TableDef { return &c.tables[0] }
	cases := map[string]struct {
		breaker
		want error
	}{
		"next table id 0":           {func(c *Catalog) { c.nextTableID = 0 }, ErrCorrupt},
		"table id not below next":   {func(c *Catalog) { c.nextTableID = 2 }, ErrCorrupt},
		"tables out of order":       {func(c *Catalog) { c.tables[0], c.tables[1] = c.tables[1], c.tables[0] }, ErrCorrupt},
		"duplicate table names":     {func(c *Catalog) { c.tables[1].Name = "USERS" }, ErrDuplicateName},
		"bad table name":            {func(c *Catalog) { tbl(c).Name = "a b" }, ErrBadName},
		"no schema":                 {func(c *Catalog) { tbl(c).Schemas = nil }, ErrCorrupt},
		"versions not ascending":    {func(c *Catalog) { tbl(c).Schemas[1].Version = 1 }, ErrCorrupt},
		"schema with no columns":    {func(c *Catalog) { tbl(c).Schemas[0].Columns = nil }, ErrNoColumns},
		"column id 0":               {func(c *Catalog) { tbl(c).Schemas[0].Columns[2].ID = 0 }, record.ErrBadSchema},
		"bad column name":           {func(c *Catalog) { tbl(c).Schemas[0].Columns[2].Name = "" }, ErrBadName},
		"duplicate column names":    {func(c *Catalog) { tbl(c).Schemas[0].Columns[2].Name = "ID" }, ErrDuplicateName},
		"column id at NextColumnID": {func(c *Catalog) { tbl(c).NextColumnID = 5 }, ErrCorrupt},
		"column changed type": {func(c *Catalog) {
			tbl(c).Schemas[1].Columns = append([]record.Column(nil), tbl(c).Schemas[1].Columns...)
			tbl(c).Schemas[1].Columns[2].Type = record.Bytes
		}, ErrCorrupt},
		"dropped column came back": {func(c *Catalog) {
			cols := append([]record.Column(nil), tbl(c).Schemas[2].Columns...)
			tbl(c).Schemas = append(tbl(c).Schemas, record.Schema{Version: 4, Columns: append(cols, tbl(c).Schemas[0].Columns[3])})
		}, ErrCorrupt},
		"new column id not above the old ones": {func(c *Catalog) {
			tb := tbl(c)
			tb.Schemas = tb.Schemas[:2]
			tb.Schemas[0].Columns[3].ID = 6
			late := record.Column{ID: 4, Name: "late", Type: record.Int64, Nullable: true}
			tb.Schemas[1].Columns = append(append([]record.Column(nil), tb.Schemas[1].Columns...), late)
			tb.NextColumnID = 7
		}, ErrCorrupt},
		"no primary key":          {func(c *Catalog) { tbl(c).PrimaryKey = nil }, ErrNoPrimaryKey},
		"primary key column gone": {func(c *Catalog) { tbl(c).PrimaryKey = []uint16{4} }, ErrUnknownColumn},
		"primary key twice":       {func(c *Catalog) { tbl(c).PrimaryKey = []uint16{1, 1} }, ErrDuplicateColumn},
		"nullable primary key":    {func(c *Catalog) { tbl(c).PrimaryKey = []uint16{3}; tbl(c).Indexes[0].Columns = []uint16{3} }, ErrNullablePrimaryKey},
		"index id not below next": {func(c *Catalog) { c.nextIndexID = 2 }, ErrCorrupt},
		"index id used twice":     {func(c *Catalog) { c.tables[1].Indexes[0].ID = 1 }, ErrCorrupt},
		"indexes out of order":    {func(c *Catalog) { ix := tbl(c).Indexes; ix[0], ix[1] = ix[1], ix[0] }, ErrCorrupt},
		"bad index name":          {func(c *Catalog) { tbl(c).Indexes[1].Name = "-" }, ErrBadName},
		"duplicate index names":   {func(c *Catalog) { tbl(c).Indexes[1].Name = "Primary" }, ErrDuplicateName},
		"bad index kind":          {func(c *Catalog) { tbl(c).Indexes[1].Kind = 0 }, ErrBadIndex},
		"unique bitmap":           {func(c *Catalog) { tbl(c).Indexes[1].Kind = Bitmap }, ErrBadIndex},
		"index with no columns":   {func(c *Catalog) { tbl(c).Indexes[1].Columns = nil }, ErrNoColumns},
		"index on a gone column":  {func(c *Catalog) { tbl(c).Indexes[1].Columns = []uint16{4} }, ErrUnknownColumn},
		"no primary index":        {func(c *Catalog) { tbl(c).Indexes[0].Primary = false }, ErrBadIndex},
		"two primary indexes":     {func(c *Catalog) { tbl(c).Indexes[1].Primary = true }, ErrBadIndex},
		"primary index on other columns": {func(c *Catalog) {
			tbl(c).Indexes[0].Columns = []uint16{2}
		}, ErrBadIndex},
		"primary index renamed": {func(c *Catalog) { tbl(c).Indexes[0].Name = "pk" }, ErrBadIndex},
		"primary index has an extra column": {func(c *Catalog) {
			tbl(c).Indexes[0].Columns = []uint16{1, 2}
		}, ErrBadIndex},
		"NOT NULL column added later without a default": {func(c *Catalog) {
			cols := append([]record.Column(nil), tbl(c).Schemas[2].Columns...)
			cols[4].Nullable = false
			tbl(c).Schemas[2].Columns = cols
		}, ErrNotNullWithoutDefault},
		"primary key column missing from an older version": {func(c *Catalog) {
			cols := append([]record.Column(nil), tbl(c).Schemas[2].Columns...)
			cols[4].Nullable = false
			cols[4].Default = record.TextValue("00000")
			tbl(c).Schemas[2].Columns = cols
			tbl(c).PrimaryKey = []uint16{6}
			tbl(c).Indexes[0].Columns = []uint16{6}
		}, ErrUnknownColumn},
		"two tables share an id":         {func(c *Catalog) { c.tables[1].ID = 1 }, ErrCorrupt},
		"duplicate names, neither lower": {func(c *Catalog) { c.tables[0].Name = "Users"; c.tables[1].Name = "USERS" }, ErrDuplicateName},
		"column renamed in a later version": {func(c *Catalog) {
			tbl(c).Schemas[1].Columns = append([]record.Column(nil), tbl(c).Schemas[1].Columns...)
			tbl(c).Schemas[1].Columns[1].Name = "mail"
		}, ErrCorrupt},
		"column became nullable in a later version": {func(c *Catalog) {
			tbl(c).Schemas[1].Columns = append([]record.Column(nil), tbl(c).Schemas[1].Columns...)
			tbl(c).Schemas[1].Columns[1].Nullable = true
		}, ErrCorrupt},
		"column default changed in a later version": {func(c *Catalog) {
			tbl(c).Schemas[1].Columns = append([]record.Column(nil), tbl(c).Schemas[1].Columns...)
			tbl(c).Schemas[1].Columns[1].Default = record.TextValue("x")
		}, ErrCorrupt},
		"NextColumnID equals the highest column id": {func(c *Catalog) { tbl(c).NextColumnID = 6 }, ErrCorrupt},
		"primary key longer than its index":         {func(c *Catalog) { tbl(c).PrimaryKey = []uint16{1, 2} }, ErrBadIndex},
		"next index id equals the highest index id": {func(c *Catalog) { c.nextIndexID = 3 }, ErrCorrupt},
		"primary index is not unique":               {func(c *Catalog) { tbl(c).Indexes[0].Unique = false }, ErrBadIndex},
	}
	build := func() *Catalog {
		c := New()
		mustCreate(t, c, "users", usersCols(), "id")
		if _, err := c.DropColumn("users", "age"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.AddColumn("users", ColumnSpec{Name: "zip", Type: record.Text, Nullable: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.CreateIndex("users", IndexSpec{Name: "by_email", Columns: []string{"email"}, Unique: true, Kind: BTree}); err != nil {
			t.Fatal(err)
		}
		mustCreate(t, c, "orders", []ColumnSpec{{Name: "id", Type: record.Int64}}, "id")
		mustCheck(t, c)
		return c
	}
	for name, tc := range cases {
		c := build()
		tc.breaker(c)
		if err := c.Check(); !errors.Is(err, tc.want) {
			t.Errorf("%s: Check gave %v, want %v", name, err, tc.want)
		}
		if _, err := Decode(c.Encode()); !errors.Is(err, ErrCorrupt) || !errors.Is(err, tc.want) {
			t.Errorf("%s: Decode gave %v, want ErrCorrupt and %v", name, err, tc.want)
		}
	}
}

func TestAnEmptyCatalogWhoseNextTableOrIndexIDIsZeroIsRejected(t *testing.T) {
	cases := map[string]string{
		"next table id 0": "SCAT\x01\x00\x00\x00\x00\x00\x00\x00\x01\x00",
		"next index id 0": "SCAT\x01\x00\x00\x00\x01\x00\x00\x00\x00\x00",
	}
	for name, b := range cases {
		if _, err := Decode([]byte(b)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: got %v, want ErrCorrupt", name, err)
		}
	}
	if _, err := Decode([]byte("SCAT\x01\x00\x00\x00\x01\x00\x00\x00\x01\x00")); err != nil {
		t.Fatalf("the same bytes with both ids at 1 are the empty catalog: %v", err)
	}
}

func TestAHugeIDCountIsRejectedBeforeItSizesASlice(t *testing.T) {
	for _, n := range []uint64{1 << 60, math.MaxUint64, 33} {
		b := append([]byte(Magic), FormatVersion)
		b = binary.BigEndian.AppendUint32(b, 2)
		b = binary.BigEndian.AppendUint32(b, 2)
		b = codec.AppendUvarint(b, 1)
		b = binary.BigEndian.AppendUint32(b, 1)
		b = appendString(b, "t")
		b = binary.BigEndian.AppendUint32(b, 0)
		b = binary.BigEndian.AppendUint16(b, 2)
		b = codec.AppendUvarint(b, n)
		b = append(b, make([]byte, 64)...)
		if _, err := Decode(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("primary key id count %d: got %v, want ErrCorrupt", n, err)
		}
	}
}
