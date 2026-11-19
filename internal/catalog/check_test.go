package catalog

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func twoColumnTableWithRows(t *testing.T) (*Catalog, [][]byte) {
	t.Helper()
	c := New()
	td := mustCreate(t, c, "t", []ColumnSpec{
		{Name: "id", Type: record.Int64},
		{Name: "note", Type: record.Text, Nullable: true},
	}, "id")
	var rows [][]byte
	for i := int64(1); i <= 2; i++ {
		row, err := record.Encode(td.Current(), []record.Value{record.IntValue(i), record.TextValue("x")})
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	return c, rows
}

func appendVersion(c *Catalog, extra record.Column) {
	tb := &c.tables[0]
	cols := append(append([]record.Column(nil), tb.Current().Columns...), extra)
	tb.Schemas = append(tb.Schemas, record.Schema{Version: tb.Current().Version + 1, Columns: cols})
	tb.NextColumnID = extra.ID + 1
}

func wantRejected(t *testing.T, c *Catalog, want error) {
	t.Helper()
	if err := c.Check(); !errors.Is(err, want) {
		t.Errorf("Check gave %v, want %v", err, want)
	}
	if _, err := Decode(c.Encode()); !errors.Is(err, ErrCorrupt) || !errors.Is(err, want) {
		t.Errorf("Decode gave %v, want ErrCorrupt and %v", err, want)
	}
}

func TestDecodeRejectsAHistoryWhereALaterVersionAddsANotNullColumnWithoutADefault(t *testing.T) {
	c, rows := twoColumnTableWithRows(t)
	if _, err := c.AddColumn("t", ColumnSpec{Name: "age", Type: record.Int64}); !errors.Is(err, ErrNotNullWithoutDefault) {
		t.Fatalf("DDL itself refuses this column: got %v", err)
	}
	appendVersion(c, record.Column{ID: 3, Name: "age", Type: record.Int64})
	wantRejected(t, c, ErrNotNullWithoutDefault)

	c.tables[0].Schemas[1].Columns[2].Default = record.IntValue(18)
	d := mustDecode(t, c.Encode())
	td, _ := d.Lookup("t")
	for i, row := range rows {
		got, err := record.Decode(td.SchemaAt, td.Current(), row)
		if err != nil || len(got) != 3 || got[0].Int() != int64(i+1) || got[2].Int() != 18 {
			t.Fatalf("with a default, version-1 row %d must read under version 2: %v %v", i, got, err)
		}
	}
}

func TestDecodeRejectsAnAddedColumnTurnedNotNullWithoutADefaultSoOldRowsStayReadable(t *testing.T) {
	c := New()
	v1 := mustCreate(t, c, "users", usersCols(), "id")
	old, err := record.Encode(v1.Current(), []record.Value{record.IntValue(7), record.TextValue("a@b.c"),
		record.TextValue("Asha"), record.IntValue(30), record.BoolValue(false)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddColumn("users", ColumnSpec{Name: "nick", Type: record.Text, Nullable: true}); err != nil {
		t.Fatal(err)
	}
	td := mustDecode(t, c.Encode()).tables[0]
	if got, err := record.Decode(td.SchemaAt, td.Current(), old); err != nil || !got[5].IsNull() {
		t.Fatalf("the valid catalog must read the old row with a NULL nick: %v %v", got, err)
	}
	cols := append([]record.Column(nil), c.tables[0].Schemas[1].Columns...)
	cols[len(cols)-1].Nullable = false
	c.tables[0].Schemas[1].Columns = cols
	wantRejected(t, c, ErrNotNullWithoutDefault)
}

func TestDecodeRejectsAPrimaryKeyColumnThatIsMissingFromAnOlderVersion(t *testing.T) {
	c, rows := twoColumnTableWithRows(t)
	appendVersion(c, record.Column{ID: 3, Name: "code", Type: record.Int64, Default: record.IntValue(0)})
	mustCheck(t, c)
	td := mustDecode(t, c.Encode()).tables[0]
	pos := td.Current().Position(3)
	for _, row := range rows {
		if v, err := record.Field(td.SchemaAt, td.Current(), row, pos); err != nil || v.Int() != 0 {
			t.Fatalf("every old row reads the same default code: %v %v", v, err)
		}
	}
	c.tables[0].PrimaryKey = []uint16{3}
	c.tables[0].Indexes[0].Columns = []uint16{3}
	wantRejected(t, c, ErrUnknownColumn)
}
