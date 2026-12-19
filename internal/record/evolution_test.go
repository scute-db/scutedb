package record

import (
	"errors"
	"testing"
)

func usersV2() Schema {
	v1 := usersV1()
	cols := []Column{v1.Columns[0], v1.Columns[1], v1.Columns[3], v1.Columns[4], v1.Columns[5],
		{ID: 7, Name: "country", Type: Text, Default: TextValue("IN")},
		{ID: 8, Name: "nickname", Type: Text, Nullable: true},
		{ID: 9, Name: "visits", Type: Int64, Default: IntValue(0)},
	}
	return Schema{Version: 2, Columns: cols}
}

func TestOldRowDecodesUnderNewSchemaWithDefaultsAndDroppedColumnsSkipped(t *testing.T) {
	old := mustEncode(t, usersV1(), goldenUsersRow())
	v2 := usersV2()
	got, err := Decode(resolverOf(usersV1(), v2), v2, old)
	if err != nil {
		t.Fatal(err)
	}
	want := []Value{IntValue(42), TextValue("suhail"), FloatValue(9.1), BoolValue(true), BytesValue([]byte{0xCA, 0xFE}),
		TextValue("IN"), Null(Text), IntValue(0)}
	if !sameValues(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
	for i := range v2.Columns {
		f, err := Field(resolverOf(usersV1(), v2), v2, old, i)
		if err != nil || !Equal(f, want[i]) {
			t.Errorf("Field %d = %v (%v), want %v", i, f, err, want[i])
		}
	}
	fresh := mustEncode(t, v2, want)
	if v, _ := RowVersion(fresh); v != 2 {
		t.Fatalf("new rows are written at the new version, got %d", v)
	}
}

func TestADroppedColumnComesBackAsNullWhenReadThroughAnOlderSchema(t *testing.T) {
	v1 := usersV1()
	v2 := usersV2()
	fresh := mustEncode(t, v2, []Value{IntValue(1), TextValue("a"), FloatValue(2), BoolValue(false), Null(Bytes),
		TextValue("FR"), Null(Text), IntValue(3)})
	got, err := Decode(resolverOf(v1, v2), v1, fresh)
	if err != nil {
		t.Fatal(err)
	}
	if !got[2].IsNull() || got[0].Int() != 1 || got[3].Float() != 2 {
		t.Fatalf("got %v", got)
	}
}

func TestColumnsAreMatchedByIDNeverByPosition(t *testing.T) {
	v1 := Schema{Version: 1, Columns: []Column{
		{ID: 1, Name: "a", Type: Int64},
		{ID: 2, Name: "b", Type: Int64},
	}}
	v2 := Schema{Version: 2, Columns: []Column{
		{ID: 2, Name: "renamed_b", Type: Int64},
		{ID: 3, Name: "a", Type: Int64, Default: IntValue(-9)},
	}}
	row := mustEncode(t, v1, []Value{IntValue(10), IntValue(20)})
	got, err := Decode(resolverOf(v1), v2, row)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Int() != 20 || got[1].Int() != -9 {
		t.Fatalf("matched by position or by name instead of id: %v", got)
	}
}

func TestAnAddedNotNullColumnWithoutADefaultIsAnError(t *testing.T) {
	v1 := Schema{Version: 1, Columns: []Column{{ID: 1, Name: "a", Type: Int64}}}
	v2 := Schema{Version: 2, Columns: []Column{{ID: 1, Name: "a", Type: Int64}, {ID: 2, Name: "b", Type: Text}}}
	row := mustEncode(t, v1, []Value{IntValue(1)})
	if _, err := Decode(resolverOf(v1), v2, row); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("Decode: %v", err)
	}
	if _, err := Field(resolverOf(v1), v2, row, 1); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("Field: %v", err)
	}
	v2.Columns[1].Default = IntValue(3)
	if _, err := Decode(resolverOf(v1), v2, row); !errors.Is(err, ErrBadSchema) {
		t.Fatalf("a default of the wrong type: %v", err)
	}
}

func TestUnknownVersionsAreReportedWithAndWithoutAResolver(t *testing.T) {
	row := mustEncode(t, usersV1(), goldenUsersRow())
	v2 := usersV2()
	if _, err := Decode(nil, v2, row); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("nil resolver: %v", err)
	}
	if _, err := Field(nil, v2, row, 0); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("nil resolver, Field: %v", err)
	}
	missing := errors.New("no such version on disk")
	failing := func(uint16) (Schema, error) { return Schema{}, missing }
	_, err := Decode(failing, v2, row)
	if !errors.Is(err, ErrUnknownVersion) || !errors.Is(err, missing) {
		t.Fatalf("resolver error must be wrapped, got %v", err)
	}
}

func TestAResolverThatReturnsTheWrongVersionIsRejected(t *testing.T) {
	row := mustEncode(t, usersV1(), goldenUsersRow())
	liar := func(uint16) (Schema, error) { return usersV2(), nil }
	if _, err := Decode(liar, Schema{Version: 5}, row); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("got %v", err)
	}
}

func TestATypeChangeUnderTheSameColumnIDIsRejected(t *testing.T) {
	v1 := Schema{Version: 1, Columns: []Column{{ID: 1, Name: "a", Type: Int64}}}
	v2 := Schema{Version: 2, Columns: []Column{{ID: 1, Name: "a", Type: Float64}}}
	row := mustEncode(t, v1, []Value{IntValue(1)})
	if _, err := Decode(resolverOf(v1), v2, row); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("Decode: %v", err)
	}
	if _, err := Field(resolverOf(v1), v2, row, 0); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("Field: %v", err)
	}
}

func TestANullInAColumnThatBecameNotNullIsRejected(t *testing.T) {
	v1 := Schema{Version: 1, Columns: []Column{{ID: 1, Name: "a", Type: Text, Nullable: true}}}
	v2 := Schema{Version: 2, Columns: []Column{{ID: 1, Name: "a", Type: Text}}}
	row := mustEncode(t, v1, []Value{Null(Text)})
	if _, err := Decode(resolverOf(v1), v2, row); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("Decode: %v", err)
	}
	if _, err := Field(resolverOf(v1), v2, row, 0); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("Field: %v", err)
	}
}

func TestDecodingTheCurrentVersionNeverCallsTheResolver(t *testing.T) {
	calls := 0
	counting := func(v uint16) (Schema, error) {
		calls++
		return resolverOf(usersV1())(v)
	}
	row := mustEncode(t, usersV1(), goldenUsersRow())
	if _, err := Decode(counting, usersV1(), row); err != nil {
		t.Fatal(err)
	}
	if _, err := Field(counting, usersV1(), row, 3); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("resolver called %d times", calls)
	}
	if _, err := Decode(counting, usersV2(), row); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("an old row needs exactly one resolver call, got %d", calls)
	}
}

func TestCorruptOldRowsAreStillCaughtUnderANewSchema(t *testing.T) {
	row := mustEncode(t, usersV1(), goldenUsersRow())
	row = append(row, 0)
	if _, err := Decode(resolverOf(usersV1()), usersV2(), row); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v", err)
	}
}
