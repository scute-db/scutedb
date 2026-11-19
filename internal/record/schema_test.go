package record

import (
	"errors"
	"testing"
)

func TestValidateAcceptsAWellFormedSchema(t *testing.T) {
	s := usersV1()
	s.Columns = append(s.Columns,
		Column{ID: 9, Name: "country", Type: Text, Default: TextValue("IN")},
		Column{ID: 10, Name: "note", Type: Text, Nullable: true, Default: Null(Text)})
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (Schema{Version: 3}).Validate(); err != nil {
		t.Fatalf("a schema with no columns is still well formed: %v", err)
	}
}

func TestValidateRejectsEachKindOfBrokenSchema(t *testing.T) {
	tooMany := Schema{Version: 1}
	for i := 0; i <= MaxColumns; i++ {
		tooMany.Columns = append(tooMany.Columns, Column{ID: uint16(i + 1), Name: "c", Type: Bool})
	}
	cases := map[string]Schema{
		"id zero":        {Columns: []Column{{ID: 0, Name: "a", Type: Int64}}},
		"duplicate id":   {Columns: []Column{{ID: 1, Name: "a", Type: Int64}, {ID: 1, Name: "b", Type: Int64}}},
		"unknown type":   {Columns: []Column{{ID: 1, Name: "a", Type: 0}}},
		"default type":   {Columns: []Column{{ID: 1, Name: "a", Type: Int64, Default: TextValue("x")}}},
		"null default":   {Columns: []Column{{ID: 1, Name: "a", Type: Int64, Default: Null(Int64)}}},
		"too many cols":  tooMany,
		"type after ok":  {Columns: []Column{{ID: 1, Name: "a", Type: Int64}, {ID: 2, Name: "b", Type: 77}}},
		"default on bad": {Columns: []Column{{ID: 1, Name: "a", Type: Bool, Nullable: true, Default: Null(Int64)}}},
	}
	for name, s := range cases {
		if err := s.Validate(); !errors.Is(err, ErrBadSchema) {
			t.Errorf("%s: got %v, want ErrBadSchema", name, err)
		}
	}
	if err := cases["unknown type"].Validate(); !errors.Is(err, ErrBadType) {
		t.Errorf("an unknown type should also match ErrBadType: %v", err)
	}
}

func TestPositionFindsColumnsByIDNotByName(t *testing.T) {
	s := Schema{Columns: []Column{{ID: 7, Name: "x", Type: Int64}, {ID: 3, Name: "y", Type: Text}}}
	if s.Position(3) != 1 || s.Position(7) != 0 || s.Position(1) != -1 {
		t.Fatalf("positions: %d %d %d", s.Position(3), s.Position(7), s.Position(1))
	}
	got := s.Types()
	if len(got) != 2 || got[0] != Int64 || got[1] != Text {
		t.Fatalf("Types() = %v", got)
	}
}
