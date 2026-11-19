package catalog

import (
	"bytes"
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func FuzzCatalogDecodeNeverPanicsAndIsCanonical(f *testing.F) {
	f.Add(New().Encode())
	c := New()
	if _, err := c.CreateTable("t", []ColumnSpec{
		{Name: "a", Type: record.Int64},
		{Name: "b", Type: record.Text, Nullable: true, Default: record.Null(record.Text)},
		{Name: "c", Type: record.Bool, Default: record.BoolValue(true)},
	}, []string{"a"}); err != nil {
		f.Fatal(err)
	}
	f.Add(c.Encode())
	if _, err := c.AddColumn("t", ColumnSpec{Name: "d", Type: record.Bytes, Nullable: true, Default: record.BytesValue([]byte{9})}); err != nil {
		f.Fatal(err)
	}
	if _, err := c.CreateIndex("t", IndexSpec{Name: "by_c", Columns: []string{"c", "d"}, Kind: Bitmap}); err != nil {
		f.Fatal(err)
	}
	if _, err := c.DropColumn("t", "b"); err != nil {
		f.Fatal(err)
	}
	f.Add(c.Encode())
	f.Add([]byte("SCAT\x01\x00\x00\x00\x02\x00\x00\x00\x02\x01"))
	f.Fuzz(func(t *testing.T, b []byte) {
		d, err := Decode(b)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("error does not match ErrCorrupt: %v", err)
			}
			return
		}
		if err := d.Check(); err != nil {
			t.Fatalf("decoded catalog fails Check: %v", err)
		}
		if !bytes.Equal(d.Encode(), b) {
			t.Fatalf("decoded catalog re-encodes differently:\n in % x\nout % x", b, d.Encode())
		}
		for _, td := range d.Tables() {
			for _, s := range td.Schemas {
				if got, err := td.SchemaAt(s.Version); err != nil || got.Version != s.Version {
					t.Fatalf("SchemaAt(%d): %v", s.Version, err)
				}
			}
			for _, ix := range td.Indexes {
				if _, err := td.ColumnTypes(ix.Columns); err != nil {
					t.Fatalf("index %q: %v", ix.Name, err)
				}
			}
		}
	})
}
