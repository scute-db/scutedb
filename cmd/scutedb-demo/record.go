package main

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/codec"
	"github.com/scute-db/scutedb/internal/nullbits"
	"github.com/scute-db/scutedb/internal/record"
)

func expRecord() {
	fmt.Println("EXPERIMENT 0x0E  records, schema, and types")
	recRowBytes()
	recEvolution()
	recKeys()
	recFieldCost()
}

func recCheck(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func recTitle(s string) {
	fmt.Printf("\n%s\n%s\n", s, strings.Repeat("-", len(s)))
}

func recUsersSpecs() []catalog.ColumnSpec {
	return []catalog.ColumnSpec{
		{Name: "id", Type: record.Int64},
		{Name: "name", Type: record.Text, Nullable: true},
		{Name: "age", Type: record.Int64, Nullable: true},
		{Name: "score", Type: record.Float64, Nullable: true},
		{Name: "active", Type: record.Bool},
		{Name: "avatar", Type: record.Bytes, Nullable: true},
	}
}

func recNullWord(c record.Column) string {
	if c.Nullable {
		return "NULL"
	}
	return "NOT NULL"
}

func recHexdump(b []byte) {
	for off := 0; off < len(b); off += 16 {
		end := off + 16
		if end > len(b) {
			end = len(b)
		}
		var hx, asc strings.Builder
		for i := off; i < off+16; i++ {
			if i == off+8 {
				hx.WriteByte(' ')
			}
			if i < end {
				fmt.Fprintf(&hx, "%02x ", b[i])
				if b[i] >= 0x20 && b[i] < 0x7f {
					asc.WriteByte(b[i])
				} else {
					asc.WriteByte('.')
				}
			} else {
				hx.WriteString("   ")
			}
		}
		fmt.Printf("  %08x  %s |%s|\n", off, hx.String(), asc.String())
	}
}

func recSpan(from, to int) string {
	if from == to {
		return fmt.Sprintf("byte  %d", from)
	}
	return fmt.Sprintf("bytes %d..%d", from, to)
}

func recRegion(row []byte, from, to int, meaning string) {
	fmt.Printf("  %-13s %-26s %s\n", recSpan(from, to-1), hex.EncodeToString(row[from:to]), meaning)
}

func recRowBytes() {
	recTitle("1. One row, byte by byte")
	c := catalog.New()
	users, err := c.CreateTable("users", recUsersSpecs(), []string{"id"})
	recCheck(err)
	s := users.Current()
	fmt.Printf("schema users, version %d:\n", s.Version)
	for _, col := range s.Columns {
		fmt.Printf("  #%d %-7s %-8s %s\n", col.ID, col.Name, col.Type, recNullWord(col))
	}
	vals := []record.Value{record.IntValue(42), record.TextValue("suhail"), record.Null(record.Int64),
		record.FloatValue(9.1), record.BoolValue(true), record.BytesValue([]byte{0xca, 0xfe})}
	row, err := record.Encode(s, vals)
	recCheck(err)
	fmt.Printf("\nrow (42, \"suhail\", NULL, 9.1, true, x'cafe') encodes to %d bytes:\n", len(row))
	recHexdump(row)

	fmt.Println("\nread back region by region, using only the schema:")
	bm := nullbits.Size(len(s.Columns))
	recRegion(row, 0, 2, "schema version")
	recRegion(row, 2, 4, "column count")
	bitmap := nullbits.Bitmap(row[4 : 4+bm])
	recRegion(row, 4, 4+bm, "null bitmap "+bitmap.Describe(len(s.Columns))+"  (N = NULL, one bit per column)")
	off := 4 + bm
	var vars []int
	for i, col := range s.Columns {
		if !col.Type.Fixed() {
			vars = append(vars, i)
			continue
		}
		v, err := record.Field(nil, s, row, i)
		recCheck(err)
		what := col.Name + " = " + v.String()
		if v.IsNull() {
			what += "  (slot kept, zeroed)"
		}
		recRegion(row, off, off+col.Type.Width(), what)
		off += col.Type.Width()
	}
	varStart := off + 2*len(vars)
	ends := make([]int, len(vars))
	for k, i := range vars {
		ends[k] = int(row[off])<<8 | int(row[off+1])
		recRegion(row, off, off+2, fmt.Sprintf("%s ends at var byte %d", s.Columns[i].Name, ends[k]))
		off += 2
	}
	prev := 0
	for k, i := range vars {
		v, err := record.Field(nil, s, row, i)
		recCheck(err)
		recRegion(row, varStart+prev, varStart+ends[k], s.Columns[i].Name+" = "+v.String())
		prev = ends[k]
	}

	empty := append([]record.Value(nil), vals...)
	empty[1] = record.TextValue("")
	null := append([]record.Value(nil), vals...)
	null[1] = record.Null(record.Text)
	er, err := record.Encode(s, empty)
	recCheck(err)
	nr, err := record.Encode(s, null)
	recCheck(err)
	diff := 0
	for i := range er {
		if er[i] != nr[i] {
			diff++
		}
	}
	fmt.Printf("\nname = '' and name = NULL: both rows are %d bytes and differ in %d byte (the bitmap: %s vs %s).\n",
		len(er), diff, nullbits.Bitmap(er[4:5]).Describe(6), nullbits.Bitmap(nr[4:5]).Describe(6))
}

func recEvolution() {
	recTitle("2. Schema evolution: an old row read under a newer schema")
	c := catalog.New()
	users, err := c.CreateTable("users", recUsersSpecs(), []string{"id"})
	recCheck(err)
	old, err := record.Encode(users.Current(), []record.Value{record.IntValue(7), record.TextValue("asha"),
		record.IntValue(31), record.FloatValue(8.5), record.BoolValue(false), record.Null(record.Bytes)})
	recCheck(err)
	fmt.Printf("wrote a row at version 1: (7, \"asha\", 31, 8.5, false, NULL), %d bytes\n\n", len(old))

	_, err = c.AddColumn("users", catalog.ColumnSpec{Name: "country", Type: record.Text, Default: record.TextValue("IN")})
	recCheck(err)
	_, err = c.DropColumn("users", "age")
	recCheck(err)
	_, err = c.AddColumn("users", catalog.ColumnSpec{Name: "age", Type: record.Text, Nullable: true})
	recCheck(err)
	_, err = c.CreateIndex("users", catalog.IndexSpec{Name: "by_country_age", Columns: []string{"country", "age"}, Kind: catalog.BTree})
	recCheck(err)

	disk := c.Encode()
	back, err := catalog.Decode(disk)
	recCheck(err)
	users, err = back.Lookup("users")
	recCheck(err)
	fmt.Printf("DDL: ADD country text NOT NULL DEFAULT 'IN', DROP age, ADD age text NULL\n")
	fmt.Printf("the catalog encodes to %d bytes and decodes back to the same thing (%v)\n\n", len(disk), bytes.Equal(back.Encode(), disk))
	fmt.Println("schema history (column #id):")
	for _, s := range users.Schemas {
		var cols []string
		for _, col := range s.Columns {
			cols = append(cols, col.Name+"#"+strconv.Itoa(int(col.ID)))
		}
		fmt.Printf("  v%d  %s\n", s.Version, strings.Join(cols, " "))
	}
	fmt.Printf("  NextColumnID = %d: age#3 is gone for good, the new age is #%d\n\n", users.NextColumnID, users.Current().Columns[len(users.Current().Columns)-1].ID)

	cur := users.Current()
	got, err := record.Decode(users.SchemaAt, cur, old)
	recCheck(err)
	v1, _ := users.SchemaAt(1)
	fmt.Printf("the version-1 row decoded under version %d:\n", cur.Version)
	for i, col := range cur.Columns {
		from := "from the row"
		if v1.Position(col.ID) < 0 {
			from = "not in the row: "
			if col.Default.Valid() {
				from += "default"
			} else {
				from += "NULL"
			}
		}
		fmt.Printf("  %-8s #%d  %-8s %s\n", col.Name, col.ID, got[i].String(), from)
	}
	fmt.Println("  (the old age 31 lives on in the row's bytes but has no column any more; it is skipped)")
	fresh, err := record.Encode(cur, got)
	recCheck(err)
	fmt.Printf("\nthe same row rewritten at version %d is %d bytes (was %d).\n", cur.Version, len(fresh), len(old))
}

type recKeyed struct {
	vals []record.Value
	key  []byte
}

func recKeys() {
	recTitle("3. Composite keys that sort correctly as raw bytes")
	types := []record.Type{record.Text, record.Int64}
	tuples := [][]record.Value{
		{record.TextValue("ab"), record.IntValue(1)},
		{record.TextValue("a"), record.IntValue(9)},
		{record.Null(record.Text), record.IntValue(40)},
		{record.TextValue("a\x00"), record.IntValue(3)},
		{record.TextValue(""), record.IntValue(5)},
		{record.TextValue("a"), record.IntValue(-1)},
		{record.TextValue("b"), record.Null(record.Int64)},
		{record.Null(record.Text), record.Null(record.Int64)},
	}
	var keyed []recKeyed
	for _, t := range tuples {
		k, err := record.EncodeKey(types, t)
		recCheck(err)
		keyed = append(keyed, recKeyed{t, k})
	}
	sort.Slice(keyed, func(i, j int) bool { return bytes.Compare(keyed[i].key, keyed[j].key) < 0 })
	fmt.Println("(city text, age int64) keys, sorted with bytes.Compare and nothing else:")
	agree := true
	for i, k := range keyed {
		fmt.Printf("  %-36s (%s, %s)\n", hex.EncodeToString(k.key), k.vals[0], k.vals[1])
		if i > 0 && record.CompareTuples(keyed[i-1].vals, k.vals) > 0 {
			agree = false
		}
	}
	fmt.Printf("byte order equals value order: %v\n", agree)
	fmt.Println("  00 = NULL (sorts first), 01 = a value follows; text ends with 00 00, a zero byte inside text is 00 ff")

	a, b := tuples[1], tuples[0]
	naive := func(v []record.Value) []byte { return codec.AppendKeyInt64([]byte(v[0].Text()), v[1].Int()) }
	ka, _ := record.EncodeKey(types, a)
	kb, _ := record.EncodeKey(types, b)
	fmt.Println("\nwhy the terminator matters, (\"a\", 9) vs (\"ab\", 1):")
	fmt.Printf("  plain concatenation  %s vs %s -> (\"a\", 9) sorts %s\n", hex.EncodeToString(naive(a)), hex.EncodeToString(naive(b)), recWord(bytes.Compare(naive(a), naive(b))))
	fmt.Printf("  EncodeKey            %s vs %s -> (\"a\", 9) sorts %s\n", hex.EncodeToString(ka), hex.EncodeToString(kb), recWord(bytes.Compare(ka, kb)))
}

func recWord(c int) string {
	if c < 0 {
		return "first (right)"
	}
	return "second (wrong)"
}

func recFieldCost() {
	recTitle("4. One column without decoding the row")
	s := record.Schema{Version: 1}
	var vals []record.Value
	for i := 0; i < 64; i++ {
		col := record.Column{ID: uint16(i + 1), Name: "c" + strconv.Itoa(i), Nullable: true}
		if i%2 == 0 {
			col.Type = record.Int64
			vals = append(vals, record.IntValue(int64(i)))
		} else {
			col.Type = record.Text
			vals = append(vals, record.TextValue(strings.Repeat("x", 20)))
		}
		s.Columns = append(s.Columns, col)
	}
	row, err := record.Encode(s, vals)
	recCheck(err)
	const n = 300000
	timeIt := func(f func()) float64 {
		start := time.Now()
		for i := 0; i < n; i++ {
			f()
		}
		return float64(time.Since(start).Nanoseconds()) / n
	}
	dec := timeIt(func() { _, _ = record.Decode(nil, s, row) })
	f0 := timeIt(func() { _, _ = record.Field(nil, s, row, 0) })
	f62 := timeIt(func() { _, _ = record.Field(nil, s, row, 62) })
	f63 := timeIt(func() { _, _ = record.Field(nil, s, row, 63) })
	fmt.Printf("a %d-byte row with 64 columns (32 int64, 32 text), %d runs each:\n", len(row), n)
	fmt.Printf("  Decode, all 64 columns   %7.1f ns\n", dec)
	fmt.Printf("  Field, column 0  int64   %7.1f ns\n", f0)
	fmt.Printf("  Field, column 62 int64   %7.1f ns\n", f62)
	fmt.Printf("  Field, column 63 text    %7.1f ns\n", f63)
	fmt.Println("Field costs the same for the first and the last column: it never reads the other columns' bytes.")
}
