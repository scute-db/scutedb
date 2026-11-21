package table

import (
	"errors"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/record"
)

func fuzzRow(id int64, b byte, c byte) []record.Value {
	row := blank(id)
	if b&0x0F != 0 {
		row[colEmail] = tv(strings.Repeat("m", int(b&0x0F)) + string(rune('a'+b>>4)))
	}
	if c&0x07 != 0 {
		row[colCode] = iv(int64(c & 0x07))
	}
	if c&0x08 != 0 {
		row[colName] = tv(strings.Repeat("n", int(c)*3))
	}
	return row
}

func FuzzTableAgreesWithAMap(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 0, 1, 5, 9, 1, 1, 7, 7, 2, 1, 0, 0})
	f.Add([]byte{0, 3, 0x11, 0x01, 0, 4, 0x11, 0x02, 1, 3, 0x22, 0x0F, 2, 4, 0, 0, 0, 4, 0x11, 0x0A})
	f.Add([]byte{0, 9, 0, 0, 0, 10, 0, 0, 1, 9, 0, 0, 1, 10, 3, 3, 3, 3, 3, 3})
	f.Fuzz(func(t *testing.T, data []byte) {
		pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: 12})
		if err != nil {
			t.Fatal(err)
		}
		tb, _, err := Create(pool, usersDef(t, []string{"email"}, []string{"code"}))
		if err != nil {
			t.Fatal(err)
		}
		m := &model{rows: map[int64][]record.Value{}, keys: [][]int{{colEmail}, {colCode}}}
		for len(data) >= 4 {
			op, id, b, c := data[0]%4, int64(data[1]%24), data[2], data[3]
			data = data[4:]
			_, exists := m.rows[id]
			switch op {
			case 0:
				row := fuzzRow(id, b, c)
				dup := m.clash(row, 0, false)
				_, err := tb.Insert(nil, row)
				if dup != errors.Is(err, ErrDuplicate) || (!dup && err != nil) {
					t.Fatalf("insert %s: %v, duplicate=%v", rowString(row), err, dup)
				}
				if err == nil {
					m.rows[id] = row
				}
			case 1:
				row := fuzzRow(int64(c%24), b, c>>3)
				err := tb.Update(nil, pk(id), row)
				switch {
				case !exists:
					if !errors.Is(err, ErrNotFound) {
						t.Fatalf("update of a missing row: %v", err)
					}
				case m.clash(row, id, true):
					if !errors.Is(err, ErrDuplicate) {
						t.Fatalf("update to %s: %v, want a duplicate", rowString(row), err)
					}
				case err != nil:
					t.Fatalf("update to %s: %v", rowString(row), err)
				default:
					delete(m.rows, id)
					m.rows[row[colID].Int()] = row
				}
			case 2:
				err := tb.Delete(nil, pk(id))
				if exists != (err == nil) {
					t.Fatalf("delete %d (exists=%v): %v", id, exists, err)
				}
				delete(m.rows, id)
			default:
				got, err := tb.GetBy(nil, "u1", key(fuzzRow(0, b, 0)[colEmail]))
				if err == nil && !sameRow(got.Values, m.rows[got.Values[colID].Int()]) {
					t.Fatalf("GetBy returned %s", rowString(got.Values))
				}
				if err != nil && !errors.Is(err, ErrNotFound) {
					t.Fatal(err)
				}
			}
		}
		rep, err := tb.Check()
		if err != nil {
			t.Fatal(err)
		}
		if rep.Rows != len(m.rows) {
			t.Fatalf("%d rows, model %d", rep.Rows, len(m.rows))
		}
		for id, want := range m.rows {
			got, err := tb.Get(nil, pk(id))
			if err != nil || !sameRow(got.Values, want) {
				t.Fatalf("Get(%d): %v %v", id, got.Values, err)
			}
		}
		if pool.Pinned() != 0 {
			t.Fatal("frames left pinned")
		}
	})
}
