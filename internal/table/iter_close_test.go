package table

import (
	"testing"
)

func TestClosingAHalfReadIteratorDropsWhatItHadBuffered(t *testing.T) {
	w, _ := rowOpsWorld(t)
	for _, c := range []struct {
		name string
		open func() (*Iterator, error)
	}{
		{"heap scan", func() (*Iterator, error) { return w.t.Scan(nil) }},
		{"index scan", func() (*Iterator, error) { return w.t.IndexScan(nil, "by_email", nil, nil) }},
		{"range scan", func() (*Iterator, error) { return w.t.ScanRange(nil, "by_code", nil, nil) }},
	} {
		it, err := c.open()
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !it.Next() || it.Buffered() == 0 {
			t.Fatalf("%s: after one row %d entries are buffered: %v", c.name, it.Buffered(), it.Err())
		}
		if err := it.Close(); err != nil {
			t.Fatalf("%s: close: %v", c.name, err)
		}
		if it.Buffered() != 0 {
			t.Fatalf("%s: %d entries are still buffered after close", c.name, it.Buffered())
		}
		if it.Next() || it.Err() != nil {
			t.Fatalf("%s: a closed iterator moved on: %v", c.name, it.Err())
		}
	}
}
