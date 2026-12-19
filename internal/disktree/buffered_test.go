package disktree

import (
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
)

func TestAnIteratorBuffersAtMostOneLeafAndNothingAfterClose(t *testing.T) {
	for _, mode := range modes {
		tr, _ := newTreeIn(t, Options{Concurrency: mode}, 16)
		const n = 3000
		for i := 0; i < n; i++ {
			if err := tr.Put([]byte(fmt.Sprintf("key-%06d", i)), core.RowID{Page: 1, Slot: uint16(i)}); err != nil {
				t.Fatal(err)
			}
		}
		it := tr.Scan(nil, nil)
		if it.Buffered() != 0 {
			t.Fatal("nothing is buffered before the first Next")
		}
		seen, peak := 0, 0
		for it.Next() {
			seen++
			if b := it.Buffered(); b > peak {
				peak = b
			}
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		if seen != n || peak < 2 || peak*10 > n {
			t.Fatalf("%v: %d keys, peak buffer %d", mode, seen, peak)
		}
		half := tr.Scan(nil, nil)
		half.Next()
		if err := half.Close(); err != nil || half.Buffered() != 0 {
			t.Fatalf("close left %d buffered: %v", half.Buffered(), err)
		}
	}
}
