package disktree

import (
	"testing"
)

func TestAnIteratorsBufferShrinksByOneWithEveryEntryItHandsOut(t *testing.T) {
	for _, mode := range modes {
		tr, _ := newTreeIn(t, Options{Concurrency: mode}, 16)
		const n = 5
		for i := 0; i < n; i++ {
			mustPut(t, tr, k8(i), ridOf(i))
		}
		it := tr.Scan(nil, nil)
		for i := 1; i <= n; i++ {
			if !it.Next() {
				t.Fatalf("%v: the scan stopped after %d of %d entries: %v", mode, i-1, n, it.Err())
			}
			if got := it.Buffered(); got != n-i {
				t.Fatalf("%v: after %d of %d entries %d are buffered, want %d", mode, i, n, got, n-i)
			}
		}
		if it.Next() || it.Err() != nil || it.Buffered() != 0 {
			t.Fatalf("%v: a drained scan has %d buffered: %v", mode, it.Buffered(), it.Err())
		}
	}
}
