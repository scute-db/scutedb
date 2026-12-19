package table

import (
	"runtime"
	"strings"
	"testing"
)

func rowpathWaitsIn(fn string) bool {
	buf := make([]byte, 1<<16)
	n := runtime.Stack(buf, true)
	for n == len(buf) {
		buf = make([]byte, 2*len(buf))
		n = runtime.Stack(buf, true)
	}
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, fn) && strings.Contains(g, "sync.(*RWMutex).RLock") {
			return true
		}
	}
	return false
}

func TestScanRangeWaitsForAWriterThatHoldsTheTable(t *testing.T) {
	w, _ := rowOpsWorld(t)
	done := make(chan error, 1)
	w.t.mu.Lock()
	go func() {
		it, err := w.t.ScanRange(nil, "by_code", nil, nil)
		if err == nil {
			err = it.Close()
		}
		done <- err
	}()
	for !rowpathWaitsIn("table.(*Table).ScanRange") {
		select {
		case err := <-done:
			w.t.mu.Unlock()
			t.Fatalf("ScanRange opened a scan while a writer held the table: %v", err)
		default:
			runtime.Gosched()
		}
	}
	w.t.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatalf("ScanRange after the writer left: %v", err)
	}
}
