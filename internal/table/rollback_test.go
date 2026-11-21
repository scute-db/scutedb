package table

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
)

func TestAFailedHeapExtendLeavesTheHeapUsable(t *testing.T) {
	tb, pool, src := pickyWorld(t, 32)
	big := func(id int64) []record.Value {
		return with(user(id, fmt.Sprintf("big%d", id), "n", id), colBlob, record.BytesValue(bytes.Repeat([]byte{9}, 3500)))
	}
	src.mu.Lock()
	src.alloc = 1
	src.mu.Unlock()
	if _, err := tb.Insert(nil, big(1000)); !errors.Is(err, errInjected) {
		t.Fatalf("insert with a failing allocate: %v", err)
	}
	if p := pool.Pinned(); p != 0 {
		t.Fatalf("%d frames pinned", p)
	}
	done := make(chan error, 1)
	go func() {
		_, err := tb.Insert(nil, big(1001))
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("an insert that must extend the heap is still blocked after a failed extend")
	}
	if err := tb.Update(nil, pk(5), big(5)); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, tb)
}

func TestARolledBackInsertLeavesNoTombstone(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	for i := int64(1); i <= 5; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i))
	}
	w.t.fault = func(stage string) error {
		if stage == "index u1" {
			return errInjected
		}
		return nil
	}
	if _, err := w.t.Insert(nil, user(6, "e6", "n", 6)); !errors.Is(err, errInjected) {
		t.Fatal(err)
	}
	w.t.fault = nil
	st, err := w.t.heap.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Tombstones != 0 || st.Live != 5 {
		t.Fatalf("heap stats after a rolled-back insert: %+v", st)
	}
}

func TestARowTooLargeIsRefusedBeforeAnyProbe(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	mustInsert(t, w.t, user(1, "a", "n", 1))
	for extra := 0; extra <= 1; extra++ {
		want := heap.MaxRecordSize + 1 + extra
		var row []record.Value
		for n := heap.MaxRecordSize - 200; ; n++ {
			row = with(user(1, "a", "n", 1), colBlob, record.BytesValue(bytes.Repeat([]byte{1}, n)))
			b, err := record.Encode(w.t.def.Current(), row)
			if err != nil {
				t.Fatal(err)
			}
			if len(b) == want {
				break
			}
			if len(b) > want {
				t.Fatalf("cannot build a row of exactly %d bytes", want)
			}
		}
		before := w.t.Stats().Duplicates
		if _, err := w.t.Insert(nil, row); !errors.Is(err, heap.ErrRecordTooLarge) {
			t.Fatalf("a row %d bytes too large with a duplicate key: %v", 1+extra, err)
		}
		if w.t.Stats().Duplicates != before {
			t.Fatal("a row refused for its size was counted as a duplicate")
		}
	}
}

func TestARollbackUndoesTheIndexesInReverseOrder(t *testing.T) {
	w := newWorld(t, 32, []string{"email"}, []string{"code"})
	mustInsert(t, w.t, user(1, "a", "n", 1))
	var stages []string
	w.t.fault = func(stage string) error {
		stages = append(stages, stage)
		if stage == "index u2" {
			return errInjected
		}
		return nil
	}
	if _, err := w.t.Insert(nil, user(2, "b", "n", 2)); !errors.Is(err, errInjected) {
		t.Fatal(err)
	}
	want := "heap insert,index primary,index u1,index u2,index u1,index primary,heap delete,heap reclaim"
	if got := strings.Join(stages, ","); got != want {
		t.Fatalf("steps\n got %s\nwant %s", got, want)
	}
	mustCheck(t, w.t)
	stages = nil
	failed := 0
	w.t.fault = func(stage string) error {
		stages = append(stages, stage)
		if stage == "index u2" || (failed == 1 && strings.HasPrefix(stage, "index")) {
			failed++
			return fmt.Errorf("%w at %s", errInjected, stage)
		}
		return nil
	}
	_, err := w.t.Insert(nil, user(3, "c", "n", 3))
	w.t.fault = nil
	if !errors.Is(err, errInjected) || !strings.Contains(err.Error(), "at index u1") {
		t.Fatalf("the first rollback step should be index u1, error: %v", err)
	}
	_, cerr := w.t.Check()
	mustFail(t, "check", cerr, ErrInconsistent)
	if !strings.Contains(cerr.Error(), `index "u1"`) {
		t.Fatalf("the stray entry should be in u1: %v", cerr)
	}
}

func TestAnAbortThatCannotFreeItsNewPageReportsBothErrors(t *testing.T) {
	src := &faultSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	m := pool.Begin()
	if _, err := m.NewPage(page.KindHeap); err != nil {
		t.Fatal(err)
	}
	src.arm(1, false)
	work := errors.New("the work failed")
	err = abort(m, work)
	if _, tripped := src.disarm(); !tripped {
		t.Fatal("the abort never freed its new page")
	}
	if !errors.Is(err, work) || !errors.Is(err, errInjected) {
		t.Fatalf("abort reported %v", err)
	}
	if err := abort(pool.Begin(), work); err != work {
		t.Fatalf("an abort that succeeds should report only the work error, got %v", err)
	}
}
