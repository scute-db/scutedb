package table

import (
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

func rowOpsWorld(t *testing.T) (*world, []core.RowID) {
	t.Helper()
	w := specsWorld(t, 32, uniqueIx("by_email", "email"), nonUnique("by_code", "code"), bitmapIx("bm_name", "name"))
	var rids []core.RowID
	for i := int64(0); i < 40; i++ {
		rids = append(rids, mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%4), i%5)))
	}
	return w, rids
}

func TestUpdateRowChangesARowOnlyWhenItsCallbackAgreesUnderTheWriteLock(t *testing.T) {
	w, rids := rowOpsWorld(t)
	before := snapshot(t, w)
	var saw Row
	ok, err := w.t.UpdateRow(nil, rids[3], func(r Row) ([]record.Value, bool, error) {
		saw = r
		return nil, false, nil
	})
	if ok || err != nil || saw.ID != rids[3] || saw.Values[colEmail].Text() != "e3" {
		t.Fatalf("declined update: %v %v %+v", ok, err, saw)
	}
	sameImage(t, "declined update", before, snapshot(t, w))
	boom := errors.New("callback failed")
	if ok, err := w.t.UpdateRow(nil, rids[3], func(Row) ([]record.Value, bool, error) { return nil, true, boom }); ok || !errors.Is(err, boom) {
		t.Fatalf("failing callback: %v %v", ok, err)
	}
	if ok, err := w.t.UpdateRow(nil, rids[3], func(r Row) ([]record.Value, bool, error) {
		return with(r.Values, colEmail, tv("e4")), true, nil
	}); ok || !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate: %v %v", ok, err)
	}
	sameImage(t, "refused updates", before, snapshot(t, w))
	ok, err = w.t.UpdateRow(nil, rids[3], func(r Row) ([]record.Value, bool, error) {
		return with(with(r.Values, colCode, iv(77)), colName, tv("zz")), true, nil
	})
	if !ok || err != nil {
		t.Fatalf("update: %v %v", ok, err)
	}
	got, err := w.t.Get(nil, pk(3))
	if err != nil || got.ID != rids[3] || got.Values[colCode].Int() != 77 || got.Values[colName].Text() != "zz" {
		t.Fatalf("after update: %+v %v", got, err)
	}
	mustCheck(t, w.t)
	if err := w.t.Delete(nil, pk(5)); err != nil {
		t.Fatal(err)
	}
	called := false
	if ok, err := w.t.UpdateRow(nil, rids[5], func(Row) ([]record.Value, bool, error) { called = true; return nil, true, nil }); ok || err != nil || called {
		t.Fatalf("a deleted row: %v %v, callback called %v", ok, err, called)
	}
	if ok, err := w.t.UpdateRow(nil, core.RowID{Page: rids[0].Page, Slot: 999}, func(Row) ([]record.Value, bool, error) { return nil, true, nil }); ok || err != nil {
		t.Fatalf("a slot past the end: %v %v", ok, err)
	}
	if st := w.t.Stats(); st.Updates != 1 {
		t.Fatalf("stats %+v", st)
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if ok, err := w.t.UpdateRow(nil, rids[1], func(Row) ([]record.Value, bool, error) { return nil, true, nil }); ok || !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v %v", ok, err)
	}
}

func TestDeleteRowRemovesARowAndItsEntriesOnlyWhenItsCallbackAgrees(t *testing.T) {
	w, rids := rowOpsWorld(t)
	before := snapshot(t, w)
	if ok, err := w.t.DeleteRow(nil, rids[7], func(Row) (bool, error) { return false, nil }); ok || err != nil {
		t.Fatalf("declined: %v %v", ok, err)
	}
	boom := errors.New("callback failed")
	if ok, err := w.t.DeleteRow(nil, rids[7], func(Row) (bool, error) { return true, boom }); ok || !errors.Is(err, boom) {
		t.Fatalf("failing callback: %v %v", ok, err)
	}
	sameImage(t, "refused deletes", before, snapshot(t, w))
	if ok, err := w.t.DeleteRow(nil, rids[7], func(r Row) (bool, error) { return r.Values[colID].Int() == 7, nil }); !ok || err != nil {
		t.Fatalf("delete: %v %v", ok, err)
	}
	if _, err := w.t.Get(nil, pk(7)); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if ok, err := w.t.DeleteRow(nil, rids[7], func(Row) (bool, error) { return true, nil }); ok || err != nil {
		t.Fatalf("second delete: %v %v", ok, err)
	}
	rep := mustCheck(t, w.t)
	if rep.Rows != 39 {
		t.Fatalf("report %+v", rep)
	}
	if st := w.t.Stats(); st.Deletes != 1 {
		t.Fatalf("stats %+v", st)
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if ok, err := w.t.DeleteRow(nil, rids[1], func(Row) (bool, error) { return true, nil }); ok || !errors.Is(err, ErrClosed) {
		t.Fatalf("closed: %v %v", ok, err)
	}
}

func TestADeleteRowThatFailsInsideTheIndexStepLeavesTheTableAsItWas(t *testing.T) {
	for _, stage := range []string{"index by_code", "heap delete"} {
		w, rids := rowOpsWorld(t)
		before := snapshot(t, w)
		w.t.fault = func(s string) error {
			if s == stage {
				return errInjected
			}
			return nil
		}
		ok, err := w.t.DeleteRow(nil, rids[9], func(Row) (bool, error) { return true, nil })
		w.t.fault = nil
		if ok || !errors.Is(err, errInjected) {
			t.Fatalf("%s: got %v %v", stage, ok, err)
		}
		after := snapshot(t, w)
		if fmt.Sprint(before.entries) != fmt.Sprint(after.entries) || fmt.Sprint(before.rows) != fmt.Sprint(after.rows) {
			t.Fatalf("failed delete at %s changed the rows or entries", stage)
		}
		mustCheck(t, w.t)
	}
}

func TestScanRangeReadsRawKeyBoundsFromTreesAndBitmaps(t *testing.T) {
	w, _ := rowOpsWorld(t)
	enc := func(v record.Value) []byte {
		b, err := record.EncodeKey([]record.Type{v.Type()}, []record.Value{v})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	collect := func(name string, lo, hi []byte) []int64 {
		it, err := w.t.ScanRange(nil, name, lo, hi)
		if err != nil {
			t.Fatal(err)
		}
		lo[0], hi[0] = 0xFF, 0xFF
		var out []int64
		for it.Next() {
			out = append(out, it.Row().Values[colID].Int())
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	got := collect("by_code", enc(iv(1)), enc(iv(3)))
	if len(got) != 16 {
		t.Fatalf("codes in [1, 3): %v", got)
	}
	got = collect("bm_name", enc(tv("n1")), enc(tv("n3")))
	if len(got) != 20 {
		t.Fatalf("names in [n1, n3): %v", got)
	}
	if _, err := w.t.ScanRange(nil, "nope", nil, nil); !errors.Is(err, ErrNoIndex) {
		t.Fatal(err)
	}
	it, err := w.t.ScanRange(nil, "by_code", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.Next() {
		n++
	}
	if n != 40 {
		t.Fatalf("an open range read %d rows", n)
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.ScanRange(nil, "by_code", nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestEveryReadPathCarriesTheRowsStoredTupleHeader(t *testing.T) {
	w, rids := rowOpsWorld(t)
	want := func(r Row) {
		t.Helper()
		hdr, _, err := w.t.heap.ReadTuple(r.ID)
		if err != nil {
			t.Fatal(err)
		}
		if r.Header != hdr {
			t.Fatalf("row %v carries %+v, the heap holds %+v", r.ID, r.Header, hdr)
		}
	}
	r, err := w.t.Get(nil, pk(2))
	if err != nil || r.ID != rids[2] {
		t.Fatal(err)
	}
	want(r)
	r, err = w.t.GetBy(nil, "by_email", key(tv("e2")))
	if err != nil {
		t.Fatal(err)
	}
	want(r)
	its := []func() (*Iterator, error){
		func() (*Iterator, error) { return w.t.Scan(nil) },
		func() (*Iterator, error) { return w.t.IndexScan(nil, "by_code", nil, nil) },
		func() (*Iterator, error) { return w.t.Lookup(nil, "bm_name", key(tv("n1"))) },
		func() (*Iterator, error) { return w.t.Select(nil, Eq("bm_name", tv("n2"))) },
	}
	for _, open := range its {
		it, err := open()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for it.Next() {
			want(it.Row())
			n++
		}
		if n == 0 || it.Err() != nil {
			t.Fatalf("%d rows, %v", n, it.Err())
		}
	}
	if (heap.TupleHeader{}) != r.Header {
		t.Fatal("until MVCC every header is zero")
	}
}

func TestIteratorsReportTheirBufferedEntries(t *testing.T) {
	w, _ := rowOpsWorld(t)
	for i := int64(40); i < 1500; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%4), i%5))
	}
	for _, c := range []struct {
		name string
		open func() (*Iterator, error)
		min  int
	}{
		{"heap", func() (*Iterator, error) { return w.t.Scan(nil) }, 2},
		{"tree", func() (*Iterator, error) { return w.t.IndexScan(nil, "by_email", nil, nil) }, 2},
		{"bitmap", func() (*Iterator, error) { return w.t.Lookup(nil, "bm_name", key(tv("n1"))) }, 0},
		{"select", func() (*Iterator, error) { return w.t.Select(nil, Eq("bm_name", tv("n2"))) }, 0},
	} {
		it, err := c.open()
		if err != nil {
			t.Fatal(err)
		}
		peak, n := 0, 0
		for it.Next() {
			n++
			if b := it.Buffered(); b > peak {
				peak = b
			}
		}
		if peak < c.min || peak*5 > n || (c.min == 0 && peak != 0) {
			t.Fatalf("%s: peak %d over %d rows", c.name, peak, n)
		}
		if err := it.Close(); err != nil || it.Buffered() != 0 {
			t.Fatalf("%s: %d buffered after close, %v", c.name, it.Buffered(), err)
		}
	}
}
