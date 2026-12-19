package table

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

func rowpathStamp(t *testing.T, w *world, rid core.RowID, xmin, xmax uint64) heap.TupleHeader {
	t.Helper()
	_, rec, err := w.t.heap.ReadTuple(rid)
	if err != nil {
		t.Fatal(err)
	}
	f, err := w.pool.Fetch(rid.Page)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	p := f.Page()
	at := bytes.Index(p, rec) - heap.TupleHeaderSize
	if at >= heap.PageHeaderSize {
		binary.BigEndian.PutUint64(p[at:], xmin)
		binary.BigEndian.PutUint64(p[at+8:], xmax)
	}
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	want := heap.TupleHeader{Xmin: xmin, Xmax: xmax}
	if got, _, err := w.t.heap.ReadTuple(rid); err != nil || got != want {
		t.Fatalf("stamping row %v: the heap now holds %+v, want %+v (%v)", rid, got, want, err)
	}
	return want
}

func TestAHeaderStoredWithARowReachesEveryRowTheTableHandsOut(t *testing.T) {
	w, rids := rowOpsWorld(t)
	want := rowpathStamp(t, w, rids[2], 7, 9)
	check := func(what string, r Row) {
		t.Helper()
		if r.ID != rids[2] || r.Header != want {
			t.Fatalf("%s: row %v carries %+v, want row %v with %+v", what, r.ID, r.Header, rids[2], want)
		}
	}
	r, err := w.t.Get(nil, pk(2))
	if err != nil {
		t.Fatal(err)
	}
	check("Get", r)
	r, err = w.t.GetBy(nil, "by_email", key(tv("e2")))
	if err != nil {
		t.Fatal(err)
	}
	check("GetBy", r)
	if ok, err := w.t.UpdateRow(nil, rids[2], func(r Row) ([]record.Value, bool, error) {
		check("UpdateRow", r)
		return nil, false, nil
	}); ok || err != nil {
		t.Fatalf("declined update: %v %v", ok, err)
	}
	if ok, err := w.t.DeleteRow(nil, rids[2], func(r Row) (bool, error) {
		check("DeleteRow", r)
		return false, nil
	}); ok || err != nil {
		t.Fatalf("declined delete: %v %v", ok, err)
	}
	for _, c := range []struct {
		name string
		open func() (*Iterator, error)
	}{
		{"Scan", func() (*Iterator, error) { return w.t.Scan(nil) }},
		{"ScanRange", func() (*Iterator, error) { return w.t.ScanRange(nil, "by_code", nil, nil) }},
	} {
		it, err := c.open()
		if err != nil {
			t.Fatal(err)
		}
		stamped, plain := 0, 0
		for it.Next() {
			switch r := it.Row(); {
			case r.ID == rids[2]:
				check(c.name, r)
				stamped++
			case r.Header == (heap.TupleHeader{}):
				plain++
			}
		}
		if err := it.Err(); err != nil || stamped != 1 || plain != len(rids)-1 {
			t.Fatalf("%s: %d stamped rows and %d plain ones, want 1 and %d: %v", c.name, stamped, plain, len(rids)-1, err)
		}
	}
}
