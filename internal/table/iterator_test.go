package table

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
)

func TestAFailedIndexScanStaysFailed(t *testing.T) {
	w, ix, rids := damaged(t)
	if err := ix.tree.Put(entry(emailKey(t, ix, "e06"), rids[6]), rids[8]); err != nil {
		t.Fatal(err)
	}
	it, err := w.t.IndexScan(nil, "u1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.Next() {
		n++
	}
	mustFail(t, "scan", it.Err(), ErrInconsistent)
	if n != 5 {
		t.Fatalf("the scan returned %d rows before the bad entry, want 5", n)
	}
	if it.Row().Values != nil || it.Key() != nil {
		t.Fatalf("a failed scan still shows row %v key %x", it.Row().Values, it.Key())
	}
	if it.Next() {
		t.Fatalf("a failed scan moved on to row %v", it.Row().Values)
	}
	mustFail(t, "scan after a second Next", it.Err(), ErrInconsistent)
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAClosedIteratorShowsNothing(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	for i := int64(1); i <= 5; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i))
	}
	for _, mk := range []func() (*Iterator, error){
		func() (*Iterator, error) { return w.t.Scan(nil) },
		func() (*Iterator, error) { return w.t.IndexScan(nil, "u1", nil, nil) },
	} {
		it, err := mk()
		if err != nil {
			t.Fatal(err)
		}
		if !it.Next() {
			t.Fatal(it.Err())
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
		if it.Row().Values != nil || it.Key() != nil {
			t.Fatalf("a closed iterator still shows row %v key %x", it.Row().Values, it.Key())
		}
		if it.Next() || it.Err() != nil {
			t.Fatalf("a closed iterator moved on, err %v", it.Err())
		}
	}
}

func TestIteratorKeyIsTheWholeIndexEntry(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	for i := int64(1); i <= 5; i++ {
		mustInsert(t, w.t, blank(i))
	}
	it, err := w.t.IndexScan(nil, "u1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var last []byte
	n := 0
	for it.Next() {
		k, rid := it.Key(), it.Row().ID
		if len(k) <= RowIDSize {
			t.Fatalf("key %x has no room for a RowID", k)
		}
		suffix := k[len(k)-RowIDSize:]
		if binary.BigEndian.Uint32(suffix) != uint32(rid.Page) || binary.BigEndian.Uint16(suffix[4:]) != rid.Slot {
			t.Fatalf("key %x does not end in RowID %v", k, rid)
		}
		if bytes.Compare(k, last) <= 0 {
			t.Fatalf("key %x is not after %x", k, last)
		}
		last = append(last[:0], k...)
		n++
	}
	if it.Err() != nil || n != 5 {
		t.Fatalf("%d rows, err %v", n, it.Err())
	}
}

func TestAnEntryOfExactlySixBytesIsInconsistent(t *testing.T) {
	w, ix, rids := damaged(t)
	if err := ix.tree.Put(entry(nil, rids[2]), rids[2]); err != nil {
		t.Fatal(err)
	}
	it, err := w.t.IndexScan(nil, "u1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for it.Next() {
	}
	mustFail(t, "scan", it.Err(), ErrInconsistent)
	_, err = w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
}

func TestScansReportReadErrorsInsteadOfEndingEarly(t *testing.T) {
	heapOf := func(tb *Table) []core.PageID {
		ids, err := heapPages(tb.heap)
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}
	treeOf := func(tb *Table) []core.PageID {
		ix, err := tb.find("u1")
		if err != nil {
			t.Fatal(err)
		}
		ids, err := treePages(tb.pool, ix.def.Root)
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}
	cases := []struct {
		name  string
		bad   func(tb *Table) []core.PageID
		index bool
	}{
		{"heap scan, heap pages fail", heapOf, false},
		{"index scan, heap pages fail", heapOf, true},
		{"index scan, tree pages fail", treeOf, true},
	}
	for _, c := range cases {
		tb, pool, src := pickyWorld(t, 8)
		bad := c.bad(tb)
		it, err := tb.Scan(nil)
		if c.index {
			it, err = tb.IndexScan(nil, "u1", nil, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		if !it.Next() {
			t.Fatalf("%s: %v", c.name, it.Err())
		}
		src.setBad(bad)
		n := 1
		for it.Next() {
			n++
		}
		if !errors.Is(it.Err(), errInjected) {
			t.Fatalf("%s: the scan ended after %d of 300 rows with err %v", c.name, n, it.Err())
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
		if p := pool.Pinned(); p != 0 {
			t.Fatalf("%s: %d frames pinned", c.name, p)
		}
	}
}
