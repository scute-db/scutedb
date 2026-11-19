package heap

import "testing"

func TestAClosedScanStaysClosed(t *testing.T) {
	h, _ := testHeap(t, 8)
	fillThreePages(t, h, 300)
	it, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if !it.Next() {
		t.Fatal("no first row")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if it.Next() {
		t.Fatalf("Next after Close returned %v", it.RowID())
	}
}

func TestAScanBuffersOnlyOnePageAtATime(t *testing.T) {
	h, _ := testHeap(t, 8)
	fillThreePages(t, h, 300)
	s, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	it := s.(*Iterator)
	for it.Next() {
		for _, e := range it.buf {
			if e.rid.Page != it.RowID().Page {
				t.Fatalf("while on page %d the scan buffered %v", it.RowID().Page, e.rid)
			}
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
}
