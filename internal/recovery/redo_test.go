package recovery

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

func appendMTR(t testing.TB, s *Store, r bufpool.LogRecord) wal.LSN {
	t.Helper()
	payload, err := bufpool.EncodeLogRecord(r)
	if err != nil {
		t.Fatalf("EncodeLogRecord: %v", err)
	}
	return appendRaw(t, s, wal.Record{Type: wal.TypeMTR, Payload: payload})
}

func appendRaw(t testing.TB, s *Store, r wal.Record) wal.LSN {
	t.Helper()
	lsn, err := s.Log.Append(r)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.Log.Flush(lsn); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	return lsn
}

func filled(id core.PageID, kind page.Kind, b byte) page.Page {
	p := page.New(id, kind)
	for i := page.HeaderSize; i < len(p); i++ {
		p[i] = b
	}
	return p
}

func newPageWith(t testing.TB, s *Store, b byte) core.PageID {
	t.Helper()
	m := s.Pool.Begin()
	f, err := m.NewPage(page.KindHeap)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	copy(f.Page(), filled(f.ID(), page.KindHeap, b))
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	return f.ID()
}

func pageBytes(t testing.TB, s *Store, id core.PageID) page.Page {
	t.Helper()
	f, err := s.Pool.Fetch(id)
	if err != nil {
		t.Fatalf("Fetch(%d): %v", id, err)
	}
	out := append(page.Page(nil), f.Page()...)
	out.SetChecksum(0)
	if err := s.Pool.Unpin(f, false); err != nil {
		t.Fatal(err)
	}
	return out
}

func damage(t testing.TB, d *faultfs.FS, id core.PageID) {
	t.Helper()
	f, err := d.OpenExisting(dataName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("not what the checksum covers"), int64(id)*page.Size+300); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRedoSkipsEveryRecordOfAPageBeforeItsLastAllocationAndAllOfAFreedPage(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	p := s.Pages.Meta().NextPage
	q := p + 1
	appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{
		{Kind: bufpool.EntryAlloc, Page: p, PageKind: page.KindHeap},
		{Kind: bufpool.EntryImage, Page: p, Image: filled(p, page.KindHeap, 0xA1)},
	}})
	appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{{Kind: bufpool.EntryFree, Page: p}}})
	appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{
		{Kind: bufpool.EntryAlloc, Page: p, PageKind: page.KindBTreeLeaf},
		{Kind: bufpool.EntryDiff, Page: p, Ranges: []bufpool.Range{{Off: 100, Data: []byte{9}}}},
	}})
	appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{
		{Kind: bufpool.EntryAlloc, Page: q, PageKind: page.KindHeap},
		{Kind: bufpool.EntryImage, Page: q, Image: filled(q, page.KindHeap, 0xB2)},
		{Kind: bufpool.EntryFree, Page: q},
	}})
	s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
	if rep.Skipped != 4 || rep.Formats != 1 || rep.Diffs != 1 || rep.Images != 0 || rep.Allocated != 1 || rep.Freed != 1 || rep.Reads != 0 {
		t.Fatalf("report %+v; want 4 skipped, 1 format, 1 diff, 1 allocated, 1 freed", rep)
	}
	want := page.New(p, page.KindBTreeLeaf)
	want[100] = 9
	if got := pageBytes(t, s, p); string(got) != string(want) {
		t.Fatalf("page %d after redo is kind %s with byte 100 = %d, want a fresh leaf with byte 100 = 9", p, got.Kind(), got[100])
	}
	if !s.Pages.Allocated(p) || s.Pages.Allocated(q) {
		t.Fatalf("allocated: p %v q %v, want p only", s.Pages.Allocated(p), s.Pages.Allocated(q))
	}
	if err := s.Pages.Verify(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAChecksumFailureIsAnErrorOnlyWhenThePagesFirstRecordIsADiff(t *testing.T) {
	for _, tc := range []struct {
		name    string
		image   bool
		damaged bool
	}{
		{"diff first, page damaged", false, true},
		{"diff first, page whole", false, false},
		{"image first, page damaged", true, true},
	} {
		d := faultfs.New()
		s := mustCreate(t, d, 8)
		id := newPageWith(t, s, 0x33)
		for i := 0; i < 2; i++ {
			if _, err := s.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
		if tc.image {
			img := filled(id, page.KindHeap, 0x44)
			appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{{Kind: bufpool.EntryImage, Page: id, Image: img}}})
		}
		appendMTR(t, s, bufpool.LogRecord{Entries: []bufpool.Entry{{Kind: bufpool.EntryDiff, Page: id, Ranges: []bufpool.Range{{Off: 2000, Data: []byte{7, 7}}}}}})
		if tc.damaged {
			damage(t, d, id)
		}
		d.Crash(faultfs.KeepNone())
		s.Discard()
		s, rep, err := Open(d, dataName, logName, opts(8))
		if tc.damaged && !tc.image {
			if !errors.Is(err, page.ErrChecksum) || !errors.Is(err, pagestore.ErrCorrupt) {
				t.Fatalf("%s: Open = %v, want a checksum error", tc.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: Open: %v", tc.name, err)
		}
		fill := byte(0x33)
		if tc.image {
			fill = 0x44
		}
		want := filled(id, page.KindHeap, fill)
		want[2000], want[2001] = 7, 7
		if got := pageBytes(t, s, id); string(got) != string(want) {
			t.Fatalf("%s: the page is not the redone page; report %+v", tc.name, rep)
		}
		reads := 1
		if tc.image {
			reads = 0
		}
		if rep.Reads != reads {
			t.Fatalf("%s: redo read %d pages, want %d", tc.name, rep.Reads, reads)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestATornDataPageIsRepairedByItsFullPageImage(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 16)
	tr, root, err := disktree.Create(s.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("key-%03d", i)), core.RowID{Page: 5, Slot: uint16(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := s.Pool.Flush(root); err != nil {
		t.Fatal(err)
	}
	ops, err := d.Pending(dataName)
	if err != nil {
		t.Fatal(err)
	}
	victim := -1
	for i, o := range ops {
		if o.Off == int64(root)*page.Size {
			victim = i
		}
	}
	if victim < 0 {
		t.Fatalf("no pending write of the root page in %+v", ops)
	}
	d.Crash(faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(file string, op int) int {
			if file == dataName && op == victim {
				return 3
			}
			return math.MaxInt
		},
	})
	s.Discard()
	img, _ := d.Durable(dataName)
	torn := page.Page(img[int(root)*page.Size : int(root+1)*page.Size])
	if err := torn.Verify(); !errors.Is(err, page.ErrChecksum) {
		t.Fatalf("the root page on disk should be torn, Verify = %v", err)
	}
	s, rep := mustOpen(t, d, 16)
	if rep.Images < 1 || rep.Reads != 0 {
		t.Fatalf("report %+v: the root's full image should have been installed without reading it", rep)
	}
	tr, err = disktree.Open(s.Pool, root)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Validate(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		rid, ok, err := tr.Get([]byte(fmt.Sprintf("key-%03d", i)))
		if err != nil || !ok || rid.Slot != uint16(i) {
			t.Fatalf("key %d after repair: %v %v %v", i, rid, ok, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	img, _ = d.Durable(dataName)
	if err := page.Page(img[int(root)*page.Size : int(root+1)*page.Size]).Verify(); err != nil {
		t.Fatalf("the repaired page did not reach the disk: %v", err)
	}
}

func TestPagesMadeAndFreedSinceTheLastCheckpointComeBackAsTheLogSays(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	a := newPageWith(t, s, 0x0A)
	b := newPageWith(t, s, 0x0B)
	c := newPageWith(t, s, 0x0C)
	m := s.Pool.Begin()
	if err := m.Free(b); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	if s.Pages.Durable().NextPage > a {
		t.Fatalf("the test needs pages the data file has never heard of")
	}
	s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
	if rep.Allocated != 2 || rep.Freed != 1 || rep.Formats != 2 || rep.Skipped != 2 {
		t.Fatalf("report %+v, want 2 allocated, 1 freed, 2 formats, 2 skipped (the freed page's records)", rep)
	}
	for id, fill := range map[core.PageID]byte{a: 0x0A, c: 0x0C} {
		if !s.Pages.Allocated(id) {
			t.Fatalf("page %d is not allocated after redo", id)
		}
		if got := pageBytes(t, s, id); string(got) != string(filled(id, page.KindHeap, fill)) {
			t.Fatalf("page %d lost its bytes", id)
		}
	}
	if s.Pages.Allocated(b) {
		t.Fatalf("freed page %d is allocated again", b)
	}
	if err := s.Pages.Verify(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func contains(ids []core.PageID, id core.PageID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func TestAFreedPageWaitsForTheDurableRedoPointBeforeItCanBeReused(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	p := newPageWith(t, s, 0x11)
	if _, err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	m := s.Pool.Begin()
	if err := m.Free(p); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if !contains(s.Pages.PendingPages(), p) || contains(s.Pages.FreePages(), p) {
		t.Fatalf("one checkpoint after its free, page %d must still wait: pending %v free %v", p, s.Pages.PendingPages(), s.Pages.FreePages())
	}
	s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
	if rep.Freed != 1 || s.Pages.Allocated(p) {
		t.Fatalf("after a crash the free of page %d was not redone: %+v", p, rep)
	}
	if !contains(s.Pages.PendingPages(), p) {
		t.Fatalf("recovery's own checkpoint must still hold page %d: pending %v free %v", p, s.Pages.PendingPages(), s.Pages.FreePages())
	}
	if _, err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if !contains(s.Pages.FreePages(), p) {
		t.Fatalf("once the redo point passed the free, page %d must be free: pending %v free %v", p, s.Pages.PendingPages(), s.Pages.FreePages())
	}
	if got := newPageWith(t, s, 0x22); got != p {
		t.Fatalf("the next allocation got page %d, want the free page %d", got, p)
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	s, _ = crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
	if got := pageBytes(t, s, p); string(got) != string(filled(p, page.KindHeap, 0x22)) || !s.Pages.Allocated(p) {
		t.Fatalf("the reused page %d did not come back with its new bytes", p)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRestartReportsATransactionIDAboveEveryOneItSaw(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	m := s.Pool.Begin()
	if err := m.SetUndo(41, 0, []byte("undo")); err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
	if rep.NextTxnID != 42 {
		t.Fatalf("NextTxnID = %d after a record of txn 41, want 42", rep.NextTxnID)
	}
	at := s.Log.Tail()
	appendRaw(t, s, wal.Record{Type: wal.TypeCkptBegin, Payload: beginPayload(t, Begin{RedoLSN: at, NextTxnID: 100})})
	appendRaw(t, s, wal.Record{Type: wal.TypeCkptEnd, Payload: EncodeEnd(End{Begin: at})})
	s, rep = crashAndOpen(t, d, s, faultfs.KeepNone(), 8)
	if rep.NextTxnID != 100 {
		t.Fatalf("NextTxnID = %d after a checkpoint that said 100", rep.NextTxnID)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
