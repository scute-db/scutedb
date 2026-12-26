package bufpool

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func TestARecordAtExactlyTheUndoAndEntryLimitsRoundTrips(t *testing.T) {
	entries := make([]Entry, MaxLogEntries)
	for i := range entries {
		entries[i] = Entry{Kind: EntryFree, Page: core.PageID(i + 1)}
	}
	cases := map[string]LogRecord{
		"an undo payload of exactly the limit":      {HasUndo: true, Undo: bytes.Repeat([]byte{0xA5}, MaxUndoSize)},
		"exactly as many entries as a record holds": {Entries: entries},
	}
	for name, r := range cases {
		b, err := EncodeLogRecord(r)
		if err != nil {
			t.Errorf("%s: Encode = %v, want it accepted", name, err)
			continue
		}
		got, err := DecodeLogRecord(b)
		if err != nil {
			t.Errorf("%s: Decode = %v, want it accepted", name, err)
			continue
		}
		if got.HasUndo != r.HasUndo || !bytes.Equal(got.Undo, r.Undo) || fmt.Sprint(got.Entries) != fmt.Sprint(r.Entries) {
			t.Errorf("%s: the record did not round trip: %d undo bytes and %d entries came back", name, len(got.Undo), len(got.Entries))
		}
	}
}

func TestRangesThatTouchWithoutOverlappingAreAccepted(t *testing.T) {
	r := LogRecord{Entries: []Entry{{Kind: EntryDiff, Page: 1, Ranges: []Range{
		{Off: 0, Data: []byte{7}},
		{Off: 10, Data: []byte{1, 2}},
		{Off: 12, Data: []byte{3}},
		{Off: 4095, Data: []byte{4}},
	}}}}
	b, err := EncodeLogRecord(r)
	if err != nil {
		t.Fatalf("Encode of ranges 10..12 and 12..13 = %v, want it accepted: they touch but do not overlap", err)
	}
	got, err := DecodeLogRecord(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if fmt.Sprint(got) != fmt.Sprint(r) {
		t.Fatalf("round trip\n got %v\nwant %v", got, r)
	}
	pg := page.Page(make([]byte, page.Size))
	must(t, ApplyRanges(pg, got.Entries[0].Ranges))
	if pg[0] != 7 || !bytes.Equal(pg[10:13], []byte{1, 2, 3}) || pg[4095] != 4 {
		t.Fatalf("the decoded ranges gave % x at 0, % x at 10..12 and % x at 4095", pg[0], pg[10:13], pg[4095])
	}
}

func TestADiffJoinsChangesUpToThreeBytesApartAndSplitsThemAtFour(t *testing.T) {
	cases := []struct {
		name   string
		second int
		want   []Range
	}{
		{"three unchanged bytes between", 104, []Range{{Off: 100, Data: []byte{1, 0, 0, 0, 2}}}},
		{"four unchanged bytes between", 105, []Range{{Off: 100, Data: []byte{1}}, {Off: 105, Data: []byte{2}}}},
	}
	for _, c := range cases {
		before := page.Page(make([]byte, page.Size))
		after := page.Page(make([]byte, page.Size))
		after[100], after[c.second] = 1, 2
		got := DiffPages(before, after)
		if fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%s: DiffPages = %v, want %v", c.name, got, c.want)
		}
		if err := ApplyRanges(before, got); err != nil || !bytes.Equal(before, after) {
			t.Errorf("%s: the diff applied to the before-image does not give the page (%v)", c.name, err)
		}
	}
}
