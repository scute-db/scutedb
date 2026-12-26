package bufpool

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/page"
)

func sampleRecord() LogRecord {
	img := page.New(9, page.KindHeap)
	img[2000] = 0xAB
	return LogRecord{
		HasUndo: true,
		Undo:    []byte("undo-bytes"),
		Entries: []Entry{
			{Kind: EntryAlloc, Page: 7, PageKind: page.KindBTreeLeaf},
			{Kind: EntryImage, Page: 9, Image: img},
			{Kind: EntryDiff, Page: 7, Ranges: []Range{{Off: 16, Data: []byte{1, 2}}, {Off: 4095, Data: []byte{3}}}},
			{Kind: EntryFree, Page: 11},
		},
	}
}

func TestAMiniTransactionRecordRoundTripsEveryEntryKind(t *testing.T) {
	r := sampleRecord()
	b, err := EncodeLogRecord(r)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	want := 1 + 4 + len(r.Undo) + 2 + (5 + 1) + (5 + page.Size) + (5 + 2 + 4 + 2 + 4 + 1) + 5
	if len(b) != want {
		t.Fatalf("encoded %d bytes, the format says %d", len(b), want)
	}
	if b[0] != 1 || binary.BigEndian.Uint32(b[1:]) != uint32(len(r.Undo)) {
		t.Fatalf("the record does not start with the undo flag and length: % x", b[:5])
	}
	got, err := DecodeLogRecord(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if fmt.Sprint(got) != fmt.Sprint(r) {
		t.Fatalf("round trip\n got %v\nwant %v", got, r)
	}
	empty, err := EncodeLogRecord(LogRecord{})
	if err != nil || !bytes.Equal(empty, []byte{0, 0, 0}) {
		t.Fatalf("an empty record encodes to % x (%v), want 00 00 00", empty, err)
	}
}

func TestEncodeRefusesARecordItCouldNotReadBack(t *testing.T) {
	short := sampleRecord()
	short.Entries[1].Image = short.Entries[1].Image[:100]
	wrongID := sampleRecord()
	wrongID.Entries[1].Page = 10
	cases := map[string]LogRecord{
		"an undo payload over the limit":    {HasUndo: true, Undo: make([]byte, MaxUndoSize+1)},
		"undo bytes without the flag":       {Undo: []byte("x")},
		"too many entries":                  {Entries: make([]Entry, MaxLogEntries+1)},
		"a short image":                     short,
		"an image of another page":          wrongID,
		"an unknown entry kind":             {Entries: []Entry{{Kind: 9, Page: 1}}},
		"a range past the end":              {Entries: []Entry{{Kind: EntryDiff, Page: 1, Ranges: []Range{{Off: 4095, Data: []byte{1, 2}}}}}},
		"a range longer than a page":        {Entries: []Entry{{Kind: EntryDiff, Page: 1, Ranges: []Range{{Off: 0, Data: make([]byte, page.Size+1)}}}}},
		"more ranges than a page holds":     {Entries: []Entry{{Kind: EntryDiff, Page: 1, Ranges: make([]Range, page.Size+1)}}},
		"a diff with no ranges":             {Entries: []Entry{{Kind: EntryDiff, Page: 1}}},
		"overlapping ranges":                {Entries: []Entry{{Kind: EntryDiff, Page: 1, Ranges: []Range{{Off: 10, Data: []byte{1, 2}}, {Off: 11, Data: []byte{3}}}}}},
		"an entry that names the meta page": {Entries: []Entry{{Kind: EntryFree, Page: 0}}},
	}
	for name, r := range cases {
		if _, err := EncodeLogRecord(r); !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s: Encode = %v, want ErrBadRecord", name, err)
		}
	}
}

func TestDecodeRefusesEveryKindOfMalformedPayload(t *testing.T) {
	good, err := EncodeLogRecord(sampleRecord())
	if err != nil {
		t.Fatal(err)
	}
	patch := func(f func(b []byte) []byte) []byte { return f(append([]byte(nil), good...)) }
	cases := map[string][]byte{
		"nothing":                  nil,
		"unknown flags":            patch(func(b []byte) []byte { b[0] = 3; return b }),
		"an undo length too big":   patch(func(b []byte) []byte { binary.BigEndian.PutUint32(b[1:], MaxUndoSize+1); return b }),
		"an undo past the end":     patch(func(b []byte) []byte { binary.BigEndian.PutUint32(b[1:], 1<<15); return b }),
		"too many entries":         patch(func(b []byte) []byte { binary.BigEndian.PutUint16(b[15:], MaxLogEntries+1); return b }),
		"a missing entry":          patch(func(b []byte) []byte { binary.BigEndian.PutUint16(b[15:], 5); return b }),
		"a trailing byte":          append(append([]byte(nil), good...), 0),
		"a cut-off last entry":     good[:len(good)-1],
		"an unknown entry kind":    patch(func(b []byte) []byte { b[17] = 0x7f; return b }),
		"an image for page 0":      {0, 0, 1, byte(EntryImage), 0, 0, 0, 0},
		"a diff with no ranges":    {0, 0, 1, byte(EntryDiff), 0, 0, 0, 1, 0, 0},
		"a zero-length range":      {0, 0, 1, byte(EntryDiff), 0, 0, 0, 1, 0, 1, 0, 5, 0, 0},
		"a range past the page":    append([]byte{0, 0, 1, byte(EntryDiff), 0, 0, 0, 1, 0, 1, 0x0f, 0xff, 0, 2}, 1, 2),
		"ranges out of order":      append([]byte{0, 0, 1, byte(EntryDiff), 0, 0, 0, 1, 0, 2, 0, 9, 0, 1, 1, 0, 8, 0, 1}, 2),
		"an image of another page": append([]byte{0, 0, 1, byte(EntryImage), 0, 0, 0, 2}, page.New(3, page.KindHeap)...),
		"a short image":            append([]byte{0, 0, 1, byte(EntryImage), 0, 0, 0, 2}, make([]byte, 100)...),
		"an alloc without a kind":  {0, 0, 1, byte(EntryAlloc), 0, 0, 0, 2},
		"a cut-off page id":        {0, 0, 1, byte(EntryFree), 0, 0},
	}
	for name, b := range cases {
		if _, err := DecodeLogRecord(b); !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s: Decode = %v, want ErrBadRecord", name, err)
		}
	}
}

func TestEntryKindsHaveNames(t *testing.T) {
	want := map[EntryKind]string{EntryAlloc: "ALLOC", EntryFree: "FREE", EntryImage: "IMAGE", EntryDiff: "DIFF", 0: "entry(0)", 9: "entry(9)"}
	for k, name := range want {
		if k.String() != name {
			t.Errorf("%d.String() = %q, want %q", uint8(k), k.String(), name)
		}
	}
	if EntryAlloc != 1 || EntryFree != 2 || EntryImage != 3 || EntryDiff != 4 {
		t.Fatalf("the entry kind numbers are part of the log format")
	}
}

func TestADiffRebuildsTheNewPageFromTheOldOneAndMergesNearbyChanges(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 500; i++ {
		before := page.New(1, page.KindHeap)
		r.Read(before[page.HeaderSize:])
		after := append(page.Page(nil), before...)
		for n := r.Intn(12); n > 0; n-- {
			at := r.Intn(page.Size)
			span := 1 + r.Intn(40)
			for j := at; j < at+span && j < page.Size; j++ {
				after[j] = byte(r.Intn(256))
			}
		}
		ranges := DiffPages(before, after)
		got := append(page.Page(nil), before...)
		if err := ApplyRanges(got, ranges); err != nil || !bytes.Equal(got, after) {
			t.Fatalf("run %d: applying the diff does not rebuild the page (%v)", i, err)
		}
		end := -1
		for _, x := range ranges {
			if int(x.Off) <= end+rangeGap && end >= 0 {
				t.Fatalf("run %d: ranges end at %d and restart at %d, closer than the merge gap", i, end, x.Off)
			}
			if before[x.Off] == after[x.Off] || before[int(x.Off)+len(x.Data)-1] == after[int(x.Off)+len(x.Data)-1] {
				t.Fatalf("run %d: range %d+%d starts or ends on an unchanged byte", i, x.Off, len(x.Data))
			}
			end = int(x.Off) + len(x.Data) - 1
		}
	}
	if got := DiffPages(page.New(1, 0), page.New(1, 0)); len(got) != 0 {
		t.Fatalf("equal pages have a diff %v", got)
	}
	a, b := page.New(1, 0), page.New(1, 0)
	b[100], b[104] = 1, 1
	if got := DiffPages(a, b); len(got) != 1 || len(got[0].Data) != 5 {
		t.Fatalf("changes 3 unchanged bytes apart gave %v, want one merged range", got)
	}
	b[110] = 1
	if got := DiffPages(a, b); len(got) != 2 {
		t.Fatalf("changes 5 unchanged bytes apart gave %v, want two ranges", got)
	}
	if err := ApplyRanges(a, []Range{{Off: 4090, Data: make([]byte, 7)}}); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("a range past the page = %v, want ErrBadRecord", err)
	}
}

func FuzzDecodeLogRecordNeverPanicsAndRoundTrips(f *testing.F) {
	good, _ := EncodeLogRecord(sampleRecord())
	f.Add(good)
	f.Add([]byte{0, 0, 0})
	f.Add([]byte{0, 0, 1, byte(EntryDiff), 0, 0, 0, 1, 0, 1, 0, 9, 0, 1, 1})
	f.Add([]byte{1, 0, 0, 0, 2, 'h', 'i', 0, 1, byte(EntryAlloc), 0, 0, 0, 3, 4})
	f.Fuzz(func(t *testing.T, b []byte) {
		r, err := DecodeLogRecord(b)
		if err != nil {
			if !errors.Is(err, ErrBadRecord) {
				t.Fatalf("Decode error %v does not wrap ErrBadRecord", err)
			}
			return
		}
		again, err := EncodeLogRecord(r)
		if err != nil {
			t.Fatalf("a decoded record does not encode: %v", err)
		}
		if !bytes.Equal(again, b) {
			t.Fatalf("decode then encode changed the bytes:\n% x\n% x", b, again)
		}
		for _, e := range r.Entries {
			if e.Kind == EntryDiff {
				if err := ApplyRanges(page.New(e.Page, 0), e.Ranges); err != nil {
					t.Fatalf("a decoded diff does not apply: %v", err)
				}
			}
		}
	})
}
