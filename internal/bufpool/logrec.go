package bufpool

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

var ErrBadRecord = errors.New("scutedb/bufpool: mini-transaction log record is malformed")

type EntryKind uint8

const (
	EntryAlloc EntryKind = 1
	EntryFree  EntryKind = 2
	EntryImage EntryKind = 3
	EntryDiff  EntryKind = 4
)

func (k EntryKind) String() string {
	switch k {
	case EntryAlloc:
		return "ALLOC"
	case EntryFree:
		return "FREE"
	case EntryImage:
		return "IMAGE"
	case EntryDiff:
		return "DIFF"
	}
	return fmt.Sprintf("entry(%d)", uint8(k))
}

type Range struct {
	Off  uint16
	Data []byte
}

type Entry struct {
	Kind     EntryKind
	Page     core.PageID
	PageKind page.Kind
	Image    page.Page
	Ranges   []Range
}

type LogRecord struct {
	HasUndo bool
	Undo    []byte
	Entries []Entry
}

const (
	flagUndo      = 1
	rangeGap      = 4
	MaxUndoSize   = 1 << 16
	MaxLogEntries = 1 << 12
)

func appendRecordHeader(dst []byte, hasUndo bool, undo []byte, entries int) []byte {
	if hasUndo {
		dst = append(dst, flagUndo)
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(undo)))
		dst = append(dst, undo...)
	} else {
		dst = append(dst, 0)
	}
	return binary.BigEndian.AppendUint16(dst, uint16(entries))
}

func appendEntryHeader(dst []byte, kind EntryKind, id core.PageID) []byte {
	dst = append(dst, byte(kind))
	return binary.BigEndian.AppendUint32(dst, uint32(id))
}

func appendAlloc(dst []byte, id core.PageID, kind page.Kind) []byte {
	return append(appendEntryHeader(dst, EntryAlloc, id), byte(kind))
}

func appendFree(dst []byte, id core.PageID) []byte {
	return appendEntryHeader(dst, EntryFree, id)
}

func appendImage(dst []byte, id core.PageID, img page.Page) []byte {
	return append(appendEntryHeader(dst, EntryImage, id), img...)
}

func appendDiff(dst []byte, id core.PageID, ranges []Range) []byte {
	dst = appendEntryHeader(dst, EntryDiff, id)
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(ranges)))
	for _, r := range ranges {
		dst = binary.BigEndian.AppendUint16(dst, r.Off)
		dst = binary.BigEndian.AppendUint16(dst, uint16(len(r.Data)))
		dst = append(dst, r.Data...)
	}
	return dst
}

func DiffPages(before, after page.Page) []Range {
	var out []Range
	n := len(after)
	if len(before) < n {
		n = len(before)
	}
	for i := 0; i < n; {
		if before[i] == after[i] {
			i++
			continue
		}
		end := i + 1
		for j := end; j < n && j-end < rangeGap; j++ {
			if before[j] != after[j] {
				end = j + 1
			}
		}
		out = append(out, Range{Off: uint16(i), Data: after[i:end]})
		i = end
	}
	return out
}

func ApplyRanges(p page.Page, ranges []Range) error {
	for _, r := range ranges {
		if int(r.Off)+len(r.Data) > len(p) {
			return fmt.Errorf("%w: a range of %d bytes at offset %d runs past the %d-byte page", ErrBadRecord, len(r.Data), r.Off, len(p))
		}
	}
	for _, r := range ranges {
		copy(p[r.Off:], r.Data)
	}
	return nil
}

func EncodeLogRecord(r LogRecord) ([]byte, error) {
	if len(r.Undo) > MaxUndoSize {
		return nil, fmt.Errorf("%w: a %d-byte undo payload, at most %d", ErrBadRecord, len(r.Undo), MaxUndoSize)
	}
	if !r.HasUndo && len(r.Undo) != 0 {
		return nil, fmt.Errorf("%w: undo bytes without the undo flag", ErrBadRecord)
	}
	if len(r.Entries) > MaxLogEntries {
		return nil, fmt.Errorf("%w: %d entries, at most %d", ErrBadRecord, len(r.Entries), MaxLogEntries)
	}
	out := appendRecordHeader(nil, r.HasUndo, r.Undo, len(r.Entries))
	for _, e := range r.Entries {
		switch e.Kind {
		case EntryAlloc:
			out = appendAlloc(out, e.Page, e.PageKind)
		case EntryFree:
			out = appendFree(out, e.Page)
		case EntryImage:
			if len(e.Image) != page.Size {
				return nil, fmt.Errorf("%w: a %d-byte page image", ErrBadRecord, len(e.Image))
			}
			out = appendImage(out, e.Page, e.Image)
		case EntryDiff:
			if len(e.Ranges) > page.Size {
				return nil, fmt.Errorf("%w: %d ranges for one page", ErrBadRecord, len(e.Ranges))
			}
			for _, x := range e.Ranges {
				if len(x.Data) > page.Size {
					return nil, fmt.Errorf("%w: a %d-byte range", ErrBadRecord, len(x.Data))
				}
			}
			out = appendDiff(out, e.Page, e.Ranges)
		default:
			return nil, fmt.Errorf("%w: unknown entry kind %d", ErrBadRecord, uint8(e.Kind))
		}
	}
	if _, err := DecodeLogRecord(out); err != nil {
		return nil, err
	}
	return out, nil
}

type cursor struct {
	b   []byte
	err error
}

func (c *cursor) take(n int, what string) []byte {
	if c.err != nil {
		return nil
	}
	if n > len(c.b) {
		c.err = fmt.Errorf("%w: %s needs %d bytes, %d are left", ErrBadRecord, what, n, len(c.b))
		return nil
	}
	out := c.b[:n:n]
	c.b = c.b[n:]
	return out
}

func (c *cursor) u8(what string) uint8 {
	if b := c.take(1, what); b != nil {
		return b[0]
	}
	return 0
}

func (c *cursor) u16(what string) uint16 {
	if b := c.take(2, what); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}

func (c *cursor) u32(what string) uint32 {
	if b := c.take(4, what); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}

func DecodeLogRecord(payload []byte) (LogRecord, error) {
	c := &cursor{b: payload}
	var r LogRecord
	flags := c.u8("the flags byte")
	if c.err == nil && flags&^flagUndo != 0 {
		return LogRecord{}, fmt.Errorf("%w: unknown flags %#x", ErrBadRecord, flags)
	}
	if flags&flagUndo != 0 {
		n := c.u32("the undo length")
		if c.err == nil && n > MaxUndoSize {
			return LogRecord{}, fmt.Errorf("%w: a %d-byte undo payload, at most %d", ErrBadRecord, n, MaxUndoSize)
		}
		r.HasUndo = true
		r.Undo = c.take(int(n), "the undo payload")
	}
	count := int(c.u16("the entry count"))
	if c.err == nil && count > MaxLogEntries {
		return LogRecord{}, fmt.Errorf("%w: %d entries, at most %d", ErrBadRecord, count, MaxLogEntries)
	}
	for i := 0; i < count && c.err == nil; i++ {
		e, err := decodeEntry(c)
		if err != nil {
			return LogRecord{}, fmt.Errorf("%w: entry %d", err, i)
		}
		r.Entries = append(r.Entries, e)
	}
	if c.err != nil {
		return LogRecord{}, c.err
	}
	if len(c.b) != 0 {
		return LogRecord{}, fmt.Errorf("%w: %d bytes after the last entry", ErrBadRecord, len(c.b))
	}
	return r, nil
}

func decodeEntry(c *cursor) (Entry, error) {
	e := Entry{Kind: EntryKind(c.u8("an entry kind"))}
	e.Page = core.PageID(c.u32("a page id"))
	if c.err != nil {
		return Entry{}, c.err
	}
	if e.Page == 0 {
		return Entry{}, fmt.Errorf("%w: a %s entry names page 0, the meta page", ErrBadRecord, e.Kind)
	}
	switch e.Kind {
	case EntryAlloc:
		e.PageKind = page.Kind(c.u8("a page kind"))
	case EntryFree:
	case EntryImage:
		e.Image = page.Page(c.take(page.Size, "a page image"))
		if c.err == nil && e.Image.ID() != e.Page {
			return Entry{}, fmt.Errorf("%w: the image for page %d says it is page %d", ErrBadRecord, e.Page, e.Image.ID())
		}
	case EntryDiff:
		n := int(c.u16("a range count"))
		if c.err == nil && n == 0 {
			return Entry{}, fmt.Errorf("%w: a diff for page %d with no ranges", ErrBadRecord, e.Page)
		}
		end := 0
		for i := 0; i < n && c.err == nil; i++ {
			off := int(c.u16("a range offset"))
			size := int(c.u16("a range length"))
			data := c.take(size, "range bytes")
			if c.err != nil {
				break
			}
			if size == 0 || off < end || off+size > page.Size {
				return Entry{}, fmt.Errorf("%w: range %d of page %d covers %d..%d after %d", ErrBadRecord, i, e.Page, off, off+size, end)
			}
			end = off + size
			e.Ranges = append(e.Ranges, Range{Off: uint16(off), Data: data})
		}
	default:
		return Entry{}, fmt.Errorf("%w: unknown entry kind %d", ErrBadRecord, uint8(e.Kind))
	}
	return e, c.err
}
