package heap

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

const (
	SlotBits        = 10
	MaxSlots        = 1 << SlotBits
	RowIDSize       = 6
	StubSize        = RowIDSize
	TupleHeaderSize = 8 + 8 + RowIDSize + RowIDSize
	MinRecordSize   = TupleHeaderSize
	CopyPrefixSize  = RowIDSize
	SlotSize        = 8
	PageHeaderSize  = page.HeaderSize + 8
	MaxRecordSize   = page.Size - PageHeaderSize - SlotSize - CopyPrefixSize - TupleHeaderSize
	EmptyPageFree   = page.Size - PageHeaderSize
)

const _ = uint(MinRecordSize - StubSize)

const (
	offNext  = page.HeaderSize
	offOwner = page.HeaderSize + 4
)

const (
	flagForward uint8 = 1 << 0
	flagCopy    uint8 = 1 << 1
)

var slotLimit = MaxSlots

var ErrBadPage = errors.New("scutedb/heap: bad slotted page")

type State uint8

const (
	Free State = iota
	Live
	Tombstone
	Moved
)

func (s State) String() string {
	switch s {
	case Free:
		return "free"
	case Live:
		return "live"
	case Tombstone:
		return "tombstone"
	case Moved:
		return "moved"
	}
	return fmt.Sprintf("state(%d)", uint8(s))
}

type TupleHeader struct {
	Xmin uint64
	Xmax uint64
	Prev core.RowID
	Head core.RowID
}

func (t TupleHeader) put(b []byte) {
	binary.BigEndian.PutUint64(b[0:], t.Xmin)
	binary.BigEndian.PutUint64(b[8:], t.Xmax)
	putRID(b[16:], t.Prev)
	putRID(b[16+RowIDSize:], t.Head)
}

func readHeader(b []byte) TupleHeader {
	return TupleHeader{
		Xmin: binary.BigEndian.Uint64(b[0:]),
		Xmax: binary.BigEndian.Uint64(b[8:]),
		Prev: getRID(b[16:]),
		Head: getRID(b[16+RowIDSize:]),
	}
}

func putRID(b []byte, r core.RowID) {
	binary.BigEndian.PutUint32(b, uint32(r.Page))
	binary.BigEndian.PutUint16(b[4:], r.Slot)
}

func getRID(b []byte) core.RowID {
	return core.RowID{Page: core.PageID(binary.BigEndian.Uint32(b)), Slot: binary.BigEndian.Uint16(b[4:])}
}

type slot struct {
	off   int
	cap   int
	n     int
	state State
	flags uint8
}

func (s slot) row() bool     { return s.state == Live && s.flags&flagCopy == 0 }
func (s slot) copy() bool    { return s.state == Live && s.flags&flagCopy != 0 }
func (s slot) forward() bool { return s.flags&flagForward != 0 }

func slotPos(i int) int { return PageHeaderSize + i*SlotSize }

func count(p page.Page) int { return int(p.ItemCount()) }

func slotAt(p page.Page, i int) slot {
	b := p[slotPos(i):]
	return slot{
		off:   int(binary.BigEndian.Uint16(b[0:])),
		cap:   int(binary.BigEndian.Uint16(b[2:])),
		n:     int(binary.BigEndian.Uint16(b[4:])),
		state: State(b[6]),
		flags: b[7],
	}
}

func putSlot(p page.Page, i int, s slot) {
	b := p[slotPos(i):]
	binary.BigEndian.PutUint16(b[0:], uint16(s.off))
	binary.BigEndian.PutUint16(b[2:], uint16(s.cap))
	binary.BigEndian.PutUint16(b[4:], uint16(s.n))
	b[6] = byte(s.state)
	b[7] = s.flags
}

func slotOf(p page.Page, i uint16) (slot, bool) {
	if int(i) >= count(p) {
		return slot{}, false
	}
	return slotAt(p, int(i)), true
}

func stored(p page.Page, s slot) []byte { return p[s.off : s.off+s.n] }

func nextOf(p page.Page) core.PageID { return core.PageID(binary.BigEndian.Uint32(p[offNext:])) }

func ownerOf(p page.Page) core.PageID { return core.PageID(binary.BigEndian.Uint32(p[offOwner:])) }

func setNext(p page.Page, id core.PageID) { binary.BigEndian.PutUint32(p[offNext:], uint32(id)) }

func format(p page.Page, id, owner core.PageID) {
	clear(p[page.HeaderSize:])
	p.SetID(id)
	p.SetKind(page.KindHeap)
	p.SetItemCount(0)
	p.SetFreeStart(PageHeaderSize)
	p.SetFreeEnd(page.Size)
	binary.BigEndian.PutUint32(p[offOwner:], uint32(owner))
}

func capFor(n int) int {
	if n < MinRecordSize {
		return MinRecordSize
	}
	return n
}

func used(p page.Page) int {
	total := 0
	for i := 0; i < count(p); i++ {
		if s := slotAt(p, i); s.state != Free {
			total += s.cap
		}
	}
	return total
}

func avail(p page.Page) int { return page.Size - int(p.FreeStart()) - used(p) }

func gap(p page.Page) int { return int(p.FreeEnd()) - int(p.FreeStart()) }

func firstFree(p page.Page) int {
	for i := 0; i < count(p); i++ {
		if slotAt(p, i).state == Free {
			return i
		}
	}
	return -1
}

func place(p page.Page, rec []byte, c int) int {
	off := int(p.FreeEnd()) - c
	p.SetFreeEnd(uint16(off))
	copy(p[off:], rec)
	clear(p[off+len(rec) : off+c])
	return off
}

func insertAt(p page.Page, rec []byte, flags uint8) (uint16, bool) {
	c := capFor(len(rec))
	i, grow := firstFree(p), 0
	if i < 0 {
		if count(p) >= slotLimit {
			return 0, false
		}
		grow = SlotSize
	}
	if avail(p) < c+grow {
		return 0, false
	}
	if gap(p) < c+grow {
		compact(p)
	}
	if i < 0 {
		i = count(p)
		p.SetItemCount(uint16(i + 1))
		p.SetFreeStart(uint16(slotPos(i + 1)))
	}
	off := place(p, rec, c)
	putSlot(p, i, slot{off: off, cap: c, n: len(rec), state: Live, flags: flags})
	return uint16(i), true
}

func rewrite(p page.Page, i int, rec []byte) bool {
	s := slotAt(p, i)
	if len(rec) <= s.cap {
		copy(p[s.off:], rec)
		clear(p[s.off+len(rec) : s.off+s.cap])
		s.n = len(rec)
		putSlot(p, i, s)
		return true
	}
	c := capFor(len(rec))
	if avail(p)+s.cap < c {
		return false
	}
	clear(p[s.off : s.off+s.cap])
	putSlot(p, i, slot{state: s.state, flags: s.flags})
	if gap(p) < c {
		compact(p)
	}
	off := place(p, rec, c)
	putSlot(p, i, slot{off: off, cap: c, n: len(rec), state: s.state, flags: s.flags})
	return true
}

func compact(p page.Page) {
	n := count(p)
	idx := make([]int, 0, n)
	for i := 0; i < n; i++ {
		if slotAt(p, i).state != Free {
			idx = append(idx, i)
		}
	}
	sort.SliceStable(idx, func(a, b int) bool { return slotAt(p, idx[a]).off > slotAt(p, idx[b]).off })
	old := append(page.Page(nil), p...)
	end := page.Size
	for _, i := range idx {
		s := slotAt(p, i)
		end -= s.cap
		copy(p[end:end+s.cap], old[s.off:s.off+s.cap])
		s.off = end
		putSlot(p, i, s)
	}
	clear(p[slotPos(n):end])
	p.SetFreeEnd(uint16(end))
}

func forward(p page.Page, i int, to core.RowID) {
	s := slotAt(p, i)
	putRID(p[s.off:], to)
	s.n, s.state, s.flags = StubSize, Moved, flagForward
	putSlot(p, i, s)
}

func retarget(p page.Page, i int, to core.RowID) {
	putRID(p[slotAt(p, i).off:], to)
}

func bury(p page.Page, i int) {
	s := slotAt(p, i)
	s.state = Tombstone
	putSlot(p, i, s)
}

func release(p page.Page, i int) {
	s := slotAt(p, i)
	clear(p[s.off : s.off+s.cap])
	putSlot(p, i, slot{})
}

func ValidatePage(p page.Page, id core.PageID) error {
	if len(p) != page.Size {
		return fmt.Errorf("%w: %d bytes, want %d", ErrBadPage, len(p), page.Size)
	}
	if p.ID() != id {
		return fmt.Errorf("%w: header says page %d, want %d", ErrBadPage, p.ID(), id)
	}
	if p.Kind() != page.KindHeap {
		return fmt.Errorf("%w: page %d is kind %s", ErrBadPage, id, p.Kind())
	}
	if ownerOf(p) == 0 {
		return fmt.Errorf("%w: page %d names no heap", ErrBadPage, id)
	}
	if nextOf(p) == id {
		return fmt.Errorf("%w: page %d links to itself", ErrBadPage, id)
	}
	n := count(p)
	if n > MaxSlots || slotPos(n) > page.Size {
		return fmt.Errorf("%w: page %d claims %d slots, at most %d", ErrBadPage, id, n, MaxSlots)
	}
	start, end := int(p.FreeStart()), int(p.FreeEnd())
	if start != slotPos(n) {
		return fmt.Errorf("%w: page %d free space starts at %d, the slot directory ends at %d", ErrBadPage, id, start, slotPos(n))
	}
	if end < start || end > page.Size {
		return fmt.Errorf("%w: page %d free space ends at %d, outside %d..%d", ErrBadPage, id, end, start, page.Size)
	}
	var regions []slot
	for i := 0; i < n; i++ {
		s := slotAt(p, i)
		if err := checkSlot(p, id, i, s, end); err != nil {
			return err
		}
		if s.state != Free {
			regions = append(regions, s)
		}
	}
	sort.Slice(regions, func(a, b int) bool { return regions[a].off < regions[b].off })
	for i := 1; i < len(regions); i++ {
		if regions[i-1].off+regions[i-1].cap > regions[i].off {
			return fmt.Errorf("%w: page %d has two records overlapping at byte %d", ErrBadPage, id, regions[i].off)
		}
	}
	return nil
}

func checkSlot(p page.Page, id core.PageID, i int, s slot, end int) error {
	bad := func(why string) error {
		return fmt.Errorf("%w: page %d slot %d (%s): %s", ErrBadPage, id, i, s.state, why)
	}
	if s.state > Moved {
		return bad("unknown state")
	}
	if s.flags&^(flagForward|flagCopy) != 0 {
		return bad("unknown flags")
	}
	if s.state == Free {
		if s != (slot{}) {
			return bad("a free slot must be all zeros")
		}
		return nil
	}
	if s.cap < MinRecordSize || s.n > s.cap {
		return bad(fmt.Sprintf("length %d, capacity %d", s.n, s.cap))
	}
	if s.off < end || s.off+s.cap > page.Size {
		return bad(fmt.Sprintf("record at %d..%d is outside the record area %d..%d", s.off, s.off+s.cap, end, page.Size))
	}
	self := core.RowID{Page: id, Slot: uint16(i)}
	switch {
	case s.state == Moved && s.flags != flagForward, s.state == Tombstone && s.flags&flagCopy != 0,
		s.state == Live && s.forward():
		return bad("flags do not fit the state")
	case s.forward():
		if s.n != StubSize {
			return bad("a forwarding slot must hold just the pointer")
		}
		if err := checkLink(getRID(stored(p, s)), self); err != nil {
			return bad("forwarding pointer " + err.Error())
		}
	case s.copy():
		if s.n < CopyPrefixSize+TupleHeaderSize {
			return bad("a moved-in copy is shorter than its prefix and tuple header")
		}
		if err := checkLink(getRID(stored(p, s)), self); err != nil {
			return bad("origin " + err.Error())
		}
	default:
		if s.n < TupleHeaderSize {
			return bad("record is shorter than its tuple header")
		}
	}
	return nil
}

func checkLink(to, self core.RowID) error {
	switch {
	case to.Page == 0:
		return errors.New("names page 0")
	case int(to.Slot) >= MaxSlots:
		return fmt.Errorf("names slot %d", to.Slot)
	case to == self:
		return errors.New("names its own slot")
	}
	return nil
}

type SlotInfo struct {
	Slot    uint16
	State   State
	Offset  int
	Cap     int
	Len     int
	Copy    bool
	Forward core.RowID
	Origin  core.RowID
	Bytes   []byte
}

type PageInfo struct {
	ID        core.PageID
	Next      core.PageID
	Owner     core.PageID
	FreeStart int
	FreeEnd   int
	Free      int
	Slots     []SlotInfo
}

func Inspect(p page.Page) (PageInfo, error) {
	if len(p) != page.Size {
		return PageInfo{}, fmt.Errorf("%w: %d bytes, want %d", ErrBadPage, len(p), page.Size)
	}
	if err := ValidatePage(p, p.ID()); err != nil {
		return PageInfo{}, err
	}
	info := PageInfo{
		ID: p.ID(), Next: nextOf(p), Owner: ownerOf(p),
		FreeStart: int(p.FreeStart()), FreeEnd: int(p.FreeEnd()), Free: avail(p),
	}
	for i := 0; i < count(p); i++ {
		s := slotAt(p, i)
		si := SlotInfo{Slot: uint16(i), State: s.state, Offset: s.off, Cap: s.cap, Len: s.n, Copy: s.copy()}
		if s.state != Free {
			si.Bytes = append([]byte(nil), stored(p, s)...)
		}
		if s.forward() {
			si.Forward = getRID(stored(p, s))
		}
		if s.copy() {
			si.Origin = getRID(stored(p, s))
		}
		info.Slots = append(info.Slots, si)
	}
	return info, nil
}
