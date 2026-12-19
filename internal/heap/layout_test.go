package heap

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

const testPage core.PageID = 7

func emptyPage() page.Page {
	p := page.New(testPage, page.KindHeap)
	format(p, testPage, 3)
	return p
}

func live(tag string, n int) []byte { return liveForm(TupleHeader{}, blob(tag, n)) }

func mustPut(t *testing.T, p page.Page, rec []byte) int {
	t.Helper()
	i, ok := insertAt(p, rec, 0)
	if !ok {
		t.Fatalf("insert of %d bytes refused with %d free", len(rec), avail(p))
	}
	if err := ValidatePage(p, testPage); err != nil {
		t.Fatalf("after insert: %v", err)
	}
	return int(i)
}

type slotView struct {
	state State
	cap   int
	bytes string
}

func views(p page.Page) []slotView {
	var out []slotView
	for i := 0; i < count(p); i++ {
		s := slotAt(p, i)
		v := slotView{state: s.state, cap: s.cap}
		if s.state != Free {
			v.bytes = string(stored(p, s))
		}
		out = append(out, v)
	}
	return out
}

func TestTheSizeConstantsAgreeWithThePage(t *testing.T) {
	if MaxSlots != 1024 {
		t.Fatalf("MaxSlots %d, want 1024", MaxSlots)
	}
	last := core.RowID{Page: 5, Slot: MaxSlots - 1}
	if key := uint64(last.Page)<<SlotBits | uint64(last.Slot); key>>SlotBits != 5 || key&(MaxSlots-1) != MaxSlots-1 {
		t.Fatalf("page<<%d|slot does not round trip for slot %d", SlotBits, last.Slot)
	}
	if TupleHeaderSize != 8+8+RowIDSize+RowIDSize || RowIDSize != 6 {
		t.Fatalf("tuple header %d bytes", TupleHeaderSize)
	}
	if MinRecordSize < StubSize {
		t.Fatalf("a record (%d) must be able to hold a forwarding stub (%d)", MinRecordSize, StubSize)
	}
	if (page.Size-PageHeaderSize)/SlotSize > MaxSlots {
		t.Fatalf("a page could physically hold more than %d slots", MaxSlots)
	}
	p := emptyPage()
	if avail(p) != EmptyPageFree {
		t.Fatalf("empty page has %d free, EmptyPageFree is %d", avail(p), EmptyPageFree)
	}
	if _, ok := insertAt(p, copyForm(core.RowID{Page: 1, Slot: 1}, TupleHeader{}, make([]byte, MaxRecordSize)), flagCopy); !ok {
		t.Fatal("a moved-in copy of a MaxRecordSize row does not fit an empty page")
	}
	if avail(p) != 0 {
		t.Fatalf("the largest copy leaves %d bytes; MaxRecordSize is not tight", avail(p))
	}
	q := emptyPage()
	if _, ok := insertAt(q, copyForm(core.RowID{Page: 1, Slot: 1}, TupleHeader{}, make([]byte, MaxRecordSize+1)), flagCopy); ok {
		t.Fatal("a copy one byte over MaxRecordSize fit an empty page")
	}
}

func TestAnEmptyPageHasNoSlotsAndAllSpaceFree(t *testing.T) {
	p := emptyPage()
	if err := ValidatePage(p, testPage); err != nil {
		t.Fatal(err)
	}
	info, err := Inspect(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(info.Slots) != 0 || info.FreeStart != PageHeaderSize || info.FreeEnd != page.Size || info.Owner != 3 || info.Next != 0 {
		t.Fatalf("empty page %+v", info)
	}
}

func TestSlotsGrowForwardAndRecordsGrowBackwardFromThePageEnd(t *testing.T) {
	p := emptyPage()
	a := mustPut(t, p, live("a", 10))
	b := mustPut(t, p, live("b", 20))
	sa, sb := slotAt(p, a), slotAt(p, b)
	if a != 0 || b != 1 {
		t.Fatalf("slots %d %d", a, b)
	}
	if sa.off != page.Size-sa.cap || sb.off != sa.off-sb.cap {
		t.Fatalf("records at %d and %d, want packed down from %d", sa.off, sb.off, page.Size)
	}
	if int(p.FreeStart()) != PageHeaderSize+2*SlotSize || int(p.FreeEnd()) != sb.off {
		t.Fatalf("free space %d..%d", p.FreeStart(), p.FreeEnd())
	}
	if avail(p) != EmptyPageFree-2*SlotSize-sa.cap-sb.cap {
		t.Fatalf("avail %d", avail(p))
	}
}

func TestAFullPageRefusesAnInsertWithoutChangingAByte(t *testing.T) {
	p := emptyPage()
	for {
		if _, ok := insertAt(p, live("x", 100), 0); !ok {
			break
		}
	}
	before := append(page.Page(nil), p...)
	if _, ok := insertAt(p, live("x", 100), 0); ok {
		t.Fatal("insert into a full page worked")
	}
	if !bytes.Equal(before, p) {
		t.Fatal("a refused insert changed the page")
	}
	before = append(page.Page(nil), p...)
	if rewrite(p, 0, live("y", 2000)) {
		t.Fatal("growing a row past the page worked")
	}
	if !bytes.Equal(before, p) {
		t.Fatal("a refused grow changed the page")
	}
}

func TestCompactionMovesBytesButNeverChangesSlotNumbersOrNeighbours(t *testing.T) {
	p := emptyPage()
	var idx []int
	for i := 0; i < 12; i++ {
		idx = append(idx, mustPut(t, p, live(fmt.Sprintf("row-%02d", i), 40+i*17)))
	}
	release(p, idx[1])
	bury(p, idx[4])
	release(p, idx[6])
	forward(p, idx[8], core.RowID{Page: 99, Slot: 5})
	rewrite(p, idx[9], live("shrunk", 3))
	before := views(p)
	compact(p)
	if err := ValidatePage(p, testPage); err != nil {
		t.Fatal(err)
	}
	after := views(p)
	if fmt.Sprint(before) != fmt.Sprint(after) {
		t.Fatalf("compaction changed slot contents\nbefore %v\nafter  %v", before, after)
	}
	end := page.Size
	for i := 0; i < count(p); i++ {
		if s := slotAt(p, i); s.state != Free {
			end -= s.cap
		}
	}
	if int(p.FreeEnd()) != end {
		t.Fatalf("after compaction free space ends at %d, want %d (no holes)", p.FreeEnd(), end)
	}
	for _, b := range p[p.FreeStart():p.FreeEnd()] {
		if b != 0 {
			t.Fatal("compaction left old bytes in the free gap")
		}
	}
}

func TestInsertCompactsWhenOnlyTheHolesHaveRoom(t *testing.T) {
	p := emptyPage()
	var idx []int
	for {
		i, ok := insertAt(p, live("r", 200), 0)
		if !ok {
			break
		}
		idx = append(idx, int(i))
	}
	release(p, idx[0])
	release(p, idx[2])
	before := views(p)
	if gap(p) >= capFor(TupleHeaderSize+350) {
		t.Fatal("setup left a big enough gap")
	}
	i := mustPut(t, p, live("big", 350))
	if i != idx[0] {
		t.Fatalf("insert took slot %d, want free slot %d", i, idx[0])
	}
	after := views(p)
	for j := range before {
		if j == idx[0] {
			continue
		}
		if before[j] != after[j] {
			t.Fatalf("slot %d changed from %v to %v", j, before[j], after[j])
		}
	}
}

func TestTombstoneBytesSurviveCompactionAndGrowthOfNeighbours(t *testing.T) {
	p := emptyPage()
	dead := mustPut(t, p, live("dead-row", 300))
	other := mustPut(t, p, live("other", 50))
	for {
		if _, ok := insertAt(p, live("pad", 100), 0); !ok {
			break
		}
	}
	bury(p, dead)
	want := string(stored(p, slotAt(p, dead)))
	release(p, count(p)-1)
	release(p, count(p)-2)
	if !rewrite(p, other, live("other-grown", 200)) {
		t.Fatal("growth with room in holes refused")
	}
	if err := ValidatePage(p, testPage); err != nil {
		t.Fatal(err)
	}
	s := slotAt(p, dead)
	if s.state != Tombstone || string(stored(p, s)) != want {
		t.Fatal("a tombstone's bytes changed before reclaim")
	}
}

func TestTheSlotCapStopsNewSlotsButFreeSlotsStillWork(t *testing.T) {
	old := slotLimit
	slotLimit = 3
	defer func() { slotLimit = old }()
	p := emptyPage()
	for i := 0; i < 3; i++ {
		mustPut(t, p, live("r", 10))
	}
	if _, ok := insertAt(p, live("r", 10), 0); ok {
		t.Fatal("a fourth slot was added past the cap")
	}
	release(p, 1)
	if i, ok := insertAt(p, live("r", 10), 0); !ok || i != 1 {
		t.Fatalf("free slot under the cap refused: %d %v", i, ok)
	}
	h, _ := testHeap(t, 8)
	var pages = map[core.PageID]int{}
	for i := 0; i < 7; i++ {
		pages[mustInsert(t, h, []byte("x")).Page]++
	}
	for id, n := range pages {
		if n > 3 {
			t.Fatalf("page %d holds %d slots, cap is 3", id, n)
		}
	}
	if len(pages) != 3 {
		t.Fatalf("7 rows with a cap of 3 used %d pages", len(pages))
	}
	mustValidate(t, h)
}

func TestValidatePageRejectsEachKindOfDamage(t *testing.T) {
	base := emptyPage()
	mustPut(t, base, live("first", 30))
	mustPut(t, base, live("second", 30))
	fwd := mustPut(t, base, live("third", 30))
	forward(base, fwd, core.RowID{Page: 9, Slot: 1})
	cp, _ := insertAt(base, copyForm(core.RowID{Page: 11, Slot: 2}, TupleHeader{}, []byte("c")), flagCopy)
	if err := ValidatePage(base, testPage); err != nil {
		t.Fatal(err)
	}
	slotByte := func(i, at int) int { return slotPos(i) + at }
	cases := []struct {
		name string
		edit func(p page.Page)
	}{
		{"wrong id", func(p page.Page) { p.SetID(8) }},
		{"wrong kind", func(p page.Page) { p.SetKind(page.KindBTreeLeaf) }},
		{"no owner", func(p page.Page) { binary.BigEndian.PutUint32(p[offOwner:], 0) }},
		{"self link", func(p page.Page) { setNext(p, testPage) }},
		{"too many slots", func(p page.Page) { p.SetItemCount(MaxSlots + 1) }},
		{"slot count past the page", func(p page.Page) { p.SetItemCount(600) }},
		{"free start off", func(p page.Page) { p.SetFreeStart(p.FreeStart() + 1) }},
		{"free end past page", func(p page.Page) { p.SetFreeEnd(page.Size + 1) }},
		{"free end before start", func(p page.Page) { p.SetFreeEnd(p.FreeStart() - 1) }},
		{"unknown state", func(p page.Page) { p[slotByte(0, 6)] = 9 }},
		{"unknown flag", func(p page.Page) { p[slotByte(0, 7)] = 0x80 }},
		{"free slot with bytes", func(p page.Page) { p[slotByte(0, 6)] = byte(Free) }},
		{"length over capacity", func(p page.Page) { binary.BigEndian.PutUint16(p[slotByte(0, 4):], 500) }},
		{"capacity under minimum", func(p page.Page) { binary.BigEndian.PutUint16(p[slotByte(0, 2):], 4) }},
		{"record past the page", func(p page.Page) { binary.BigEndian.PutUint16(p[slotByte(0, 0):], page.Size-5) }},
		{"record in the free gap", func(p page.Page) { binary.BigEndian.PutUint16(p[slotByte(0, 0):], uint16(PageHeaderSize+40)) }},
		{"overlapping records", func(p page.Page) {
			binary.BigEndian.PutUint16(p[slotByte(1, 0):], binary.BigEndian.Uint16(p[slotByte(0, 0):])+4)
		}},
		{"moved without forward flag", func(p page.Page) { p[slotByte(fwd, 7)] = 0 }},
		{"tombstone with copy flag", func(p page.Page) { p[slotByte(0, 6)], p[slotByte(0, 7)] = byte(Tombstone), flagCopy }},
		{"live with forward flag", func(p page.Page) { p[slotByte(0, 7)] = flagForward }},
		{"forward stub too long", func(p page.Page) { binary.BigEndian.PutUint16(p[slotByte(fwd, 4):], StubSize+1) }},
		{"forward to page zero", func(p page.Page) { putRID(p[slotAt(p, fwd).off:], core.RowID{Slot: 1}) }},
		{"forward to a huge slot", func(p page.Page) { putRID(p[slotAt(p, fwd).off:], core.RowID{Page: 9, Slot: MaxSlots}) }},
		{"forward to itself", func(p page.Page) { putRID(p[slotAt(p, fwd).off:], core.RowID{Page: testPage, Slot: uint16(fwd)}) }},
		{"copy too short", func(p page.Page) { binary.BigEndian.PutUint16(p[slotByte(int(cp), 4):], CopyPrefixSize) }},
		{"copy naming page zero", func(p page.Page) { putRID(p[slotAt(p, int(cp)).off:], core.RowID{}) }},
		{"record shorter than its header", func(p page.Page) { binary.BigEndian.PutUint16(p[slotByte(0, 4):], TupleHeaderSize-1) }},
	}
	for _, c := range cases {
		p := append(page.Page(nil), base...)
		c.edit(p)
		err := ValidatePage(p, testPage)
		if !errors.Is(err, ErrBadPage) {
			t.Fatalf("%s: validate said %v, want ErrBadPage", c.name, err)
		}
		if _, err := Inspect(p); err == nil && c.name != "wrong id" {
			t.Fatalf("%s: inspect accepted the page", c.name)
		}
	}
	if err := ValidatePage(base[:100], testPage); !errors.Is(err, ErrBadPage) {
		t.Fatalf("short page: %v", err)
	}
	if _, err := Inspect(base[:100]); !errors.Is(err, ErrBadPage) {
		t.Fatalf("inspect of a short page: %v", err)
	}
}

func TestInspectDescribesEverySlot(t *testing.T) {
	p := emptyPage()
	a := mustPut(t, p, live("alpha", 5))
	b := mustPut(t, p, live("bravo", 5))
	c, _ := insertAt(p, copyForm(core.RowID{Page: 2, Slot: 4}, TupleHeader{}, []byte("charlie")), flagCopy)
	bury(p, a)
	forward(p, b, core.RowID{Page: 12, Slot: 3})
	d := mustPut(t, p, live("delta", 5))
	release(p, d)
	info, err := Inspect(p)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, s := range info.Slots {
		got = append(got, fmt.Sprintf("%d:%s:copy=%v:fwd=%v:org=%v", s.Slot, s.State, s.Copy, s.Forward, s.Origin))
	}
	want := fmt.Sprint([]string{
		"0:tombstone:copy=false:fwd={0 0}:org={0 0}",
		"1:moved:copy=false:fwd={12 3}:org={0 0}",
		fmt.Sprintf("%d:live:copy=true:fwd={0 0}:org={2 4}", c),
		"3:free:copy=false:fwd={0 0}:org={0 0}",
	})
	if fmt.Sprint(got) != want {
		t.Fatalf("inspect\n got %v\nwant %v", got, want)
	}
	for _, s := range []State{Free, Live, Tombstone, Moved, State(9)} {
		if s.String() == "" {
			t.Fatal("empty state name")
		}
	}
	if State(9).String() != "state(9)" {
		t.Fatal(State(9).String())
	}
}

func TestTupleHeaderRoundTrips(t *testing.T) {
	h := TupleHeader{Xmin: 1<<63 + 5, Xmax: 42, Prev: core.RowID{Page: 7, Slot: 1023}, Head: core.RowID{Page: 1<<32 - 1, Slot: 3}}
	b := make([]byte, TupleHeaderSize)
	h.put(b)
	if got := readHeader(b); got != h {
		t.Fatalf("got %+v want %+v", got, h)
	}
}
