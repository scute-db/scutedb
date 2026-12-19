package page

import (
	"bytes"
	"errors"
	"hash/crc32"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
)

func independentSum(p []byte) uint32 {
	rest := append(append([]byte(nil), p[:12]...), p[16:]...)
	return crc32.Checksum(rest, crc32.MakeTable(crc32.Castagnoli))
}

func filledPage(id core.PageID, fill byte) Page {
	p := New(id, KindHeap)
	copy(p.Data(), bytes.Repeat([]byte{fill}, Usable))
	p.SetItemCount(3)
	return p
}

func memPageFile(t *testing.T) (*faultfs.FS, *File) {
	t.Helper()
	disk := faultfs.New()
	f, err := disk.Create("pages.db")
	if err != nil {
		t.Fatal(err)
	}
	return disk, NewFile(f)
}

func rawBytes(t *testing.T, disk *faultfs.FS, id core.PageID) []byte {
	t.Helper()
	f, err := disk.OpenExisting("pages.db")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := make([]byte, Size)
	if _, err := f.ReadAt(b, Offset(id)); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestTheChecksumIsCRC32CastagnoliOfEveryByteExceptItsOwnField(t *testing.T) {
	for _, p := range []Page{New(1, KindHeap), filledPage(7, 'x'), filledPage(0xFFFFFFFF, 0xFF)} {
		if got, want := p.Sum(), independentSum(p); got != want {
			t.Fatalf("Sum = %08X, CRC32-C of bytes 0..11 and 16..4095 = %08X", got, want)
		}
		if ieee := crc32.ChecksumIEEE(append(append([]byte(nil), p[:12]...), p[16:]...)); p.Sum() == ieee {
			t.Fatalf("Sum %08X equals the IEEE CRC; it must use the Castagnoli polynomial", ieee)
		}
		before := p.Sum()
		p.SetChecksum(0xDEADBEEF)
		if p.Sum() != before {
			t.Fatal("the checksum field changed the sum; it must be left out of its own checksum")
		}
	}
	p := New(1, KindHeap)
	p.Seal()
	if got := p.Checksum(); got != 0xBE744255 {
		t.Fatalf("an empty heap page 1 seals to %08X; the golden value is BE744255, so the format drifted", got)
	}
	if !bytes.Equal(p[ChecksumOffset:ChecksumOffset+4], []byte{0xBE, 0x74, 0x42, 0x55}) {
		t.Fatalf("the checksum sits at bytes 12..15 big-endian, got header % 02X", p[:HeaderSize])
	}
}

func TestSealThenVerifyAcceptsAndEverySingleByteChangeIsCaught(t *testing.T) {
	p := filledPage(5, 'q')
	p.Seal()
	if err := p.Verify(); err != nil {
		t.Fatalf("a freshly sealed page fails Verify: %v", err)
	}
	for i := 0; i < Size; i++ {
		for _, mask := range []byte{0x01, 0x80, 0xFF} {
			q := append(Page(nil), p...)
			q[i] ^= mask
			if err := q.Verify(); !errors.Is(err, ErrChecksum) {
				t.Fatalf("changing byte %d by %#02x was not caught: %v", i, mask, err)
			}
		}
	}
}

func TestAnAllZeroPageIsValidBecauseItWasNeverWritten(t *testing.T) {
	zero := make(Page, Size)
	if err := zero.Verify(); err != nil {
		t.Fatalf("an all-zero page must be valid: %v", err)
	}
	if zero.Sum() == 0 {
		t.Fatal("the CRC of zeros is 0, so the all-zero rule would hide nothing; the test assumes it is not")
	}
	stamped := make(Page, Size)
	stamped.SetChecksum(0x00000001)
	if err := stamped.Verify(); !errors.Is(err, ErrChecksum) {
		t.Fatalf("zero bytes with a non-zero checksum gave %v, want ErrChecksum", err)
	}
	unsealed := New(3, KindHeap)
	if err := unsealed.Verify(); !errors.Is(err, ErrChecksum) {
		t.Fatalf("a non-zero page with a zero checksum gave %v, want ErrChecksum", err)
	}
	sealedZero := make(Page, Size)
	sealedZero.Seal()
	if err := sealedZero.Verify(); err != nil {
		t.Fatalf("zero bytes sealed with their real checksum must be valid: %v", err)
	}
}

func TestVerifyRefusesAPageOfTheWrongSizeWithoutPanicking(t *testing.T) {
	for _, n := range []int{0, 1, 12, 15, 16, Size - 1, Size + 1} {
		if err := Page(make([]byte, n)).Verify(); !errors.Is(err, ErrChecksum) {
			t.Errorf("a %d-byte page gave %v, want ErrChecksum", n, err)
		}
	}
}

func TestIsZeroLooksAtEveryByte(t *testing.T) {
	for _, i := range []int{0, 12, 15, 2048, Size - 1} {
		p := make(Page, Size)
		p[i] = 1
		if p.IsZero() {
			t.Errorf("a page with byte %d set reports IsZero", i)
		}
	}
	if !make(Page, Size).IsZero() {
		t.Error("an all-zero page does not report IsZero")
	}
}

func TestWriteStampsTheChecksumIntoTheFileButNeverIntoTheCallersPage(t *testing.T) {
	disk, pf := memPageFile(t)
	p := filledPage(2, 'w')
	p.SetChecksum(0x11223344)
	before := append(Page(nil), p...)
	if err := pf.Write(p); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p, before) {
		t.Fatalf("Write changed the caller's page: header was % 02X, now % 02X", before[:HeaderSize], p[:HeaderSize])
	}
	raw := Page(rawBytes(t, disk, 2))
	if raw.Checksum() != independentSum(p) {
		t.Fatalf("the file holds checksum %08X, want %08X", raw.Checksum(), independentSum(p))
	}
	if !bytes.Equal(raw[:ChecksumOffset], p[:ChecksumOffset]) || !bytes.Equal(raw[HeaderSize:], p[HeaderSize:]) {
		t.Fatal("apart from the checksum, the file must hold exactly the caller's bytes")
	}
	got, err := pf.Read(2)
	if err != nil {
		t.Fatalf("reading back a page Write sealed: %v", err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatal("Read returned different bytes from the ones in the file")
	}
}

func TestReadRefusesADamagedPageButReadRawStillReturnsItsBytes(t *testing.T) {
	disk, pf := memPageFile(t)
	if err := pf.Write(filledPage(1, 'a')); err != nil {
		t.Fatal(err)
	}
	f, err := disk.OpenExisting("pages.db")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{'Z'}, Offset(1)+3000); err != nil {
		t.Fatal(err)
	}
	if _, err := pf.Read(1); !errors.Is(err, ErrChecksum) {
		t.Fatalf("Read of a page with one changed byte gave %v, want ErrChecksum", err)
	}
	raw, err := pf.ReadRaw(1)
	if err != nil {
		t.Fatalf("ReadRaw must not check the checksum: %v", err)
	}
	if raw[3000] != 'Z' || raw.Kind() != KindHeap {
		t.Fatal("ReadRaw did not return the bytes in the file")
	}
	if _, err := pf.ReadRaw(9); err == nil {
		t.Fatal("ReadRaw past the end of the file gave no error")
	}
	if _, err := pf.Read(9); err == nil || errors.Is(err, ErrChecksum) {
		t.Fatalf("Read past the end of the file gave %v, want a short read, not a checksum failure", err)
	}
}

func TestGrownPagesReadBackAsValidZeroPages(t *testing.T) {
	_, pf := memPageFile(t)
	if err := pf.Grow(0, 4); err != nil {
		t.Fatal(err)
	}
	for id := core.PageID(0); id < 4; id++ {
		p, err := pf.Read(id)
		if err != nil {
			t.Fatalf("a grown page %d fails its read: %v", id, err)
		}
		if !p.IsZero() {
			t.Fatalf("a grown page %d is not all zero", id)
		}
	}
	p, err := pf.Allocate(KindBTreeLeaf)
	if err != nil {
		t.Fatal(err)
	}
	if p.Checksum() != 0 {
		t.Fatal("Allocate must hand back the caller's page unsealed, like Write")
	}
	got, err := pf.Read(p.ID())
	if err != nil || got.Kind() != KindBTreeLeaf {
		t.Fatalf("an allocated page reads back as %v, %v", got.Kind(), err)
	}
}

func TestReadersOfAFrameNeverRaceWithAWriteOfThatFrame(t *testing.T) {
	_, pf := memPageFile(t)
	frame := filledPage(4, 'r')
	want := append(Page(nil), frame...)
	const writers, readers, rounds = 2, 4, 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, writers+readers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < rounds; i++ {
				if err := pf.Write(frame); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < rounds; i++ {
				if frame.Checksum() != 0 || !bytes.Equal(frame, want) {
					errs <- errors.New("a reader saw the frame change while it was being written")
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	got, err := pf.Read(4)
	if err != nil || !bytes.Equal(got[HeaderSize:], want[HeaderSize:]) {
		t.Fatalf("after concurrent writes the page reads back as %v", err)
	}
}

func TestWriteRefusesAPageOfTheWrongSizeAndWritesNothing(t *testing.T) {
	disk, pf := memPageFile(t)
	if err := pf.Write(make(Page, Size-1)); err == nil {
		t.Fatal("Write accepted a short page")
	}
	if ops, err := disk.Pending("pages.db"); err != nil || len(ops) != 0 {
		t.Fatalf("a refused write still reached the file: %v %v", ops, err)
	}
}

func TestDescribeSaysWhetherTheChecksumMatches(t *testing.T) {
	p := filledPage(6, 'd')
	cases := []struct {
		name string
		edit func(Page)
		want string
	}{
		{"unsealed", func(Page) {}, "not set yet, Write stamps"},
		{"sealed", func(q Page) { q.Seal() }, "matches the bytes"},
		{"damaged", func(q Page) { q.Seal(); q[100] ^= 1 }, "torn or corrupt"},
		{"all zero", func(q Page) { copy(q, make([]byte, Size)) }, "an all-zero page (never written)"},
		{"zero with a stray checksum", func(q Page) { copy(q, make([]byte, Size)); q.SetChecksum(1) }, "torn or corrupt"},
	}
	for _, c := range cases {
		q := append(Page(nil), p...)
		c.edit(q)
		if out := q.Describe(); !bytes.Contains([]byte(out), []byte(c.want)) {
			t.Errorf("%s: Describe does not say %q:\n%s", c.name, c.want, out)
		}
	}
}
