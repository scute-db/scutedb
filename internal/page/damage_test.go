package page

import (
	"bytes"
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
)

func damageVectors(p Page) []uint32 {
	q := append(Page(nil), p...)
	sum, stored := q.Sum(), q.Checksum()
	out := make([]uint32, Size*8)
	for i := 0; i < Size; i++ {
		for b := 0; b < 8; b++ {
			q[i] ^= 1 << uint(b)
			out[i*8+b] = (q.Sum() ^ sum) ^ (q.Checksum() ^ stored)
			q[i] ^= 1 << uint(b)
		}
	}
	return out
}

func damageKernelDim(vs []uint32) int {
	var basis [32]uint32
	rank := 0
	for _, v := range vs {
		for b := 31; b >= 0 && v != 0; b-- {
			if v>>uint(b)&1 == 0 {
				continue
			}
			if basis[b] == 0 {
				basis[b] = v
				rank++
				break
			}
			v ^= basis[b]
		}
	}
	return len(vs) - rank
}

func straddlesTheChecksumField(lo, hi int) bool {
	return (lo < ChecksumOffset && hi >= ChecksumOffset) || (lo < HeaderSize && hi >= HeaderSize)
}

func TestDamageConfinedToFourBytesInARowIsCaughtUnlessItStraddlesAnEdgeOfTheChecksumField(t *testing.T) {
	p := filledPage(9, 's')
	p.Seal()
	vecs := damageVectors(p)
	wantStraddling := map[int]int{9: 2, 10: 0, 11: 1, 13: 2, 14: 0, 15: 0}
	inside, missed := 0, 0
	for lo := 0; lo+4 <= Size; lo++ {
		dim := damageKernelDim(vecs[lo*8 : lo*8+32])
		if !straddlesTheChecksumField(lo, lo+3) {
			inside++
			if dim != 0 {
				t.Errorf("some damage confined to bytes %d..%d passes Verify (%d independent patterns); "+
					"those bytes are one contiguous run of what the CRC reads, so none may", lo, lo+3, dim)
			}
			continue
		}
		want, ok := wantStraddling[lo]
		if !ok {
			t.Fatalf("bytes %d..%d were not expected to straddle the checksum field", lo, lo+3)
		}
		if dim != want {
			t.Errorf("bytes %d..%d straddle the checksum field with %d independent undetected patterns, want %d",
				lo, lo+3, dim, want)
		}
		missed += 1<<uint(dim) - 1
	}
	if inside != Size-3-len(wantStraddling) {
		t.Fatalf("checked %d windows inside one region, want %d", inside, Size-3-len(wantStraddling))
	}
	if missed != 7 {
		t.Fatalf("%d four-byte damage patterns that straddle the checksum field pass Verify, the README says 7", missed)
	}
}

func TestEveryRunOfUpTo32BitsInTheOrderTheCRCReadsThemIsCaughtUnlessItStraddlesTheChecksumField(t *testing.T) {
	p := New(1, KindHeap)
	p.Seal()
	vecs := damageVectors(p)
	straddling, leaky := 0, 0
	for lo := 0; lo+32 <= len(vecs); lo++ {
		dim := damageKernelDim(vecs[lo : lo+32])
		if straddlesTheChecksumField(lo/8, (lo+31)/8) {
			straddling++
			if dim > 0 {
				leaky++
			}
			continue
		}
		if dim != 0 {
			t.Fatalf("a run of 32 bits starting at bit %d of byte %d stays in one region yet hides %d patterns",
				lo%8, lo/8, dim)
		}
	}
	if straddling != 62 || leaky != 33 {
		t.Fatalf("%d bit windows straddle the checksum field and %d of them hide damage; the README says 62 and 33",
			straddling, leaky)
	}
}

func TestTheSevenFourByteDamagePatternsThatStraddleTheChecksumFieldPassVerifyOnEveryPage(t *testing.T) {
	known := []struct {
		at  int
		xor []byte
	}{
		{9, []byte{0xEF, 0xBA, 0x27, 0x56}},
		{9, []byte{0xDE, 0x75, 0x4F, 0xAC}},
		{9, []byte{0x31, 0xCF, 0x68, 0xFA}},
		{11, []byte{0xA9, 0x9C, 0xD9, 0x7C}},
		{13, []byte{0x23, 0xD1, 0xE5, 0x5F}},
		{13, []byte{0x47, 0xA3, 0xCA, 0xBE}},
		{13, []byte{0x64, 0x72, 0x2F, 0xE1}},
	}
	disk, pf := memPageFile(t)
	f, err := disk.OpenExisting("pages.db")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, c := range known {
		if !straddlesTheChecksumField(c.at, c.at+3) {
			t.Fatalf("bytes %d..%d do not straddle the checksum field", c.at, c.at+3)
		}
		for _, p := range []Page{New(1, KindHeap), filledPage(7, 'x'), filledPage(0xFFFFFFFF, 0xFF)} {
			p.Seal()
			before := append(Page(nil), p...)
			for i, b := range c.xor {
				p[c.at+i] ^= b
			}
			if err := p.Verify(); err != nil {
				t.Errorf("xoring bytes %d..%d of sealed page %d with % 02X is a known blind spot of a checksum "+
					"stored in the middle of what it covers, but Verify caught it: %v", c.at, c.at+3, before.ID(), c.xor, err)
			}
		}
		if err := pf.Write(filledPage(3, 'f')); err != nil {
			t.Fatal(err)
		}
		hit := make([]byte, 4)
		if _, err := f.ReadAt(hit, Offset(3)+int64(c.at)); err != nil {
			t.Fatal(err)
		}
		for i, b := range c.xor {
			hit[i] ^= b
		}
		if _, err := f.WriteAt(hit, Offset(3)+int64(c.at)); err != nil {
			t.Fatal(err)
		}
		got, err := pf.Read(3)
		if err != nil {
			t.Fatalf("the same damage on disk at bytes %d..%d should pass File.Read too: %v", c.at, c.at+3, err)
		}
		clean := filledPage(3, 'f')
		clean.Seal()
		if bytes.Equal(got, clean) {
			t.Fatal("the damage did not reach the page")
		}
	}
}

func TestAReadThatFailsItsChecksumHandsBackNoPage(t *testing.T) {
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
	p, err := pf.Read(1)
	if !errors.Is(err, ErrChecksum) {
		t.Fatalf("Read of a damaged page gave %v, want ErrChecksum", err)
	}
	if p != nil {
		t.Fatalf("Read handed back %d damaged bytes along with ErrChecksum; a caller that looks at the page first would use them", len(p))
	}
}

func TestRewriteWritesBackExactlyTheBytesItReadsAndNeverReseals(t *testing.T) {
	g := filledWith(0, 700)
	for id := 0; id < 700; id++ {
		p := Page(g.data[id*Size : (id+1)*Size])
		copy(p, filledPage(core.PageID(id), byte(id)))
		p.Seal()
	}
	g.data[5*Size+3000] ^= 0x40
	before := append([]byte(nil), g.data...)
	pf := NewFile(g)
	if err := pf.Rewrite(1, 610); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(g.data, before) {
		t.Fatalf("Rewrite changed the file, first at byte %d", firstDiff(g.data, before))
	}
	if _, err := pf.Read(5); !errors.Is(err, ErrChecksum) {
		t.Fatalf("a damaged page still fails its checksum after a rewrite, got %v", err)
	}
	next := Offset(1)
	for i, w := range g.writes {
		if w.off != next || w.n%Size != 0 || w.n > growPiece*Size {
			t.Fatalf("write %d is %d bytes at %d, want whole pages from %d, at most %d pages", i, w.n, w.off, next, growPiece)
		}
		next += int64(w.n)
	}
	if next != Offset(610) {
		t.Fatalf("the rewrite stopped at byte %d, want %d", next, Offset(610))
	}
	if want := (609 + growPiece - 1) / growPiece; len(g.writes) != want {
		t.Fatalf("609 pages took %d writes, want %d", len(g.writes), want)
	}
}

func TestRewriteOfAnEmptyRangeTouchesNothing(t *testing.T) {
	for _, r := range [][2]uint32{{5, 5}, {9, 3}, {0, 0}} {
		g := filledWith(0xAA, 10)
		if err := NewFile(g).Rewrite(r[0], r[1]); err != nil {
			t.Fatal(err)
		}
		if len(g.writes) != 0 {
			t.Errorf("Rewrite(%d, %d) wrote %v, want nothing", r[0], r[1], g.writes)
		}
	}
}

func TestRewriteStopsAtAShortReadOrAFailedWrite(t *testing.T) {
	g := filledWith(0x11, 4)
	if err := NewFile(g).Rewrite(2, 6); err == nil || len(g.writes) != 0 {
		t.Fatalf("rewriting pages past the end gave %v after %d writes, want an error and no write", err, len(g.writes))
	}
	h := filledWith(0x22, 4)
	if err := NewFile(shortNoError{h}).Rewrite(0, 4); !errors.Is(err, core.ErrShortPage) || len(h.writes) != 0 {
		t.Fatalf("a short read with no error gave %v after %d writes, want ErrShortPage and no write", err, len(h.writes))
	}
	w := &growFile{data: make([]byte, 3*growPiece*Size), failAt: 2}
	if err := NewFile(w).Rewrite(0, 3*growPiece); !errors.Is(err, errGrowWrite) {
		t.Fatalf("a failing second write gave %v, want the write error", err)
	}
	if len(w.writes) != 2 {
		t.Fatalf("Rewrite kept writing after a failure: %d writes", len(w.writes))
	}
}

func TestARewriteAndASyncMakeDurableWhatReadsReturnAfterAFsyncDroppedTheWrite(t *testing.T) {
	disk, pf := memPageFile(t)
	if err := disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	if err := pf.Grow(0, 4); err != nil {
		t.Fatal(err)
	}
	if err := pf.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := pf.Write(filledPage(2, 'k')); err != nil {
		t.Fatal(err)
	}
	disk.FailSyncs("pages.db", 1)
	if err := pf.Sync(); err == nil {
		t.Fatal("the injected fsync failure did not happen")
	}
	if err := pf.Sync(); err != nil {
		t.Fatal(err)
	}
	shown, err := pf.Read(2)
	if err != nil || shown.IsZero() {
		t.Fatalf("the cache must still show the page the failed fsync dropped: %v", err)
	}
	lied, _ := disk.Durable("pages.db")
	if !Page(lied[Offset(2) : Offset(2)+Size]).IsZero() {
		t.Fatal("the retried fsync should have written nothing; that is the lie this test starts from")
	}
	if err := pf.Rewrite(1, 4); err != nil {
		t.Fatal(err)
	}
	if err := pf.Sync(); err != nil {
		t.Fatal(err)
	}
	durable, _ := disk.Durable("pages.db")
	if got := durable[Offset(2) : Offset(2)+Size]; !bytes.Equal(got, shown) {
		t.Fatal("after a rewrite and a sync the disk must hold what reads showed")
	}
}

func firstDiff(a, b []byte) int {
	for i := range a {
		if i >= len(b) || a[i] != b[i] {
			return i
		}
	}
	return len(a)
}
