package page

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
)

const tornModelPages = 5

type tornModel struct {
	t       testing.TB
	disk    *faultfs.FS
	pf      *File
	durable [tornModelPages]Page
	pending [tornModelPages][]Page
	version uint32
	caught  int
	crashes int
}

func newTornModel(t testing.TB) *tornModel {
	m := &tornModel{t: t, disk: faultfs.New()}
	f, err := m.disk.Create("pages.db")
	if err != nil {
		t.Fatal(err)
	}
	m.pf = NewFile(f)
	if err := m.pf.Grow(0, tornModelPages); err != nil {
		t.Fatal(err)
	}
	if err := m.pf.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := m.disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	for i := range m.durable {
		m.durable[i] = make(Page, Size)
	}
	return m
}

func (m *tornModel) reopen() {
	f, err := m.disk.OpenExisting("pages.db")
	if err != nil {
		m.t.Fatal(err)
	}
	m.pf = NewFile(f)
}

func (m *tornModel) write(id int) {
	m.version++
	p := New(core.PageID(id), KindBTreeLeaf)
	for at := HeaderSize; at+4 <= Size; at += 256 {
		binary.BigEndian.PutUint32(p[at:], m.version)
	}
	if err := m.pf.Write(p); err != nil {
		m.t.Fatal(err)
	}
	sealedCopy := append(Page(nil), p...)
	sealedCopy.Seal()
	m.pending[id] = append(m.pending[id], sealedCopy)
}

func (m *tornModel) sync() {
	if err := m.pf.Sync(); err != nil {
		m.t.Fatal(err)
	}
	for i := range m.pending {
		if n := len(m.pending[i]); n > 0 {
			m.durable[i] = m.pending[i][n-1]
			m.pending[i] = nil
		}
	}
}

func (m *tornModel) restart() {
	m.disk.Restart()
	m.reopen()
	for i := range m.pending {
		want := m.durable[i]
		if n := len(m.pending[i]); n > 0 {
			want = m.pending[i][n-1]
		}
		got, err := m.pf.Read(core.PageID(i))
		if err != nil && !(want.Verify() != nil && errors.Is(err, ErrChecksum)) {
			m.t.Fatalf("after a kill, page %d fails to read: %v", i, err)
		}
		if err == nil && !bytes.Equal(got, want) {
			m.t.Fatalf("after a kill, page %d is not the last version written to it", i)
		}
	}
}

func (m *tornModel) crash(plan faultfs.CrashPlan) {
	m.disk.Crash(plan)
	m.crashes++
	m.reopen()
	for i := range m.pending {
		raw, err := m.pf.ReadRaw(core.PageID(i))
		if err != nil {
			m.t.Fatalf("page %d cannot be read raw after a crash: %v", i, err)
		}
		_, checked := m.pf.Read(core.PageID(i))
		if len(m.pending[i]) == 0 {
			if !bytes.Equal(raw, m.durable[i]) {
				m.t.Fatalf("page %d had nothing pending, yet the crash changed it", i)
			}
		} else if checked == nil {
			whole := bytes.Equal(raw, m.durable[i])
			for _, v := range m.pending[i] {
				whole = whole || bytes.Equal(raw, v)
			}
			if !whole {
				m.t.Fatalf("page %d passes its checksum but is no version ever written to it: a torn page slipped through", i)
			}
		} else if errors.Is(checked, ErrChecksum) {
			if !bytes.Equal(raw, m.durable[i]) {
				m.caught++
			}
		} else {
			m.t.Fatalf("page %d: %v", i, checked)
		}
		if (checked == nil) != (raw.Verify() == nil) {
			m.t.Fatalf("page %d: Read and Verify disagree", i)
		}
		m.durable[i] = raw
		m.pending[i] = nil
	}
}

func (m *tornModel) step(op, arg int) {
	switch op % 8 {
	case 0, 1, 2, 3:
		m.write(arg % tornModelPages)
	case 4:
		m.sync()
	case 5:
		m.restart()
	case 6:
		m.crash(faultfs.RandomPlan(int64(arg)))
	case 7:
		keep := arg % 3
		m.crash(faultfs.CrashPlan{
			Keep: func(string, int) bool { return keep != 0 },
			Tear: func(_ string, op int) int { return (op + arg) % 9 },
		})
	}
}

func TestPowerCutsNeverLeaveATornPageThatPassesItsChecksum(t *testing.T) {
	caught, crashes := 0, 0
	for seed := int64(1); seed <= 120; seed++ {
		rng := rand.New(rand.NewSource(seed))
		m := newTornModel(t)
		for i := 0; i < 300; i++ {
			m.step(rng.Intn(8), rng.Int())
		}
		caught += m.caught
		crashes += m.crashes
	}
	if caught < 100 {
		t.Fatalf("only %d torn pages were caught in %d crashes; the test is not tearing pages", caught, crashes)
	}
	t.Logf("%d crashes, %d torn pages caught by their checksum, none slipped through", crashes, caught)
}

func FuzzTornPagesNeverPassTheirChecksum(f *testing.F) {
	f.Add([]byte{0, 1, 4, 0, 0, 2, 6, 9})
	f.Add([]byte{0, 0, 0, 0, 7, 1})
	f.Add([]byte{1, 2, 3, 0, 5, 0, 1, 7, 2, 4, 6, 3})
	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 400 {
			ops = ops[:400]
		}
		m := newTornModel(t)
		for i := 0; i+1 < len(ops); i += 2 {
			m.step(int(ops[i]), int(ops[i+1]))
		}
		m.crash(faultfs.RandomPlan(int64(len(ops))))
	})
}

func FuzzVerifyNeverPanicsAndCatchesEverySingleBitFlip(f *testing.F) {
	f.Add([]byte("seed"), uint16(0), uint8(0))
	f.Add(make([]byte, Size), uint16(13), uint8(7))
	f.Add(bytes.Repeat([]byte{0xFF}, Size+3), uint16(4095), uint8(3))
	f.Fuzz(func(t *testing.T, data []byte, at uint16, bit uint8) {
		_ = Page(data).Verify()
		p := make(Page, Size)
		copy(p, data)
		stored, sum := p.Checksum(), p.Sum()
		if got := p.Verify() == nil; got != (stored == sum || p.IsZero()) {
			t.Fatalf("Verify = %v for stored %08X, sum %08X, zero %v", got, stored, sum, p.IsZero())
		}
		p.Seal()
		if err := p.Verify(); err != nil {
			t.Fatalf("a sealed page fails Verify: %v", err)
		}
		p[int(at)%Size] ^= 1 << (bit % 8)
		if err := p.Verify(); err == nil && !p.IsZero() {
			t.Fatalf("flipping bit %d of byte %d went unnoticed", bit%8, int(at)%Size)
		}
	})
}
