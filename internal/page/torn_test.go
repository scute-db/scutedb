package page

import (
	"bytes"
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
)

func tornFixture(t *testing.T, pages int) (*faultfs.FS, *File) {
	t.Helper()
	disk := faultfs.New()
	f, err := disk.Create("data.db")
	if err != nil {
		t.Fatal(err)
	}
	pf := NewFile(f)
	for id := 0; id < pages; id++ {
		p := New(0, KindHeap)
		p.SetID(core.PageID(id))
		copy(p.Data(), bytes.Repeat([]byte{'o'}, Usable))
		if err := pf.Write(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := pf.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	return disk, pf
}

func newVersion(id int) Page {
	p := New(core.PageID(id), KindBTreeLeaf)
	p.SetItemCount(7)
	copy(p.Data(), bytes.Repeat([]byte{'n'}, Usable))
	return p
}

func reread(t *testing.T, disk *faultfs.FS, id int) Page {
	t.Helper()
	f, err := disk.OpenExisting("data.db")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	p, err := NewFile(f).Read(core.PageID(id))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func rereadRaw(t *testing.T, disk *faultfs.FS, id int) (Page, error) {
	t.Helper()
	f, err := disk.OpenExisting("data.db")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	raw, err := NewFile(f).ReadRaw(core.PageID(id))
	if err != nil {
		t.Fatal(err)
	}
	_, checked := NewFile(f).Read(core.PageID(id))
	return raw, checked
}

func sealed(p Page) Page {
	img := append(Page(nil), p...)
	img.Seal()
	return img
}

func TestAPowerCutCanTearAPageWriteSoSomeSectorsAreNewAndSomeOld(t *testing.T) {
	const sectors = Size / faultfs.SectorSize
	for k := 0; k <= sectors; k++ {
		disk, pf := tornFixture(t, 2)
		old, err := pf.Read(1)
		if err != nil {
			t.Fatal(err)
		}
		fresh := newVersion(1)
		if err := pf.Write(fresh); err != nil {
			t.Fatal(err)
		}
		keep := k
		disk.Crash(faultfs.CrashPlan{
			Keep: func(string, int) bool { return true },
			Tear: func(string, int) int { return keep },
		})
		got, checked := rereadRaw(t, disk, 1)
		cut := k * faultfs.SectorSize
		onDisk := sealed(fresh)
		if !bytes.Equal(got[:cut], onDisk[:cut]) || !bytes.Equal(got[cut:], old[cut:]) {
			t.Fatalf("torn to %d sectors: want bytes 0..%d from the new page and %d..%d from the old one", k, cut, cut, Size)
		}
		if torn := k > 0 && k < sectors; torn != errors.Is(checked, ErrChecksum) {
			t.Fatalf("torn to %d sectors: the checked read gave %v; it must fail with ErrChecksum exactly when the page is torn", k, checked)
		}
		if k > 0 && k < sectors {
			if got.Kind() != KindBTreeLeaf || got.ItemCount() != 7 {
				t.Fatalf("torn to %d sectors: the header should already say leaf with 7 items, got %v with %d", k, got.Kind(), got.ItemCount())
			}
			if got[Size-1] != 'o' {
				t.Fatalf("torn to %d sectors: the tail should still hold the old bytes", k)
			}
		}
	}
}

func TestATornPageLooksWholeToTheHeaderWhichIsWhyPagesNeedAChecksum(t *testing.T) {
	disk, pf := tornFixture(t, 3)
	if err := pf.Write(newVersion(1)); err != nil {
		t.Fatal(err)
	}
	if err := pf.Write(newVersion(2)); err != nil {
		t.Fatal(err)
	}
	disk.Crash(faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(_ string, op int) int {
			if op == 0 {
				return 1
			}
			return Size / faultfs.SectorSize
		},
	})
	torn, checked := rereadRaw(t, disk, 1)
	whole := reread(t, disk, 2)
	if torn.ID() != 1 || !bytes.Equal(torn[4:ChecksumOffset], whole[4:ChecksumOffset]) {
		t.Fatalf("the torn page's header % x should match a whole new page's header % x apart from the id and checksum", torn[:HeaderSize], whole[:HeaderSize])
	}
	if !errors.Is(checked, ErrChecksum) {
		t.Fatalf("the checked read of the torn page gave %v, want ErrChecksum", checked)
	}
	newBytes := bytes.Count(torn.Data(), []byte{'n'})
	oldBytes := bytes.Count(torn.Data(), []byte{'o'})
	if newBytes != faultfs.SectorSize-HeaderSize || oldBytes != Size-faultfs.SectorSize {
		t.Fatalf("torn page data holds %d new and %d old bytes, want %d and %d", newBytes, oldBytes, faultfs.SectorSize-HeaderSize, Size-faultfs.SectorSize)
	}
	if !bytes.Equal(whole, sealed(newVersion(2))) {
		t.Fatal("the page that was not torn should be wholly new")
	}
	if p := reread(t, disk, 0); p.Kind() != KindHeap {
		t.Fatalf("page 0 was never rewritten but reads as %v", p.Kind())
	}
}

func TestAnUnsyncedPageSurvivesAKillButNotAPowerCut(t *testing.T) {
	for _, power := range []bool{false, true} {
		disk, pf := tornFixture(t, 1)
		if err := pf.Write(newVersion(0)); err != nil {
			t.Fatal(err)
		}
		if power {
			disk.Crash(faultfs.KeepNone())
		} else {
			disk.Restart()
		}
		got := reread(t, disk, 0)
		wantNew := !power
		if isNew := got.Kind() == KindBTreeLeaf; isNew != wantNew {
			t.Errorf("%s: page is new = %v, want %v", map[bool]string{false: "kill -9", true: "power cut"}[power], isNew, wantNew)
		}
	}
}

func TestAPowerCutDuringGrowLeavesTheFileShorterThanTheCacheSaid(t *testing.T) {
	disk, pf := tornFixture(t, 1)
	if err := pf.Grow(1, 5); err != nil {
		t.Fatal(err)
	}
	if n, err := pf.PageCount(); err != nil || n != 5 {
		t.Fatalf("PageCount before the crash = %d, %v; want 5", n, err)
	}
	disk.Crash(faultfs.KeepNone())
	f, err := disk.OpenExisting("data.db")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if n, err := NewFile(f).PageCount(); err != nil || n != 1 {
		t.Fatalf("PageCount after the crash = %d, %v; want 1, the synced size", n, err)
	}
	if _, err := NewFile(f).Read(3); err == nil {
		t.Fatal("reading page 3 past the durable end gave no error")
	}
}
