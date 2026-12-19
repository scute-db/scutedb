package hostile

import (
	"bytes"
	"errors"
	"io/fs"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

func seeded(t *testing.T) (*Disk, core.PageID, page.Page) {
	t.Helper()
	d := New()
	s, err := d.Create()
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.Allocate(page.KindHeap)
	if err != nil {
		t.Fatal(err)
	}
	copy(p[page.HeaderSize:], "a row the checkpoint holds")
	if err := s.Write(p); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRoot(p.ID()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return d, p.ID(), p
}

func TestAFlipWithoutAResealIsCaughtByTheChecksumAndWithOneReachesTheReader(t *testing.T) {
	d, id, clean := seeded(t)
	onDisk, err := d.Read(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := onDisk.Verify(); err != nil || !bytes.Equal(onDisk[page.HeaderSize:], clean[page.HeaderSize:]) {
		t.Fatalf("Read gave a page that differs from the one written: %v", err)
	}
	if err := d.Damage(id, false, Xor(page.HeaderSize+2, 0xFF)); err != nil {
		t.Fatal(err)
	}
	s, err := d.Open()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(id); !errors.Is(err, page.ErrChecksum) || !errors.Is(err, pagestore.ErrCorrupt) {
		t.Fatalf("a flipped byte under the old checksum read back with %v", err)
	}
	if err := s.Discard(); err != nil {
		t.Fatal(err)
	}
	if err := d.Damage(id, true, Xor(page.HeaderSize+3, 0x01)); err != nil {
		t.Fatal(err)
	}
	s, err = d.Open()
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Read(id)
	if err != nil {
		t.Fatalf("a resealed page still fails its checksum: %v", err)
	}
	want := append(page.Page(nil), clean...)
	want[page.HeaderSize+2] ^= 0xFF
	want[page.HeaderSize+3] ^= 0x01
	if !bytes.Equal(got[page.HeaderSize:], want[page.HeaderSize:]) {
		t.Fatal("the resealed page does not hold exactly the two flips")
	}
	if got.Checksum() == onDisk.Checksum() || got.Checksum() != got.Sum() {
		t.Fatalf("the reseal left checksum %08X, the bytes sum to %08X, the clean page had %08X", got.Checksum(), got.Sum(), onDisk.Checksum())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestXorStaysInsideThePageAndTouchesOnlyTheBytesItNames(t *testing.T) {
	p := make(page.Page, page.Size)
	Xor(page.Size-2, 1, 2, 4, 8)(p)
	Xor(-1, 0x10, 0x20)(p)
	Xor(100)(p)
	for i, b := range p {
		want := map[int]byte{0: 0x20, page.Size - 2: 1, page.Size - 1: 2}[i]
		if b != want {
			t.Fatalf("byte %d is %02X, want %02X", i, b, want)
		}
	}
}

func TestReplaceSwapsEveryByteButKeepsTheChecksumThatWasOnDisk(t *testing.T) {
	d, id, _ := seeded(t)
	before, err := d.Read(id)
	if err != nil {
		t.Fatal(err)
	}
	img := page.New(id, page.KindBTreeLeaf)
	copy(img[page.HeaderSize:], "something else entirely")
	img.SetChecksum(0xDEADBEEF)
	if err := d.Damage(id, false, Replace(img)); err != nil {
		t.Fatal(err)
	}
	after, err := d.Read(id)
	if err != nil {
		t.Fatal(err)
	}
	if after.Checksum() != before.Checksum() {
		t.Fatalf("Replace changed the stored checksum from %08X to %08X", before.Checksum(), after.Checksum())
	}
	img.SetChecksum(before.Checksum())
	if !bytes.Equal(after, img) {
		t.Fatal("Replace did not install the image")
	}
	if after.Verify() == nil {
		t.Fatal("a replaced page under the old checksum still verifies")
	}
	if err := d.Damage(id, true, Replace(img)); err != nil {
		t.Fatal(err)
	}
	if after, err = d.Read(id); err != nil || after.Verify() != nil || after.Kind() != page.KindBTreeLeaf {
		t.Fatalf("a replaced and resealed page: %v, verify %v", err, after.Verify())
	}
}

func TestDamageOfAPageTheFileDoesNotHoldFailsAndChangesNothing(t *testing.T) {
	d, _, _ := seeded(t)
	called := false
	err := d.Damage(4000, true, func(page.Page) { called = true })
	if !errors.Is(err, ErrNoPage) || called {
		t.Fatalf("damage past the end of the file gave %v (edit called: %v)", err, called)
	}
	if _, err := d.Read(4000); !errors.Is(err, ErrNoPage) {
		t.Fatalf("read past the end of the file gave %v", err)
	}
}

func TestEveryCallReportsAMissingOrUnusableFile(t *testing.T) {
	d := New()
	if _, err := d.Open(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open with no file: %v", err)
	}
	if _, err := d.Read(1); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Read with no file: %v", err)
	}
	if err := d.Damage(1, true, Xor(0, 1)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Damage with no file: %v", err)
	}
	bad := &Disk{FS: faultfs.New(), Name: ""}
	if _, err := bad.Create(); !errors.Is(err, faultfs.ErrInvalid) {
		t.Fatalf("Create with an empty name: %v", err)
	}
	f, err := d.FS.Create(d.Name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte("junk"), 2048), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(); err == nil {
		t.Fatal("Create over a file of junk succeeded")
	}
	if _, err := d.Open(); !errors.Is(err, pagestore.ErrNotScuteDB) {
		t.Fatalf("Open of a file of junk: %v", err)
	}
}

func TestPatchPassesOnAWriteThatFails(t *testing.T) {
	d, id, _ := seeded(t)
	f, err := d.FS.OpenExisting(d.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := Patch(readOnly{f}, id, true, Xor(40, 1)); !errors.Is(err, errReadOnly) {
		t.Fatalf("Patch over a file that refuses writes gave %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := d.Read(id)
	if err != nil || p.Verify() != nil {
		t.Fatalf("the refused patch changed the page: %v", err)
	}
}

func TestACreatedStoreAndItsNameSurviveAPowerCut(t *testing.T) {
	d, id, clean := seeded(t)
	d.FS.Crash(faultfs.KeepNone())
	s, err := d.Open()
	if err != nil {
		t.Fatalf("after a power cut the file made by Create is gone: %v", err)
	}
	p, err := s.Read(id)
	if err != nil || !bytes.Equal(p[page.HeaderSize:], clean[page.HeaderSize:]) || s.Root() != id {
		t.Fatalf("the closed store did not survive the power cut: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
