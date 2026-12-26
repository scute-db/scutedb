package db

import (
	"errors"
	"os"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func TestValidateReportsAPageWhoseBytesOnDiskNoLongerMatchItsChecksum(t *testing.T) {
	e := newEnv(t, 256)
	d := e.create(t)
	tb := mustCreate(t, d, "users")
	fill(t, tb, 0, 200, 20)
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("Validate of a healthy database: %v", err)
	}
	def, err := d.Lookup("users")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(e.path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	at := int64(def.HeapHead)*page.Size + page.Size/2
	one := make([]byte, 1)
	if _, err := f.ReadAt(one, at); err != nil {
		t.Fatal(err)
	}
	one[0] ^= 0x5A
	if _, err := f.WriteAt(one, at); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	err = d.Validate()
	if !errors.Is(err, core.ErrCorrupt) {
		t.Fatalf("Validate with one flipped byte in page %d on disk returned %v, want a corruption error", def.HeapHead, err)
	}
	if !errors.Is(err, page.ErrChecksum) {
		t.Fatalf("Validate with one flipped byte in page %d on disk returned %v, want a checksum error", def.HeapHead, err)
	}
	if err := d.s.Discard(); err != nil {
		t.Fatal(err)
	}
}
