package hostile

import (
	"bytes"
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func fileBytes(t *testing.T, d *Disk) []byte {
	t.Helper()
	f, err := d.FS.OpenExisting(d.Name)
	if err != nil {
		t.Fatal(err)
	}
	size, err := f.Size()
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, size)
	if n, _ := f.ReadAt(buf, 0); int64(n) != size {
		t.Fatalf("read %d of the file's %d bytes", n, size)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return buf
}

func endInAPartialPage(t *testing.T, d *Disk, tail int) core.PageID {
	t.Helper()
	whole := len(fileBytes(t, d))
	if whole == 0 || whole%page.Size != 0 {
		t.Fatalf("the seeded file is %d bytes, not a whole number of pages", whole)
	}
	last := core.PageID(whole / page.Size)
	f, err := d.FS.OpenExisting(d.Name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{0xAB}, tail), page.Offset(last)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return last
}

func TestAPartialPageAtTheEndOfTheFileIsNotAPageToReadOrDamage(t *testing.T) {
	for _, tail := range []int{1, 7, 512, page.Size - 1} {
		d, id, _ := seeded(t)
		last := endInAPartialPage(t, d, tail)
		before := fileBytes(t, d)
		if len(before) != int(last)*page.Size+tail {
			t.Fatalf("tail %d: the file is %d bytes", tail, len(before))
		}
		p, err := d.Read(last)
		if !errors.Is(err, ErrNoPage) || p != nil {
			t.Fatalf("tail %d: Read of a page the file holds %d bytes of gave a page (%v) and %v", tail, tail, p != nil, err)
		}
		for _, reseal := range []bool{false, true} {
			called := false
			err = d.Damage(last, reseal, func(page.Page) { called = true })
			if !errors.Is(err, ErrNoPage) || called {
				t.Fatalf("tail %d: Damage of a partial page gave %v (edit called: %v)", tail, err, called)
			}
		}
		if after := fileBytes(t, d); !bytes.Equal(after, before) {
			t.Fatalf("tail %d: the refused Damage changed the file from %d to %d bytes", tail, len(before), len(after))
		}
		if _, err := d.Read(last - 1); err != nil {
			t.Fatalf("tail %d: the last whole page no longer reads: %v", tail, err)
		}
		if got, err := d.Read(id); err != nil || got.Verify() != nil {
			t.Fatalf("tail %d: the seeded page no longer reads: %v", tail, err)
		}
	}
}

func TestPatchRefusesAPartialPageWithoutWritingAnything(t *testing.T) {
	d, _, _ := seeded(t)
	last := endInAPartialPage(t, d, 100)
	before := fileBytes(t, d)
	f, err := d.FS.OpenExisting(d.Name)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	if err := Patch(f, last, true, func(page.Page) { called = true }); !errors.Is(err, ErrNoPage) || called {
		t.Fatalf("Patch of a partial page gave %v (edit called: %v)", err, called)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(fileBytes(t, d), before) {
		t.Fatal("the refused Patch changed the file")
	}
}
