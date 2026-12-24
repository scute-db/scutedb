package pagestore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func openHostile(t *testing.T, img []byte) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "data.db")
	if err := os.WriteFile(path, img, 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return s, path
}

func TestVerifyPagesReadsEveryPageInUseAndNamesTheOneWhoseChecksumIsWrong(t *testing.T) {
	rich, sh := hostileStoreFile(t, true)
	if len(sh.free) == 0 || len(sh.others()) < 2 {
		t.Fatalf("the fixture has %d free pages and %d pages in use, the test needs some of each", len(sh.free), len(sh.inUse))
	}
	s, _ := openHostile(t, rich)
	if err := s.VerifyPages(); err != nil {
		t.Fatalf("VerifyPages of an undamaged file: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyPages(); !errors.Is(err, ErrClosed) {
		t.Fatalf("VerifyPages of a closed store gave %v", err)
	}
	for _, victim := range []core.PageID{sh.root, sh.others()[0], sh.inUse[len(sh.inUse)-1]} {
		img := append([]byte(nil), rich...)
		hostileView(img, victim)[page.Size/2] ^= 0x5A
		s, _ := openHostile(t, img)
		if err := s.Verify(); err != nil {
			t.Fatalf("Verify checks structure, not data pages: %v", err)
		}
		err := s.VerifyPages()
		if !errors.Is(err, ErrCorrupt) || !errors.Is(err, page.ErrChecksum) {
			t.Fatalf("VerifyPages with one flipped byte in page %d gave %v, want ErrCorrupt and page.ErrChecksum", victim, err)
		}
		if want := fmt.Sprintf("page %d on disk", victim); !strings.Contains(err.Error(), want) {
			t.Fatalf("VerifyPages with one flipped byte in page %d does not name it: %v", victim, err)
		}
		s.Discard()
	}
}

func TestVerifyPagesSkipsPagesThatHoldNoData(t *testing.T) {
	rich, sh := hostileStoreFile(t, true)
	img := append([]byte(nil), rich...)
	for _, id := range sh.free {
		hostileView(img, id)[page.Size/2] ^= 0x5A
	}
	s, path := openHostile(t, img)
	defer s.Discard()
	if err := s.VerifyPages(); err != nil {
		t.Fatalf("VerifyPages with damage only in the %d free pages: %v", len(sh.free), err)
	}
	victim := sh.others()[0]
	if err := s.Free(victim); err != nil {
		t.Fatal(err)
	}
	raw, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	one := make([]byte, 1)
	at := page.Offset(victim) + page.Size/2
	if _, err := raw.ReadAt(one, at); err != nil {
		t.Fatal(err)
	}
	one[0] ^= 0x5A
	if _, err := raw.WriteAt(one, at); err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyPages(); err != nil {
		t.Fatalf("VerifyPages with damage in page %d, freed and waiting for a checkpoint: %v", victim, err)
	}
}
