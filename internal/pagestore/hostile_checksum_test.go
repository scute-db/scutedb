package pagestore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func hostileV1Meta(img []byte) {
	m := page.Page(img[:page.Size])
	m.SetFreeStart(page.HeaderSize + 40)
	binary.BigEndian.PutUint32(img[offVersion:], 1)
	copy(img[offRedoLSN:offCkptLSN+8], make([]byte, 16))
	m.SetChecksum(0)
}

func hostileChecksumCases() []hostileCase {
	sum := []error{page.ErrChecksum}
	at := func(off int, b byte) func([]byte, hostileShape) []byte {
		return func(img []byte, _ hostileShape) []byte { img[off] ^= b; return img }
	}
	onList := func(off int, b byte) func([]byte, hostileShape) []byte {
		return func(img []byte, sh hostileShape) []byte { img[sh.listAt(0)+off] ^= b; return img }
	}
	return []hostileCase{
		{"the meta page's checksum has one bit flipped", true, sum, at(page.ChecksumOffset+3, 0x01)},
		{"the meta page's checksum is zeroed", true, sum,
			func(img []byte, _ hostileShape) []byte { copy(img[page.ChecksumOffset:], make([]byte, 4)); return img }},
		{"a byte past the meta fields is set", true, sum, at(1000, 0x40)},
		{"the last byte of the meta page is set", true, sum, at(page.Size-1, 0x80)},
		{"the root changes and the page is not resealed", true, sum, at(offRoot+3, 0x01)},
		{"the free count changes and the page is not resealed", true, sum, at(offFreeCount+3, 0x01)},
		{"the checkpoint generation changes and the page is not resealed", true, sum, at(offCheckpoint+3, 0x02)},
		{"the redo LSN changes and the page is not resealed", true, sum, at(offRedoLSN, 0x10)},
		{"the checkpoint LSN changes and the page is not resealed", true, sum, at(offCkptLSN+7, 0x01)},
		{"a free-list entry changes and the page is not resealed", true, sum, onList(FreeListHeader+3, 0x01)},
		{"the free-list page's checksum is flipped", true, sum, onList(page.ChecksumOffset, 0x80)},
		{"the free-list page's last byte is set", true, sum, onList(page.Size-1, 0x01)},
		{"the free-list page's kind changes and the page is not resealed", true, sum, onList(4, 0x07)},
		{"a fresh store's meta page has a stray byte", false, sum, at(2048, 0x01)},
		{"the version is one newer and the page is not resealed", true, []error{ErrBadVersion},
			func(img []byte, _ hostileShape) []byte { hostilePut(img, offVersion, Version+1); return img }},
		{"the page size is 8192 and the page is not resealed", true, []error{ErrBadPageSize},
			func(img []byte, _ hostileShape) []byte { hostilePut(img, offPageSize, 8192); return img }},
		{"the magic changes and the page is not resealed", true, []error{ErrNotScuteDB}, at(offMagic+2, 0x20)},
		{"the meta page is a version-1 meta page with no checksum", true, []error{ErrBadVersion},
			func(img []byte, _ hostileShape) []byte { hostileV1Meta(img); return img }},
		{"every page is a version-1 page with no checksum", true, []error{ErrBadVersion},
			func(img []byte, _ hostileShape) []byte {
				hostileV1Meta(img)
				for off := page.Size; off+page.Size <= len(img); off += page.Size {
					page.Page(img[off : off+page.Size]).SetChecksum(0)
				}
				return img
			}},
		{"a fresh store is a version-1 store", false, []error{ErrBadVersion},
			func(img []byte, _ hostileShape) []byte { hostileV1Meta(img); return img }},
	}
}

func TestOpenRejectsEveryUnsealedRewriteByItsChecksumAfterIdentityAndVersion(t *testing.T) {
	rich, richShape := hostileStoreFile(t, true)
	bare, bareShape := hostileStoreFile(t, false)
	dir := t.TempDir()
	for i, c := range hostileChecksumCases() {
		c, path := c, filepath.Join(dir, fmt.Sprintf("sum%03d.db", i))
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			src, sh := bare, bareShape
			if c.rich {
				src, sh = rich, richShape
			}
			img := c.mutate(append([]byte(nil), src...), sh)
			if bytes.Equal(img, src) {
				t.Fatal("the mutation changed nothing, so the case tests nothing")
			}
			hostileExpectRejected(t, path, img, c.want, false)
			if hostileIsAny(c.want[0], page.ErrChecksum) {
				_, err := Open(path)
				if !errors.Is(err, ErrCorrupt) || !errors.Is(err, page.ErrChecksum) {
					t.Fatalf("a checksum failure must be both ErrCorrupt and page.ErrChecksum, got %v", err)
				}
			}
		})
	}
}

func TestADamagedDataPageOpensButFailsItsReadAndNothingElse(t *testing.T) {
	rich, sh := hostileStoreFile(t, true)
	others := sh.others()
	victim := others[0]
	for _, c := range []struct {
		name string
		edit func(p page.Page)
	}{
		{"one payload bit flipped", func(p page.Page) { p[page.HeaderSize+9] ^= 0x04 }},
		{"the last three sectors zeroed, as a torn write over an empty page leaves them", func(p page.Page) {
			copy(p[page.Size-3*512:], make([]byte, 3*512))
			p[page.Size-1] = 1
		}},
		{"the checksum zeroed", func(p page.Page) { p.SetChecksum(0) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			img := append([]byte(nil), rich...)
			c.edit(hostileView(img, victim))
			path := filepath.Join(t.TempDir(), "data.db")
			if err := os.WriteFile(path, img, 0o644); err != nil {
				t.Fatal(err)
			}
			s, err := Open(path)
			if err != nil {
				t.Fatalf("Open reads only its own pages, so a damaged data page must not stop it: %v", err)
			}
			defer s.Close()
			if err := s.Verify(); err != nil {
				t.Fatalf("Verify checks structure, not data pages: %v", err)
			}
			if _, err := s.Read(victim); !errors.Is(err, ErrCorrupt) || !errors.Is(err, page.ErrChecksum) {
				t.Fatalf("Read of the damaged page %d gave %v, want ErrCorrupt and page.ErrChecksum", victim, err)
			}
			for _, id := range []core.PageID{sh.root, others[1]} {
				if _, err := s.Read(id); err != nil {
					t.Fatalf("an undamaged page %d fails: %v", id, err)
				}
			}
		})
	}
}

func TestAnInUsePageWipedToZerosReadsAsAValidEmptyPage(t *testing.T) {
	rich, sh := hostileStoreFile(t, true)
	victim := sh.others()[0]
	img := append([]byte(nil), rich...)
	copy(hostileView(img, victim), make([]byte, page.Size))
	path := filepath.Join(t.TempDir(), "zero.db")
	if err := os.WriteFile(path, img, 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p, err := s.Read(victim)
	if err != nil {
		t.Fatalf("an all-zero page counts as never written, so it must read without error: %v", err)
	}
	if !p.IsZero() {
		t.Fatal("the wiped page does not read back as zeros")
	}
}
