package db

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

type stuckFree struct {
	bufpool.Source
	stuck atomic.Bool
}

func (s *stuckFree) Free(id core.PageID) error {
	if s.stuck.Load() {
		return errInjected
	}
	return s.Source.Free(id)
}

func (s *stuckFree) FreeAt(id core.PageID, lsn uint64) error {
	if s.stuck.Load() {
		return errInjected
	}
	if at, ok := s.Source.(interface {
		FreeAt(core.PageID, uint64) error
	}); ok {
		return at.FreeAt(id, lsn)
	}
	return s.Source.Free(id)
}

func (s *stuckFree) CanFree(id core.PageID) error {
	if c, ok := s.Source.(interface{ CanFree(core.PageID) error }); ok {
		return c.CanFree(id)
	}
	return nil
}

func flipByteOnDisk(t *testing.T, path string, id core.PageID) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	at := int64(id)*page.Size + page.Size/2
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
}

func TestValidateReportsAFreeListPageWhoseBytesOnDiskNoLongerMatchItsChecksum(t *testing.T) {
	e := newEnv(t, 256)
	d := e.create(t)
	fill(t, mustCreate(t, d, "keep"), 0, 50, 0)
	fill(t, mustCreate(t, d, "gone"), 0, 300, 30)
	if err := d.DropTable("gone"); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	lists := d.store.ListPages()
	if len(lists) == 0 {
		t.Fatal("dropping a table left no free-list page in the file")
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("Validate of a healthy database: %v", err)
	}
	flipByteOnDisk(t, e.path, lists[0])
	err := d.Validate()
	if !errors.Is(err, pagestore.ErrCorrupt) {
		t.Fatalf("Validate with one flipped byte in free-list page %d on disk returned %v, want the page store's corruption error", lists[0], err)
	}
	if err := d.s.Discard(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateReportsAMetaPageOnDiskThatDiffersFromTheLastCheckpoint(t *testing.T) {
	e := newEnv(t, 256)
	d := e.create(t)
	fill(t, mustCreate(t, d, "users"), 0, 50, 0)
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("Validate of a healthy database: %v", err)
	}
	flipByteOnDisk(t, e.path, 0)
	if err := d.Validate(); !errors.Is(err, pagestore.ErrCorrupt) {
		t.Fatalf("Validate with one flipped byte in the meta page on disk returned %v, want the page store's corruption error", err)
	}
	if err := d.s.Discard(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateReportsDamageInATableThatIsNotTheFirstOne(t *testing.T) {
	for _, broken := range []string{"first", "second", "third"} {
		e := newEnv(t, 256)
		d := e.create(t)
		for _, name := range []string{"first", "second", "third"} {
			fill(t, mustCreate(t, d, name), 0, 30, 0)
		}
		if err := d.Validate(); err != nil {
			t.Fatalf("Validate of a healthy database: %v", err)
		}
		def, err := d.Lookup(broken)
		if err != nil {
			t.Fatal(err)
		}
		scribbleOver(t, d, def.Primary().Root)
		err = d.Validate()
		if err == nil || !strings.Contains(err.Error(), `index "primary" of "`+broken+`"`) {
			t.Fatalf("Validate with the primary index of table %q damaged returned %v", broken, err)
		}
		if err := d.s.Discard(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCheckCountsPagesOfADroppedTableThatCouldNotBeFreedAsOwnedUntilTheyAreFreed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orphans.db")
	var src *stuckFree
	opts := Options{Frames: 256, source: func(s bufpool.Source) bufpool.Source {
		src = &stuckFree{Source: s}
		return src
	}}
	d, err := CreateWith(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	fill(t, mustCreate(t, d, "keep"), 0, 50, 0)
	gone := mustCreate(t, d, "gone")
	fill(t, gone, 0, 300, 30)
	pages, err := gone.Pages()
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) < 3 {
		t.Fatalf("table gone has only %d pages", len(pages))
	}
	mustCheck(t, d)
	src.stuck.Store(true)
	err = d.DropTable("gone")
	if !errors.Is(err, errInjected) {
		t.Fatalf("DropTable with every free failing returned %v, want the injected failure", err)
	}
	if names := d.Tables(); len(names) != 1 || names[0] != "keep" {
		t.Fatalf("tables after the drop are %v, want only keep", names)
	}
	if free := d.store.FreePages(); len(free) != 0 {
		t.Fatalf("%d pages are free although every free failed", len(free))
	}
	if err := d.Check(); err != nil {
		t.Fatalf("Check with the %d pages of the dropped table still waiting to be freed returned %v, want nil", len(pages), err)
	}
	src.stuck.Store(false)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	back, err := OpenWith(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	mustCheck(t, back)
	if names := back.Tables(); len(names) != 1 || names[0] != "keep" {
		t.Fatalf("tables after reopening are %v, want only keep", names)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckSaysHowManyPagesLeakedAndNamesTheLowestOne(t *testing.T) {
	e := newEnv(t, 256)
	d := e.create(t)
	fill(t, mustCreate(t, d, "users"), 0, 50, 0)
	mustCheck(t, d)
	m := d.Pool().Begin()
	var lost []core.PageID
	for i := 0; i < 3; i++ {
		id, err := m.Alloc(3)
		if err != nil {
			t.Fatal(err)
		}
		lost = append(lost, id)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	lowest := lost[0]
	for _, id := range lost {
		if id < lowest {
			lowest = id
		}
	}
	err := d.Check()
	if !errors.Is(err, ErrLeaked) {
		t.Fatalf("Check with pages %v allocated and owned by nothing returned %v, want ErrLeaked", lost, err)
	}
	want := "3 pages, the first is page " + pageText(lowest) + " ("
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("Check with pages %v leaked says %q, want it to contain %q", lost, err, want)
	}
	if err := d.s.Discard(); err != nil {
		t.Fatal(err)
	}
}

func pageText(id core.PageID) string {
	if id == 0 {
		return "0"
	}
	var b []byte
	for ; id > 0; id /= 10 {
		b = append([]byte{byte('0' + id%10)}, b...)
	}
	return string(b)
}

func TestOwnerCheckReportsAPageOwnedTwiceEvenWhenItIsTheLowestOwnedPage(t *testing.T) {
	for _, c := range []struct {
		owned, alloc []core.PageID
		page         string
	}{
		{[]core.PageID{2, 2}, []core.PageID{1, 2}, "page 2 "},
		{[]core.PageID{1, 1}, []core.PageID{1}, "page 1 "},
		{[]core.PageID{4, 1, 3, 1}, []core.PageID{1, 2, 3, 4}, "page 1 "},
	} {
		err := checkOwners(append([]core.PageID(nil), c.owned...), c.alloc)
		if !errors.Is(err, ErrMismatch) || errors.Is(err, ErrLeaked) {
			t.Fatalf("owners %v over allocated %v returned %v, want ErrMismatch and not a leak", c.owned, c.alloc, err)
		}
		if !strings.Contains(err.Error(), c.page+"belongs to two structures") {
			t.Fatalf("owners %v over allocated %v returned %q, want it to say that %sbelongs to two structures", c.owned, c.alloc, err, c.page)
		}
	}
}

func TestOwnerCheckReportsLeakedPagesThatComeBeforeTheFirstOwnedPage(t *testing.T) {
	err := checkOwners([]core.PageID{3}, []core.PageID{1, 2, 3})
	if !errors.Is(err, ErrLeaked) {
		t.Fatalf("pages 1 and 2 allocated below the only owned page 3 returned %v, want ErrLeaked", err)
	}
	if !strings.Contains(err.Error(), "2 pages, the first is page 1 ") {
		t.Fatalf("pages 1 and 2 leaked below the only owned page 3 returned %q, want 2 pages and page 1 named", err)
	}
	err = checkOwners(nil, []core.PageID{5, 6})
	if !errors.Is(err, ErrLeaked) || !strings.Contains(err.Error(), "2 pages, the first is page 5 ") {
		t.Fatalf("two allocated pages and no owner at all returned %v, want ErrLeaked naming 2 pages and page 5", err)
	}
	err = checkOwners([]core.PageID{2, 4}, []core.PageID{1, 2, 3, 4})
	if !errors.Is(err, ErrLeaked) || !strings.Contains(err.Error(), "2 pages, the first is page 1 ") {
		t.Fatalf("leaks at pages 1 and 3 returned %v, want ErrLeaked naming 2 pages and page 1", err)
	}
}
