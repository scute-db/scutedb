package db

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/table"
)

func TestAPageFreedLateByCloseIsFreeAfterARestartThatOnlyHasTheLog(t *testing.T) {
	k := newDisk(2048)
	d := k.seeded(t, 50)
	pages, err := mustTable(t, d, "users").IndexPages("by_code")
	if err != nil || len(pages) == 0 {
		t.Fatalf("IndexPages(by_code) returned %v, %v", pages, err)
	}
	held, err := d.Pool().Fetch(pages[0])
	if err != nil {
		t.Fatal(err)
	}
	err = d.DropIndex("users", "by_code")
	if !errors.Is(err, bufpool.ErrPinned) || errors.Is(err, ErrBroken) || errors.Is(err, ErrPoisoned) {
		t.Fatalf("DropIndex with one of the index's pages pinned returned %v, want ErrPinned and nothing worse", err)
	}
	if err := d.Pool().Unpin(held, false); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, d)
	if _, err := mustTable(t, d, "users").IndexPages("by_code"); !errors.Is(err, table.ErrNoIndex) {
		t.Fatalf("after the drop IndexPages(by_code) returned %v, want ErrNoIndex", err)
	}

	k.fs.FailSyncs(diskName, 1)
	if err := d.Close(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Close whose checkpoint fsync failed returned %v", err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after Close", n)
	}
	k.fs.Crash(faultfs.KeepNone())

	back := k.open(t)
	if err := back.Check(); err != nil {
		t.Fatalf("Close freed the page the drop had to leave behind and its log reached the disk, yet after the restart: %v", err)
	}
	if rep := back.Recovery(); rep.Freed != len(pages) {
		t.Fatalf("restart freed %d pages from the log, want all %d pages of the dropped index: %+v", rep.Freed, len(pages), rep)
	}
	wantRows(t, back, killRows(50))
	if _, err := mustTable(t, back, "users").IndexPages("by_code"); !errors.Is(err, table.ErrNoIndex) {
		t.Fatalf("after the restart IndexPages(by_code) returned %v, want ErrNoIndex", err)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}
