package db

import (
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

var errExtra2ParentSync = errors.New("injected parent sync failure")

type extra2ParentFS struct {
	*countedFS
	asked []string
	fail  int
}

func (p *extra2ParentFS) SyncParent(path string) error {
	p.asked = append(p.asked, path)
	if p.fail > 0 {
		p.fail--
		return errExtra2ParentSync
	}
	return p.countedFS.FS.SyncDir("")
}

func TestCreateReportsAFailedParentSyncAndLeavesNoHandleOpen(t *testing.T) {
	pfs := &extra2ParentFS{countedFS: &countedFS{FS: faultfs.New()}, fail: 1}
	d, err := CreateWith(diskName, Options{Frames: 16, FS: pfs})
	if !errors.Is(err, errExtra2ParentSync) {
		if d != nil {
			d.Close()
		}
		t.Fatalf("Create with a failing parent sync gave %v, want the file system's own error", err)
	}
	if d != nil {
		t.Fatal("Create with a failing parent sync still handed back a database")
	}
	if fmt.Sprint(pfs.asked) != fmt.Sprint([]string{diskName}) {
		t.Fatalf("SyncParent was asked for %v, want exactly the database path once", pfs.asked)
	}
	if len(pfs.dirs) != 0 {
		t.Fatalf("a file system that syncs parents by path was also asked to sync the directories %v", pfs.dirs)
	}
	if n := pfs.handles(); n != 0 {
		t.Fatalf("%d handles left open after a failed parent sync in Create", n)
	}
}

func TestOpenReportsAFailedParentSyncLeavesNoHandleOpenAndTheNextOpenWorks(t *testing.T) {
	pfs := &extra2ParentFS{countedFS: &countedFS{FS: faultfs.New()}}
	opts := Options{Frames: 16, FS: pfs}
	d, err := CreateWith(diskName, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := killSchema(d); err != nil {
		t.Fatal(err)
	}
	if err := killInsert(d, 0, 30); err != nil {
		t.Fatal(err)
	}
	want := state(t, d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	pfs.asked, pfs.fail = nil, 1
	d, err = OpenWith(diskName, opts)
	if !errors.Is(err, errExtra2ParentSync) {
		if d != nil {
			d.Close()
		}
		t.Fatalf("Open with a failing parent sync gave %v, want the file system's own error", err)
	}
	if d != nil {
		t.Fatal("Open with a failing parent sync still handed back a database")
	}
	if fmt.Sprint(pfs.asked) != fmt.Sprint([]string{diskName}) {
		t.Fatalf("SyncParent was asked for %v, want exactly the database path once", pfs.asked)
	}
	if n := pfs.handles(); n != 0 {
		t.Fatalf("%d handles left open after a failed parent sync in Open", n)
	}
	d, err = OpenWith(diskName, opts)
	if err != nil {
		t.Fatalf("the open after a failed parent sync gave %v", err)
	}
	mustCheck(t, d)
	if got := state(t, d); got != want {
		t.Fatalf("after a failed parent sync the database reads\n%s\nwant\n%s", got, want)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if n := pfs.handles(); n != 0 {
		t.Fatalf("%d handles left open after a clean close", n)
	}
}

func TestCreateKeepsThePageStoresCauseWhenTheNewFileCannotBeSynced(t *testing.T) {
	k := newDisk(16)
	k.fs.FailSyncs(diskName, 1)
	d, err := CreateWith(diskName, k.opts)
	if d != nil {
		d.Close()
		t.Fatal("Create handed back a database although the new file's first fsync failed")
	}
	if !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Create over a file whose first fsync fails gave %v, want the disk's own fsync error inside it", err)
	}
	if n := k.fs.SyncCount(diskName); n != 1 {
		t.Fatalf("the refused Create made %d fsync calls on the file, want it to stop at the first, failed one", n)
	}
	if len(k.fs.dirs) != 0 {
		t.Fatalf("a Create whose page store refused the file still synced the directories %v", k.fs.dirs)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles left open after the page store refused the new file", n)
	}
}
