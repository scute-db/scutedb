package disktree

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/pagestore"
)

const fsyncgateFile = "t.db"

func fsyncgateOpen(t *testing.T, disk *faultfs.FS) (*pagestore.Store, *Tree) {
	t.Helper()
	f, err := disk.OpenExisting(fsyncgateFile)
	if err != nil {
		t.Fatal(err)
	}
	store, err := pagestore.OpenFile(f)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := Open(newPool(t, store, 64, bufpool.LRU, bufpool.WriteBack), store.Root())
	if err != nil {
		t.Fatal(err)
	}
	return store, tr
}

func fsyncgateCheck(t *testing.T, tr *Tree, want map[int]core.RowID, where string) {
	t.Helper()
	for i := 0; i < 600; i++ {
		rid, ok, err := tr.Get(k8(i))
		if err != nil {
			t.Fatalf("%s: Get(%d): %v", where, i, err)
		}
		w, live := want[i]
		if ok != live || (live && rid != w) {
			t.Fatalf("%s: key %d gives %v, %v; the tree showed %v, %v before", where, i, rid, ok, w, live)
		}
	}
	if err := tr.Validate(); err != nil {
		t.Fatalf("%s: %v", where, err)
	}
}

func TestEveryChangeATreeShowedAfterAFailedFsyncAndAReopenSurvivesAPowerCut(t *testing.T) {
	disk := faultfs.New()
	f, err := disk.Create(fsyncgateFile)
	if err != nil {
		t.Fatal(err)
	}
	store, err := pagestore.CreateFile(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	pool := newPool(t, store, 64, bufpool.LRU, bufpool.WriteBack)
	tr, root, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetRoot(root); err != nil {
		t.Fatal(err)
	}
	want := map[int]core.RowID{}
	for i := 0; i < 600; i++ {
		mustPut(t, tr, k8(i), ridOf(i))
		want[i] = ridOf(i)
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if h, err := tr.Height(); err != nil || h < 2 {
		t.Fatalf("the test needs a tree of at least two levels, height %d, %v", h, err)
	}
	allocated := store.Stats().Allocated
	for i := 0; i < 600; i += 7 {
		mustPut(t, tr, k8(i), ridOf(i+1000))
		want[i] = ridOf(i + 1000)
	}
	for i := 3; i < 600; i += 11 {
		if ok, err := tr.Delete(k8(i)); err != nil || !ok {
			t.Fatalf("Delete(%d): %v %v", i, ok, err)
		}
		delete(want, i)
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if store.Stats().Allocated != allocated {
		t.Fatal("overwrites and deletes must change committed pages in place, without allocating")
	}
	disk.FailSyncs(fsyncgateFile, 1)
	if err := store.Checkpoint(); !errors.Is(err, pagestore.ErrPoisoned) {
		t.Fatalf("a checkpoint whose fsync failed gave %v", err)
	}
	disk.Restart()

	store, tr = fsyncgateOpen(t, disk)
	fsyncgateCheck(t, tr, want, "reopened after the failed fsync")
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	disk.Crash(faultfs.KeepNone())
	store, tr = fsyncgateOpen(t, disk)
	defer store.Close()
	fsyncgateCheck(t, tr, want, "a clean checkpoint and close later, after a power cut")
}
