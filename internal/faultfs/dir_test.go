package faultfs_test

import (
	"errors"
	"io/fs"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestACreatedFileVanishesInACrashUnlessItsDirectoryWasSynced(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "data/a")
	mustWrite(t, f, 0, []byte("synced data"))
	mustSync(t, f)
	if _, ok := d.Durable("data/a"); ok {
		t.Fatal("a name made by Create is durable before its directory was synced")
	}
	d.Crash(faultfs.KeepAll())
	if _, err := d.OpenExisting("data/a"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("after a crash the unsynced name gave %v, want fs.ErrNotExist", err)
	}
	f = mustCreate(t, d, "data/a")
	mustWrite(t, f, 0, []byte("synced data"))
	mustSync(t, f)
	if err := d.SyncDir("data"); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after syncing file and directory", reopenAndRead(t, d, "data/a"), []byte("synced data"))
}

func TestSyncDirMakesOnlyItsOwnDirectoryDurable(t *testing.T) {
	d := faultfs.New()
	for _, n := range []string{"one/a", "two/b", "one/sub/c", "top"} {
		mustSync(t, mustCreate(t, d, n))
	}
	if err := d.SyncDir("one"); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepAll())
	for n, want := range map[string]bool{"one/a": true, "two/b": false, "one/sub/c": false, "top": false} {
		_, err := d.OpenExisting(n)
		if got := err == nil; got != want {
			t.Errorf("after SyncDir(one) and a crash, %s exists = %v, want %v (%v)", n, got, want, err)
		}
	}
	mustCreate(t, d, "top")
	if err := d.SyncDir(""); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepAll())
	if _, err := d.OpenExisting("top"); err != nil {
		t.Errorf("SyncDir(\"\") is the current directory and should keep top: %v", err)
	}
}

func TestARemoveIsUndoneByACrashUntilItsDirectoryIsSynced(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 0, []byte("v1"))
	mustSync(t, f)
	if err := d.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	if err := d.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.OpenExisting("a"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a removed name still opens: %v", err)
	}
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "a removed but unsynced name after a crash", reopenAndRead(t, d, "a"), []byte("v1"))
	if err := d.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if err := d.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.Durable("a"); ok {
		t.Fatal("a synced remove left a durable entry")
	}
	d.Crash(faultfs.KeepNone())
	if _, err := d.OpenExisting("a"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a synced remove came back after a crash: %v", err)
	}
}

func TestARemovedFileStaysUsableThroughAnOpenHandle(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 0, []byte("old"))
	if err := d.Remove("a"); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, f, 3, []byte("+more"))
	mustSync(t, f)
	expectBytes(t, "an unlinked file through its handle", readAll(t, f), []byte("old+more"))
	g := mustCreate(t, d, "a")
	if size, _ := g.Size(); size != 0 {
		t.Fatalf("Create after Remove found %d bytes; the name must point at a new, empty file", size)
	}
}

func TestACrashBringsBackTheDurableFileWhenANewOneTookItsNameUnsynced(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 0, []byte("first life"))
	mustSync(t, f)
	if err := d.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	if err := d.Remove("a"); err != nil {
		t.Fatal(err)
	}
	g := mustCreate(t, d, "a")
	mustWrite(t, g, 0, []byte("second"))
	mustSync(t, g)
	expectBytes(t, "before the crash", reopenAndRead(t, d, "a"), []byte("second"))
	d.Crash(faultfs.KeepAll())
	expectBytes(t, "after the crash", reopenAndRead(t, d, "a"), []byte("first life"))
}

func TestSyncDirCountsEveryCallPerDirectory(t *testing.T) {
	d := faultfs.New()
	for i := 0; i < 3; i++ {
		if err := d.SyncDir("x"); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.SyncDir("y/"); err != nil {
		t.Fatal(err)
	}
	if d.DirSyncCount("x") != 3 || d.DirSyncCount("y") != 1 || d.DirSyncCount("z") != 0 {
		t.Fatalf("dir sync counts x=%d y=%d z=%d, want 3 1 0", d.DirSyncCount("x"), d.DirSyncCount("y"), d.DirSyncCount("z"))
	}
}

func TestDurableOfANameWithNoDurableEntryIsFalse(t *testing.T) {
	d := faultfs.New()
	if img, ok := d.Durable("never"); ok || img != nil {
		t.Fatalf("Durable of an unknown name gave %v, %v", img, ok)
	}
}
