package fileio

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
)

func TestTruncateShrinksAndGrowsARealFile(t *testing.T) {
	f, err := Open(filepath.Join(t.TempDir(), "t"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte("0123456789"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(4); err != nil {
		t.Fatal(err)
	}
	if n, _ := f.Size(); n != 4 {
		t.Fatalf("after Truncate(4) the size is %d", n)
	}
	if err := f.Truncate(8); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 8)
	if _, err := f.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if want := []byte{'0', '1', '2', '3', 0, 0, 0, 0}; !bytes.Equal(got, want) {
		t.Fatalf("after shrinking to 4 and growing to 8 the file holds %q, want %q", got, want)
	}
}

func TestTruncateAndDatasyncOfAClosedFileFail(t *testing.T) {
	f, err := Open(filepath.Join(t.TempDir(), "c"))
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := f.Truncate(0); err == nil {
		t.Error("Truncate of a closed file returned no error")
	}
	if err := f.Datasync(); err == nil {
		t.Error("Datasync of a closed file returned no error")
	}
}

func TestDatasyncOfAnOpenFileSucceeds(t *testing.T) {
	f, err := Open(filepath.Join(t.TempDir(), "d"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Datasync(); err != nil {
		t.Fatalf("Datasync of an open file: %v", err)
	}
}

func TestDatasyncGoesThroughThePlatformHookAndKeepsItsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h")
	f, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	orig := datasyncFile
	defer func() { datasyncFile = orig }()
	boom := errors.New("injected")
	var seen []string
	datasyncFile = func(g *os.File) error {
		seen = append(seen, g.Name())
		return boom
	}
	if err := f.Datasync(); !errors.Is(err, boom) {
		t.Fatalf("Datasync returned %v, want the hook's error", err)
	}
	if len(seen) != 1 || seen[0] != path {
		t.Fatalf("the hook saw %v, want exactly [%s]", seen, path)
	}
}

func TestDatasyncIsAFullSyncEverywhereButLinux(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("linux uses fdatasync; see the linux test")
	}
	if reflect.ValueOf(datasyncFile).Pointer() != reflect.ValueOf(fullSync).Pointer() {
		t.Fatal("off Linux, Datasync must call File.Sync so macOS keeps F_FULLFSYNC")
	}
}

func TestOSCreateMakesAMissingFileAndNeverTruncatesAnExistingOne(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.db")
	f, err := OS.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("keep me"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	g, err := OS.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	got := make([]byte, 7)
	if _, err := g.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if string(got) != "keep me" {
		t.Fatalf("a second Create of an existing file left %q; it must never truncate", got)
	}
}

func TestOSCreateInAMissingDirectoryGivesANilFile(t *testing.T) {
	f, err := OS.Create(filepath.Join(t.TempDir(), "missing", "x"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Create in a missing directory gave %v, want fs.ErrNotExist", err)
	}
	if f != nil {
		t.Fatalf("Create failed but returned a non-nil File %#v", f)
	}
}

func TestOSOpenExistingOfAMissingFileWrapsErrNotExistAndCreatesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	f, err := OS.OpenExisting(path)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OpenExisting of a missing file gave %v, want fs.ErrNotExist", err)
	}
	if f != nil {
		t.Fatalf("OpenExisting failed but returned a non-nil File %#v", f)
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OpenExisting created the file: %v", err)
	}
}

func TestOSOpenExistingReadsWhatCreateWrote(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.db")
	f, err := OS.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("abc"), 0); err != nil {
		t.Fatal(err)
	}
	f.Close()
	g, err := OS.OpenExisting(path)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	got := make([]byte, 4)
	n, err := g.ReadAt(got, 0)
	if n != 3 || !errors.Is(err, io.EOF) || string(got[:n]) != "abc" {
		t.Fatalf("ReadAt gave %d bytes %q and %v, want 3 bytes \"abc\" and io.EOF", n, got[:n], err)
	}
}

func TestOSRemoveDeletesAFileAndAMissingOneWrapsErrNotExist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gone.db")
	if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := OS.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("after Remove the file still exists: %v", err)
	}
	if err := OS.Remove(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Remove of a missing file gave %v, want fs.ErrNotExist", err)
	}
}

func TestOSSyncDirFsyncsExactlyThatDirectory(t *testing.T) {
	dir := t.TempDir()
	orig := syncFile
	defer func() { syncFile = orig }()
	var synced []string
	syncFile = func(f *os.File) error {
		synced = append(synced, f.Name())
		return nil
	}
	if err := OS.SyncDir(dir); err != nil {
		t.Fatal(err)
	}
	if len(synced) != 1 || synced[0] != dir {
		t.Fatalf("OS.SyncDir(%s) fsynced %v", dir, synced)
	}
	if err := OS.SyncDir(filepath.Join(dir, "nope")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OS.SyncDir of a missing directory gave %v, want fs.ErrNotExist", err)
	}
}

func TestTheOSFileSystemSyncsTheDirectoryThatReallyHoldsASymlinkedFile(t *testing.T) {
	linkDir, realDir := t.TempDir(), t.TempDir()
	real := filepath.Join(realDir, "f")
	if err := os.WriteFile(real, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(linkDir, "f")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	orig := syncFile
	defer func() { syncFile = orig }()
	var synced []string
	syncFile = func(f *os.File) error {
		synced = append(synced, f.Name())
		return nil
	}
	if err := (OSFS{}).SyncParent(link); err != nil {
		t.Fatal(err)
	}
	want, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(synced) != 1 {
		t.Fatalf("SyncParent fsynced %v, want exactly the one directory %s", synced, want)
	}
	if got, err := filepath.EvalSymlinks(synced[0]); err != nil || got != want {
		t.Fatalf("SyncParent of %s fsynced %s (%v), want %s, where the file's name lives", link, synced[0], err, want)
	}
	if err := (OSFS{}).SyncParent(filepath.Join(linkDir, "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("SyncParent of a missing path gave %v, want fs.ErrNotExist", err)
	}
}
