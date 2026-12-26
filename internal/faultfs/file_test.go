package faultfs_test

import (
	"errors"
	"io"
	"io/fs"
	"reflect"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

func TestReadsSeeAWriteAtOnceBeforeAnySync(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 0, []byte("hello"))
	expectBytes(t, "a read before any sync", readAll(t, f), []byte("hello"))
	if n, err := f.Size(); err != nil || n != 5 {
		t.Fatalf("Size = %d, %v, want 5", n, err)
	}
}

func TestReadAtBehavesLikeAnOSFileAtTheEdges(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 0, []byte("abcdef"))
	buf := make([]byte, 4)
	if n, err := f.ReadAt(buf, 4); n != 2 || !errors.Is(err, io.EOF) || string(buf[:2]) != "ef" {
		t.Errorf("a read running past the end gave %d, %v, %q; want 2, io.EOF, \"ef\"", n, err, buf[:n])
	}
	if n, err := f.ReadAt(buf, 6); n != 0 || err != io.EOF {
		t.Errorf("a read at the end gave %d, %v; want 0, io.EOF", n, err)
	}
	if n, err := f.ReadAt(buf, 100); n != 0 || err != io.EOF {
		t.Errorf("a read past the end gave %d, %v; want 0, io.EOF", n, err)
	}
	if n, err := f.ReadAt(nil, 100); n != 0 || err != nil {
		t.Errorf("an empty read gave %d, %v; want 0, nil", n, err)
	}
	if n, err := f.ReadAt(buf, 1); n != 4 || err != nil || string(buf) != "bcde" {
		t.Errorf("a read inside the file gave %d, %v, %q", n, err, buf)
	}
	if _, err := f.ReadAt(buf, -1); !errors.Is(err, faultfs.ErrInvalid) {
		t.Errorf("a read at a negative offset gave %v, want ErrInvalid", err)
	}
}

func TestAWritePastTheEndFillsTheGapWithZeros(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 4, []byte("xy"))
	expectBytes(t, "after a write at 4", readAll(t, f), []byte{0, 0, 0, 0, 'x', 'y'})
}

func TestWriteAtRefusesNegativeOffsetsAndFilesPastTheLimit(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	if _, err := f.WriteAt([]byte("x"), -1); !errors.Is(err, faultfs.ErrInvalid) {
		t.Errorf("a write at a negative offset gave %v, want ErrInvalid", err)
	}
	if _, err := f.WriteAt([]byte("x"), faultfs.MaxSize); !errors.Is(err, faultfs.ErrTooLarge) {
		t.Errorf("a write ending past MaxSize gave %v, want ErrTooLarge", err)
	}
	if _, err := f.WriteAt([]byte("x"), 1<<62); !errors.Is(err, faultfs.ErrTooLarge) {
		t.Errorf("a write at 2^62 gave %v, want ErrTooLarge", err)
	}
	if n, err := f.WriteAt([]byte("x"), faultfs.MaxSize-1); n != 1 || err != nil {
		t.Errorf("a write ending exactly at MaxSize gave %d, %v", n, err)
	}
	if err := f.Truncate(faultfs.MaxSize); err != nil {
		t.Errorf("Truncate(MaxSize) gave %v; a file may be exactly MaxSize long, as a write may end there", err)
	}
	if err := f.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if n, err := f.WriteAt(nil, 50); n != 0 || err != nil {
		t.Errorf("an empty write gave %d, %v; want 0, nil", n, err)
	}
	if size, _ := f.Size(); size != 0 {
		t.Errorf("an empty write at 50 changed the size to %d; pwrite of zero bytes never does", size)
	}
	ops, err := d.Pending("a")
	if err != nil {
		t.Fatal(err)
	}
	want := []faultfs.Op{
		{Off: faultfs.MaxSize - 1, Len: 1},
		{Truncate: true, Size: faultfs.MaxSize},
		{Truncate: true, Size: 0},
	}
	if !reflect.DeepEqual(ops, want) {
		t.Errorf("pending = %+v; want %+v: the real write and the two truncates, nothing for refused or empty writes", ops, want)
	}
}

func TestAWriteKeepsItsOwnCopyOfTheCallersBuffer(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	buf := []byte("one")
	mustWrite(t, f, 0, buf)
	copy(buf, "BAD")
	mustSync(t, f)
	expectBytes(t, "the disk after a sync", durable(t, d, "a"), []byte("one"))
	buf = []byte("two")
	mustWrite(t, f, 0, buf)
	copy(buf, "BAD")
	if err := d.Evict("a", 0); err != nil {
		t.Fatal(err)
	}
	expectBytes(t, "the disk after an eviction", durable(t, d, "a"), []byte("two"))
	buf = []byte("six")
	mustWrite(t, f, 0, buf)
	copy(buf, "BAD")
	expectBytes(t, "the cache", readAll(t, f), []byte("six"))
	d.Crash(faultfs.KeepAll())
	expectBytes(t, "after a power cut that kept every write", reopenAndRead(t, d, "a"), []byte("six"))
}

func TestTruncateShrinksAndGrowsTheCacheAtOnce(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 0, []byte("0123456789"))
	if err := f.Truncate(3); err != nil {
		t.Fatal(err)
	}
	expectBytes(t, "after Truncate(3)", readAll(t, f), []byte("012"))
	if err := f.Truncate(6); err != nil {
		t.Fatal(err)
	}
	expectBytes(t, "after growing to 6", readAll(t, f), []byte{'0', '1', '2', 0, 0, 0})
	if err := f.Truncate(-1); !errors.Is(err, faultfs.ErrInvalid) {
		t.Errorf("Truncate(-1) gave %v, want ErrInvalid", err)
	}
	if err := f.Truncate(faultfs.MaxSize + 1); !errors.Is(err, faultfs.ErrTooLarge) {
		t.Errorf("Truncate past MaxSize gave %v, want ErrTooLarge", err)
	}
}

func TestAClosedHandleRefusesEverythingButOtherHandlesCarryOn(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	g := mustOpen(t, d, "a")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	checkDead(t, f, faultfs.ErrClosed)
	if err := f.Close(); !errors.Is(err, faultfs.ErrClosed) {
		t.Errorf("a second Close gave %v, want ErrClosed", err)
	}
	mustWrite(t, g, 0, []byte("still here"))
	mustSync(t, g)
}

func TestASyncOnADeadHandleIsNotCounted(t *testing.T) {
	d := newSynced(t, "a")
	before := d.SyncCount("a")
	closed := mustOpen(t, d, "a")
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := closed.Sync(); !errors.Is(err, faultfs.ErrClosed) {
		t.Fatalf("Sync on a closed handle gave %v, want ErrClosed", err)
	}
	killed := mustOpen(t, d, "a")
	d.Restart()
	if err := killed.Sync(); !errors.Is(err, faultfs.ErrClosed) {
		t.Fatalf("Sync on a handle from before a restart gave %v, want ErrClosed", err)
	}
	crashed := mustOpen(t, d, "a")
	d.Crash(faultfs.KeepNone())
	if err := crashed.Datasync(); !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("Datasync on a crashed handle gave %v, want ErrCrashed", err)
	}
	if got := d.SyncCount("a"); got != before {
		t.Fatalf("SyncCount went from %d to %d for syncs refused on dead handles; none reached the disk", before, got)
	}
}

func checkDead(t testing.TB, f fileio.File, want error) {
	t.Helper()
	buf := make([]byte, 1)
	errs := map[string]error{}
	_, errs["ReadAt"] = f.ReadAt(buf, 0)
	_, errs["WriteAt"] = f.WriteAt(buf, 0)
	errs["Truncate"] = f.Truncate(0)
	errs["Sync"] = f.Sync()
	errs["Datasync"] = f.Datasync()
	_, errs["Size"] = f.Size()
	for op, err := range errs {
		if !errors.Is(err, want) {
			t.Errorf("%s on a dead handle gave %v, want %v", op, err, want)
		}
		var pe *fs.PathError
		if !errors.As(err, &pe) {
			t.Errorf("%s error %v does not name the file", op, err)
		}
	}
}

func TestOpenExistingAndRemoveOfAMissingNameWrapErrNotExist(t *testing.T) {
	d := faultfs.New()
	f, err := d.OpenExisting("nope")
	if !errors.Is(err, fs.ErrNotExist) || f != nil {
		t.Errorf("OpenExisting of a missing name gave %v, %v; want nil, fs.ErrNotExist", f, err)
	}
	if err := d.Remove("nope"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Remove of a missing name gave %v, want fs.ErrNotExist", err)
	}
	if _, err := d.OpenExisting("nope"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("OpenExisting created the file: %v", err)
	}
}

func TestCreateOpensAnExistingFileWithoutTruncatingIt(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	mustWrite(t, f, 0, []byte("keep"))
	g := mustCreate(t, d, "a")
	expectBytes(t, "a second Create", readAll(t, g), []byte("keep"))
}

func TestNamesThatCannotBeFilesAreRefused(t *testing.T) {
	d := faultfs.New()
	for _, name := range []string{"", ".", "..", "/", "a/..", "a/../.."} {
		if f, err := d.Create(name); !errors.Is(err, faultfs.ErrInvalid) || f != nil {
			t.Errorf("Create(%q) gave %v, %v; want ErrInvalid", name, f, err)
		}
		if _, err := d.OpenExisting(name); !errors.Is(err, faultfs.ErrInvalid) {
			t.Errorf("OpenExisting(%q) gave %v; want ErrInvalid", name, err)
		}
		if err := d.Remove(name); !errors.Is(err, faultfs.ErrInvalid) {
			t.Errorf("Remove(%q) gave %v; want ErrInvalid", name, err)
		}
	}
}

func TestTwoSpellingsOfOneCleanPathReachOneFile(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "dir//x")
	mustWrite(t, f, 0, []byte("same"))
	expectBytes(t, "dir/./x", reopenAndRead(t, d, "dir/./x"), []byte("same"))
	mustSync(t, f)
	if err := d.SyncDir("dir/"); err != nil {
		t.Fatal(err)
	}
	if d.SyncCount("dir/x") != 1 || d.DirSyncCount("dir") != 1 {
		t.Errorf("counts under a clean spelling: sync %d, dir sync %d; want 1 and 1", d.SyncCount("dir/x"), d.DirSyncCount("dir"))
	}
	expectBytes(t, "durable under a clean spelling", durable(t, d, "dir/x"), []byte("same"))
}

func TestAPathErrorNamesTheFileAndTheOperation(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "logs/wal")
	d.FailSyncs("logs/wal", 1)
	err := f.Datasync()
	var pe *fs.PathError
	if !errors.As(err, &pe) || pe.Op != "datasync" || pe.Path != "logs/wal" || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("a failed Datasync gave %v; want a PathError for datasync logs/wal wrapping ErrSyncFailed", err)
	}
	if !strings.Contains(err.Error(), "logs/wal") {
		t.Fatalf("the error text %q does not name the file", err)
	}
}

func TestEveryErrorNamesTheOperationThatFailed(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "a")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	errs := map[string]error{}
	_, errs["read"] = f.ReadAt(buf, 0)
	_, errs["write"] = f.WriteAt(buf, 0)
	errs["truncate"] = f.Truncate(0)
	errs["sync"] = f.Sync()
	errs["datasync"] = f.Datasync()
	_, errs["size"] = f.Size()
	errs["close"] = f.Close()
	for op, err := range errs {
		var pe *fs.PathError
		if !errors.As(err, &pe) || pe.Op != op || pe.Path != "a" {
			t.Errorf("the %s error was %v; want a PathError with Op %q and Path \"a\"", op, err, op)
		}
	}
}

func TestEveryCallThatTakesANameAcceptsAnyCleanSpellingOfIt(t *testing.T) {
	d := faultfs.New()
	f := mustCreate(t, d, "d/log")
	d.FailSyncs("d//log", 1)
	if err := f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("FailSyncs(\"d//log\") did not reach d/log: the sync gave %v", err)
	}
	d.FailSyncs("d/log", 3)
	d.FailSyncs("./d/log", 0)
	mustSync(t, f)
	g := d.GateSync("./d/log")
	done := syncAsync(f)
	select {
	case err := <-done:
		t.Fatalf("the sync returned %v without stopping at the gate armed as ./d/log", err)
	case <-g.Waiting():
	}
	g.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := d.SyncDir("d"); err != nil {
		t.Fatal(err)
	}
	if got := d.SyncCount("d/./log"); got != 3 {
		t.Errorf("SyncCount(\"d/./log\") = %d, want 3", got)
	}
	if got := d.DirSyncCount("./d/"); got != 1 {
		t.Errorf("DirSyncCount(\"./d/\") = %d, want 1", got)
	}
	mustWrite(t, f, 0, []byte("abc"))
	if ops, err := d.Pending("d//log"); err != nil || len(ops) != 1 {
		t.Fatalf("Pending(\"d//log\") = %+v, %v; want the one write", ops, err)
	}
	if err := d.Evict("d/../d/log", 0); err != nil {
		t.Fatalf("Evict(\"d/../d/log\", 0) gave %v", err)
	}
	img, ok := d.Durable("./d//log")
	if !ok {
		t.Fatal("Durable(\"./d//log\") found no durable entry")
	}
	expectBytes(t, "Durable(\"./d//log\") after the eviction", img, []byte("abc"))
}
