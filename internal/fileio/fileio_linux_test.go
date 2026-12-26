package fileio

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestDatasyncIsFdatasyncOnLinux(t *testing.T) {
	if reflect.ValueOf(datasyncFile).Pointer() != reflect.ValueOf(fdatasync).Pointer() {
		t.Fatal("on Linux, Datasync must call fdatasync")
	}
}

func TestFdatasyncFlushesAnOpenFileAndRefusesAClosedOne(t *testing.T) {
	f, err := Open(filepath.Join(t.TempDir(), "fd"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	if err := fdatasync(f.f); err != nil {
		t.Fatalf("fdatasync of an open file: %v", err)
	}
	f.Close()
	if err := fdatasync(f.f); err == nil {
		t.Fatal("fdatasync of a closed file returned no error")
	}
}
