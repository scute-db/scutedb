package faultfs_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

func mustCreate(t testing.TB, d *faultfs.FS, name string) fileio.File {
	t.Helper()
	f, err := d.Create(name)
	if err != nil {
		t.Fatalf("Create(%q): %v", name, err)
	}
	return f
}

func mustOpen(t testing.TB, d *faultfs.FS, name string) fileio.File {
	t.Helper()
	f, err := d.OpenExisting(name)
	if err != nil {
		t.Fatalf("OpenExisting(%q): %v", name, err)
	}
	return f
}

func mustWrite(t testing.TB, f fileio.File, off int64, p []byte) {
	t.Helper()
	n, err := f.WriteAt(p, off)
	if err != nil || n != len(p) {
		t.Fatalf("WriteAt(%d bytes at %d) = %d, %v", len(p), off, n, err)
	}
}

func mustSync(t testing.TB, f fileio.File) {
	t.Helper()
	if err := f.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
}

func readAll(t testing.TB, f fileio.File) []byte {
	t.Helper()
	size, err := f.Size()
	if err != nil {
		t.Fatalf("Size: %v", err)
	}
	buf := make([]byte, size)
	n, err := f.ReadAt(buf, 0)
	if int64(n) != size || (err != nil && !errors.Is(err, io.EOF)) {
		t.Fatalf("ReadAt of all %d bytes gave %d, %v", size, n, err)
	}
	return buf
}

func reopenAndRead(t testing.TB, d *faultfs.FS, name string) []byte {
	t.Helper()
	f := mustOpen(t, d, name)
	defer f.Close()
	return readAll(t, f)
}

func fill(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }

func durable(t testing.TB, d *faultfs.FS, name string) []byte {
	t.Helper()
	img, ok := d.Durable(name)
	if !ok {
		t.Fatalf("%s has no durable directory entry", name)
	}
	return img
}

func expectBytes(t testing.TB, what string, got, want []byte) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Fatalf("%s: got %d bytes %s, want %d bytes %s", what, len(got), preview(got), len(want), preview(want))
	}
}

func preview(b []byte) string {
	const max = 24
	if len(b) <= max {
		return fmt.Sprintf("[% x]", b)
	}
	return fmt.Sprintf("[% x ...]", b[:max])
}
