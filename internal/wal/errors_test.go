package wal

import (
	"errors"
	"io"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestCreateReportsEveryFailureOfTheFileSystem(t *testing.T) {
	cases := []struct {
		op       string
		poisoned bool
	}{
		{"create", false},
		{"size", false},
		{"write", false},
		{"sync", true},
		{"syncdir", false},
	}
	for _, c := range cases {
		d := newFlaky()
		d.failAfter(c.op, 0)
		l, err := Create(d, logName)
		if !errors.Is(err, errInjected) || errors.Is(err, ErrPoisoned) != c.poisoned {
			if l != nil {
				l.Close()
			}
			t.Fatalf("Create with a failing %s gave %v", c.op, err)
		}
	}
	d := newFlaky()
	d.short = 1
	if _, err := Create(d, logName); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("Create with a short header write gave %v", err)
	}
}

func TestOpenReportsEveryFailureOfTheFileSystem(t *testing.T) {
	for _, c := range []struct {
		op       string
		after    int
		poisoned bool
	}{
		{"size", 0, false},
		{"read", 0, false},
		{"read", 1, false},
		{"read", 2, false},
		{"truncate", 0, false},
		{"sync", 0, true},
	} {
		d := newFlaky()
		l, err := Create(d, logName)
		if err != nil {
			t.Fatal(err)
		}
		mustAppend(t, l, rec(1, 1, "one"))
		mustAppend(t, l, rec(2, 1, "two"))
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := d.FS.OpenExisting(logName)
		if err != nil {
			t.Fatal(err)
		}
		size, _ := f.Size()
		f.WriteAt([]byte{1, 2, 3}, size)
		f.Close()
		d.failAfter(c.op, c.after)
		l2, err := Open(d, logName)
		if !errors.Is(err, errInjected) || errors.Is(err, ErrPoisoned) != c.poisoned {
			if l2 != nil {
				l2.Close()
			}
			t.Fatalf("Open with %s failing after %d gave %v", c.op, c.after, err)
		}
	}
}

func TestAReaderPassesOnAFailedFileRead(t *testing.T) {
	d := newFlaky()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	mustAppend(t, l, rec(1, 1, "one"))
	mustFlushAll(t, l)
	d.failAfter("read", 0)
	_, _, err = l.Reader(0).Next()
	if !errors.Is(err, errInjected) || errors.Is(err, ErrBadLSN) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("a failed read gave %v", err)
	}
	d.failAfter("read", 1)
	_, _, err = l.Reader(0).Next()
	if !errors.Is(err, errInjected) {
		t.Fatalf("a failed payload read gave %v", err)
	}
}

func TestAPowerCutDuringOpensOwnFsyncLeavesALogTheNextOpenCutsTheSameWay(t *testing.T) {
	good := chain(rec(1, 1, "kept"), rec(2, 1, "kept too"))
	d := faultfs.New()
	writeRaw(t, d, append(buildLog(good), make([]byte, 700)...))
	gate := d.GateSync(logName)
	defer gate.Release()
	opened := make(chan error, 1)
	go func() {
		l, err := Open(d, logName)
		if err == nil {
			l.Close()
		}
		opened <- err
	}()
	heldFsync(t, gate, opened)
	ops, err := d.Pending(logName)
	if err != nil || len(ops) != 2 || !ops[0].Truncate || ops[0].Size != int64(endOf(good)) {
		t.Fatalf("Open should be waiting with a truncate to %d and a rewrite pending, got %+v %v", endOf(good), ops, err)
	}
	if ops[1].Truncate || ops[1].Off != 0 || ops[1].Len != int(endOf(good)) {
		t.Fatalf("Open should have written the %d bytes it scanned back before its fsync, got %+v", endOf(good), ops[1])
	}
	d.Crash(faultfs.KeepNone())
	gate.Release()
	if err := receive(t, opened, "Open"); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("Open cut by a power failure gave %v", err)
	}
	if got := LSN(len(durableImage(t, d))); got != endOf(good)+700 {
		t.Fatalf("the lost truncate left %d bytes", got)
	}
	l := mustOpenLog(t, d)
	expectEntries(t, "after the second Open", readFrom(t, l, 0), good)
	if got := LSN(len(durableImage(t, d))); got != endOf(good) {
		t.Fatalf("the second Open left %d durable bytes, want %d", got, endOf(good))
	}
}

func TestAFailedCreateOrOpenLeavesNoFileHandleOpen(t *testing.T) {
	for _, op := range []string{"size", "write", "sync", "syncdir"} {
		fl := newFlaky()
		fl.failAfter(op, 0)
		c := &countFS{FS: fl}
		if l, err := Create(c, logName); err == nil {
			l.Close()
			t.Fatalf("Create with a failing %s succeeded", op)
		}
		if n := c.handles(); n != 0 {
			t.Fatalf("Create with a failing %s left %d file handles open", op, n)
		}
	}
	for _, op := range []string{"size", "read", "truncate", "sync"} {
		fl := newFlaky()
		writeRaw(t, fl.FS, append(buildLog(chain(rec(1, 1, "one"))), 1, 2, 3))
		fl.failAfter(op, 0)
		c := &countFS{FS: fl}
		if l, err := Open(c, logName); err == nil {
			l.Close()
			t.Fatalf("Open with a failing %s succeeded", op)
		}
		if n := c.handles(); n != 0 {
			t.Fatalf("Open with a failing %s left %d file handles open", op, n)
		}
	}
	d := faultfs.New()
	writeRaw(t, d, []byte("not a log at all, but long enough to hold a header"))
	c := &countFS{FS: d}
	if _, err := Open(c, logName); !errors.Is(err, ErrBadHeader) {
		t.Fatalf("Open of a file that is not a log gave %v", err)
	}
	if n := c.handles(); n != 0 {
		t.Fatalf("Open of a file that is not a log left %d file handles open", n)
	}
	good := &countFS{FS: faultfs.New()}
	l, err := Create(good, logName)
	if err != nil {
		t.Fatal(err)
	}
	if n := good.handles(); n != 1 {
		t.Fatalf("an open log holds %d file handles, want 1", n)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if n := good.handles(); n != 0 {
		t.Fatalf("a closed log still holds %d file handles", n)
	}
}

func TestAShortReadWithNoErrorIsReportedAsAnUnexpectedEnd(t *testing.T) {
	d := faultfs.New()
	writeRaw(t, d, buildLog(chain(rec(1, 1, "one"))))
	c := &countFS{FS: d, shortReads: 1}
	if l, err := Open(c, logName); !errors.Is(err, io.ErrUnexpectedEOF) {
		if l != nil {
			l.Close()
		}
		t.Fatalf("Open over a short header read gave %v", err)
	}
	if n := c.handles(); n != 0 {
		t.Fatalf("the failed Open left %d file handles open", n)
	}
	l, err := Open(c, logName)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	c.shortenReads(1)
	if _, _, err := l.Reader(0).Next(); !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrBadLSN) {
		t.Fatalf("a reader over a short record read gave %v", err)
	}
	if got := readFrom(t, l, 0); len(got) != 1 {
		t.Fatalf("after the short read the log holds %d records, want 1", len(got))
	}
}
