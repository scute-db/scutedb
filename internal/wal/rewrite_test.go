package wal

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestRecordsFlushedAfterReopeningFromAFailedFsyncSurviveAPowerCut(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "durable"))
	mustFlushAll(t, l)
	b := mustAppend(t, l, rec(2, 1, "its fsync fails"))
	d.FailSyncs(logName, 1)
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("FlushAll through a failing fsync gave %v", err)
	}
	if err := l.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close of a poisoned log gave %v", err)
	}
	l2 := mustOpenLog(t, d)
	if l2.FlushedLSN() != b.end() {
		t.Fatalf("the reopened log says %d is durable, want %d", l2.FlushedLSN(), b.end())
	}
	if img := durableImage(t, d); !bytes.Equal(img, buildLog([]entry{a, b})) {
		t.Fatalf("Open called %d bytes durable but the disk holds something else in its %d bytes", b.end(), len(img))
	}
	c := mustAppend(t, l2, rec(3, 2, "after the reopen"))
	e := mustAppend(t, l2, rec(4, 2, "after the reopen too"))
	mustFlushAll(t, l2)
	d.Crash(faultfs.KeepAll())
	l3 := mustOpenLog(t, d)
	expectEntries(t, "after a power cut", readFrom(t, l3, 0), []entry{a, b, c, e})
}

func TestOpenPutsALogLongerThanOneChunkBackOnTheDiskPieceByPiece(t *testing.T) {
	d, l := newDisk(t)
	var want []entry
	for i := 0; i < 3; i++ {
		want = append(want, mustAppend(t, l, Record{Type: 1, Txn: uint64(i), Payload: bytes.Repeat([]byte{byte('a' + i)}, MaxPayloadSize-i)}))
	}
	d.FailSyncs(logName, 1)
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("FlushAll through a failing fsync gave %v", err)
	}
	l.Close()
	d.Restart()
	if got := len(durableImage(t, d)); got != HeaderSize {
		t.Fatalf("the disk holds %d bytes before the reopen, want only the %d-byte header", got, HeaderSize)
	}
	l2 := mustOpenLog(t, d)
	if endOf(want) <= 2*rewriteChunk {
		t.Fatalf("a %d-byte log fits in two chunks of %d; the test needs more", endOf(want), rewriteChunk)
	}
	if img := durableImage(t, d); !bytes.Equal(img, buildLog(want)) {
		t.Fatalf("after Open the disk holds %d bytes that are not the %d-byte log Open read", len(img), endOf(want))
	}
	expectEntries(t, "after the reopen", readFrom(t, l2, 0), want)
	l2.Close()
	d.Crash(faultfs.KeepAll())
	expectEntries(t, "after a power cut", readFrom(t, mustOpenLog(t, d), 0), want)
}

func TestOpenReportsAFailureWhileWritingTheScannedBytesBack(t *testing.T) {
	good := chain(rec(1, 1, "one"), rec(2, 1, "two"))
	failures := 0
	for n := 0; ; n++ {
		fl := newFlaky()
		writeRaw(t, fl.FS, buildLog(good))
		fl.failAfter("read", n)
		c := &countFS{FS: fl}
		l, err := Open(c, logName)
		if err == nil {
			l.Close()
			break
		}
		failures++
		if !errors.Is(err, errInjected) || errors.Is(err, ErrPoisoned) {
			t.Fatalf("Open with read %d failing gave %v", n, err)
		}
		if h := c.handles(); h != 0 {
			t.Fatalf("Open with read %d failing left %d file handles open", n, h)
		}
	}
	if failures != 6 {
		t.Fatalf("Open made %d reads, want 5 for the scan and 1 to read the log back for the rewrite", failures)
	}
	fl := newFlaky()
	writeRaw(t, fl.FS, buildLog(good))
	fl.failAfter("write", 0)
	if l, err := Open(fl, logName); !errors.Is(err, errInjected) {
		if l != nil {
			l.Close()
		}
		t.Fatalf("Open with a failing rewrite gave %v", err)
	}
	fl = newFlaky()
	writeRaw(t, fl.FS, buildLog(good))
	fl.short = 1
	if l, err := Open(fl, logName); !errors.Is(err, io.ErrShortWrite) {
		if l != nil {
			l.Close()
		}
		t.Fatalf("Open with a short rewrite gave %v", err)
	}
	l, err := Open(fl, logName)
	if err != nil {
		t.Fatalf("Open after the failed tries: %v", err)
	}
	defer l.Close()
	expectEntries(t, "after the failed tries", readFrom(t, l, 0), good)
}
