package wal

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestAFailedFsyncPoisonsTheLogForEveryLaterCall(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "durable"))
	mustFlushAll(t, l)
	b := mustAppend(t, l, rec(2, 1, "its fsync fails"))
	d.FailSyncs(logName, 1)
	err := l.Flush(b.lsn)
	if !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Flush through a failing fsync gave %v", err)
	}
	syncs := d.SyncCount(logName)
	if _, err := l.Append(rec(3, 1, "later")); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Append after the failure gave %v", err)
	}
	for i, err := range []error{l.Flush(a.lsn), l.Flush(b.lsn), l.FlushAll()} {
		if !errors.Is(err, ErrPoisoned) {
			t.Fatalf("flush %d after the failure gave %v", i, err)
		}
	}
	if _, _, err := l.Reader(0).Next(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("a reader after the failure gave %v", err)
	}
	if got := d.SyncCount(logName); got != syncs {
		t.Fatalf("the poisoned log tried %d more fsyncs; a retry would falsely succeed", got-syncs)
	}
	if l.FlushedLSN() != a.end() {
		t.Fatalf("FlushedLSN moved to %d past the failed fsync", l.FlushedLSN())
	}
	if st := l.Stats(); st.Fsyncs != 1 || st.Flushes != 1 {
		t.Fatalf("Stats %+v count the failed fsync", st)
	}
	if err := l.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close of a poisoned log gave %v", err)
	}
	d.Crash(faultfs.KeepAll())
	l2 := mustOpenLog(t, d)
	expectEntries(t, "after a power cut", readFrom(t, l2, 0), []entry{a})
}

func TestEveryWaiterOfAFailedFsyncGetsThePoisonError(t *testing.T) {
	d, l := newDisk(t)
	first := mustAppend(t, l, rec(1, 1, "first"))
	waits := make(chan LSN, 16)
	waitHook(l, waits)
	gate := d.GateSync(logName)
	defer gate.Release()
	d.FailSyncs(logName, 1)
	results := make(chan error, 16)
	go func() { results <- l.Flush(first.lsn) }()
	heldFsync(t, gate, results)
	awaitLSN(t, waits)
	const n = 6
	for i := 0; i < n; i++ {
		e := mustAppend(t, l, rec(2, uint64(i), "behind the failing fsync"))
		go func() { results <- l.Flush(e.lsn) }()
		awaitLSN(t, waits)
	}
	gate.Release()
	for i := 0; i <= n; i++ {
		if err := receive(t, results, "a waiter"); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
			t.Fatalf("waiter %d got %v", i, err)
		}
	}
	if got := l.Stats().Fsyncs; got != 0 {
		t.Fatalf("Stats count %d fsyncs", got)
	}
}

func TestAFailedWriteAlsoPoisonsTheLog(t *testing.T) {
	d := newFlaky()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	mustAppend(t, l, rec(1, 1, "x"))
	d.failAfter("write", 0)
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, errInjected) {
		t.Fatalf("a failed write gave %v", err)
	}
	if _, err := l.Append(rec(1, 1, "y")); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Append after a failed write gave %v", err)
	}
}

func TestAShortWritePoisonsTheLog(t *testing.T) {
	d := newFlaky()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	mustAppend(t, l, rec(1, 1, "x"))
	d.mu.Lock()
	d.short = 1
	d.mu.Unlock()
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("a short write gave %v", err)
	}
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("a flush after a short write gave %v", err)
	}
}

func TestOpenAfterAFailedFsyncAndAKillPutsTheBytesItReadFromTheCacheOnTheDisk(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "durable"))
	mustFlushAll(t, l)
	b := mustAppend(t, l, rec(2, 1, "dropped by the failed fsync"))
	d.FailSyncs(logName, 1)
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("FlushAll gave %v", err)
	}
	l.Close()
	d.Restart()
	l2 := mustOpenLog(t, d)
	expectEntries(t, "after a kill, from the cache", readFrom(t, l2, 0), []entry{a, b})
	img := durableImage(t, d)
	if got := LSN(len(img)); got != b.end() {
		t.Fatalf("the disk holds %d bytes; Open's truncate should have made it %d", got, b.end())
	}
	if want := buildLog([]entry{a, b}); !bytes.Equal(img, want) {
		t.Fatalf("Open handed out a record that is still not on the disk: a later fsync would leave a hole in front of everything appended after it")
	}
	c := mustAppend(t, l2, rec(3, 1, "appended after the reopen"))
	mustFlushAll(t, l2)
	l2.Close()
	d.Crash(faultfs.KeepAll())
	l3 := mustOpenLog(t, d)
	expectEntries(t, "after a power cut", readFrom(t, l3, 0), []entry{a, b, c})
}

func TestAPoisonedLogStillReportsThePoisonAfterItIsClosed(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "its fsync fails"))
	d.FailSyncs(logName, 1)
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("FlushAll through a failing fsync gave %v", err)
	}
	if err := l.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close of a poisoned log gave %v", err)
	}
	_, appendErr := l.Append(rec(2, 1, "after close"))
	_, _, nextErr := l.Reader(0).Next()
	for _, c := range []struct {
		call string
		err  error
	}{
		{"Append", appendErr},
		{"Flush", l.Flush(a.lsn)},
		{"FlushAll", l.FlushAll()},
		{"Reader.Next", nextErr},
	} {
		if !errors.Is(c.err, ErrPoisoned) || !errors.Is(c.err, faultfs.ErrSyncFailed) || errors.Is(c.err, ErrClosed) {
			t.Errorf("%s on a closed poisoned log gave %v, want the poison", c.call, c.err)
		}
	}
}

func TestARetriedOpenAfterItsTruncateFsyncFailedStillCutsTheStaleTailOffTheDisk(t *testing.T) {
	pad := func(c byte, n int) string { return string(bytes.Repeat([]byte{c}, n)) }
	old := chain(rec(1, 1, pad('a', 100)), rec(1, 1, pad('b', 100)), rec(1, 1, pad('c', 1500)), rec(1, 1, pad('d', 60)))
	file := buildLog(old)
	file[old[2].lsn+RecordHeaderSize+700] ^= 0xff
	d := faultfs.New()
	writeRaw(t, d, file)
	d.FailSyncs(logName, 1)
	if l, err := Open(d, logName); err == nil {
		l.Close()
		t.Fatalf("an Open whose truncate fsync failed reported success")
	} else if !errors.Is(err, ErrPoisoned) {
		t.Fatalf("an Open whose truncate fsync failed gave %v", err)
	}
	d.Restart()
	l, err := Open(d, logName)
	if err != nil {
		t.Fatalf("the retried Open: %v", err)
	}
	expectEntries(t, "after the retried Open", readFrom(t, l, 0), old[:2])
	if got := LSN(len(durableImage(t, d))); got != old[2].lsn {
		l.Close()
		t.Fatalf("after the retried Open the disk holds %d bytes, want %d", got, old[2].lsn)
	}
	fresh := mustAppend(t, l, rec(1, 2, pad('C', 1500)))
	mustFlushAll(t, l)
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d.Crash(faultfs.KeepNone())
	l2, err := Open(d, logName)
	if err != nil {
		t.Fatalf("Open after the power cut: %v", err)
	}
	defer l2.Close()
	want := append(append([]entry(nil), old[:2]...), fresh)
	expectEntries(t, "after a power cut that followed a failed truncate fsync", readFrom(t, l2, 0), want)
}
