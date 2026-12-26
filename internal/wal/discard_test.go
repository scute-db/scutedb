package wal

import (
	"errors"
	"runtime"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestDiscardClosesTheLogWithoutWritingTheUnflushedTail(t *testing.T) {
	d := faultfs.New()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	kept := mustAppend(t, l, rec(1, 0, "made durable before the discard"))
	mustFlushAll(t, l)
	mustAppend(t, l, rec(1, 0, "appended and never flushed"))
	mustAppend(t, l, rec(1, 0, "the same"))
	syncs, before := d.SyncCount(logName), durableImage(t, d)
	if err := l.Discard(); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if got := d.SyncCount(logName); got != syncs {
		t.Fatalf("Discard made %d fsyncs", got-syncs)
	}
	expectNothingPending(t, d, "after Discard")
	if string(durableImage(t, d)) != string(before) || string(fileBytes(t, d)) != string(before) {
		t.Fatal("Discard wrote to the log file")
	}
	if err := l.Discard(); !errors.Is(err, ErrClosed) {
		t.Fatalf("a second Discard returned %v", err)
	}
	if err := l.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Close after Discard returned %v", err)
	}
	if _, err := l.Append(rec(1, 0, "late")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Discard returned %v", err)
	}
	if err := l.FlushAll(); !errors.Is(err, ErrClosed) {
		t.Fatalf("FlushAll after Discard returned %v", err)
	}
	back := mustOpenLog(t, d)
	expectEntries(t, "after Discard and reopen", readFrom(t, back, 0), []entry{kept})
}

func TestCloseStillWritesTheTailThatDiscardWouldDrop(t *testing.T) {
	d := faultfs.New()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	a := mustAppend(t, l, rec(1, 0, "first"))
	b := mustAppend(t, l, rec(2, 7, "second"))
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	expectNothingPending(t, d, "after Close")
	back := mustOpenLog(t, d)
	expectEntries(t, "after Close and reopen", readFrom(t, back, 0), []entry{a, b})
}

func TestAFlushWaitingBehindAnFsyncIsToldTheLogClosedWhenItsRecordsAreDiscarded(t *testing.T) {
	d := faultfs.New()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	first := mustAppend(t, l, rec(1, 0, "in the fsync that is held"))
	waits := make(chan LSN, 2)
	waitHook(l, waits)
	gate := d.GateSync(logName)
	one := flushAsync(l)
	<-waits
	<-gate.Waiting()
	mustAppend(t, l, rec(1, 0, "appended while the fsync is held"))
	two := flushAsync(l)
	<-waits
	discarded := make(chan error, 1)
	go func() { discarded <- l.Discard() }()
	for {
		l.mu.Lock()
		dropped := l.dropped
		l.mu.Unlock()
		if dropped {
			break
		}
		runtime.Gosched()
	}
	gate.Release()
	if err := <-one; err != nil {
		t.Fatalf("the flush whose fsync was already running returned %v", err)
	}
	if err := <-two; !errors.Is(err, ErrClosed) {
		t.Fatalf("the flush whose record was discarded returned %v, want ErrClosed", err)
	}
	if err := <-discarded; err != nil {
		t.Fatalf("Discard: %v", err)
	}
	back := mustOpenLog(t, d)
	expectEntries(t, "after the discard", readFrom(t, back, 0), []entry{first})
}

func TestDiscardOfAPoisonedLogReportsThePoison(t *testing.T) {
	d := faultfs.New()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatal(err)
	}
	mustAppend(t, l, rec(1, 0, "lost"))
	d.FailSyncs(logName, 1)
	if err := l.FlushAll(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("FlushAll with a failing fsync returned %v", err)
	}
	if err := l.Discard(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("Discard of a poisoned log returned %v", err)
	}
}
