package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/faultfs"
)

const generous = time.Minute

func receive(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(generous):
		t.Fatalf("%s never returned", what)
		return nil
	}
}

func await(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(generous):
		t.Fatalf("%s never happened", what)
	}
}

func heldFsync(t *testing.T, gate *faultfs.Gate, early <-chan error) {
	t.Helper()
	select {
	case <-gate.Waiting():
	case err := <-early:
		t.Fatalf("the call returned %v before its fsync even started", err)
	case <-time.After(generous):
		t.Fatalf("the fsync never started")
	}
}

func awaitLSN(t *testing.T, ch <-chan LSN) LSN {
	t.Helper()
	select {
	case end := <-ch:
		return end
	case <-time.After(generous):
		t.Fatalf("a flusher never started waiting")
		return 0
	}
}

func TestConcurrentFlushersWaitingBehindOneFsyncShareTheNextOne(t *testing.T) {
	for _, n := range []int{1, 2, 16, 64} {
		t.Run(fmt.Sprintf("%d flushers", n), func(t *testing.T) {
			d, l := newDisk(t)
			first := mustAppend(t, l, rec(1, 0, "first"))
			waits := make(chan LSN, n+1)
			waitHook(l, waits)
			gate := d.GateSync(logName)
			defer gate.Release()
			syncs := d.SyncCount(logName)
			results := make(chan error, n+1)
			go func() { results <- l.Flush(first.lsn) }()
			heldFsync(t, gate, results)
			awaitLSN(t, waits)
			var later []entry
			for i := 0; i < n; i++ {
				later = append(later, mustAppend(t, l, rec(2, uint64(i+1), "a later commit")))
			}
			for _, e := range later {
				e := e
				go func() { results <- l.Flush(e.lsn) }()
			}
			for i := 0; i < n; i++ {
				if end := awaitLSN(t, waits); end <= first.end() {
					t.Fatalf("a later flusher waited for %d, inside the first batch", end)
				}
			}
			if got := d.SyncCount(logName) - syncs; got != 1 {
				t.Fatalf("%d fsyncs started while the first was held, want 1", got)
			}
			gate.Release()
			for i := 0; i <= n; i++ {
				if err := receive(t, results, "a flusher"); err != nil {
					t.Fatalf("flusher %d: %v", i, err)
				}
			}
			if got := d.SyncCount(logName) - syncs; got != 2 {
				t.Fatalf("%d flushers behind one held fsync caused %d fsyncs, want exactly 2", n, got)
			}
			if st := l.Stats(); st.Fsyncs != 2 || st.Flushes != uint64(n+1) {
				t.Fatalf("Stats %+v, want 2 fsyncs and %d flushes", st, n+1)
			}
			if l.FlushedLSN() != later[n-1].end() {
				t.Fatalf("FlushedLSN %d, want %d", l.FlushedLSN(), later[n-1].end())
			}
			expectNothingPending(t, d, "after the group commit")
		})
	}
}

func TestOnlyOneFsyncIsEverInFlight(t *testing.T) {
	d, l := newDisk(t)
	first := mustAppend(t, l, rec(1, 0, "first"))
	gate := d.GateSync(logName)
	defer gate.Release()
	second := d.GateSync(logName)
	defer second.Release()
	results := make(chan error, 2)
	go func() { results <- l.Flush(first.lsn) }()
	heldFsync(t, gate, results)
	waits := make(chan LSN, 1)
	waitHook(l, waits)
	next := mustAppend(t, l, rec(2, 0, "second"))
	go func() { results <- l.Flush(next.lsn) }()
	awaitLSN(t, waits)
	select {
	case <-second.Waiting():
		t.Fatalf("a second fsync started while the first was still in flight")
	default:
	}
	gate.Release()
	if err := receive(t, results, "the first flush"); err != nil {
		t.Fatal(err)
	}
	await(t, second.Waiting(), "the second fsync")
	second.Release()
	if err := receive(t, results, "the second flush"); err != nil {
		t.Fatal(err)
	}
}

func payloadFor(g, i int) []byte {
	p := make([]byte, 16+(g*7+i*13)%300)
	binary.BigEndian.PutUint64(p, uint64(g))
	binary.BigEndian.PutUint64(p[8:], uint64(i))
	for j := 16; j < len(p); j++ {
		p[j] = byte(g + i + j)
	}
	return p
}

func checkOwnRecord(r Record) error {
	if len(r.Payload) < 16 {
		return fmt.Errorf("a %d-byte payload", len(r.Payload))
	}
	g := int(binary.BigEndian.Uint64(r.Payload))
	i := int(binary.BigEndian.Uint64(r.Payload[8:]))
	want := payloadFor(g, i)
	if string(r.Payload) != string(want) || r.Type != uint8(1+g) || r.Txn != uint64(g) {
		return fmt.Errorf("record of goroutine %d number %d is damaged: %s", g, i, describe(r))
	}
	return nil
}

func TestConcurrentAppendersFlushersAndReadersKeepEveryRecordInOrder(t *testing.T) {
	const goroutines, each = 8, 150
	d, l := newDisk(t)
	var wg sync.WaitGroup
	lsns := make([][]LSN, goroutines)
	errs := make(chan error, goroutines+2)
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
			}
			r := l.Reader(0)
			var last LSN
			for {
				rec, lsn, err := r.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					errs <- fmt.Errorf("concurrent reader: %w", err)
					return
				}
				if lsn <= last {
					errs <- fmt.Errorf("concurrent reader went from %d to %d", last, lsn)
					return
				}
				if err := checkOwnRecord(rec); err != nil {
					errs <- err
					return
				}
				last = lsn
			}
		}
	}()
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				lsn, err := l.Append(Record{Type: uint8(1 + g), Txn: uint64(g), Payload: payloadFor(g, i)})
				if err != nil {
					errs <- err
					return
				}
				lsns[g] = append(lsns[g], lsn)
				if i%3 == 0 {
					if err := l.Flush(lsn); err != nil {
						errs <- err
						return
					}
					if got := l.FlushedLSN(); got <= lsn {
						errs <- fmt.Errorf("Flush(%d) returned with FlushedLSN %d", lsn, got)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	<-readerDone
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	mustFlushAll(t, l)
	st := l.Stats()
	if st.Appends != goroutines*each || st.Fsyncs == 0 || st.Fsyncs > st.Flushes {
		t.Fatalf("Stats %+v", st)
	}
	t.Logf("%d appends, %d flushes, %d fsyncs", st.Appends, st.Flushes, st.Fsyncs)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2 := mustOpenLog(t, d)
	got := readFrom(t, l2, 0)
	if len(got) != goroutines*each {
		t.Fatalf("%d records after reopening, want %d", len(got), goroutines*each)
	}
	next := make([]int, goroutines)
	for k, e := range got {
		if err := checkOwnRecord(e.rec); err != nil {
			t.Fatal(err)
		}
		g := int(e.rec.Txn)
		i := int(binary.BigEndian.Uint64(e.rec.Payload[8:]))
		if i != next[g] || lsns[g][i] != e.lsn {
			t.Fatalf("record %d is goroutine %d number %d at %d; want number %d at %d", k, g, i, e.lsn, next[g], lsns[g][i])
		}
		next[g]++
	}
}

func TestCloseWhileFlushersWaitLetsThemFinish(t *testing.T) {
	d, l := newDisk(t)
	first := mustAppend(t, l, rec(1, 0, "first"))
	gate := d.GateSync(logName)
	defer gate.Release()
	results := make(chan error, 2)
	go func() { results <- l.Flush(first.lsn) }()
	heldFsync(t, gate, results)
	closed := make(chan error, 1)
	go func() { closed <- l.Close() }()
	gate.Release()
	if err := receive(t, results, "the flush"); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, closed, "Close"); err != nil && !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestTailAndStatsAreSafeToReadWhileAnotherGoroutineAppends(t *testing.T) {
	const n = 300
	for _, probe := range []struct {
		name string
		read func(*Log) uint64
	}{
		{"Tail", func(l *Log) uint64 { return uint64(l.Tail()) }},
		{"Stats", func(l *Log) uint64 { return l.Stats().Appends }},
	} {
		_, l := newDisk(t)
		done := make(chan error, 1)
		go func() {
			for i := 0; i < n; i++ {
				if _, err := l.Append(rec(1, 1, "x")); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		var last uint64
		for running := true; running; {
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Append: %v", err)
				}
				running = false
			default:
			}
			got := probe.read(l)
			if got < last {
				t.Fatalf("%s went back from %d to %d", probe.name, last, got)
			}
			last = got
		}
		if want := LSN(HeaderSize + n*(RecordHeaderSize+1)); l.Tail() != want {
			t.Fatalf("after %d appends Tail is %d, want %d", n, l.Tail(), want)
		}
		if got := l.Stats().Appends; got != n {
			t.Fatalf("after %d appends Stats counts %d", n, got)
		}
	}
}
