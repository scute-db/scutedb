package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

func TestManyRecordsOfRandomSizesRoundTripThroughFlushAndReopen(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	d, l := newDisk(t)
	var want []entry
	want = append(want, mustAppend(t, l, Record{Type: 1}))
	want = append(want, mustAppend(t, l, randomRecord(rng, MaxPayloadSize)))
	for i := 0; i < 500; i++ {
		want = append(want, mustAppend(t, l, randomRecord(rng, randomSize(rng))))
		if rng.Intn(40) == 0 {
			mustFlushAll(t, l)
		}
	}
	want = append(want, mustAppend(t, l, Record{Type: 255, Txn: 1<<64 - 1, TxnPrevLSN: 1<<64 - 1}))
	for i := 1; i < len(want); i++ {
		if want[i].lsn != want[i-1].end() {
			t.Fatalf("record %d has lsn %d, want %d right after the previous one", i, want[i].lsn, want[i-1].end())
		}
	}
	if l.Tail() != endOf(want) {
		t.Fatalf("Tail %d, want %d", l.Tail(), endOf(want))
	}
	expectEntries(t, "before closing", readFrom(t, l, 0), want)
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := LSN(len(durableImage(t, d))); got != endOf(want) {
		t.Fatalf("Close left a durable log of %d bytes, want %d", got, endOf(want))
	}
	l2 := mustOpenLog(t, d)
	if l2.Tail() != endOf(want) || l2.FlushedLSN() != endOf(want) {
		t.Fatalf("reopened with tail %d, flushed %d, want both %d", l2.Tail(), l2.FlushedLSN(), endOf(want))
	}
	expectEntries(t, "after reopening", readFrom(t, l2, 0), want)
	for _, i := range []int{0, 1, 2, 77, 250, len(want) - 1} {
		expectEntries(t, "from the middle", readFrom(t, l2, want[i].lsn), want[i:])
	}
	more := mustAppend(t, l2, rec(4, 9, "after the reopen"))
	mustFlushAll(t, l2)
	want = append(want, more)
	expectEntries(t, "after appending to the reopened log", readFrom(t, l2, want[len(want)-3].lsn), want[len(want)-3:])
	raw := fileBytes(t, d)[more.lsn:]
	if prev := LSN(beUint64(raw[offPrev:])); prev != want[len(want)-2].lsn {
		t.Fatalf("the first record after a reopen links to %d, want %d", prev, want[len(want)-2].lsn)
	}
}

func beUint64(b []byte) uint64 {
	var v uint64
	for _, c := range b[:8] {
		v = v<<8 | uint64(c)
	}
	return v
}

func TestTheFirstRecordLinksToZeroAndEveryOtherToItsPredecessor(t *testing.T) {
	d, l := newDisk(t)
	var es []entry
	for i := 0; i < 5; i++ {
		es = append(es, mustAppend(t, l, rec(uint8(i+1), uint64(i), "x")))
	}
	mustFlushAll(t, l)
	file := fileBytes(t, d)
	for i, e := range es {
		want := LSN(0)
		if i > 0 {
			want = es[i-1].lsn
		}
		if got := LSN(beUint64(file[e.lsn+offPrev:])); got != want {
			t.Fatalf("record %d links to %d, want %d", i, got, want)
		}
		if got := LSN(beUint64(file[e.lsn+offLSN:])); got != e.lsn {
			t.Fatalf("record %d stores lsn %d, want its offset %d", i, got, e.lsn)
		}
	}
}

func TestReadersSeeBufferedRecordsBeforeTheyAreFlushed(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "durable"))
	mustFlushAll(t, l)
	b := mustAppend(t, l, rec(2, 1, "buffered"))
	c := mustAppend(t, l, rec(3, 1, ""))
	expectEntries(t, "all", readFrom(t, l, 0), []entry{a, b, c})
	expectEntries(t, "buffered only", readFrom(t, l, b.lsn), []entry{b, c})
	if got := LSN(len(durableImage(t, d))); got != a.end() {
		t.Fatalf("reading made %d bytes durable, want %d", got, a.end())
	}
}

func TestAReaderStopsCleanlyAtTheTailAndPicksUpLaterAppends(t *testing.T) {
	_, l := newDisk(t)
	r := l.Reader(0)
	if _, _, err := r.Next(); err != io.EOF {
		t.Fatalf("Next on an empty log gave %v, want io.EOF", err)
	}
	a := mustAppend(t, l, rec(1, 1, "a"))
	got, lsn, err := r.Next()
	if err != nil || lsn != a.lsn || !sameRecord(got, a.rec) {
		t.Fatalf("Next gave %d %s %v", lsn, describe(got), err)
	}
	if _, _, err := r.Next(); err != io.EOF {
		t.Fatalf("Next at the tail gave %v", err)
	}
	b := mustAppend(t, l, rec(2, 1, "b"))
	mustFlushAll(t, l)
	got, lsn, err = r.Next()
	if err != nil || lsn != b.lsn || !sameRecord(got, b.rec) {
		t.Fatalf("Next after a later append gave %d %s %v", lsn, describe(got), err)
	}
}

func TestAReaderRefusesAnLSNWhereNoRecordStarts(t *testing.T) {
	_, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "a record that is long enough to have a middle"))
	mustFlushAll(t, l)
	b := mustAppend(t, l, rec(2, 1, "another record that is long enough to have a middle"))
	for _, from := range []LSN{a.lsn + 1, a.lsn + 20, b.lsn + 1, b.lsn + 30, 1, HeaderSize - 1, b.end() + 1, 1 << 40} {
		if _, _, err := l.Reader(from).Next(); !errors.Is(err, ErrBadLSN) {
			t.Errorf("Reader(%d).Next gave %v, want ErrBadLSN", from, err)
		}
	}
	if _, _, err := l.Reader(b.end()).Next(); err != io.EOF {
		t.Fatalf("Reader(tail).Next gave %v, want io.EOF", err)
	}
}

func TestAReaderOverACorruptedDurableRecordReportsCorruption(t *testing.T) {
	d, l := newDisk(t)
	mustAppend(t, l, rec(1, 1, "first"))
	b := mustAppend(t, l, rec(2, 1, "second"))
	mustFlushAll(t, l)
	f, err := d.OpenExisting(logName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{'X'}, int64(b.end()-1)); err != nil {
		t.Fatal(err)
	}
	f.Close()
	r := l.Reader(0)
	if _, _, err := r.Next(); err != nil {
		t.Fatalf("the first record: %v", err)
	}
	if _, _, err := r.Next(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("the damaged second record gave %v, want ErrCorrupt", err)
	}
}

func TestAReaderNoticesABrokenLinkBetweenTwoRecords(t *testing.T) {
	d, l := newDisk(t)
	mustAppend(t, l, rec(1, 1, "first"))
	b := mustAppend(t, l, rec(2, 1, "second"))
	mustFlushAll(t, l)
	file := fileBytes(t, d)
	raw := append([]byte(nil), file[b.lsn:b.end()]...)
	relinked := appendRecord(nil, b.lsn, 7, b.rec)
	if len(relinked) != len(raw) {
		t.Fatalf("re-encoded record is %d bytes, want %d", len(relinked), len(raw))
	}
	f, err := d.OpenExisting(logName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(relinked, int64(b.lsn)); err != nil {
		t.Fatal(err)
	}
	f.Close()
	r := l.Reader(0)
	if _, _, err := r.Next(); err != nil {
		t.Fatalf("the first record: %v", err)
	}
	if _, _, err := r.Next(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("a record linking to 7 gave %v, want ErrCorrupt", err)
	}
	if got, lsn, err := l.Reader(b.lsn).Next(); err != nil || lsn != b.lsn || !sameRecord(got, b.rec) {
		t.Fatalf("a reader starting at the relinked record itself gave %d %s %v", lsn, describe(got), err)
	}
}

func TestAppendRefusesTypeZeroAndOversizedPayloads(t *testing.T) {
	_, l := newDisk(t)
	if _, err := l.Append(Record{Type: 0, Payload: []byte("x")}); !errors.Is(err, ErrBadType) {
		t.Fatalf("type 0 gave %v", err)
	}
	if _, err := l.Append(Record{Type: 1, Payload: make([]byte, MaxPayloadSize+1)}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("an oversized payload gave %v", err)
	}
	if l.Tail() != HeaderSize || l.Stats().Appends != 0 {
		t.Fatalf("refused appends moved the tail to %d, appends %d", l.Tail(), l.Stats().Appends)
	}
	e := mustAppend(t, l, Record{Type: 1, Payload: make([]byte, MaxPayloadSize)})
	if e.end()-e.lsn != MaxRecordSize {
		t.Fatalf("a max payload made a %d-byte record, want %d", e.end()-e.lsn, MaxRecordSize)
	}
}

func TestAppendCopiesThePayloadSoTheCallerMayReuseIt(t *testing.T) {
	_, l := newDisk(t)
	p := []byte("original")
	e := mustAppend(t, l, Record{Type: 1, Payload: p})
	copy(p, "XXXXXXXX")
	got := readFrom(t, l, 0)
	if len(got) != 1 || string(got[0].rec.Payload) != "original" {
		t.Fatalf("the log holds %s after the caller reused its buffer", describe(got[0].rec))
	}
	got[0].rec.Payload[0] = 'Z'
	if again := readFrom(t, l, e.lsn); string(again[0].rec.Payload) != "original" {
		t.Fatalf("changing a payload read from the buffer changed the log: %q", again[0].rec.Payload)
	}
	mustFlushAll(t, l)
	got = readFrom(t, l, e.lsn)
	got[0].rec.Payload[0] = 'Z'
	if again := readFrom(t, l, e.lsn); string(again[0].rec.Payload) != "original" {
		t.Fatalf("changing a returned payload changed the log: %q", again[0].rec.Payload)
	}
}

func TestFlushOfAnLSNMakesTheWholeRecordStartingThereDurable(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "already durable"))
	mustFlushAll(t, l)
	if l.FlushedLSN() != a.end() {
		t.Fatalf("FlushedLSN %d, want the end of the record %d", l.FlushedLSN(), a.end())
	}
	b := mustAppend(t, l, rec(2, 1, "starts exactly at FlushedLSN"))
	if b.lsn != l.FlushedLSN() {
		t.Fatalf("the new record starts at %d, FlushedLSN is %d", b.lsn, l.FlushedLSN())
	}
	if err := l.Flush(b.lsn); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if l.FlushedLSN() < b.end() {
		t.Fatalf("after Flush(%d) FlushedLSN is %d, below the record's end %d", b.lsn, l.FlushedLSN(), b.end())
	}
	if got := LSN(len(durableImage(t, d))); got != b.end() {
		t.Fatalf("the disk holds %d bytes, want %d", got, b.end())
	}
	expectNothingPending(t, d, "after Flush")
}

func TestFlushOfARecordAlreadyDurableNeedsNoFsync(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "a"))
	mustFlushAll(t, l)
	mustAppend(t, l, rec(2, 1, "b"))
	syncs := d.SyncCount(logName)
	if err := l.Flush(a.lsn); err != nil {
		t.Fatal(err)
	}
	if err := l.Flush(0); err != nil {
		t.Fatal(err)
	}
	if got := d.SyncCount(logName); got != syncs {
		t.Fatalf("flushing durable records synced %d more times", got-syncs)
	}
	if err := l.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if err := l.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if got := d.SyncCount(logName); got != syncs+1 {
		t.Fatalf("two FlushAlls synced %d times, want 1", got-syncs)
	}
}

func TestFlushOfAnLSNAtOrPastTheTailIsRefused(t *testing.T) {
	_, l := newDisk(t)
	e := mustAppend(t, l, rec(1, 1, "a"))
	for _, lsn := range []LSN{e.end(), e.end() + 100} {
		if err := l.Flush(lsn); !errors.Is(err, ErrBadLSN) {
			t.Fatalf("Flush(%d) with the tail at %d gave %v", lsn, e.end(), err)
		}
	}
}

func TestStatsCountAppendsFlushesFsyncsAndBytes(t *testing.T) {
	_, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "one"))
	b := mustAppend(t, l, rec(1, 1, "two"))
	if err := l.Flush(a.lsn); err != nil {
		t.Fatal(err)
	}
	if err := l.Flush(b.lsn); err != nil {
		t.Fatal(err)
	}
	c := mustAppend(t, l, rec(1, 1, "three"))
	mustFlushAll(t, l)
	want := Stats{Appends: 3, Flushes: 3, Fsyncs: 2, BytesWritten: uint64(c.end() - HeaderSize)}
	if got := l.Stats(); got != want {
		t.Fatalf("Stats %+v, want %+v", got, want)
	}
}

func TestCloseFlushesBufferedRecordsAndThenRefusesEverything(t *testing.T) {
	d, l := newDisk(t)
	e := mustAppend(t, l, rec(1, 1, "buffered at close"))
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := LSN(len(durableImage(t, d))); got != e.end() {
		t.Fatalf("after Close the disk holds %d bytes, want %d", got, e.end())
	}
	if err := l.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("a second Close gave %v", err)
	}
	if _, err := l.Append(rec(1, 1, "late")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close gave %v", err)
	}
	if err := l.Flush(e.lsn); !errors.Is(err, ErrClosed) {
		t.Fatalf("Flush after Close gave %v", err)
	}
	if err := l.FlushAll(); !errors.Is(err, ErrClosed) {
		t.Fatalf("FlushAll after Close gave %v", err)
	}
	if _, _, err := l.Reader(0).Next(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Next after Close gave %v", err)
	}
}

func TestReadersSeeARecordWhoseWriteIsStillWaitingForItsFsync(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, rec(1, 1, "in flight"))
	gate := d.GateSync(logName)
	defer gate.Release()
	done := flushAsync(l)
	heldFsync(t, gate, done)
	b := mustAppend(t, l, rec(2, 1, "buffered behind it"))
	if l.FlushedLSN() != HeaderSize {
		t.Fatalf("FlushedLSN moved to %d before the fsync finished", l.FlushedLSN())
	}
	expectEntries(t, "during the fsync", readFrom(t, l, 0), []entry{a, b})
	expectEntries(t, "from the buffered one", readFrom(t, l, b.lsn), []entry{b})
	gate.Release()
	if err := receive(t, done, "the flush"); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	if l.FlushedLSN() != a.end() {
		t.Fatalf("FlushedLSN %d, want %d", l.FlushedLSN(), a.end())
	}
	expectEntries(t, "after the fsync", readFrom(t, l, 0), []entry{a, b})
}

func TestCreateAndOpenWorkOnTheRealFileSystem(t *testing.T) {
	name := t.TempDir() + "/wal"
	l, err := Create(fileio.OS, name)
	if err != nil {
		t.Fatal(err)
	}
	var want []entry
	for i := 0; i < 20; i++ {
		want = append(want, mustAppend(t, l, rec(uint8(i+1), uint64(i), "real disk")))
	}
	if err := l.Flush(want[10].lsn); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(fileio.OS, name)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	expectEntries(t, "reopened from disk", readFrom(t, l2, 0), want)
}

func TestTheGoldenFileIsWhatTheFakeDiskAndTheEncoderAgreeOn(t *testing.T) {
	d, l := newDisk(t)
	es := []entry{mustAppend(t, l, Record{Type: 7, Txn: 42, Payload: []byte("hi")})}
	es = append(es, mustAppend(t, l, Record{Type: 9, Txn: 42, TxnPrevLSN: es[0].lsn}))
	mustFlushAll(t, l)
	if got := buildLog(es); !bytes.Equal(got, fileBytes(t, d)) {
		t.Fatalf("buildLog disagrees with the file")
	}
}

func TestCloseReportsAFileHandleThatFailsToClose(t *testing.T) {
	d, l := newDisk(t)
	mustAppend(t, l, rec(1, 1, "durable"))
	mustFlushAll(t, l)
	d.Restart()
	if err := l.Close(); !errors.Is(err, faultfs.ErrClosed) || errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close over a file handle that died gave %v", err)
	}
}

func TestADurableRecordStretchedPastTheFlushedEndIsCorruptionNotTheEndOfTheLog(t *testing.T) {
	d, l := newDisk(t)
	mustAppend(t, l, rec(1, 1, "first"))
	b := mustAppend(t, l, rec(2, 1, "second"))
	mustFlushAll(t, l)
	c := mustAppend(t, l, rec(3, 1, "a buffered record long enough to cover the stretched length"))
	const stretch = 20
	if c.end()-c.lsn <= stretch {
		t.Fatalf("the buffered record is only %d bytes", c.end()-c.lsn)
	}
	f, err := d.OpenExisting(logName)
	if err != nil {
		t.Fatal(err)
	}
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(b.end()-b.lsn)+stretch)
	if _, err := f.WriteAt(n[:], int64(b.lsn)); err != nil {
		t.Fatal(err)
	}
	f.Close()
	r := l.Reader(0)
	if _, _, err := r.Next(); err != nil {
		t.Fatalf("the first record: %v", err)
	}
	if _, _, err := r.Next(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("a durable record stretched %d bytes past FlushedLSN gave %v, want ErrCorrupt", stretch, err)
	}
}

func TestARepeatedNextFromInsideARecordStaysABadLSN(t *testing.T) {
	_, l := newDisk(t)
	fake := make([]byte, 64)
	binary.BigEndian.PutUint32(fake, 48)
	for i := 4; i < len(fake); i++ {
		fake[i] = byte(i)
	}
	a := mustAppend(t, l, Record{Type: 1, Txn: 1, Payload: fake})
	inside := a.lsn + RecordHeaderSize
	for _, where := range []string{"buffered", "durable"} {
		if where == "durable" {
			mustFlushAll(t, l)
		}
		r := l.Reader(inside)
		for i := 0; i < 3; i++ {
			_, _, err := r.Next()
			if !errors.Is(err, ErrBadLSN) || errors.Is(err, ErrCorrupt) || !errors.Is(err, errChecksum) {
				t.Fatalf("%s: Next call %d from a plausible length inside a payload gave %v, want ErrBadLSN from the checksum", where, i, err)
			}
		}
	}
}
