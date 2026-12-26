package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

const logName = "wal"

type entry struct {
	lsn LSN
	rec Record
}

func (e entry) end() LSN { return e.lsn + LSN(RecordHeaderSize+len(e.rec.Payload)) }

func newDisk(t testing.TB) (*faultfs.FS, *Log) {
	t.Helper()
	d := faultfs.New()
	l, err := Create(d, logName)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	closeAtCleanup(t, l)
	return d, l
}

func closeAtCleanup(t testing.TB, l *Log) {
	t.Cleanup(func() {
		if t.Failed() {
			go l.Close()
			return
		}
		l.Close()
	})
}

func mustOpenLog(t testing.TB, fsys fileio.FS) *Log {
	t.Helper()
	l, err := Open(fsys, logName)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closeAtCleanup(t, l)
	return l
}

func mustAppend(t testing.TB, l *Log, rec Record) entry {
	t.Helper()
	lsn, err := l.Append(rec)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	return entry{lsn: lsn, rec: rec}
}

func mustFlushAll(t testing.TB, l *Log) {
	t.Helper()
	if err := l.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
}

func rec(typ uint8, txn uint64, payload string) Record {
	return Record{Type: typ, Txn: txn, TxnPrevLSN: LSN(txn * 7), Payload: []byte(payload)}
}

func randomRecord(rng *rand.Rand, size int) Record {
	p := make([]byte, size)
	rng.Read(p)
	return Record{Type: uint8(1 + rng.Intn(255)), Txn: rng.Uint64(), TxnPrevLSN: LSN(rng.Uint64()), Payload: p}
}

func randomSize(rng *rand.Rand) int {
	switch r := rng.Intn(100); {
	case r < 10:
		return 0
	case r < 80:
		return 1 + rng.Intn(200)
	case r < 95:
		return 200 + rng.Intn(2800)
	case r < 99:
		return 3000 + rng.Intn(17000)
	default:
		return MaxPayloadSize - rng.Intn(2)
	}
}

func sameRecord(a, b Record) bool {
	return a.Type == b.Type && a.Txn == b.Txn && a.TxnPrevLSN == b.TxnPrevLSN && bytes.Equal(a.Payload, b.Payload)
}

func readFrom(t testing.TB, l *Log, from LSN) []entry {
	t.Helper()
	var out []entry
	r := l.Reader(from)
	for {
		rec, lsn, err := r.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("Reader(%d).Next after %d records: %v", from, len(out), err)
		}
		out = append(out, entry{lsn: lsn, rec: rec})
	}
}

func expectEntries(t testing.TB, what string, got, want []entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d records, want %d", what, len(got), len(want))
	}
	for i := range got {
		if got[i].lsn != want[i].lsn || !sameRecord(got[i].rec, want[i].rec) {
			t.Fatalf("%s: record %d is lsn %d %s, want lsn %d %s", what, i, got[i].lsn, describe(got[i].rec), want[i].lsn, describe(want[i].rec))
		}
	}
}

func describe(r Record) string {
	p := r.Payload
	if len(p) > 8 {
		p = p[:8]
	}
	return fmt.Sprintf("{type %d txn %d prev %d payload %d bytes [% x]}", r.Type, r.Txn, r.TxnPrevLSN, len(r.Payload), p)
}

func endOf(es []entry) LSN {
	if len(es) == 0 {
		return HeaderSize
	}
	return es[len(es)-1].end()
}

func fileBytes(t testing.TB, d fileio.FS) []byte {
	t.Helper()
	f, err := d.OpenExisting(logName)
	if err != nil {
		t.Fatalf("OpenExisting: %v", err)
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		t.Fatalf("Size: %v", err)
	}
	b := make([]byte, size)
	if err := readFull(f, b, 0); err != nil && size > 0 {
		t.Fatalf("ReadAt: %v", err)
	}
	return b
}

func writeRaw(t testing.TB, d *faultfs.FS, data []byte) {
	t.Helper()
	f, err := d.Create(logName)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer f.Close()
	if err := f.Truncate(0); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if len(data) > 0 {
		if _, err := f.WriteAt(data, 0); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := d.SyncDir("."); err != nil {
		t.Fatalf("SyncDir: %v", err)
	}
}

func durableImage(t testing.TB, d *faultfs.FS) []byte {
	t.Helper()
	img, ok := d.Durable(logName)
	if !ok {
		t.Fatalf("%s has no durable name", logName)
	}
	return img
}

func expectNothingPending(t testing.TB, d *faultfs.FS, what string) {
	t.Helper()
	ops, err := d.Pending(logName)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(ops) != 0 {
		t.Fatalf("%s: %d writes still pending %+v; they could vanish in a power cut", what, len(ops), ops)
	}
}

func flushAsync(l *Log) <-chan error {
	done := make(chan error, 1)
	go func() { done <- l.FlushAll() }()
	return done
}

func waitHook(l *Log, ch chan<- LSN) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.onWait = func(end LSN) { ch <- end }
}

var errInjected = errors.New("injected failure")

type flakyFS struct {
	*faultfs.FS
	mu    sync.Mutex
	after map[string]int
	short int
}

func newFlaky() *flakyFS { return &flakyFS{FS: faultfs.New(), after: map[string]int{}} }

func (f *flakyFS) failAfter(op string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.after[op] = n
}

func (f *flakyFS) trip(op string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.after[op]
	if !ok {
		return nil
	}
	if n > 0 {
		f.after[op] = n - 1
		return nil
	}
	delete(f.after, op)
	return fmt.Errorf("%w: %s", errInjected, op)
}

func (f *flakyFS) Create(name string) (fileio.File, error) {
	if err := f.trip("create"); err != nil {
		return nil, err
	}
	file, err := f.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &flakyFile{File: file, fs: f}, nil
}

func (f *flakyFS) OpenExisting(name string) (fileio.File, error) {
	file, err := f.FS.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	return &flakyFile{File: file, fs: f}, nil
}

func (f *flakyFS) SyncDir(dir string) error {
	if err := f.trip("syncdir"); err != nil {
		return err
	}
	return f.FS.SyncDir(dir)
}

type flakyFile struct {
	fileio.File
	fs *flakyFS
}

func (f *flakyFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.fs.trip("read"); err != nil {
		return 0, err
	}
	return f.File.ReadAt(p, off)
}

func (f *flakyFile) WriteAt(p []byte, off int64) (int, error) {
	if err := f.fs.trip("write"); err != nil {
		return 0, err
	}
	f.fs.mu.Lock()
	short := f.fs.short > 0
	if short {
		f.fs.short--
	}
	f.fs.mu.Unlock()
	if short && len(p) > 1 {
		return f.File.WriteAt(p[:len(p)-1], off)
	}
	return f.File.WriteAt(p, off)
}

func (f *flakyFile) Truncate(size int64) error {
	if err := f.fs.trip("truncate"); err != nil {
		return err
	}
	return f.File.Truncate(size)
}

func (f *flakyFile) Size() (int64, error) {
	if err := f.fs.trip("size"); err != nil {
		return 0, err
	}
	return f.File.Size()
}

func (f *flakyFile) Sync() error {
	if err := f.fs.trip("sync"); err != nil {
		return err
	}
	return f.File.Sync()
}

func (f *flakyFile) Datasync() error {
	if err := f.fs.trip("datasync"); err != nil {
		return err
	}
	return f.File.Datasync()
}

type countFS struct {
	fileio.FS
	mu         sync.Mutex
	open       int
	shortReads int
}

type countFile struct {
	fileio.File
	fs   *countFS
	once sync.Once
}

func (c *countFS) track(f fileio.File, err error) (fileio.File, error) {
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.open++
	c.mu.Unlock()
	return &countFile{File: f, fs: c}, nil
}

func (c *countFS) Create(name string) (fileio.File, error) { return c.track(c.FS.Create(name)) }

func (c *countFS) OpenExisting(name string) (fileio.File, error) {
	return c.track(c.FS.OpenExisting(name))
}

func (c *countFS) handles() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.open
}

func (c *countFS) shortenReads(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.shortReads = n
}

func (f *countFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	short := f.fs.shortReads > 0 && len(p) > 1
	if short {
		f.fs.shortReads--
	}
	f.fs.mu.Unlock()
	if short {
		n, _ := f.File.ReadAt(p[:len(p)-1], off)
		return n, nil
	}
	return f.File.ReadAt(p, off)
}

func (f *countFile) Close() error {
	f.once.Do(func() {
		f.fs.mu.Lock()
		f.fs.open--
		f.fs.mu.Unlock()
	})
	return f.File.Close()
}

func buildLog(es []entry) []byte {
	out := encodeHeader()
	prev := LSN(0)
	for _, e := range es {
		out = appendRecord(out, e.lsn, prev, e.rec)
		prev = e.lsn
	}
	return out
}

func chain(recs ...Record) []entry {
	var es []entry
	at := LSN(HeaderSize)
	for _, r := range recs {
		e := entry{lsn: at, rec: r}
		es = append(es, e)
		at = e.end()
	}
	return es
}
