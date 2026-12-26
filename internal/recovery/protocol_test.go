package recovery

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

type event struct {
	kind string
	page core.PageID
	at   int
}

func (e event) String() string {
	if e.kind == "data-write" {
		return fmt.Sprintf("%s %d", e.kind, e.page)
	}
	return fmt.Sprintf("%s %d", e.kind, e.at)
}

type recFS struct {
	*faultfs.FS
	mu     sync.Mutex
	events []event
	onData func(core.PageID)
}

func (r *recFS) Create(name string) (fileio.File, error) {
	f, err := r.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &recFile{File: f, fs: r, name: name}, nil
}

func (r *recFS) OpenExisting(name string) (fileio.File, error) {
	f, err := r.FS.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	return &recFile{File: f, fs: r, name: name}, nil
}

func (r *recFS) add(e event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recFS) take() []event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.events
	r.events = nil
	return out
}

type recFile struct {
	fileio.File
	fs   *recFS
	name string
}

func (f *recFile) WriteAt(p []byte, off int64) (int, error) {
	if f.name == dataName && off > 0 && off%page.Size == 0 && len(p) == page.Size {
		id := core.PageID(off / page.Size)
		if f.fs.onData != nil {
			f.fs.onData(id)
		}
		f.fs.add(event{kind: "data-write", page: id})
	}
	return f.File.WriteAt(p, off)
}

func (f *recFile) synced(err error) error {
	if err != nil {
		return err
	}
	if f.name == logName {
		img, _ := f.fs.Durable(logName)
		f.fs.add(event{kind: "log-sync", at: len(img)})
	} else {
		f.fs.add(event{kind: "data-sync"})
	}
	return nil
}

func (f *recFile) Sync() error     { return f.synced(f.File.Sync()) }
func (f *recFile) Datasync() error { return f.synced(f.File.Datasync()) }

type logIndex struct {
	mu     sync.Mutex
	log    *wal.Log
	cursor wal.LSN
	last   map[core.PageID]wal.LSN
}

func (x *logIndex) catchUp(t testing.TB) {
	r := x.log.Reader(x.cursor)
	for {
		rec, lsn, err := r.Next()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			t.Errorf("read the log at %d: %v", x.cursor, err)
			return
		}
		end := lsn + wal.LSN(wal.RecordHeaderSize+len(rec.Payload))
		x.cursor = end
		if rec.Type != wal.TypeMTR {
			continue
		}
		lr, err := bufpool.DecodeLogRecord(rec.Payload)
		if err != nil {
			t.Errorf("record %d: %v", lsn, err)
			return
		}
		for _, e := range lr.Entries {
			x.last[e.Page] = end
		}
	}
}

func TestThePoolNeverWritesADataPageBeforeItsLogRecordsAreOnTheDisk(t *testing.T) {
	r := &recFS{FS: faultfs.New()}
	s := mustCreate(t, r, 12)
	x := &logIndex{log: s.Log, cursor: firstRecord, last: map[core.PageID]wal.LSN{}}
	checked, broken := 0, 0
	r.onData = func(id core.PageID) {
		x.mu.Lock()
		defer x.mu.Unlock()
		x.catchUp(t)
		need, ok := x.last[id]
		if !ok {
			return
		}
		img, _ := r.Durable(logName)
		checked++
		if wal.LSN(len(img)) < need {
			broken++
			t.Errorf("page %d written while the log is durable to %d; its last record ends at %d", id, len(img), need)
		}
	}
	tr, _, err := disktree.CreateWith(s.Pool, disktree.Options{Concurrency: disktree.Crabbing})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := heap.Create(s.Pool)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1500; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("key-%05d-%040d", (i*7919)%3000, i)), core.RowID{Page: core.PageID(i), Slot: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := h.Insert([]byte(fmt.Sprintf("row %d %0100d", i, i))); err != nil {
			t.Fatal(err)
		}
		if i%400 == 399 {
			if _, err := s.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.Pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	events := r.take()
	writes, syncs := 0, 0
	for _, e := range events {
		switch e.kind {
		case "data-write":
			writes++
		case "log-sync":
			syncs++
		}
	}
	if checked < 100 || broken != 0 {
		t.Fatalf("checked %d page writes against the log, %d broke the rule", checked, broken)
	}
	t.Logf("%d data page writes, %d log fsyncs, %d writes of logged pages checked against the durable log", writes, syncs, checked)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestACheckpointFollowsTheQuiescedProtocolInOrder(t *testing.T) {
	r := &recFS{FS: faultfs.New()}
	s := mustCreate(t, r, 64)
	tr, _, err := disktree.Create(s.Pool)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("k%04d-%030d", i, i)), core.RowID{Page: 1, Slot: uint16(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	before := s.Pool.DirtyPages()
	meta := s.Pages.Meta()
	if len(before) < 3 {
		t.Fatalf("only %d dirty pages; the test needs a few", len(before))
	}
	r.take()
	res, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	events := r.take()
	firstData, lastData := -1, -1
	for i, e := range events {
		if e.kind == "data-sync" {
			if firstData < 0 {
				firstData = i
			}
			lastData = i
		}
	}
	if firstData < 0 {
		t.Fatalf("the checkpoint never synced the data file: %v", events)
	}
	dirty := map[core.PageID]bool{}
	for _, d := range before {
		dirty[d.ID] = true
	}
	written := map[core.PageID]bool{}
	logBefore, logAfter := 0, 0
	for i, e := range events {
		switch {
		case e.kind == "data-write" && dirty[e.page]:
			if i > firstData {
				t.Fatalf("dirty page %d was written after the data fsync: %v", e.page, events)
			}
			written[e.page] = true
		case e.kind == "log-sync" && i < firstData:
			logBefore = e.at
		case e.kind == "log-sync" && i > lastData:
			logAfter = e.at
		}
	}
	if len(written) != len(before) {
		t.Fatalf("the checkpoint wrote %d of %d dirty pages", len(written), len(before))
	}
	if wal.LSN(logBefore) <= res.BeginLSN {
		t.Fatalf("before the data fsync the log was durable to %d, not past CKPT_BEGIN at %d", logBefore, res.BeginLSN)
	}
	if wal.LSN(logAfter) <= res.EndLSN {
		t.Fatalf("after the data fsync the log was durable to %d, not past CKPT_END at %d", logAfter, res.EndLSN)
	}
	if res.RedoLSN != res.BeginLSN || res.Dirty != len(before) || res.Written != uint64(len(before)) || res.Cleaned != len(before) {
		t.Fatalf("result %+v for %d dirty pages", res, len(before))
	}
	rd := s.Log.Reader(res.BeginLSN)
	rec, _, err := rd.Next()
	if err != nil || rec.Type != wal.TypeCkptBegin {
		t.Fatalf("no CKPT_BEGIN at %d: %v", res.BeginLSN, err)
	}
	b, err := DecodeBegin(rec.Payload)
	if err != nil || fmt.Sprint(b.DPT) != fmt.Sprint(before) || b.RedoLSN != res.RedoLSN {
		t.Fatalf("CKPT_BEGIN holds %+v (%v), want the dirty pages %+v", b, err, before)
	}
	rec, lsn, err := rd.Next()
	if err != nil || rec.Type != wal.TypeCkptEnd || lsn != res.EndLSN {
		t.Fatalf("the record after CKPT_BEGIN is %d at %d (%v), want CKPT_END at %d", rec.Type, lsn, err, res.EndLSN)
	}
	if e, err := DecodeEnd(rec.Payload); err != nil || e.Begin != res.BeginLSN {
		t.Fatalf("CKPT_END points at %d (%v)", e.Begin, err)
	}
	if len(s.Pool.DirtyPages()) != 0 {
		t.Fatalf("pages are still dirty after a checkpoint: %+v", s.Pool.DirtyPages())
	}
	now := s.Pages.Meta()
	if now.RedoLSN != uint64(res.RedoLSN) || now.CkptLSN != uint64(res.EndLSN) {
		t.Fatalf("the store remembers redo %d ckpt %d, want %d %d", now.RedoLSN, now.CkptLSN, res.RedoLSN, res.EndLSN)
	}
	if d := s.Pages.Durable(); d.RedoLSN != meta.RedoLSN || d.CkptLSN != meta.CkptLSN {
		t.Fatalf("the data file holds redo %d ckpt %d, want the previous checkpoint's %d %d (one behind)", d.RedoLSN, d.CkptLSN, meta.RedoLSN, meta.CkptLSN)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTheDataFileRemembersTheRedoPointOneCheckpointLate(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	prev := s.Pages.Meta().RedoLSN
	if prev == 0 {
		t.Fatalf("Create did not checkpoint")
	}
	for i := 0; i < 3; i++ {
		res, err := s.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		if got := s.Pages.Durable().RedoLSN; got != prev {
			t.Fatalf("checkpoint %d: the file holds redo %d, want the previous %d", i, got, prev)
		}
		prev = uint64(res.RedoLSN)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, rep := mustOpen(t, d, 8)
	if uint64(rep.Start) <= prev || rep.Records != 2 || rep.Checkpoint != rep.Start {
		t.Fatalf("a clean close left redo at %d with %d records to scan, want past %d and only Close's own checkpoint", rep.Start, rep.Records, prev)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
