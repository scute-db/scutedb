package recovery

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/wal"
)

func fillHeap(t testing.TB, h *heap.Heap, n int, tag string) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := h.Insert([]byte(fmt.Sprintf("%s-%04d-%s", tag, i, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"))); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
}

func liveRows(t testing.TB, s *Store, head core.PageID) int {
	t.Helper()
	h, err := heap.Open(s.Pool, head)
	if err != nil {
		t.Fatalf("heap.Open: %v", err)
	}
	if err := h.Validate(); err != nil {
		t.Fatalf("heap Validate: %v", err)
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatalf("heap Stats: %v", err)
	}
	return st.Live
}

func firstByte(t testing.TB, s *Store, id core.PageID) byte {
	t.Helper()
	return pageBytes(t, s, id)[page.HeaderSize+1]
}

func crashAfterTheDataCheckpoint(t testing.TB, d *faultfs.FS, s *Store, plan faultfs.CrashPlan) wal.LSN {
	t.Helper()
	before := s.Pages.Durable().Checkpoint
	done := make(chan error, 1)
	gate := d.GateSync(logName)
	go func() {
		_, err := s.Checkpoint()
		done <- err
	}()
	for {
		select {
		case err := <-done:
			gate.Release()
			t.Fatalf("the checkpoint finished (%v) before a log fsync that follows its data checkpoint", err)
		case <-gate.Waiting():
		}
		if s.Pages.Durable().Checkpoint != before {
			break
		}
		next := d.GateSync(logName)
		gate.Release()
		gate = next
	}
	flushed := s.Log.FlushedLSN()
	d.Crash(plan)
	gate.Release()
	if err := <-done; err == nil {
		t.Fatalf("a checkpoint cut off before its CKPT_END was durable reported success")
	}
	return flushed
}

type failLogAfterDataSync struct {
	*faultfs.FS
	armed atomic.Bool
}

func (a *failLogAfterDataSync) Create(name string) (fileio.File, error) {
	f, err := a.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &armedFile{File: f, fs: a, name: name}, nil
}

func (a *failLogAfterDataSync) OpenExisting(name string) (fileio.File, error) {
	f, err := a.FS.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	return &armedFile{File: f, fs: a, name: name}, nil
}

type armedFile struct {
	fileio.File
	fs   *failLogAfterDataSync
	name string
}

func (f *armedFile) after(err error) error {
	if err == nil && f.name == dataName && f.fs.armed.Load() {
		f.fs.FS.FailSyncs(logName, 1)
	}
	return err
}

func (f *armedFile) Sync() error     { return f.after(f.File.Sync()) }
func (f *armedFile) Datasync() error { return f.after(f.File.Datasync()) }

func checkpointWhoseCkptEndFsyncFails(t *testing.T, d *failLogAfterDataSync, s *Store) {
	t.Helper()
	d.armed.Store(true)
	_, err := s.Checkpoint()
	d.armed.Store(false)
	if err == nil {
		t.Fatalf("the checkpoint should have failed at its CKPT_END fsync")
	}
	d.Crash(faultfs.KeepNone())
	s.Discard()
}

func TestACleanCloseAfterChangesCanBeReopened(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 20)
	h, head, err := heap.Create(s.Pool)
	if err != nil {
		t.Fatalf("heap.Create: %v", err)
	}
	fillHeap(t, h, 50, "a")
	id := newPageWith(t, s, 0x33)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s, rep := mustOpen(t, d, 20)
	if rep.Records == 0 || rep.Checkpoint != rep.Start {
		t.Fatalf("the restart after a clean Close did not start at Close's checkpoint: %+v", rep)
	}
	if n := liveRows(t, s, head); n != 50 {
		t.Fatalf("%d live rows after a clean Close, want 50", n)
	}
	if got := firstByte(t, s, id); got != 0x33 {
		t.Fatalf("page %d byte is %#x, want 0x33", id, got)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s, _ = mustOpen(t, d, 20)
	if n := liveRows(t, s, head); n != 50 {
		t.Fatalf("%d live rows after a second clean Close, want 50", n)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestAPowerCutAfterTheDataCheckpointButBeforeCkptEndIsDurableStillRecovers(t *testing.T) {
	for name, plan := range map[string]faultfs.CrashPlan{
		"keep none": faultfs.KeepNone(),
		"keep all":  faultfs.KeepAll(),
		"random 1":  faultfs.RandomPlan(1),
		"random 2":  faultfs.RandomPlan(2),
	} {
		t.Run(name, func(t *testing.T) {
			d := faultfs.New()
			s := mustCreate(t, d, 20)
			h, head, err := heap.Create(s.Pool)
			if err != nil {
				t.Fatalf("heap.Create: %v", err)
			}
			fillHeap(t, h, 50, "a")
			if err := s.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if _, err := s.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			fillHeap(t, h, 50, "b")
			if err := s.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			crashAfterTheDataCheckpoint(t, d, s, plan)
			s.Discard()
			s, _, err = Open(d, dataName, logName, opts(20))
			if err != nil {
				t.Fatalf("restart after a power cut between the data checkpoint and CKPT_END: %v", err)
			}
			if n := liveRows(t, s, head); n != 100 {
				t.Fatalf("%d live rows after the restart, want 100", n)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
}

func TestAPowerCutBetweenTheDataFsyncAndCkptEndOfAnOrdinaryCheckpointStillRecovers(t *testing.T) {
	d := &failLogAfterDataSync{FS: faultfs.New()}
	s := mustCreate(t, d, 8)
	a := newPageWith(t, s, 0x11)
	res, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if res.Dirty == 0 {
		t.Fatalf("the first checkpoint saw no dirty page")
	}
	b := newPageWith(t, s, 0x22)
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	checkpointWhoseCkptEndFsyncFails(t, d, s)
	s, _, err = Open(d, dataName, logName, opts(8))
	if err != nil {
		t.Fatalf("reopen after a power cut between the data fsync and CKPT_END: %v", err)
	}
	defer s.Close()
	for id, want := range map[core.PageID]byte{a: 0x11, b: 0x22} {
		if got := firstByte(t, s, id); got != want {
			t.Fatalf("page %d byte is %#x, want %#x", id, got, want)
		}
	}
}

func TestAPowerCutInTheFirstCheckpointAfterARestartThatRedidPagesStillRecovers(t *testing.T) {
	d := &failLogAfterDataSync{FS: faultfs.New()}
	s := mustCreate(t, d, 8)
	id := newPageWith(t, s, 0x5A)
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepNone())
	s.Discard()
	s, rep := mustOpen(t, d, 8)
	if rep.Final.Dirty == 0 {
		t.Fatalf("the restart redid nothing: %+v", rep)
	}
	checkpointWhoseCkptEndFsyncFails(t, d, s)
	s, rep, err := Open(d, dataName, logName, opts(8))
	if err != nil {
		t.Fatalf("reopen after a power cut in the first checkpoint after a restart: %v", err)
	}
	defer s.Close()
	if rep.RedoFrom != rep.Start {
		t.Fatalf("redo starts at %d, before the durable redo point %d", rep.RedoFrom, rep.Start)
	}
	if got := firstByte(t, s, id); got != 0x5A {
		t.Fatalf("page %d byte is %#x, want 0x5a", id, got)
	}
}

type syncTrigger struct {
	*faultfs.FS
	writes bool
	mu     sync.Mutex
	n      int
	at     int
	plan   faultfs.CrashPlan
	fired  bool
}

func (s *syncTrigger) arm(at int, plan faultfs.CrashPlan) {
	s.mu.Lock()
	s.n, s.at, s.plan, s.fired = 0, at, plan, false
	s.mu.Unlock()
}

func (s *syncTrigger) fire() {
	s.mu.Lock()
	hit := !s.fired
	s.fired, s.at = true, 0
	plan := s.plan
	s.mu.Unlock()
	if hit {
		s.FS.Crash(plan)
	}
}

func (s *syncTrigger) hasFired() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fired
}

func (s *syncTrigger) tick() bool {
	s.mu.Lock()
	hit := false
	if s.at > 0 && !s.fired {
		s.n++
		hit = s.n == s.at
	}
	if hit {
		s.fired = true
	}
	plan := s.plan
	s.mu.Unlock()
	if hit {
		s.FS.Crash(plan)
	}
	return hit
}

func (s *syncTrigger) Create(name string) (fileio.File, error) {
	f, err := s.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &triggerFile{File: f, fs: s}, nil
}

func (s *syncTrigger) OpenExisting(name string) (fileio.File, error) {
	f, err := s.FS.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	return &triggerFile{File: f, fs: s}, nil
}

func (s *syncTrigger) SyncDir(dir string) error {
	if s.tick() {
		return faultfs.ErrCrashed
	}
	return s.FS.SyncDir(dir)
}

type triggerFile struct {
	fileio.File
	fs *syncTrigger
}

func (f *triggerFile) WriteAt(p []byte, off int64) (int, error) {
	if f.fs.writes {
		f.fs.tick()
	}
	return f.File.WriteAt(p, off)
}

func (f *triggerFile) Sync() error {
	f.fs.tick()
	return f.File.Sync()
}

func (f *triggerFile) Datasync() error {
	f.fs.tick()
	return f.File.Datasync()
}

func TestAPowerCutAtAnyFsyncInsideCreateLeavesFilesThatOpenAccepts(t *testing.T) {
	plans := map[string]faultfs.CrashPlan{
		"keep none": faultfs.KeepNone(),
		"keep all":  faultfs.KeepAll(),
		"random 7":  faultfs.RandomPlan(7),
	}
	for name, plan := range plans {
		for at := 1; ; at++ {
			d := &syncTrigger{FS: faultfs.New()}
			d.arm(at, plan)
			s, err := Create(d, dataName, logName, opts(20))
			if !d.hasFired() {
				if err != nil {
					t.Fatalf("%s: Create with no crash: %v", name, err)
				}
				if at < 4 {
					t.Fatalf("%s: Create made only %d fsyncs", name, at-1)
				}
				s.Close()
				break
			}
			if err == nil {
				s.Discard()
			}
			d.arm(0, faultfs.CrashPlan{})
			s, _, oerr := Open(d, dataName, logName, opts(20))
			if oerr != nil {
				var cerr error
				if s, cerr = Create(d, dataName, logName, opts(20)); cerr != nil {
					t.Fatalf("%s, power cut at fsync %d of Create: Open says %v and Create says %v", name, at, oerr, cerr)
				}
			}
			h, head, err := heap.Create(s.Pool)
			if err != nil {
				t.Fatalf("%s, power cut at fsync %d: heap.Create: %v", name, at, err)
			}
			fillHeap(t, h, 5, "x")
			if err := s.Close(); err != nil {
				t.Fatalf("%s, power cut at fsync %d: Close: %v", name, at, err)
			}
			s, _ = mustOpen(t, d, 20)
			if n := liveRows(t, s, head); n != 5 {
				t.Fatalf("%s, power cut at fsync %d: %d rows, want 5", name, at, n)
			}
			s.Close()
		}
	}
}

func TestOpenCreatesAMissingLogOnlyForADataFileThatNeverHeldAnything(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 8)
	newPageWith(t, s, 0x44)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Remove(logName); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Open(d, dataName, logName, opts(8)); err == nil {
		t.Fatalf("Open made a fresh log for a data file that holds pages")
	}
	if _, err := d.OpenExisting(logName); err == nil {
		t.Fatalf("a refused Open left a log behind")
	}
}
