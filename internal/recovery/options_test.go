package recovery

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
)

type countingSource struct {
	bufpool.Source
	reads, writes atomic.Int64
}

func (c *countingSource) Read(id core.PageID) (page.Page, error) {
	c.reads.Add(1)
	return c.Source.Read(id)
}

func (c *countingSource) Write(p page.Page) error {
	c.writes.Add(1)
	return c.Source.Write(p)
}

func TestCreateWithAndOpenWithPutTheGivenSourceBetweenThePoolAndTheStore(t *testing.T) {
	d := faultfs.New()
	var made []*countingSource
	o := Options{Pool: opts(8), Source: func(s bufpool.Source) bufpool.Source {
		c := &countingSource{Source: s}
		made = append(made, c)
		return c
	}}
	s, err := CreateWith(d, dataName, logName, o)
	if err != nil {
		t.Fatal(err)
	}
	if len(made) != 1 || s.Pool == nil {
		t.Fatalf("CreateWith wrapped the store %d times", len(made))
	}
	tr, root, err := disktree.Create(s.Pool)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("%05d-%s", i, strings.Repeat("k", 90))), core.RowID{Page: 9, Slot: uint16(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	if made[0].writes.Load() == 0 {
		t.Fatal("an 8-frame pool held a 2000-key tree without one write through the wrapped source")
	}
	d.Crash(faultfs.KeepNone())
	if err := s.Discard(); err == nil {
		t.Fatal("Discard after a power cut reported no error from either file")
	}
	s, rep, err := OpenWith(d, dataName, logName, o)
	if err != nil {
		t.Fatal(err)
	}
	if len(made) != 2 || rep.MTRs == 0 || made[1].writes.Load() == 0 {
		t.Fatalf("OpenWith: %d sources, %d records redone, %d writes through the wrapped source", len(made), rep.MTRs, made[1].writes.Load())
	}
	back, err := disktree.Open(s.Pool, root)
	if err != nil {
		t.Fatal(err)
	}
	if err := back.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

var errRefusedClose = errors.New("injected close failure")

type stubbornFS struct {
	*faultfs.FS
	refuse atomic.Bool
}

type stubbornFile struct {
	fileio.File
	fs *stubbornFS
}

func (s *stubbornFS) Create(name string) (fileio.File, error) {
	f, err := s.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &stubbornFile{File: f, fs: s}, nil
}

func (f *stubbornFile) Close() error {
	err := f.File.Close()
	if f.fs.refuse.Load() {
		return errors.Join(errRefusedClose, err)
	}
	return err
}

func TestDiscardDropsTheUnflushedLogTailAndReportsAFileThatDidNotClose(t *testing.T) {
	d := &stubbornFS{FS: faultfs.New()}
	s, err := Create(d, dataName, logName, opts(64))
	if err != nil {
		t.Fatal(err)
	}
	tr, _, err := disktree.Create(s.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	durable := s.Log.FlushedLSN()
	if err := tr.Put([]byte("never committed"), core.RowID{Page: 1, Slot: 1}); err != nil {
		t.Fatal(err)
	}
	if s.Log.Tail() == durable {
		t.Fatal("the Put appended nothing")
	}
	syncs := d.SyncCount(logName)
	d.refuse.Store(true)
	if err := s.Discard(); !errors.Is(err, errRefusedClose) {
		t.Fatalf("both files refused to close, yet Discard returned %v", err)
	}
	if got := d.SyncCount(logName); got != syncs {
		t.Fatalf("Discard made %d fsyncs of the log; it must drop the tail, not write it", got-syncs)
	}
	if ops, err := d.Pending(logName); err != nil || len(ops) != 0 {
		t.Fatalf("Discard left %d log writes pending (%v)", len(ops), err)
	}
	if img, ok := d.Durable(logName); !ok || len(img) != int(durable) {
		t.Fatalf("after Discard the log on disk is %d bytes, want the %d that were durable before", len(img), durable)
	}
	if err := s.Discard(); !errors.Is(err, ErrClosed) {
		t.Fatalf("a second Discard returned %v", err)
	}
}
