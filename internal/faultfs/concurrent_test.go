package faultfs_test

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func TestManyGoroutinesWritingAndSyncingThroughCrashesAndRestartsEndConsistent(t *testing.T) {
	const workers, records, recSize = 6, 40, 100
	d := faultfs.New()
	name := func(w int) string { return fmt.Sprintf("d%d/f%d", w%2, w) }
	record := func(w, k int) []byte { return bytes.Repeat([]byte{byte(w*50 + k + 1)}, recSize) }
	calm := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			pass := func() error {
				f, err := d.Create(name(w))
				if err != nil {
					return err
				}
				defer f.Close()
				for k := 0; k < records; k++ {
					if _, err := f.WriteAt(record(w, k), int64(k*recSize)); err != nil {
						return err
					}
					if k%8 == 7 {
						if err := f.Sync(); err != nil {
							return err
						}
					}
				}
				return f.Datasync()
			}
			for {
				select {
				case <-calm:
					if err := pass(); err != nil {
						errs <- fmt.Errorf("worker %d, final pass: %w", w, err)
					}
					return
				default:
				}
				err := pass()
				if err != nil && !errors.Is(err, faultfs.ErrClosed) && !errors.Is(err, faultfs.ErrCrashed) && !errors.Is(err, faultfs.ErrSyncFailed) {
					errs <- fmt.Errorf("worker %d: %w", w, err)
					return
				}
			}
		}(w)
	}
	for i := 0; i < 100; i++ {
		w := i % workers
		switch i % 6 {
		case 0:
			d.Restart()
		case 1:
			d.Crash(faultfs.RandomPlan(int64(i)))
		case 2:
			d.SyncDir("d0")
			d.SyncDir("d1")
		case 3:
			d.FailSyncs(name(w), 1)
			d.Evict(name(w), 0)
		case 4:
			d.Pending(name(w))
			d.Durable(name(w))
			d.SyncCount(name(w))
		case 5:
			if f, err := d.OpenExisting(name(w)); err == nil {
				buf := make([]byte, recSize)
				f.ReadAt(buf, 0)
				f.Close()
			}
		}
		runtime.Gosched()
	}
	for w := 0; w < workers; w++ {
		d.FailSyncs(name(w), 0)
	}
	close(calm)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	for _, dir := range []string{"d0", "d1"} {
		if err := d.SyncDir(dir); err != nil {
			t.Fatal(err)
		}
	}
	d.Crash(faultfs.KeepNone())
	for w := 0; w < workers; w++ {
		got := reopenAndRead(t, d, name(w))
		var want []byte
		for k := 0; k < records; k++ {
			want = append(want, record(w, k)...)
		}
		expectBytes(t, name(w), got, want)
	}
}

func TestConcurrentSyncsOfOneFileEachCountOnceAndLoseNothing(t *testing.T) {
	const writers = 16
	d := newSynced(t, "log")
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			f, err := d.OpenExisting("log")
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := f.WriteAt([]byte{byte(i + 1)}, int64(i)); err != nil {
				t.Error(err)
			}
			if err := f.Sync(); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if got := d.SyncCount("log"); got != writers+1 {
		t.Fatalf("SyncCount = %d, want %d", got, writers+1)
	}
	d.Crash(faultfs.KeepNone())
	want := make([]byte, writers)
	for i := range want {
		want[i] = byte(i + 1)
	}
	expectBytes(t, "after every writer synced", reopenAndRead(t, d, "log"), want)
}

func hammer(calls []func()) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, c := range calls {
		wg.Add(1)
		go func(c func()) {
			defer wg.Done()
			<-start
			for i := 0; i < 100; i++ {
				c()
			}
		}(c)
	}
	close(start)
	wg.Wait()
}

func TestEveryCallIsSafeAlongsideEveryOtherCall(t *testing.T) {
	d := newSynced(t, "a", "b")
	writer, truncater, sizer := mustOpen(t, d, "a"), mustOpen(t, d, "a"), mustOpen(t, d, "a")
	reader, syncer, datasyncer := mustOpen(t, d, "a"), mustOpen(t, d, "a"), mustOpen(t, d, "a")
	buf := make([]byte, 4)
	hammer([]func(){
		func() { writer.WriteAt([]byte("w"), 2) },
		func() { truncater.Truncate(3) },
		func() { sizer.Size() },
		func() { reader.ReadAt(buf, 0) },
		func() { syncer.Sync() },
		func() { datasyncer.Datasync() },
		func() { d.Create("c") },
		func() { d.Remove("c") },
		func() { d.OpenExisting("c") },
		func() { d.SyncDir(".") },
		func() { d.DirSyncCount(".") },
		func() { d.GateSync("a").Release() },
		func() { d.FailSyncs("a", 1) },
		func() { d.Evict("a", 0) },
		func() { d.Pending("a") },
		func() { d.Durable("a") },
		func() { d.SyncCount("a") },
	})
	survivor := mustOpen(t, d, "b")
	hammer([]func(){
		func() { d.Restart() },
		func() { d.Crash(faultfs.KeepAll()) },
		func() { survivor.Size() },
		func() {
			if f, err := d.OpenExisting("b"); err == nil {
				f.Close()
			}
		},
	})
	if _, err := survivor.Size(); err == nil {
		t.Fatal("a handle opened before a hundred restarts and crashes still works")
	}
	if got := reopenAndRead(t, d, "b"); len(got) != 0 {
		t.Fatalf("b reads %d bytes after the storm; nothing ever wrote to it", len(got))
	}
}
