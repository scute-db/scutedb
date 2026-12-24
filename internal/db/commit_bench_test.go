package db

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

func benchDB(b *testing.B, fsys fileio.FS, path string) *DB {
	b.Helper()
	d, err := CreateWith(path, Options{Frames: 16384, FS: fsys})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := d.CreateTable("users", userCols, []string{"id"}); err != nil {
		b.Fatal(err)
	}
	return d
}

func insertAndCommit(b *testing.B, fsys fileio.FS, path string, committers int) {
	d := benchDB(b, fsys, path)
	before := d.Log().Stats()
	var next atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, committers)
	b.ResetTimer()
	for g := 0; g < committers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1) - 1
				if i >= int64(b.N) {
					return
				}
				tx := d.Begin()
				if _, err := tx.Insert("users", killRow(i)); err != nil {
					errs <- err
					return
				}
				if err := tx.Commit(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	select {
	case err := <-errs:
		b.Fatal(err)
	default:
	}
	st := d.Log().Stats()
	fsyncs := st.Fsyncs - before.Fsyncs
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "commits/s")
	if fsyncs > 0 {
		b.ReportMetric(float64(b.N)/float64(fsyncs), "commits/fsync")
	}
	b.ReportMetric(float64(st.BytesWritten-before.BytesWritten)/float64(b.N), "logB/commit")
	if err := d.Close(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkInsertAndCommit(b *testing.B) {
	for _, n := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("real-disk/%d-committers", n), func(b *testing.B) {
			insertAndCommit(b, nil, filepath.Join(b.TempDir(), "bench.db"), n)
		})
	}
	for _, n := range []int{1, 16} {
		b.Run(fmt.Sprintf("fake-disk/%d-committers", n), func(b *testing.B) {
			insertAndCommit(b, faultfs.New(), "bench.db", n)
		})
	}
}

func BenchmarkRestartRedo(b *testing.B) {
	for _, rows := range []int64{1000, 10000} {
		b.Run(fmt.Sprintf("fake-disk/%d-rows-in-the-log", rows), func(b *testing.B) {
			fsys := faultfs.New()
			d := benchDB(b, fsys, "bench.db")
			if err := killInsert(d, 0, rows); err != nil {
				b.Fatal(err)
			}
			img := frozen{}
			fsys.Restart()
			d.Close()
			for name, into := range map[string]*[]byte{"bench.db": &img.data, LogPath("bench.db"): &img.log} {
				f, err := fsys.OpenExisting(name)
				if err != nil {
					b.Fatal(err)
				}
				size, _ := f.Size()
				*into = make([]byte, size)
				if _, err := f.ReadAt(*into, 0); err != nil {
					b.Fatal(err)
				}
				f.Close()
			}
			records := 0
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				fresh := faultfs.New()
				for name, bytes := range map[string][]byte{"bench.db": img.data, LogPath("bench.db"): img.log} {
					f, err := fresh.Create(name)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := f.WriteAt(bytes, 0); err != nil {
						b.Fatal(err)
					}
					f.Sync()
					f.Close()
				}
				fresh.SyncDir(".")
				b.StartTimer()
				back, err := OpenWith("bench.db", Options{Frames: 16384, FS: fresh})
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				records = back.Recovery().MTRs
				back.Close()
				b.StartTimer()
			}
			b.ReportMetric(float64(records), "records")
			b.ReportMetric(float64(len(img.log))/1024, "logKiB")
		})
	}
}
