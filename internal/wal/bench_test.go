package wal

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

const benchPage = 4096

func benchLog(b *testing.B, fsys fileio.FS) *Log {
	b.Helper()
	name := logName
	if fsys == fileio.OS {
		name = filepath.Join(b.TempDir(), "wal")
	}
	l, err := Create(fsys, name)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { l.Close() })
	return l
}

func BenchmarkLogAppendAndFlushOnARealFile(b *testing.B) {
	for _, size := range []int{100, benchPage - RecordHeaderSize} {
		b.Run(fmt.Sprintf("record=%dB", size+RecordHeaderSize), func(b *testing.B) {
			l := benchLog(b, fileio.OS)
			r := Record{Type: 1, Payload: make([]byte, size)}
			b.SetBytes(int64(size + RecordHeaderSize))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				lsn, err := l.Append(r)
				if err != nil {
					b.Fatal(err)
				}
				if err := l.Flush(lsn); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkRandomPageWriteAndDatasyncOnARealFile(b *testing.B) {
	const pages = 4096
	f, err := fileio.Open(filepath.Join(b.TempDir(), "pages"))
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(pages * benchPage); err != nil {
		b.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	buf := make([]byte, benchPage)
	b.SetBytes(benchPage)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf[0] = byte(i)
		if _, err := f.WriteAt(buf, int64(rng.Intn(pages))*benchPage); err != nil {
			b.Fatal(err)
		}
		if err := f.Datasync(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLogAppendOnlyNoFlush(b *testing.B) {
	newLog := func() *Log {
		l, err := Create(faultfs.New(), logName)
		if err != nil {
			b.Fatal(err)
		}
		return l
	}
	l := newLog()
	r := Record{Type: 1, Payload: make([]byte, 100)}
	b.SetBytes(int64(100 + RecordHeaderSize))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.Append(r); err != nil {
			b.Fatal(err)
		}
		if i%65536 == 65535 {
			b.StopTimer()
			if err := l.Close(); err != nil {
				b.Fatal(err)
			}
			l = newLog()
			b.StartTimer()
		}
	}
	b.StopTimer()
	l.Close()
}

func BenchmarkGroupCommitOnARealFile(b *testing.B) {
	for _, committers := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("committers=%d", committers), func(b *testing.B) {
			l := benchLog(b, fileio.OS)
			var next int64
			var wg sync.WaitGroup
			errs := make(chan error, committers)
			b.ResetTimer()
			for c := 0; c < committers; c++ {
				wg.Add(1)
				go func(c int) {
					defer wg.Done()
					r := Record{Type: 1, Txn: uint64(c), Payload: make([]byte, 100)}
					for atomic.AddInt64(&next, 1) <= int64(b.N) {
						lsn, err := l.Append(r)
						if err == nil {
							err = l.Flush(lsn)
						}
						if err != nil {
							errs <- err
							return
						}
					}
				}(c)
			}
			wg.Wait()
			b.StopTimer()
			close(errs)
			for err := range errs {
				b.Fatal(err)
			}
			st := l.Stats()
			b.ReportMetric(float64(b.N)/float64(st.Fsyncs), "commits/fsync")
		})
	}
}

func BenchmarkOpenOfALogOnARealFile(b *testing.B) {
	for _, mib := range []int{1, 16, 64} {
		b.Run(fmt.Sprintf("log=%dMiB", mib), func(b *testing.B) {
			name := filepath.Join(b.TempDir(), "wal")
			l, err := Create(fileio.OS, name)
			if err != nil {
				b.Fatal(err)
			}
			r := Record{Type: 1, Payload: make([]byte, benchPage-RecordHeaderSize)}
			for l.Tail() < LSN(mib<<20) {
				if _, err := l.Append(r); err != nil {
					b.Fatal(err)
				}
			}
			size := int64(l.Tail())
			if err := l.Close(); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(size)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				l, err := Open(fileio.OS, name)
				if err != nil {
					b.Fatal(err)
				}
				if err := l.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
