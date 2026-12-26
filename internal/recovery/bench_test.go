package recovery

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

const benchPages = 1024

func benchStore(b *testing.B, frames int) (*Store, []core.PageID) {
	b.Helper()
	dir := b.TempDir()
	s, err := Create(fileio.OS, filepath.Join(dir, "data.db"), filepath.Join(dir, "wal"), opts(frames))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	ids := make([]core.PageID, benchPages)
	m := s.Pool.Begin()
	for i := range ids {
		id, err := m.Alloc(page.KindHeap)
		if err != nil {
			b.Fatal(err)
		}
		ids[i] = id
	}
	if err := m.Commit(); err != nil {
		b.Fatal(err)
	}
	if _, err := s.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	return s, ids
}

func touch(s *Store, id core.PageID, v byte) error {
	m := s.Pool.Begin()
	f, err := m.Fetch(id)
	if err != nil {
		return err
	}
	if err := m.WLatch(f); err != nil {
		return err
	}
	p := f.Page()
	for i := 0; i < 64; i++ {
		p[200+i] = v + byte(i)
	}
	return m.Commit()
}

func mustTouch(b *testing.B, s *Store, id core.PageID, v byte) {
	if err := touch(s, id, v); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkMakingOneSmallChangeDurable(b *testing.B) {
	b.Run("append to the log and fsync it", func(b *testing.B) {
		s, ids := benchStore(b, benchPages+16)
		r := rand.New(rand.NewSource(1))
		for _, id := range ids {
			mustTouch(b, s, id, 1)
		}
		if err := s.Commit(); err != nil {
			b.Fatal(err)
		}
		start := s.Log.Stats().BytesWritten
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			mustTouch(b, s, ids[r.Intn(len(ids))], byte(i))
			if err := s.Commit(); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(s.Log.Stats().BytesWritten-start)/float64(b.N), "log-bytes/op")
	})
	b.Run("no log: write the page in place and fsync the data file", func(b *testing.B) {
		st, err := pagestore.Create(filepath.Join(b.TempDir(), "data.db"))
		if err != nil {
			b.Fatal(err)
		}
		defer st.Close()
		pool, err := bufpool.New(st, opts(benchPages+16))
		if err != nil {
			b.Fatal(err)
		}
		ids := make([]core.PageID, benchPages)
		for i := range ids {
			f, err := pool.NewPage(page.KindHeap)
			if err != nil {
				b.Fatal(err)
			}
			ids[i] = f.ID()
			if err := pool.Unpin(f, true); err != nil {
				b.Fatal(err)
			}
		}
		if err := pool.FlushAll(); err != nil {
			b.Fatal(err)
		}
		if err := st.Checkpoint(); err != nil {
			b.Fatal(err)
		}
		r := rand.New(rand.NewSource(1))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := ids[r.Intn(len(ids))]
			f, err := pool.Fetch(id)
			if err != nil {
				b.Fatal(err)
			}
			for j := 0; j < 64; j++ {
				f.Page()[200+j] = byte(i + j)
			}
			if err := pool.Unpin(f, true); err != nil {
				b.Fatal(err)
			}
			if err := pool.Flush(id); err != nil {
				b.Fatal(err)
			}
			if err := st.Sync(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkGroupCommitWithManyCommitters(b *testing.B) {
	for _, n := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("committers=%d", n), func(b *testing.B) {
			s, ids := benchStore(b, benchPages+16)
			for _, id := range ids {
				mustTouch(b, s, id, 1)
			}
			if err := s.Commit(); err != nil {
				b.Fatal(err)
			}
			before := s.Log.Stats().Fsyncs
			var next atomic.Int64
			var wg sync.WaitGroup
			b.ResetTimer()
			for w := 0; w < n; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					for {
						i := next.Add(1)
						if i > int64(b.N) {
							return
						}
						if err := touch(s, ids[(w*16+int(i))%len(ids)], byte(i)); err != nil {
							b.Error(err)
							return
						}
						if err := s.Commit(); err != nil {
							b.Error(err)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			b.StopTimer()
			b.ReportMetric(float64(b.N)/float64(s.Log.Stats().Fsyncs-before), "commits/fsync")
		})
	}
}
