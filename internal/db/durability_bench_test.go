package db

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

func insertWithCheckpoints(b *testing.B, fsys fileio.FS, path string, every int) {
	d, err := CreateWith(path, Options{Frames: 16384, FS: fsys})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := d.CreateTable("users", userCols, []string{"id"}); err != nil {
		b.Fatal(err)
	}
	tx := d.Begin()
	checkpoints := 0
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := tx.Insert("users", killRow(int64(i))); err != nil {
			b.Fatal(err)
		}
		if (i+1)%every == 0 {
			if err := d.Checkpoint(); err != nil {
				b.Fatal(err)
			}
			checkpoints++
		}
	}
	if b.N%every != 0 {
		if err := d.Checkpoint(); err != nil {
			b.Fatal(err)
		}
		checkpoints++
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	b.ReportMetric(float64(checkpoints), "checkpoints")
	if err := d.Close(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkInsertsWithACheckpointEvery(b *testing.B) {
	for _, every := range []int{1, 100, 10000} {
		b.Run(fmt.Sprintf("real-disk/%d-rows", every), func(b *testing.B) {
			insertWithCheckpoints(b, nil, filepath.Join(b.TempDir(), "bench.db"), every)
		})
	}
	for _, every := range []int{1, 100, 10000} {
		b.Run(fmt.Sprintf("fake-disk/%d-rows", every), func(b *testing.B) {
			insertWithCheckpoints(b, faultfs.New(), "bench.db", every)
		})
	}
}
