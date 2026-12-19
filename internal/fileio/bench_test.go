package fileio

import (
	"path/filepath"
	"testing"
)

func benchWritePage(b *testing.B, flush func(*OSFile) error) {
	f, err := Open(filepath.Join(b.TempDir(), "bench"))
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	page := make([]byte, 4096)
	b.SetBytes(int64(len(page)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page[0] = byte(i)
		if _, err := f.WriteAt(page, int64(i%16)*4096); err != nil {
			b.Fatal(err)
		}
		if err := flush(f); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWriteOnePageWithNoSync(b *testing.B) {
	benchWritePage(b, func(*OSFile) error { return nil })
}

func BenchmarkWriteOnePageThenSync(b *testing.B) { benchWritePage(b, (*OSFile).Sync) }

func BenchmarkWriteOnePageThenDatasync(b *testing.B) { benchWritePage(b, (*OSFile).Datasync) }
