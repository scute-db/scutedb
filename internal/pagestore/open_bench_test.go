package pagestore

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/page"
)

func BenchmarkOpeningAStoreOnARealFile(b *testing.B) {
	for _, pages := range []int{16, 1024, 16384} {
		b.Run(fmt.Sprintf("pages=%d", pages), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "open.db")
			s, err := Create(path)
			if err != nil {
				b.Fatal(err)
			}
			for i := 1; i < pages; i++ {
				if _, err := s.Allocate(page.KindHeap); err != nil {
					b.Fatal(err)
				}
			}
			if err := s.Close(); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(pages) * page.Size)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s, err := Open(path)
				if err != nil {
					b.Fatal(err)
				}
				if err := s.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
