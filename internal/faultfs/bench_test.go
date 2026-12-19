package faultfs_test

import (
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func BenchmarkWriteOnePageThenSyncOnTheFakeDisk(b *testing.B) {
	d := faultfs.New()
	f, err := d.Create("bench")
	if err != nil {
		b.Fatal(err)
	}
	page := make([]byte, 4096)
	b.SetBytes(int64(len(page)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		page[0] = byte(i)
		if _, err := f.WriteAt(page, int64(i%16)*4096); err != nil {
			b.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			b.Fatal(err)
		}
	}
}
