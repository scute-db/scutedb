package page

import (
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func BenchmarkChecksumOfOnePage(b *testing.B) {
	p := filledPage(9, 'b')
	b.SetBytes(Size)
	var sink uint32
	for i := 0; i < b.N; i++ {
		sink ^= p.Sum()
	}
	if sink == 1 {
		b.Log(sink)
	}
}

func BenchmarkReadOfOnePageWithAndWithoutItsChecksum(b *testing.B) {
	disk := faultfs.New()
	f, err := disk.Create("bench.db")
	if err != nil {
		b.Fatal(err)
	}
	pf := NewFile(f)
	if err := pf.Write(filledPage(0, 'r')); err != nil {
		b.Fatal(err)
	}
	b.Run("Read", func(b *testing.B) {
		b.SetBytes(Size)
		for i := 0; i < b.N; i++ {
			if _, err := pf.Read(0); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReadRaw", func(b *testing.B) {
		b.SetBytes(Size)
		for i := 0; i < b.N; i++ {
			if _, err := pf.ReadRaw(0); err != nil {
				b.Fatal(err)
			}
		}
	})
}
