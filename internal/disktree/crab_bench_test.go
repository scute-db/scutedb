package disktree

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
)

func spreadKey(i uint64) []byte {
	k := make([]byte, 8)
	binary.BigEndian.PutUint64(k, i*0x9E3779B97F4A7C15)
	return k
}

func benchTree(b *testing.B, o Options, keys int) *Tree {
	b.Helper()
	pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: 1 << 14})
	if err != nil {
		b.Fatal(err)
	}
	tr, _, err := CreateWith(pool, o)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < keys; i++ {
		if err := tr.Put(spreadKey(uint64(i)), ridOf(i)); err != nil {
			b.Fatal(err)
		}
	}
	return tr
}

func BenchmarkCoarseVsCrabbing(b *testing.B) {
	const keys = 50000
	for _, w := range []struct {
		name  string
		reads int
	}{{"read-heavy", 95}, {"write-heavy", 20}} {
		for _, c := range modes {
			for _, g := range []int{1, 2, 4, 8} {
				b.Run(fmt.Sprintf("%s/%s/goroutines-%d", w.name, c, g), func(b *testing.B) {
					tr := benchTree(b, Options{Concurrency: c}, keys)
					per := b.N/g + 1
					b.ResetTimer()
					var wg sync.WaitGroup
					for id := 0; id < g; id++ {
						wg.Add(1)
						go func(id int) {
							defer wg.Done()
							r := rand.New(rand.NewSource(int64(id) + 1))
							for n := 0; n < per; n++ {
								var err error
								if r.Intn(100) < w.reads {
									_, _, err = tr.Get(spreadKey(uint64(r.Intn(keys))))
								} else {
									err = tr.Put(spreadKey(r.Uint64()), ridOf(n))
								}
								if err != nil {
									b.Error(err)
									return
								}
							}
						}(id)
					}
					wg.Wait()
				})
			}
		}
	}
}
