package main

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
)

const (
	crabKeys   = 100000
	crabOps    = 400000
	crabFrames = 1 << 14
)

func crabKey(i uint64) []byte {
	k := make([]byte, 8)
	binary.BigEndian.PutUint64(k, i*0x9E3779B97F4A7C15)
	return k
}

func crabTree(c disktree.Concurrency) *disktree.Tree {
	pool, err := bufpool.New(bufpool.NewMemSource(), bufpool.Options{Frames: crabFrames})
	check(err)
	tr, _, err := disktree.CreateWith(pool, disktree.Options{Concurrency: c})
	check(err)
	for i := 0; i < crabKeys; i++ {
		check(tr.Put(crabKey(uint64(i)), core.RowID{Page: core.PageID(i/100 + 1), Slot: uint16(i % 100)}))
	}
	return tr
}

func crabRun(c disktree.Concurrency, goroutines, readPct int) time.Duration {
	tr := crabTree(c)
	per := crabOps / goroutines
	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g) + 1))
			<-start
			for n := 0; n < per; n++ {
				if r.Intn(100) < readPct {
					_, _, err := tr.Get(crabKey(uint64(r.Intn(crabKeys))))
					check(err)
					continue
				}
				check(tr.Put(crabKey(r.Uint64()), core.RowID{Page: core.PageID(g + 1), Slot: uint16(n)}))
			}
		}(g)
	}
	began := time.Now()
	close(start)
	wg.Wait()
	took := time.Since(began)
	check(tr.Validate())
	return took
}

func crabPoolOnly(goroutines, height int) time.Duration {
	const pages = 1024
	src := bufpool.NewMemSource()
	pool, err := bufpool.New(src, bufpool.Options{Frames: pages})
	check(err)
	ids := make([]core.PageID, pages)
	for i := range ids {
		f, err := pool.NewPage(page.KindHeap)
		check(err)
		ids[i] = f.ID()
		check(pool.Unpin(f, false))
	}
	per := crabOps / goroutines
	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g) + 1))
			<-start
			for n := 0; n < per; n++ {
				for l := 0; l < height; l++ {
					f, err := pool.Fetch(ids[r.Intn(pages)])
					check(err)
					check(pool.Unpin(f, false))
				}
			}
		}(g)
	}
	began := time.Now()
	close(start)
	wg.Wait()
	return time.Since(began)
}

func crabBest(run func() time.Duration) time.Duration {
	b := run()
	for i := 0; i < 2; i++ {
		if d := run(); d < b {
			b = d
		}
	}
	return b
}

func expCrabbing() {
	fmt.Print("STEP 0x0D  Latch crabbing: one tree lock vs latches handed down the tree\n\n")
	fmt.Print("1. THE RULES\n\n")
	fmt.Print("   coarse:   one RWMutex per tree. readers share it, a writer has the tree alone.\n")
	fmt.Print("   crabbing: no tree lock. each operation latches the root, then the child,\n")
	fmt.Print("             and only then lets go of the parent (hand over hand).\n\n")
	fmt.Print("   Get      read latches all the way down.\n")
	fmt.Print("   Put      optimistic first: read latches down, a write latch on the leaf.\n")
	fmt.Print("            if the leaf has no room, start again pessimistically: write\n")
	fmt.Print("            latches down, letting go of everything above a SAFE node.\n")
	fmt.Print("   Delete   optimistic only: nothing ever merges, so a delete never splits.\n\n")
	fmt.Printf("   safe leaf:     the new entry fits.\n")
	fmt.Printf("   safe internal: at least %d free bytes = one entry with a %d-byte key\n",
		nodepage.SlotSize+nodepage.MaxKeySize+nodepage.InternalSuffix, nodepage.MaxKeySize)
	fmt.Printf("                  (a %d-byte slot + key + %d-byte child id), because a split\n",
		nodepage.SlotSize, nodepage.InternalSuffix)
	fmt.Print("                  below may push up a separator as long as the longest key.\n\n")

	fmt.Print("2. THROUGHPUT, COARSE VS CRABBING\n\n")
	fmt.Printf("   this machine: %d CPUs, GOMAXPROCS %d. a fresh tree of %s 8-byte keys\n",
		runtime.NumCPU(), runtime.GOMAXPROCS(0), commas(crabKeys))
	fmt.Printf("   for every run, in a pool of %s frames (no evictions, so this times the\n", commas(crabFrames))
	fmt.Printf("   latching, not the disk). %s operations split evenly over the goroutines.\n", commas(crabOps))
	fmt.Print("   each cell is the best of 3 runs, in thousands of operations per second.\n\n")
	for _, w := range []struct {
		name  string
		reads int
	}{{"read-heavy (95% Get, 5% Put of a new key)", 95}, {"write-heavy (20% Get, 80% Put of a new key)", 20}} {
		fmt.Printf("   %s\n\n", w.name)
		fmt.Printf("   %-12s %12s %12s %8s\n", "goroutines", "coarse", "crabbing", "ratio")
		fmt.Println("   " + line(48))
		for _, g := range []int{1, 2, 4, 8} {
			coarse := crabBest(func() time.Duration { return crabRun(disktree.Coarse, g, w.reads) })
			crabbing := crabBest(func() time.Duration { return crabRun(disktree.Crabbing, g, w.reads) })
			fmt.Printf("   %-12d %12.0f %12.0f %7.2fx\n", g,
				float64(crabOps)/coarse.Seconds()/1e3, float64(crabOps)/crabbing.Seconds()/1e3,
				coarse.Seconds()/crabbing.Seconds())
		}
		fmt.Println()
	}
	height, err := crabTree(disktree.Coarse).Height()
	check(err)
	fmt.Printf("   the ceiling: the pool alone, %d Fetch+Unpin pairs per operation (what one\n", height)
	fmt.Print("   Get of this tree costs the pool), no tree and no latches at all\n\n")
	fmt.Printf("   %-12s %12s\n", "goroutines", "pool only")
	fmt.Println("   " + line(25))
	for _, g := range []int{1, 2, 4, 8} {
		d := crabBest(func() time.Duration { return crabPoolOnly(g, height) })
		fmt.Printf("   %-12d %12.0f\n", g, float64(crabOps)/d.Seconds()/1e3)
	}
	fmt.Println()
	fmt.Print("   with more goroutines, coarse writers queue for the whole tree, while\n")
	fmt.Print("   crabbing writers meet only on the same pages. but every Fetch and Unpin\n")
	fmt.Print("   in both modes takes the pool's one replacer mutex, and the pool-only row\n")
	fmt.Print("   shows that mutex alone stops scaling: once it is the queue, removing the\n")
	fmt.Print("   tree lock cannot help. the numbers move with load on the machine; compare\n")
	fmt.Print("   columns within one run.\n\n")
}
