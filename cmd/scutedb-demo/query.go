package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/db"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/record"
)

const qRows = 1000000

var qCols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "customer", Type: record.Int64},
	{Name: "status", Type: record.Text},
	{Name: "region", Type: record.Text},
	{Name: "amount", Type: record.Int64},
	{Name: "note", Type: record.Text},
}

var qStatus = []string{"open", "paid", "shipped", "lost"}

func qRow(i int64) []record.Value {
	h := uint64(i)*2654435761 + 17
	return []record.Value{
		record.IntValue(i),
		record.IntValue(int64(h>>7) % 100000),
		record.TextValue(qStatus[h%4]),
		record.TextValue(fmt.Sprintf("r%d", (h>>9)%8)),
		record.IntValue(int64(h>>3) % 10000),
		record.TextValue("a short note"),
	}
}

func qBest(runs int, f func() int) (time.Duration, int) {
	best, n := time.Duration(0), 0
	for i := 0; i < runs; i++ {
		start := time.Now()
		n = f()
		if d := time.Since(start); i == 0 || d < best {
			best = d
		}
	}
	return best, n
}

func qCount(op exec.Operator) int {
	n := 0
	for op.Next() {
		n++
	}
	check(op.Err())
	check(op.Close())
	return n
}

func qHeap() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func expQuery() {
	fmt.Println("STEP 0x12  CRUD and query operators")
	dir, err := os.MkdirTemp("", "scutedb-query")
	check(err)
	defer os.RemoveAll(dir)
	d, err := db.CreateWith(filepath.Join(dir, "orders.db"), db.Options{Frames: 2048})
	check(err)
	_, err = d.CreateTable("orders", qCols, []string{"id"})
	check(err)
	check(d.CreateIndex("orders", catalog.IndexSpec{Name: "by_customer", Columns: []string{"customer"}, Kind: catalog.BTree}))
	check(d.CreateIndex("orders", catalog.IndexSpec{Name: "bm_status", Columns: []string{"status"}, Kind: catalog.Bitmap}))
	check(d.CreateIndex("orders", catalog.IndexSpec{Name: "bm_region", Columns: []string{"region"}, Kind: catalog.Bitmap}))

	fmt.Printf("\n1. LOAD %s ROWS THROUGH tx.Insert (pool: 2,048 frames = 8 MB)\n\n", commas(qRows))
	start := time.Now()
	tx := d.Begin()
	for i := int64(0); i < qRows; i++ {
		_, err := tx.Insert("orders", qRow(i))
		check(err)
	}
	check(tx.Commit())
	check(d.Checkpoint())
	t, err := d.Table("orders")
	check(err)
	pages, err := t.Pages()
	check(err)
	fmt.Printf("   loaded in %v; the table has %s pages (%s)\n", time.Since(start).Round(time.Millisecond), commas(int64(len(pages))), humanBytes(int64(len(pages))*4096))

	fmt.Print("\n2. WHAT THE PLANNER PICKS (Explain)\n")
	plans := []struct {
		what string
		q    exec.Query
	}{
		{"point lookup by primary key", exec.Query{Where: []exec.Pred{exec.Eq("id", record.IntValue(424242))}}},
		{"one customer", exec.Query{Where: []exec.Pred{exec.Eq("customer", record.IntValue(12345))}, Columns: []string{"id", "amount"}}},
		{"customer range plus a filter", exec.Query{Where: []exec.Pred{exec.Gte("customer", record.IntValue(500)), exec.Lt("customer", record.IntValue(600)), exec.Gt("amount", record.IntValue(9000))}}},
		{"two equalities on bitmap indexes", exec.Query{Where: []exec.Pred{exec.Eq("status", record.TextValue("lost")), exec.Eq("region", record.TextValue("r3"))}}},
		{"no usable index", exec.Query{Where: []exec.Pred{exec.Gt("amount", record.IntValue(9990))}, Limit: 5}},
	}
	rtx := d.Begin()
	for _, p := range plans {
		s, err := rtx.Explain("orders", p.q)
		check(err)
		op, err := rtx.Select("orders", p.q)
		check(err)
		n := qCount(op)
		fmt.Printf("\n   -- %s: %s rows\n", p.what, commas(int64(n)))
		for _, l := range splitLines(s) {
			fmt.Println("   " + l)
		}
	}

	fmt.Print("\n3. INDEX SCAN VS SEQUENTIAL SCAN (best of 3, everything cached or not)\n\n")
	fmt.Printf("   %-34s %14s %14s %10s\n", "query", "index", "seq scan", "rows")
	for _, c := range []struct {
		what  string
		preds []exec.Pred
	}{
		{"customer = 12345", []exec.Pred{exec.Eq("customer", record.IntValue(12345))}},
		{"customer in [500, 600)", []exec.Pred{exec.Gte("customer", record.IntValue(500)), exec.Lt("customer", record.IntValue(600))}},
		{"customer < 10000 (10% of rows)", []exec.Pred{exec.Lt("customer", record.IntValue(10000))}},
	} {
		idx, n := qBest(3, func() int {
			op, err := exec.Plan(nil, t, exec.Query{Where: c.preds})
			check(err)
			return qCount(op)
		})
		seq, m := qBest(3, func() int {
			f, err := exec.NewFilter(exec.NewSeqScan(nil, t), t, c.preds)
			check(err)
			return qCount(f)
		})
		if n != m {
			check(fmt.Errorf("index scan found %d rows, seq scan %d", n, m))
		}
		fmt.Printf("   %-34s %14v %14v %10s\n", c.what, idx.Round(time.Microsecond), seq.Round(time.Microsecond), commas(int64(n)))
	}

	fmt.Print("\n4. STREAMING: A FULL SCAN OF A MILLION ROWS\n\n")
	stream := func(probe bool) (int, time.Duration, uint64, uint64, int, int) {
		runtime.GC()
		base := qHeap()
		live, paced := base, base
		f, err := exec.NewFilter(exec.NewSeqScan(nil, t), t, []exec.Pred{exec.Gte("amount", record.IntValue(0))})
		check(err)
		op, err := exec.NewProject(f, []string{"id", "amount"})
		check(err)
		n, maxBuf, maxPins := 0, 0, 0
		start := time.Now()
		for op.Next() {
			n++
			if !probe {
				continue
			}
			if n%1000 == 0 {
				if b := op.Buffered(); b > maxBuf {
					maxBuf = b
				}
				if p := d.Pool().Pinned(); p > maxPins {
					maxPins = p
				}
				if h := qHeap(); h > paced {
					paced = h
				}
			}
			if n%100000 == 0 {
				runtime.GC()
				if h := qHeap(); h > live {
					live = h
				}
			}
		}
		check(op.Err())
		return n, time.Since(start), live - base, paced - base, maxBuf, maxPins
	}
	n, elapsed, _, _, _, _ := stream(false)
	fmt.Printf("   streamed %s rows through SeqScan -> Filter -> Project in %v\n", commas(int64(n)), elapsed.Round(time.Millisecond))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	n, _, live, paced, maxBuf, maxPins := stream(true)
	runtime.ReadMemStats(&after)
	fmt.Printf("   live heap growth, measured after a forced GC every 100,000 rows: %s at most\n", humanBytes(int64(live)))
	fmt.Printf("   heap growth before the GC ran (garbage not yet collected): %s at most\n", humanBytes(int64(paced)))
	fmt.Printf("   most entries buffered at once: %d (one heap page); frames pinned between rows: %d\n", maxBuf, maxPins)
	fmt.Printf("   memory allocated and thrown away by the scan: %s in total\n", humanBytes(int64(after.TotalAlloc-before.TotalAlloc)))
	runtime.GC()
	base := qHeap()
	rows, err := exec.Drain(exec.NewSeqScan(nil, t))
	check(err)
	runtime.GC()
	kept := qHeap()
	runtime.KeepAlive(rows)
	fmt.Printf("   for contrast, collecting all %s rows in a slice first: +%s live after a GC\n", commas(int64(len(rows))), humanBytes(int64(kept-base)))
	rows = nil
	runtime.GC()

	fmt.Print("\n5. UPDATE AND DELETE WITH A WHERE CLAUSE\n\n")
	wtx := d.Begin()
	start = time.Now()
	u, err := wtx.Update("orders", []exec.Pred{exec.Gte("customer", record.IntValue(500)), exec.Lt("customer", record.IntValue(600))}, exec.Set("status", record.TextValue("refunded")), exec.Set("customer", record.IntValue(99999)))
	check(err)
	fmt.Printf("   UPDATE status='refunded', customer=99999 WHERE customer in [500, 600): %s rows in %v\n", commas(int64(u)), time.Since(start).Round(time.Millisecond))
	start = time.Now()
	del, err := wtx.Delete("orders", exec.Eq("status", record.TextValue("refunded")))
	check(err)
	fmt.Printf("   DELETE WHERE status = 'refunded': %s rows in %v\n", commas(int64(del)), time.Since(start).Round(time.Millisecond))
	check(wtx.Commit())
	if err := wtx.Abort(); err != nil {
		fmt.Printf("   tx.Abort after commit: %v\n", err)
	}
	if err := d.Begin().Abort(); err != nil {
		fmt.Printf("   tx.Abort: %v\n", err)
	}
	start = time.Now()
	check(d.Check())
	fmt.Printf("   db.Check: every index agrees with the heap (%v)\n", time.Since(start).Round(time.Millisecond))
	check(d.Close())
}

func splitLines(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == '\n' {
			out = append(out, cur)
			cur = ""
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}
