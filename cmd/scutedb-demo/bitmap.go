package main

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/db"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

const bmRows = 200000

var bmCols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "status", Type: record.Text},
	{Name: "region", Type: record.Text},
	{Name: "gift", Type: record.Bool},
	{Name: "customer", Type: record.Int64},
	{Name: "note", Type: record.Text},
}

var bmStatus = []string{"open", "paid", "shipped", "lost"}

func bmRow(i int64) []record.Value {
	h := uint64(i)*2654435761 + 17
	return []record.Value{
		record.IntValue(i),
		record.TextValue(bmStatus[h%4]),
		record.TextValue(fmt.Sprintf("r%d", (h>>8)%10)),
		record.BoolValue((h>>16)%5 == 0),
		record.IntValue(i * 7919 % (bmRows / 4)),
		record.TextValue("order note padding to make rows realistic"),
	}
}

func bmBitmap(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Kind: catalog.Bitmap}
}

func bmList(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Kind: catalog.BTree}
}

func expBitmap() {
	fmt.Println("STEP 0x11  Non-unique indexes: lists and bitmaps")
	dir, err := os.MkdirTemp("", "scutedb-bitmap")
	check(err)
	defer os.RemoveAll(dir)
	bmEntry(dir)
	path := filepath.Join(dir, "orders.db")
	d, err := db.CreateWith(path, db.Options{Frames: 16384})
	check(err)
	orders, err := d.CreateTable("orders", bmCols, []string{"id"})
	check(err)
	for _, s := range []catalog.IndexSpec{
		bmBitmap("bm_status", "status"), bmList("bt_status", "status"),
		bmBitmap("bm_region", "region"), bmBitmap("bm_gift", "gift"),
		bmBitmap("bm_customer", "customer"), bmList("bt_customer", "customer"),
	} {
		check(d.CreateIndex("orders", s))
	}
	start := time.Now()
	for i := int64(0); i < bmRows; i++ {
		_, err := orders.Insert(nil, bmRow(i))
		check(err)
	}
	fmt.Printf("\n   loaded %s orders with 6 secondary indexes in %.1f s\n", commas(bmRows), time.Since(start).Seconds())
	bmSizes(orders)
	bmOneValue(orders)
	bmCombined(orders)
	bmReopen(path, d)
}

func bmEntry(dir string) {
	idxTitle("1. A BITMAP INDEX MAPS EACH VALUE TO A SET OF ROW NUMBERS")
	d, err := db.Create(filepath.Join(dir, "tiny.db"))
	check(err)
	t, err := d.CreateTable("orders", bmCols, []string{"id"})
	check(err)
	check(d.CreateIndex("orders", bmBitmap("bm_status", "status")))
	check(d.CreateIndex("orders", bmList("bt_status", "status")))
	for i := int64(0); i < 6; i++ {
		row := bmRow(i)
		row[1] = record.TextValue(bmStatus[i%2])
		rid, err := t.Insert(nil, row)
		check(err)
		fmt.Printf("   insert order %d, status %-5s -> RowID page %d slot %d -> bit %d (= %d x 1024 + %d)\n",
			i, row[1].Text(), rid.Page, rid.Slot, table.RowBit(rid), rid.Page, rid.Slot)
	}
	for _, s := range bmStatus[:2] {
		set, err := t.Match(nil, table.Eq("bm_status", record.TextValue(s)))
		check(err)
		st := set.Stats()
		fmt.Printf("\n   bm_status[%q] = %v  (%d container, %d bytes encoded)\n", s, set.ToSlice(), st.Containers, st.Bytes)
	}
	it, err := t.Lookup(nil, "bt_status", []record.Value{record.TextValue("open")})
	check(err)
	fmt.Println("\n   the same value in the B+Tree list index bt_status: one entry per row, key ++ RowID, sorted by RowID")
	for it.Next() {
		fmt.Printf("     % x\n", it.Key())
	}
	check(it.Err())
	check(d.Close())
}

func bmSizes(t *table.Table) {
	idxTitle("2. SIZE OF THE SAME COLUMN AS A BITMAP INDEX AND AS A B+TREE INDEX")
	fmt.Println("   index          kind     values   entries   bytes        bytes/row   containers (array/bitmap)")
	for _, name := range []string{"bm_status", "bt_status", "bm_region", "bm_gift", "bm_customer", "bt_customer"} {
		info, err := t.IndexInfo(name)
		check(err)
		shape := fmt.Sprintf("%d / %d", info.ArrayContainers, info.BitmapContainers)
		if info.Kind == catalog.BTree {
			shape = fmt.Sprintf("%d pages", info.Pages)
		}
		fmt.Printf("   %-14s %-8s %7s %9s %12s   %8.2f    %s\n", name, info.Kind, commas(int64(info.Values)), commas(int64(info.Entries)),
			commas(int64(info.Bytes)), float64(info.Bytes)/float64(info.Entries), shape)
	}
	fmt.Println("\n   (B+Tree bytes = pages x 4096; bitmap bytes = the encoded size, kept in memory only)")
	it, err := t.Scan(nil)
	check(err)
	pages := map[uint32]bool{}
	var lo, hi uint32 = 1 << 31, 0
	for it.Next() {
		p := uint32(it.Row().ID.Page)
		pages[p] = true
		if p < lo {
			lo = p
		}
		if p > hi {
			hi = p
		}
	}
	check(it.Err())
	fmt.Printf("   the heap: %s pages, about %d rows each, spread over page ids %d..%d (index pages sit in between),\n", commas(int64(len(pages))), bmRows/len(pages), lo, hi)
	fmt.Printf("   so one 64-page container holds about %d heap pages here\n", 64*len(pages)/int(hi-lo+1))
}

func bmBest(rounds, reps int, f func() int) (time.Duration, int) {
	best, n := time.Duration(1<<62), 0
	for r := 0; r < rounds; r++ {
		start := time.Now()
		for i := 0; i < reps; i++ {
			n = f()
		}
		if d := time.Since(start) / time.Duration(reps); d < best {
			best = d
		}
	}
	return best, n
}

func bmCount(t *table.Table, e table.Expr) func() int {
	return func() int {
		ids, err := t.MatchIDs(nil, e)
		check(err)
		return len(ids)
	}
}

func bmScan(t *table.Table, keep func([]record.Value) bool) func() int {
	return func() int {
		it, err := t.Scan(nil)
		check(err)
		n := 0
		for it.Next() {
			if keep(it.Row().Values) {
				n++
			}
		}
		check(it.Err())
		return n
	}
}

func bmLine(what string, d time.Duration, n int) {
	fmt.Printf("     %-40s %10.1f us   %7s rows\n", what, float64(d.Nanoseconds())/1000, commas(int64(n)))
}

func bmOneValue(t *table.Table) {
	idxTitle("3. ONE VALUE: BITMAP INDEX VS B+TREE INDEX VS FULL SCAN (RowIDs of every match, best of 3)")
	fmt.Println("   low cardinality: status = 'shipped' (4 values, about 1 row in 4)")
	d, n := bmBest(3, 20, bmCount(t, table.Eq("bm_status", record.TextValue("shipped"))))
	bmLine("bitmap index bm_status", d, n)
	d, n = bmBest(3, 5, bmCount(t, table.Eq("bt_status", record.TextValue("shipped"))))
	bmLine("B+Tree list index bt_status", d, n)
	d, n = bmBest(3, 1, bmScan(t, func(v []record.Value) bool { return v[1].Text() == "shipped" }))
	bmLine("full scan", d, n)
	fmt.Println("\n   high cardinality: customer = 12345 (50,000 values, about 4 rows each)")
	d, n = bmBest(3, 2000, bmCount(t, table.Eq("bm_customer", record.IntValue(12345))))
	bmLine("bitmap index bm_customer", d, n)
	d, n = bmBest(3, 2000, bmCount(t, table.Eq("bt_customer", record.IntValue(12345))))
	bmLine("B+Tree list index bt_customer", d, n)
	d, n = bmBest(3, 1, bmScan(t, func(v []record.Value) bool { return v[4].Int() == 12345 }))
	bmLine("full scan", d, n)
}

func bmCombined(t *table.Table) {
	idxTitle("4. SEVERAL PREDICATES AT ONCE: AND, OR, AND NOT ON BITMAPS")
	e := table.AndNot(table.And(table.Eq("bm_status", record.TextValue("shipped")), table.In("bm_region", record.TextValue("r2"), record.TextValue("r5"))),
		table.Eq("bm_gift", record.BoolValue(true)))
	fmt.Printf("   WHERE %s\n\n", e)
	d, n := bmBest(3, 20, bmCount(t, e))
	bmLine("bitmaps: AND, OR, AND NOT", d, n)
	viaTree := table.AndNot(table.And(table.Eq("bt_status", record.TextValue("shipped")), table.In("bm_region", record.TextValue("r2"), record.TextValue("r5"))),
		table.Eq("bm_gift", record.BoolValue(true)))
	d, n2 := bmBest(3, 5, bmCount(t, viaTree))
	bmLine("same, status from the B+Tree index", d, n2)
	d, n3 := bmBest(3, 1, bmScan(t, func(v []record.Value) bool {
		return v[1].Text() == "shipped" && (v[2].Text() == "r2" || v[2].Text() == "r5") && !v[3].Bool()
	}))
	bmLine("full scan with a filter", d, n3)
	if n != n2 || n != n3 {
		check(fmt.Errorf("the three plans disagree: %d, %d, %d", n, n2, n3))
	}
	ids, err := t.MatchIDs(nil, e)
	check(err)
	fmt.Printf("\n   first RowIDs, in heap order: %v ...\n", ids[:5])
	it, err := t.Select(nil, e)
	check(err)
	rows, gift := 0, 0
	for it.Next() {
		rows++
		if it.Row().Values[3].Bool() {
			gift++
		}
	}
	check(it.Err())
	fmt.Printf("   Select read %s rows from the heap, rechecked each one, %d had gift = true\n", commas(int64(rows)), gift)
}

func bmReopen(path string, d *db.DB) {
	idxTitle("5. BITMAP INDEXES LIVE IN MEMORY: OPEN REBUILDS THEM FROM THE TABLE")
	check(d.Close())
	open := func() (*db.DB, time.Duration) {
		start := time.Now()
		d, err := db.OpenWith(path, db.Options{Frames: 16384})
		check(err)
		return d, time.Since(start)
	}
	d, with := open()
	orders, err := d.Table("orders")
	check(err)
	info, err := orders.IndexInfo("bm_status")
	check(err)
	check(d.Check())
	fmt.Printf("   open with 4 bitmap indexes: %6.0f ms (bm_status rebuilt: %s entries, Check passed)\n", float64(with.Microseconds())/1000, commas(int64(info.Entries)))
	for _, name := range []string{"bm_status", "bm_region", "bm_gift", "bm_customer"} {
		check(d.DropIndex("orders", name))
	}
	check(d.Close())
	d, without := open()
	fmt.Printf("   open with no bitmap indexes: %6.0f ms\n", float64(without.Microseconds())/1000)
	fmt.Printf("   so the rebuild of 4 bitmap indexes over %s rows costs about %.0f ms\n", commas(bmRows), float64((with-without).Microseconds())/1000)
	check(d.Close())
}
