package main

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/db"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

var idxCols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "email", Type: record.Text},
	{Name: "phone", Type: record.Text, Nullable: true},
	{Name: "name", Type: record.Text},
	{Name: "age", Type: record.Int64},
}

func idxUnique(name string, cols ...string) catalog.IndexSpec {
	return catalog.IndexSpec{Name: name, Columns: cols, Unique: true, Kind: catalog.BTree}
}

func idxRow(id int64, email, phone, name string, age int64) []record.Value {
	p := record.TextValue(phone)
	if phone == "" {
		p = record.Null(record.Text)
	}
	return []record.Value{record.IntValue(id), record.TextValue(email), p, record.TextValue(name), record.IntValue(age)}
}

func idxTitle(s string) { fmt.Printf("\n%s\n\n", s) }

func expIndex() {
	fmt.Println("STEP 0x10  Unique indexes over real data")
	dir, err := os.MkdirTemp("", "scutedb-index")
	check(err)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "index.db")
	d, err := db.Create(path)
	check(err)
	users, err := d.CreateTable("users", idxCols, []string{"id"})
	check(err)
	check(d.CreateIndex("users", idxUnique("by_email", "email")))
	check(d.CreateIndex("users", idxUnique("by_phone", "phone")))
	idxEntry(users)
	idxRefusal(users)
	idxNulls(users)
	idxReopen(path, d)
	idxAmplification(dir)
	idxLookups(dir)
}

func idxEntry(users *table.Table) {
	idxTitle("1. AN INDEX ENTRY IS THE KEY, THEN THE ROW'S ADDRESS")
	for i, r := range [][]record.Value{
		idxRow(1, "asha@x.io", "555-0101", "asha", 31),
		idxRow(2, "bo@x.io", "555-0102", "bo", 27),
		idxRow(3, "cy@x.io", "", "cy", 45),
	} {
		rid, err := users.Insert(nil, r)
		check(err)
		fmt.Printf("   insert row %d (%s) -> heap RowID %v\n", i+1, r[1].Text(), rid)
	}
	it, err := users.IndexScan(nil, "by_email", []record.Value{record.TextValue("bo@x.io")}, nil)
	check(err)
	if !it.Next() {
		check(it.Err())
	}
	k := it.Key()
	fmt.Printf("\n   the by_email entry for bo@x.io is %d bytes:\n\n", len(k))
	heapDump(k, 0)
	n := len(k) - table.RowIDSize
	fmt.Printf("\n   byte  0        %02x                 present (00 would mean NULL)\n", k[0])
	fmt.Printf("   bytes 1..%d     %-18q the email\n", n-3, string(k[1:n-2]))
	fmt.Printf("   bytes %d..%d     % x              end of the text\n", n-2, n-1, k[n-2:n])
	fmt.Printf("   bytes %d..%d   % x  RowID: page %d, slot %d\n", n, len(k)-1, k[n:], it.Row().ID.Page, it.Row().ID.Slot)
	check(it.Close())
}

func idxReport(t *table.Table) string {
	rep, err := t.Check()
	check(err)
	return fmt.Sprintf("%d rows; entries primary %d, by_email %d, by_phone %d", rep.Rows, rep.Entries[0], rep.Entries[1], rep.Entries[2])
}

func idxRefusal(users *table.Table) {
	idxTitle("2. A DUPLICATE IS REFUSED BEFORE ANYTHING IS WRITTEN")
	before, st := idxReport(users), users.Stats()
	_, err := users.Insert(nil, idxRow(4, "dee@x.io", "555-0102", "dee", 22))
	fmt.Printf("   insert (4, dee@x.io, 555-0102): %v\n", err)
	after, st2 := idxReport(users), users.Stats()
	fmt.Printf("   before: %s\n   after:  %s\n", before, after)
	fmt.Printf("   pages changed by the refused insert: heap %d, indexes %d\n", st2.HeapPages-st.HeapPages, st2.IndexPages-st.IndexPages)
	fmt.Println("   (by_phone is the third index probed; the primary and by_email probes passed, and probes only read)")
	err = users.Update(nil, []record.Value{record.IntValue(1)}, idxRow(1, "bo@x.io", "555-0101", "asha", 31))
	fmt.Printf("   update row 1 to bo@x.io: duplicate=%v\n", errors.Is(err, table.ErrDuplicate))
}

func idxNulls(users *table.Table) {
	idxTitle("3. NULLS NEVER COLLIDE IN A UNIQUE INDEX (SQL RULE)")
	_, err := users.Insert(nil, idxRow(5, "eve@x.io", "", "eve", 38))
	check(err)
	fmt.Println("   row 3 and row 5 both have phone NULL: both accepted")
	_, err = users.GetBy(nil, "by_phone", []record.Value{record.Null(record.Text)})
	fmt.Printf("   look up phone = NULL: %v\n", err)
	it, err := users.IndexScan(nil, "by_phone", nil, nil)
	check(err)
	fmt.Println("   by_phone in key order (NULL sorts first, ties broken by RowID):")
	for it.Next() {
		ph := it.Row().Values[2]
		fmt.Printf("     %-10s row %d  entry % x\n", ph.String(), it.Row().Values[0].Int(), it.Key())
	}
	check(it.Err())
}

func idxReopen(path string, d *db.DB) {
	idxTitle("4. CLOSE AND OPEN AGAIN: THE CATALOG LIVES BEHIND A FIXED HEAD PAGE")
	head := d.CatalogHead()
	check(d.Close())
	store, err := pagestore.Open(path)
	check(err)
	fmt.Printf("   pagestore root (written once, at create): page %d\n", store.Root())
	check(store.Close())
	d2, err := db.Open(path)
	check(err)
	users, err := d2.Table("users")
	check(err)
	check(d2.Check())
	fmt.Printf("   catalog: %d bytes, head page %d (was %d); tables %v\n", d2.CatalogSize(), d2.CatalogHead(), head, d2.Tables())
	fmt.Printf("   %s; Check passed\n", idxReport(users))
	r, err := users.GetBy(nil, "by_email", []record.Value{record.TextValue("cy@x.io")})
	check(err)
	fmt.Printf("   by_email cy@x.io -> RowID %v, row %v\n", r.ID, r.Values[0].Int())
	check(d2.Close())
}

func idxEmail(i, n int64) string {
	return fmt.Sprintf("user%07d@example.com", (i*7919+13)%n)
}

func idxBuildTable(pool *bufpool.Pool, k int) *table.Table {
	c := catalog.New()
	_, err := c.CreateTable("users", idxCols, []string{"id"})
	check(err)
	specs := []catalog.IndexSpec{idxUnique("by_email", "email"), idxUnique("by_phone", "phone"), idxUnique("by_name_age", "name", "age")}
	for _, s := range specs[:k] {
		_, err := c.CreateIndex("users", s)
		check(err)
	}
	def, err := c.Lookup("users")
	check(err)
	t, _, err := table.Create(pool, def)
	check(err)
	return t
}

func idxFill(t *table.Table, n int64) {
	for i := int64(0); i < n; i++ {
		_, err := t.Insert(nil, idxRow(i, idxEmail(i, n), fmt.Sprintf("+91-%010d", (i*104729+7)%n), fmt.Sprintf("name%06d", (i*31337)%n), 20+i%50))
		check(err)
	}
}

func idxAmplification(dir string) {
	idxTitle("5. WRITE AMPLIFICATION: PAGES WRITTEN PER LOGICAL INSERT")
	const n = 20000
	fmt.Printf("   %s rows inserted in id order, keys of the secondary indexes in scrambled order\n\n", commas(n))
	fmt.Println("   secondary   page changes per insert     pages written per insert")
	fmt.Println("   indexes     heap   indexes   total      write-through   write-back, 64 frames")
	for k := 0; k <= 3; k++ {
		var changes [3]float64
		var wrote [2]float64
		for m, mode := range []bufpool.Mode{bufpool.WriteThrough, bufpool.WriteBack} {
			p := filepath.Join(dir, fmt.Sprintf("amp-%d-%d.db", k, m))
			store, err := pagestore.Create(p)
			check(err)
			pool, err := bufpool.New(store, bufpool.Options{Frames: 64, Mode: mode})
			check(err)
			t := idxBuildTable(pool, k)
			pool.ResetStats()
			idxFill(t, n)
			check(pool.FlushAll())
			st := t.Stats()
			changes = [3]float64{float64(st.HeapPages) / n, float64(st.IndexPages) / n, float64(st.HeapPages+st.IndexPages) / n}
			wrote[m] = float64(pool.Stats().Writes) / n
			check(store.Close())
		}
		fmt.Printf("   %d           %.2f   %.2f      %.2f       %.2f            %.3f\n", k, changes[0], changes[1], changes[2], wrote[0], wrote[1])
	}
	fmt.Println("\n   (every table also has its primary key index, so 0 secondary indexes = 1 tree)")
}

func idxTime(rounds int, f func()) time.Duration {
	best := time.Duration(1 << 62)
	for r := 0; r < rounds; r++ {
		start := time.Now()
		f()
		if d := time.Since(start); d < best {
			best = d
		}
	}
	return best
}

func idxLookups(dir string) {
	const n = 100000
	idxTitle(fmt.Sprintf("6. POINT LOOKUP BY UNIQUE INDEX VS FULL SCAN, %s ROWS", commas(n)))
	for _, frames := range []int{8192, 256} {
		p := filepath.Join(dir, fmt.Sprintf("lookup-%d.db", frames))
		store, err := pagestore.Create(p)
		check(err)
		pool, err := bufpool.New(store, bufpool.Options{Frames: 8192})
		check(err)
		t := idxBuildTable(pool, 1)
		idxFill(t, n)
		pages, err := t.Pages()
		check(err)
		check(pool.FlushAll())
		def := t.Def()
		check(store.Checkpoint())
		if frames != 8192 {
			pool, err = bufpool.New(store, bufpool.Options{Frames: frames})
			check(err)
			t, err = table.Open(pool, def)
			check(err)
		}
		r := rand.New(rand.NewSource(1))
		const lookups = 2000
		targets := make([]string, lookups)
		for i := range targets {
			targets[i] = idxEmail(r.Int63n(n), n)
		}
		pool.ResetStats()
		byIndex := idxTime(3, func() {
			for _, e := range targets {
				_, err := t.GetBy(nil, "by_email", []record.Value{record.TextValue(e)})
				check(err)
			}
		})
		ist := pool.Stats()
		const scans = 5
		pool.ResetStats()
		byScan := idxTime(3, func() {
			for _, e := range targets[:scans] {
				it, err := t.Scan(nil)
				check(err)
				found := 0
				for it.Next() {
					if it.Row().Values[1].Text() == e {
						found++
					}
				}
				check(it.Err())
				if found != 1 {
					check(fmt.Errorf("scan found %d rows for %s", found, e))
				}
			}
		})
		sst := pool.Stats()
		per := float64(byIndex.Nanoseconds()) / lookups / 1000
		perScan := float64(byScan.Nanoseconds()) / scans / 1000
		fmt.Printf("   pool of %d frames (%s pages in the table):\n", frames, commas(int64(len(pages))))
		fmt.Printf("     by index   %10.1f us per lookup   %6.1f page fetches each, %s misses in 3 x %d lookups\n",
			per, float64(ist.Hits+ist.Misses)/float64(3*lookups), commas(int64(ist.Misses)), lookups)
		fmt.Printf("     full scan  %10.1f us per lookup   %6.0f page fetches each, %s misses in 3 x %d scans\n",
			perScan, float64(sst.Hits+sst.Misses)/float64(3*scans), commas(int64(sst.Misses)), scans)
		fmt.Printf("     the index is %s times faster (best of 3 rounds)\n\n", commas(int64(perScan/per+0.5)))
		check(store.Close())
	}
}
