package table

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
)

func TestReadErrorsReachTheCallerOfEveryNewScan(t *testing.T) {
	src := &pickySource{inner: bufpool.NewMemSource(), bad: map[core.PageID]bool{}}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := Create(pool, specsDef(t, bitmapIx("bm", "name"), nonUnique("nu", "email")))
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, first, user(i, pickyEmail(i), "n", i))
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	src = &pickySource{inner: src.inner, bad: map[core.PageID]bool{}}
	if pool, err = bufpool.New(src, bufpool.Options{Frames: 8}); err != nil {
		t.Fatal(err)
	}
	tb, err := Open(pool, first.Def())
	if err != nil {
		t.Fatal(err)
	}
	heapIDs, err := heapPages(tb.heap)
	if err != nil {
		t.Fatal(err)
	}
	treeIDs, err := tb.IndexPages("nu")
	if err != nil {
		t.Fatal(err)
	}
	starts := map[string]func() (*Iterator, error){
		"bitmap lookup": func() (*Iterator, error) { return tb.Lookup(nil, "bm", key(tv("n"))) },
		"bitmap range":  func() (*Iterator, error) { return tb.IndexScan(nil, "bm", nil, nil) },
		"select":        func() (*Iterator, error) { return tb.Select(nil, Eq("bm", tv("n"))) },
	}
	if len(heapIDs) < 20 {
		t.Fatalf("only %d heap pages", len(heapIDs))
	}
	src.setBad(heapIDs[2:6])
	for name, start := range starts {
		it, err := start()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		n := 0
		for it.Next() {
			n++
		}
		if !errors.Is(it.Err(), errInjected) || n == 0 {
			t.Fatalf("%s: %d rows then %v, want the injected read error", name, n, it.Err())
		}
	}
	src.mu.Lock()
	src.bad = map[core.PageID]bool{}
	src.mu.Unlock()
	src.setBad(treeIDs[1:])
	if _, err := tb.Match(nil, Or(Eq("bm", tv("n")), Eq("nu", tv(pickyEmail(150))))); !errors.Is(err, errInjected) {
		t.Fatalf("Match over a damaged tree: %v", err)
	}
	if _, err := tb.MatchIDs(nil, Eq("nu", tv(pickyEmail(150)))); !errors.Is(err, errInjected) {
		t.Fatalf("MatchIDs over a damaged tree: %v", err)
	}
	if _, err := tb.Select(nil, And(Eq("bm", tv("n")), Eq("nu", tv(pickyEmail(150))))); !errors.Is(err, errInjected) {
		t.Fatalf("Select over a damaged tree: %v", err)
	}
	if _, err := tb.IndexInfo("nu"); !errors.Is(err, errInjected) {
		t.Fatalf("IndexInfo over a damaged tree: %v", err)
	}
}
