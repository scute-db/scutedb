package heap

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/pagestore"
)

var _ bufpool.Source = (*pagestore.Store)(nil)

func TestAHeapSurvivesFlushCheckpointCloseAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "heap.db")
	store, err := pagestore.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := bufpool.New(store, bufpool.Options{Frames: 6})
	if err != nil {
		t.Fatal(err)
	}
	h, head, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	md := &model{t: t, h: h, pool: pool, live: map[core.RowID][]byte{}, dead: map[core.RowID]bool{}}
	r := rand.New(rand.NewSource(5))
	for i := 0; i < 1500; i++ {
		md.step(r)
	}
	md.check()
	wantSpace := fmt.Sprint(h.FreeSpace())
	wantStats, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	wantOrder, _ := scanAll(t, h)
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRoot(head); err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = pagestore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pool, err = bufpool.New(store, bufpool.Options{Frames: 6})
	if err != nil {
		t.Fatal(err)
	}
	h, err = Open(pool, store.Root())
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(h.FreeSpace()); got != wantSpace {
		t.Fatalf("free space map after reopen\n got %s\nwant %s", got, wantSpace)
	}
	gotStats, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if gotStats != wantStats {
		t.Fatalf("stats after reopen %+v, want %+v", gotStats, wantStats)
	}
	gotOrder, _ := scanAll(t, h)
	if fmt.Sprint(gotOrder) != fmt.Sprint(wantOrder) {
		t.Fatal("scan order changed across reopen")
	}
	md.h, md.pool = h, pool
	md.check()
	for i := 0; i < 300; i++ {
		md.step(r)
	}
	md.check()
	if err := store.Verify(); err != nil {
		t.Fatal(err)
	}
}
