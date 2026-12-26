package disktree

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

func TestATreeWithLeavesTornAfterItsCheckpointAnswersWithAChecksumErrorNeverAWrongRow(t *testing.T) {
	const keys = 600
	disk := faultfs.New()
	f, err := disk.Create("tree.db")
	if err != nil {
		t.Fatal(err)
	}
	store, err := pagestore.CreateFile(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	pool := newPool(t, store, 64, bufpool.LRU, bufpool.WriteBack)
	tr, root, err := Create(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetRoot(root); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < keys; i++ {
		mustPut(t, tr, k8(i), ridOf(i))
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	moved := func(i int) core.RowID { return core.RowID{Page: ridOf(i).Page + 5000, Slot: ridOf(i).Slot} }
	for i := 0; i < keys; i += 2 {
		mustPut(t, tr, k8(i), moved(i))
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	disk.Crash(faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(string, int) int { return 3 },
	})
	store.Discard()

	g, err := disk.OpenExisting("tree.db")
	if err != nil {
		t.Fatal(err)
	}
	store, err = pagestore.OpenFile(g)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pool = newPool(t, store, 64, bufpool.LRU, bufpool.WriteBack)
	tr, err = Open(pool, store.Root())
	if err != nil {
		t.Fatalf("the root page was not rewritten, so the tree must open: %v", err)
	}
	refused := 0
	for i := 0; i < keys; i++ {
		rid, ok, err := tr.Get(k8(i))
		if err != nil {
			if !errors.Is(err, page.ErrChecksum) || !errors.Is(err, pagestore.ErrCorrupt) {
				t.Fatalf("Get(%d) failed with %v, want a checksum error", i, err)
			}
			refused++
			continue
		}
		if !ok || (rid != ridOf(i) && rid != moved(i)) {
			t.Fatalf("Get(%d) = %v, %v: a torn leaf answered with a row it never held", i, rid, ok)
		}
	}
	if refused == 0 {
		t.Fatal("no lookup hit a torn leaf, so the test tore nothing")
	}
	if err := tr.Validate(); !errors.Is(err, page.ErrChecksum) {
		t.Fatalf("Validate over torn leaves gave %v, want the checksum error", err)
	}
	noPins(t, tr, "lookups over torn leaves")
}
