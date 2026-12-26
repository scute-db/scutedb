package pagestore

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
)

const faultName = "data.db"

func faultCreate(t *testing.T) (*faultfs.FS, *Store) {
	t.Helper()
	disk := faultfs.New()
	f, err := disk.Create(faultName)
	if err != nil {
		t.Fatal(err)
	}
	s, err := CreateFile(f)
	if err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	if err := disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	return disk, s
}

func faultReopen(t *testing.T, disk *faultfs.FS) *Store {
	t.Helper()
	f, err := disk.OpenExisting(faultName)
	if err != nil {
		t.Fatal(err)
	}
	s, err := OpenFile(f)
	if err != nil {
		f.Close()
		t.Fatalf("OpenFile: %v", err)
	}
	return s
}

func faultRaw(t *testing.T, disk *faultfs.FS, id core.PageID) page.Page {
	t.Helper()
	f, err := disk.OpenExisting(faultName)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	p, err := page.NewFile(f).ReadRaw(id)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func faultFill(p page.Page, b byte) page.Page {
	for i := page.HeaderSize; i < page.Size; i++ {
		p[i] = b + byte(i/faultfs.SectorSize)
	}
	return p
}

func faultSealed(p page.Page) page.Page {
	img := append(page.Page(nil), p...)
	img.Seal()
	return img
}

func faultWriteOp(t *testing.T, disk *faultfs.FS, id core.PageID) int {
	t.Helper()
	ops, err := disk.Pending(faultName)
	if err != nil {
		t.Fatal(err)
	}
	found := -1
	for i, o := range ops {
		if !o.Truncate && o.Off == page.Offset(id) && o.Len == page.Size {
			found = i
		}
	}
	if found < 0 {
		t.Fatalf("no pending write of page %d among %+v", id, ops)
	}
	return found
}

func tearOnly(op, sectors int) faultfs.CrashPlan {
	return faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(_ string, i int) int {
			if i == op {
				return sectors
			}
			return math.MaxInt
		},
	}
}

func TestCreateFileAndOpenFileRunAStoreOnAFileItWasHanded(t *testing.T) {
	disk, s := faultCreate(t)
	p, err := s.Allocate(page.KindHeap)
	if err != nil {
		t.Fatal(err)
	}
	faultFill(p, 'a')
	if err := s.Write(p); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRoot(p.ID()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if n := disk.SyncCount(faultName); n == 0 {
		t.Fatal("a store on a handed-in file never synced it")
	}
	disk.Crash(faultfs.KeepNone())

	back := faultReopen(t, disk)
	defer back.Close()
	if back.Root() != p.ID() {
		t.Fatalf("root after a power cut is %d, want %d", back.Root(), p.ID())
	}
	got, err := back.Read(p.ID())
	if err != nil || !bytes.Equal(got, faultSealed(p)) {
		t.Fatalf("the closed store's page did not survive a power cut: %v", err)
	}
	if err := back.Verify(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateFileRefusesAFileThatAlreadyHoldsDataAndLeavesItAlone(t *testing.T) {
	disk, s := faultCreate(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := disk.OpenExisting(faultName)
	if err != nil {
		t.Fatal(err)
	}
	before, _ := disk.Durable(faultName)
	if _, err := CreateFile(f); err == nil || !strings.Contains(err.Error(), "use Open") {
		t.Fatalf("CreateFile over a store gave %v, want a pointer to Open", err)
	}
	if n, err := f.Size(); err != nil || n != int64(len(before)) {
		t.Fatalf("the refused file is no longer usable or changed size: %d, %v", n, err)
	}
	if ops, _ := disk.Pending(faultName); len(ops) != 0 {
		t.Fatalf("CreateFile wrote to a file it refused: %+v", ops)
	}

	junk, err := disk.Create("junk.db")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := junk.WriteAt([]byte("not a database"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateFile(junk); err == nil || !strings.Contains(err.Error(), "not a scutedb store") {
		t.Fatalf("CreateFile over foreign data gave %v", err)
	}
	if ops, _ := disk.Pending("junk.db"); len(ops) != 1 {
		t.Fatalf("CreateFile touched foreign data it refused: %+v", ops)
	}

	closed, err := disk.Create("closed.db")
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	if _, err := CreateFile(closed); !errors.Is(err, faultfs.ErrClosed) {
		t.Fatalf("CreateFile on a closed file gave %v, want the file's own error", err)
	}
	if _, err := OpenFile(closed); !errors.Is(err, faultfs.ErrClosed) {
		t.Fatalf("OpenFile on a closed file gave %v, want the file's own error", err)
	}
}

func TestOpenFileFinishesAnInterruptedCreateAndRefusesForeignBytes(t *testing.T) {
	disk := faultfs.New()
	f, err := disk.Create("blank.db")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(3 * page.Size); err != nil {
		t.Fatal(err)
	}
	s, err := OpenFile(f)
	if err != nil {
		t.Fatalf("OpenFile of a blank file, what an interrupted create leaves, gave %v", err)
	}
	if s.Meta().Version != Version || s.Meta().NextPage != 1 {
		t.Fatalf("a blank file opened as %+v, want a fresh store", s.Meta())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	g, err := disk.Create("poem.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.WriteAt(bytes.Repeat([]byte("roses are red\n"), 400), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFile(g); !errors.Is(err, ErrNotScuteDB) {
		t.Fatalf("OpenFile of a poem gave %v, want ErrNotScuteDB", err)
	}
	if _, err := g.Size(); err != nil {
		t.Fatalf("a refused file must stay open for its owner to close: %v", err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestATornPageWriteIsCaughtByItsChecksumAtEverySectorBoundary(t *testing.T) {
	sectors := page.Size / faultfs.SectorSize
	for k := 0; k <= sectors; k++ {
		disk, s := faultCreate(t)
		var ids []core.PageID
		for i := 0; i < 3; i++ {
			p, err := s.Allocate(page.KindBTreeLeaf)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Write(faultFill(p, 'a')); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, p.ID())
		}
		if err := s.SetRoot(ids[0]); err != nil {
			t.Fatal(err)
		}
		if err := s.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		victim := ids[1]
		old, err := s.Read(victim)
		if err != nil {
			t.Fatal(err)
		}
		fresh := faultFill(page.New(victim, page.KindBTreeInternal), 'n')
		if err := s.Write(fresh); err != nil {
			t.Fatal(err)
		}
		disk.Crash(tearOnly(faultWriteOp(t, disk, victim), k))

		back := faultReopen(t, disk)
		got, err := back.Read(victim)
		switch {
		case k == 0:
			if err != nil || !bytes.Equal(got, old) {
				t.Fatalf("no sector of the write landed, so page %d must read as before: %v", victim, err)
			}
		case k == sectors:
			if err != nil || !bytes.Equal(got, faultSealed(fresh)) {
				t.Fatalf("every sector landed, so page %d must read as the new version: %v", victim, err)
			}
		default:
			if !errors.Is(err, ErrCorrupt) || !errors.Is(err, page.ErrChecksum) {
				t.Fatalf("page %d torn after %d of %d sectors read back as %v; want ErrCorrupt and page.ErrChecksum", victim, k, sectors, err)
			}
			raw := faultRaw(t, disk, victim)
			if raw.Kind() != page.KindBTreeInternal || raw[page.Size-1] != old[page.Size-1] {
				t.Fatalf("the torn page should start new and end old; the test did not tear it")
			}
		}
		for _, id := range []core.PageID{ids[0], ids[2]} {
			if _, err := back.Read(id); err != nil {
				t.Fatalf("an untouched page %d fails after the crash: %v", id, err)
			}
		}
		if err := back.Verify(); err != nil {
			t.Fatalf("a torn data page must not break the store's own structure: %v", err)
		}
		if err := back.Write(faultFill(page.New(victim, page.KindHeap), 'r')); err != nil {
			t.Fatal(err)
		}
		if _, err := back.Read(victim); err != nil {
			t.Fatalf("rewriting a torn page whole, as the log's full-page image will, did not repair it: %v", err)
		}
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTheMetaPageCannotTearBecauseEveryFieldSitsInItsFirstSector(t *testing.T) {
	if page.HeaderSize+MetaSize > faultfs.SectorSize {
		t.Fatalf("the meta fields end at byte %d, past the first %d-byte sector", page.HeaderSize+MetaSize, faultfs.SectorSize)
	}
	for k := 0; k <= page.Size/faultfs.SectorSize; k++ {
		disk, s := faultCreate(t)
		var ids []core.PageID
		for i := 0; i < 6; i++ {
			ids = append(ids, faultAlloc(t, s, 'm'))
		}
		if err := s.SetRoot(ids[0]); err != nil {
			t.Fatal(err)
		}
		if err := s.Free(ids[3]); err != nil {
			t.Fatal(err)
		}
		if err := s.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		before := s.Durable()
		if err := s.SetRoot(ids[1]); err != nil {
			t.Fatal(err)
		}
		if err := s.Free(ids[4]); err != nil {
			t.Fatal(err)
		}
		if err := s.SetRedoLSN(77); err != nil {
			t.Fatal(err)
		}

		gate := disk.GateSync(faultName)
		done := make(chan error, 1)
		go func() { done <- s.Checkpoint() }()
		for {
			<-gate.Waiting()
			ops, err := disk.Pending(faultName)
			if err != nil {
				t.Fatal(err)
			}
			meta := -1
			for i, o := range ops {
				if !o.Truncate && o.Off == 0 && o.Len == page.Size {
					meta = i
				}
			}
			if meta >= 0 {
				disk.Crash(tearOnly(meta, k))
				gate.Release()
				break
			}
			next := disk.GateSync(faultName)
			gate.Release()
			gate = next
		}
		if err := <-done; !errors.Is(err, faultfs.ErrCrashed) {
			t.Fatalf("the checkpoint cut off by the power gave %v, want the crash", err)
		}

		back := faultReopen(t, disk)
		got := back.Durable()
		switch {
		case k == 0 && (got.Checkpoint != before.Checkpoint || got.Root != ids[0] || got.RedoLSN != 0):
			t.Fatalf("with no sector of the meta write kept, the store must reopen at checkpoint %d, got %+v", before.Checkpoint, got)
		case k > 0 && (got.Checkpoint != before.Checkpoint+1 || got.Root != ids[1] || got.RedoLSN != 77):
			t.Fatalf("with %d sectors of the meta write kept, every field already landed, so the store must reopen at checkpoint %d, got %+v",
				k, before.Checkpoint+1, got)
		}
		if err := back.Verify(); err != nil {
			t.Fatalf("tear %d: %v", k, err)
		}
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func faultAlloc(t *testing.T, s *Store, fill byte) core.PageID {
	t.Helper()
	p, err := s.Allocate(page.KindHeap)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(faultFill(p, fill)); err != nil {
		t.Fatal(err)
	}
	return p.ID()
}

func TestAKillKeepsEveryUnsyncedWriteButAPowerCutDropsThemAll(t *testing.T) {
	for _, power := range []bool{false, true} {
		disk, s := faultCreate(t)
		root := faultAlloc(t, s, 'v')
		if err := s.SetRoot(root); err != nil {
			t.Fatal(err)
		}
		if err := s.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		v1, err := s.Read(root)
		if err != nil {
			t.Fatal(err)
		}
		v2 := faultFill(page.New(root, page.KindHeap), 'W')
		if err := s.Write(v2); err != nil {
			t.Fatal(err)
		}
		late := faultAlloc(t, s, 'L')
		lateBytes := faultRaw(t, disk, late)
		if ops, _ := disk.Pending(faultName); len(ops) == 0 {
			t.Fatal("the writes after the checkpoint should still be pending: nothing synced them")
		}

		if power {
			disk.Crash(faultfs.KeepNone())
		} else {
			disk.Restart()
		}
		back := faultReopen(t, disk)
		got, err := back.Read(root)
		if err != nil {
			t.Fatal(err)
		}
		if power && !bytes.Equal(got, v1) {
			t.Fatal("after a power cut the root must hold its checkpointed bytes: the rewrite was never synced")
		}
		if !power && !bytes.Equal(got, faultSealed(v2)) {
			t.Fatal("after a kill -9 the root must hold the rewrite: the kernel still had it")
		}
		raw := faultRaw(t, disk, late)
		if power && !raw.IsZero() {
			t.Fatal("after a power cut the page allocated late must be gone from the file")
		}
		if !power && !bytes.Equal(raw, lateBytes) {
			t.Fatal("after a kill -9 the late page's bytes must still be in the file")
		}
		if back.Meta().NextPage > late {
			t.Fatalf("either way the meta never heard of page %d: next page is %d", late, back.Meta().NextPage)
		}
		if err := back.Verify(); err != nil {
			t.Fatal(err)
		}
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

type faultSnap struct {
	meta  Meta
	pages map[core.PageID]page.Page
}

func faultSnapshot(t *testing.T, s *Store, ids []core.PageID) faultSnap {
	t.Helper()
	snap := faultSnap{meta: s.Durable(), pages: map[core.PageID]page.Page{}}
	for _, id := range ids {
		p, err := s.Read(id)
		if err != nil {
			t.Fatal(err)
		}
		snap.pages[id] = p
	}
	return snap
}

func faultCheckSnap(t *testing.T, s *Store, want faultSnap, where string) {
	t.Helper()
	if got := s.Durable(); got != want.meta {
		t.Fatalf("%s: reopened at %+v, want the checkpoint %+v", where, got, want.meta)
	}
	for id, p := range want.pages {
		got, err := s.Read(id)
		if err != nil {
			t.Fatalf("%s: checkpointed page %d: %v", where, id, err)
		}
		if !bytes.Equal(got, p) {
			t.Fatalf("%s: checkpointed page %d changed", where, id)
		}
	}
	if err := s.Verify(); err != nil {
		t.Fatalf("%s: %v", where, err)
	}
}

func TestEverythingACheckpointCoveredSurvivesEveryCrashPlan(t *testing.T) {
	build := func(t *testing.T) (*faultfs.FS, faultSnap, int) {
		disk, s := faultCreate(t)
		var ids []core.PageID
		for i := 0; i < 5; i++ {
			ids = append(ids, faultAlloc(t, s, byte('a'+i)))
		}
		if err := s.SetRoot(ids[0]); err != nil {
			t.Fatal(err)
		}
		if err := s.Free(ids[4]); err != nil {
			t.Fatal(err)
		}
		if err := s.SetRedoLSN(4096); err != nil {
			t.Fatal(err)
		}
		if err := s.SetCkptLSN(8192); err != nil {
			t.Fatal(err)
		}
		if err := s.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		snap := faultSnapshot(t, s, ids[:4])
		for i := 0; i < 4; i++ {
			faultAlloc(t, s, byte('p'+i))
		}
		fresh := faultAlloc(t, s, 'r')
		if err := s.SetRoot(fresh); err != nil {
			t.Fatal(err)
		}
		if err := s.Free(ids[1]); err != nil {
			t.Fatal(err)
		}
		if err := s.SetRedoLSN(1 << 40); err != nil {
			t.Fatal(err)
		}
		ops, err := disk.Pending(faultName)
		if err != nil {
			t.Fatal(err)
		}
		return disk, snap, len(ops)
	}
	_, _, pending := build(t)
	if pending < 5 {
		t.Fatalf("only %d writes are pending after the checkpoint; the plans below test nothing", pending)
	}
	type namedPlan struct {
		name string
		plan faultfs.CrashPlan
	}
	plans := []namedPlan{{"keep none", faultfs.KeepNone()}, {"keep all", faultfs.KeepAll()}}
	for n := 1; n < pending; n++ {
		plans = append(plans, namedPlan{fmt.Sprintf("keep the first %d writes", n), faultfs.KeepPrefix(n)})
	}
	for seed := int64(1); seed <= 60; seed++ {
		plans = append(plans, namedPlan{fmt.Sprintf("random plan %d", seed), faultfs.RandomPlan(seed)})
	}
	for k := 1; k < page.Size/faultfs.SectorSize; k++ {
		tear := k
		plans = append(plans, namedPlan{fmt.Sprintf("tear every write after %d sectors", k), faultfs.CrashPlan{
			Keep: func(string, int) bool { return true },
			Tear: func(string, int) int { return tear },
		}})
	}
	for _, c := range plans {
		disk, snap, _ := build(t)
		disk.Crash(c.plan)
		back := faultReopen(t, disk)
		faultCheckSnap(t, back, snap, c.name)
		if err := back.Close(); err != nil {
			t.Fatal(err)
		}
	}
	disk, snap, _ := build(t)
	disk.Restart()
	back := faultReopen(t, disk)
	faultCheckSnap(t, back, snap, "kill -9")
	back.Close()
}

type armedFile struct {
	fileio.File
	disk   *faultfs.FS
	syncs  int
	failAt int
}

func (a *armedFile) arm() {
	a.syncs++
	if a.syncs == a.failAt {
		a.disk.FailSyncs(faultName, 1)
	}
}

func (a *armedFile) Sync() error     { a.arm(); return a.File.Sync() }
func (a *armedFile) Datasync() error { a.arm(); return a.File.Datasync() }

func TestAFailedSyncPoisonsTheStoreAndARetryThatSucceedsStillLostThePages(t *testing.T) {
	disk, s := faultCreate(t)
	keep := faultAlloc(t, s, 'k')
	if err := s.SetRoot(keep); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	checkpointed := faultSnapshot(t, s, []core.PageID{keep})
	lost := faultAlloc(t, s, 'x')
	disk.FailSyncs(faultName, 1)
	if err := s.Sync(); !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrSyncFailed) {
		t.Fatalf("a failed fsync gave %v, want ErrPoisoned carrying the cause", err)
	}
	refusals := map[string]error{"Sync": s.Sync(), "Checkpoint": s.Checkpoint(), "SetRoot": s.SetRoot(lost),
		"SetRedoLSN": s.SetRedoLSN(1), "SetCkptLSN": s.SetCkptLSN(1), "Free": s.Free(lost), "Verify": s.Verify()}
	_, refusals["Read"] = s.Read(keep)
	_, refusals["Allocate"] = s.Allocate(page.KindHeap)
	refusals["Write"] = s.Write(faultFill(page.New(keep, page.KindHeap), 'z'))
	for name, err := range refusals {
		if !errors.Is(err, ErrPoisoned) {
			t.Errorf("%s on a poisoned store gave %v, want ErrPoisoned", name, err)
		}
	}
	if s.RedoLSN() != 0 || s.CkptLSN() != 0 {
		t.Error("a refused LSN setter still changed the value")
	}

	f, err := disk.OpenExisting(faultName)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("the retry of the failed fsync failed too: %v", err)
	}
	cached := make([]byte, page.Size)
	if _, err := f.ReadAt(cached, page.Offset(lost)); err != nil {
		t.Fatal(err)
	}
	if page.Page(cached).IsZero() {
		t.Fatal("the cache should still show the page the failed fsync dropped; that is the lie")
	}
	durable, _ := disk.Durable(faultName)
	at := page.Offset(lost)
	if int64(len(durable)) >= at+page.Size && !page.Page(durable[at:at+page.Size]).IsZero() {
		t.Fatal("the dropped page reached the disk although its fsync failed")
	}
	f.Close()
	if err := s.Close(); !errors.Is(err, ErrPoisoned) {
		t.Fatalf("Close of a poisoned store gave %v, want ErrPoisoned", err)
	}
	if ops, _ := disk.Pending(faultName); len(ops) != 0 {
		t.Fatalf("Close of a poisoned store still wrote %+v", ops)
	}

	disk.Crash(faultfs.KeepAll())
	back := faultReopen(t, disk)
	faultCheckSnap(t, back, checkpointed, "after fsyncgate and a power cut")
	if raw := faultRaw(t, disk, lost); !raw.IsZero() {
		t.Fatal("the page whose fsync failed came back after the power cut, although the retry wrote nothing")
	}
	back.Close()
}

func TestAFailedSyncAtAnyPointOfACheckpointPoisonsTheStoreAndKeepsTheLastOne(t *testing.T) {
	for failAt := 1; failAt <= 3; failAt++ {
		for _, power := range []bool{false, true} {
			disk := faultfs.New()
			raw, err := disk.Create(faultName)
			if err != nil {
				t.Fatal(err)
			}
			armed := &armedFile{File: raw, disk: disk}
			s, err := CreateFile(armed)
			if err != nil {
				t.Fatal(err)
			}
			if err := disk.SyncDir("."); err != nil {
				t.Fatal(err)
			}
			var ids []core.PageID
			for i := 0; i < 4; i++ {
				ids = append(ids, faultAlloc(t, s, byte('a'+i)))
			}
			if err := s.SetRoot(ids[0]); err != nil {
				t.Fatal(err)
			}
			if err := s.Free(ids[3]); err != nil {
				t.Fatal(err)
			}
			if err := s.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			old := faultSnapshot(t, s, ids[:3])
			fresh := faultAlloc(t, s, 'n')
			if err := s.SetRoot(fresh); err != nil {
				t.Fatal(err)
			}
			if err := s.Free(ids[1]); err != nil {
				t.Fatal(err)
			}
			armed.failAt = armed.syncs + failAt
			if err := s.Checkpoint(); !errors.Is(err, ErrPoisoned) {
				t.Fatalf("sync %d of a checkpoint failed and Checkpoint gave %v, want ErrPoisoned", failAt, err)
			}
			if armed.syncs != armed.failAt {
				t.Fatalf("the checkpoint went on syncing after sync %d failed: %d syncs", failAt, armed.syncs)
			}
			if err := s.Close(); !errors.Is(err, ErrPoisoned) {
				t.Fatalf("Close after the failed checkpoint gave %v", err)
			}
			if power {
				disk.Crash(faultfs.KeepAll())
				back := faultReopen(t, disk)
				faultCheckSnap(t, back, old, "a power cut after the failed checkpoint")
				back.Close()
				continue
			}
			disk.Restart()
			back := faultReopen(t, disk)
			got := back.Durable()
			if failAt < 3 && got.Checkpoint != old.meta.Checkpoint {
				t.Fatalf("sync %d failed before the meta was written, yet a restart opened checkpoint %d", failAt, got.Checkpoint)
			}
			if failAt == 3 && (got.Checkpoint != old.meta.Checkpoint+1 || got.Root != fresh) {
				t.Fatalf("the meta write sat in the cache when its sync failed; reopening must adopt it, got %+v", got)
			}
			if err := back.Verify(); err != nil {
				t.Fatal(err)
			}
			if err := back.Close(); err != nil {
				t.Fatal(err)
			}
			disk.Crash(faultfs.KeepNone())
			again := faultReopen(t, disk)
			if again.Durable() != got {
				t.Fatalf("reopening must make what it adopted durable: after a power cut %+v, before %+v", again.Durable(), got)
			}
			again.Close()
		}
	}
}

func TestRedoAndCheckpointLSNsReachTheDiskOnlyThroughACheckpoint(t *testing.T) {
	disk, s := faultCreate(t)
	if s.RedoLSN() != 0 || s.CkptLSN() != 0 || s.Durable().RedoLSN != 0 || s.Durable().CkptLSN != 0 {
		t.Fatal("a fresh store must start with both LSNs at zero")
	}
	if err := s.SetRedoLSN(1000); err != nil {
		t.Fatal(err)
	}
	if err := s.SetCkptLSN(math.MaxUint64); err != nil {
		t.Fatal(err)
	}
	if s.RedoLSN() != 1000 || s.CkptLSN() != math.MaxUint64 || !s.Dirty() {
		t.Fatalf("setters: redo %d ckpt %d dirty %v", s.RedoLSN(), s.CkptLSN(), s.Dirty())
	}
	if m := s.Meta(); m.RedoLSN != 1000 || m.CkptLSN != math.MaxUint64 {
		t.Fatalf("Meta() does not show the live LSNs: %+v", m)
	}
	if d := s.Durable(); d.RedoLSN != 0 || d.CkptLSN != 0 {
		t.Fatalf("Durable() shows LSNs no checkpoint has written: %+v", d)
	}
	disk.Crash(faultfs.KeepAll())
	back := faultReopen(t, disk)
	if back.RedoLSN() != 0 || back.CkptLSN() != 0 {
		t.Fatal("LSNs set but never checkpointed survived a crash")
	}
	if err := back.SetRedoLSN(1 << 33); err != nil {
		t.Fatal(err)
	}
	if err := back.SetCkptLSN(1<<33 + 77); err != nil {
		t.Fatal(err)
	}
	if err := back.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if d := back.Durable(); d.RedoLSN != 1<<33 || d.CkptLSN != 1<<33+77 {
		t.Fatalf("after a checkpoint Durable() is %+v", d)
	}
	if err := back.SetRedoLSN(5); err != nil {
		t.Fatal(err)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
	disk.Crash(faultfs.KeepNone())
	last := faultReopen(t, disk)
	defer last.Close()
	if last.RedoLSN() != 5 || last.CkptLSN() != 1<<33+77 {
		t.Fatalf("Close must checkpoint the LSNs: redo %d ckpt %d", last.RedoLSN(), last.CkptLSN())
	}
	raw := faultRaw(t, disk, MetaPage)
	if got := raw[offRedoLSN : offRedoLSN+8]; !bytes.Equal(got, []byte{0, 0, 0, 0, 0, 0, 0, 5}) {
		t.Fatalf("redo LSN bytes 56..63 are % 02X", got)
	}
	if got := raw[offCkptLSN : offCkptLSN+8]; !bytes.Equal(got, []byte{0, 0, 0, 2, 0, 0, 0, 77}) {
		t.Fatalf("checkpoint LSN bytes 64..71 are % 02X", got)
	}
	if err := last.Discard(); err != nil {
		t.Fatal(err)
	}
	if err := last.SetRedoLSN(9); !errors.Is(err, ErrClosed) {
		t.Fatalf("SetRedoLSN on a closed store gave %v", err)
	}
	if err := last.SetCkptLSN(9); !errors.Is(err, ErrClosed) {
		t.Fatalf("SetCkptLSN on a closed store gave %v", err)
	}
}
