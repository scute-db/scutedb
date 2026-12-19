package faultfs_test

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func newSynced(t testing.TB, names ...string) *faultfs.FS {
	t.Helper()
	d := faultfs.New()
	for _, n := range names {
		mustSync(t, mustCreate(t, d, n))
	}
	if err := d.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestSyncMakesPendingWritesDurableAndCountsTheCall(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("abc"))
	expectBytes(t, "durable before the sync", durable(t, d, "a"), nil)
	mustSync(t, f)
	expectBytes(t, "durable after the sync", durable(t, d, "a"), []byte("abc"))
	mustWrite(t, f, 3, []byte("def"))
	if err := f.Datasync(); err != nil {
		t.Fatal(err)
	}
	expectBytes(t, "durable after a datasync", durable(t, d, "a"), []byte("abcdef"))
	if got := d.SyncCount("a"); got != 3 {
		t.Fatalf("SyncCount = %d, want 3 (one at setup, one Sync, one Datasync)", got)
	}
	if ops, _ := d.Pending("a"); len(ops) != 0 {
		t.Fatalf("after a sync %d ops are still pending", len(ops))
	}
}

func TestASyncOnlyMakesItsOwnFileDurable(t *testing.T) {
	d := newSynced(t, "data", "log")
	data, log := mustOpen(t, d, "data"), mustOpen(t, d, "log")
	mustWrite(t, data, 0, []byte("page"))
	mustWrite(t, log, 0, []byte("record"))
	mustSync(t, log)
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "the synced log", reopenAndRead(t, d, "log"), []byte("record"))
	expectBytes(t, "the unsynced data file", reopenAndRead(t, d, "data"), nil)
}

func TestPendingListsWritesAndTruncatesInOrderNumberedFromZero(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 10, []byte("xyz"))
	if err := f.Truncate(4); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, f, 0, []byte("q"))
	ops, err := d.Pending("a")
	if err != nil {
		t.Fatal(err)
	}
	want := []faultfs.Op{{Off: 10, Len: 3}, {Truncate: true, Size: 4}, {Off: 0, Len: 1}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("pending = %+v\nwant      %+v", ops, want)
	}
	mustSync(t, f)
	mustWrite(t, f, 7, []byte("n"))
	ops, _ = d.Pending("a")
	if !reflect.DeepEqual(ops, []faultfs.Op{{Off: 7, Len: 1}}) {
		t.Fatalf("after a sync numbering must restart at 0 with only the new write; got %+v", ops)
	}
	if _, err := d.Pending("missing"); err == nil {
		t.Fatal("Pending of a missing file gave no error")
	}
}

func TestAPowerCutWithKeepNoneLeavesExactlyTheLastSyncedImage(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, fill('A', 1024))
	mustSync(t, f)
	mustWrite(t, f, 512, fill('B', 1024))
	if err := f.Truncate(100); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after KeepNone", reopenAndRead(t, d, "a"), fill('A', 1024))
}

func TestKeepAllMakesTheDiskEqualTheCache(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, fill('A', 1024))
	mustWrite(t, f, 512, fill('B', 1024))
	if err := f.Truncate(1000); err != nil {
		t.Fatal(err)
	}
	want := readAll(t, f)
	d.Crash(faultfs.KeepAll())
	expectBytes(t, "after KeepAll", reopenAndRead(t, d, "a"), want)
}

func TestKeptOpsReachTheDiskInTheOrderTheyWereWritten(t *testing.T) {
	cases := []struct {
		keep []bool
		want []byte
	}{
		{[]bool{true, true}, fill('B', 512)},
		{[]bool{true, false}, fill('A', 512)},
		{[]bool{false, true}, fill('B', 512)},
		{[]bool{false, false}, nil},
	}
	for _, c := range cases {
		d := newSynced(t, "a")
		f := mustOpen(t, d, "a")
		mustWrite(t, f, 0, fill('A', 512))
		mustWrite(t, f, 0, fill('B', 512))
		keep := c.keep
		d.Crash(faultfs.CrashPlan{Keep: func(_ string, i int) bool { return keep[i] }})
		expectBytes(t, fmt.Sprintf("keeping %v", keep), reopenAndRead(t, d, "a"), c.want)
	}
}

func TestKeepPrefixKeepsTheFirstNOpsOfEveryFileAtOnce(t *testing.T) {
	d := newSynced(t, "data", "log")
	data, log := mustOpen(t, d, "data"), mustOpen(t, d, "log")
	for i := 0; i < 4; i++ {
		mustWrite(t, data, int64(i), []byte{byte('a' + i)})
		mustWrite(t, log, int64(i), []byte{byte('0' + i)})
	}
	d.Crash(faultfs.KeepPrefix(2))
	expectBytes(t, "data", reopenAndRead(t, d, "data"), []byte("ab"))
	expectBytes(t, "log", reopenAndRead(t, d, "log"), []byte("01"))
}

func TestACrashAsksThePlanAboutEveryFileInNameOrderAndEveryOpInOrder(t *testing.T) {
	d := newSynced(t, "z", "m", "a")
	for _, n := range []string{"z", "a", "m"} {
		f := mustOpen(t, d, n)
		mustWrite(t, f, 0, []byte("1"))
		if err := f.Truncate(5); err != nil {
			t.Fatal(err)
		}
	}
	notSynced := mustCreate(t, d, "fresh")
	mustWrite(t, notSynced, 0, []byte("x"))
	var keeps, tears []string
	d.Crash(faultfs.CrashPlan{
		Keep: func(file string, i int) bool {
			keeps = append(keeps, fmt.Sprintf("%s#%d", file, i))
			return true
		},
		Tear: func(file string, i int) int {
			tears = append(tears, fmt.Sprintf("%s#%d", file, i))
			return math.MaxInt
		},
	})
	if got := strings.Join(keeps, " "); got != "a#0 a#1 m#0 m#1 z#0 z#1" {
		t.Errorf("Keep was asked %q; want every durable file in name order, ops in order, and nothing about a file whose name was never durable", got)
	}
	if got := strings.Join(tears, " "); got != "a#0 m#0 z#0" {
		t.Errorf("Tear was asked %q; want only kept writes, never a truncate", got)
	}
}

func TestACrashKillsEveryOpenHandleButNewHandlesWork(t *testing.T) {
	d := newSynced(t, "data", "log")
	data, log := mustOpen(t, d, "data"), mustOpen(t, d, "log")
	d.Crash(faultfs.KeepNone())
	checkDead(t, data, faultfs.ErrCrashed)
	checkDead(t, log, faultfs.ErrCrashed)
	if err := data.Close(); !errors.Is(err, faultfs.ErrCrashed) {
		t.Errorf("Close of a crashed handle gave %v, want ErrCrashed", err)
	}
	checkDead(t, data, faultfs.ErrClosed)
	f := mustOpen(t, d, "data")
	mustWrite(t, f, 0, []byte("after"))
	mustSync(t, f)
}

func TestATruncateCanBeKeptOrLostInACrash(t *testing.T) {
	for _, keep := range []bool{true, false} {
		d := newSynced(t, "a")
		f := mustOpen(t, d, "a")
		mustWrite(t, f, 0, []byte("0123456789"))
		mustSync(t, f)
		if err := f.Truncate(2); err != nil {
			t.Fatal(err)
		}
		k := keep
		d.Crash(faultfs.CrashPlan{Keep: func(string, int) bool { return k }})
		want := []byte("0123456789")
		if keep {
			want = []byte("01")
		}
		expectBytes(t, fmt.Sprintf("truncate kept=%v", keep), reopenAndRead(t, d, "a"), want)
	}
}

func TestANilKeepLosesEveryPendingOp(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("lost"))
	d.Crash(faultfs.CrashPlan{Tear: func(string, int) int { return 1 }})
	expectBytes(t, "after a crash with no Keep", reopenAndRead(t, d, "a"), nil)
}

func TestATornPageWriteKeepsExactlyItsLeadingSectors(t *testing.T) {
	const page = 4096
	for k := -1; k <= page/faultfs.SectorSize+1; k++ {
		d := newSynced(t, "a")
		f := mustOpen(t, d, "a")
		mustWrite(t, f, page, fill('o', page))
		mustSync(t, f)
		mustWrite(t, f, page, fill('n', page))
		sectors := k
		d.Crash(faultfs.CrashPlan{Keep: func(string, int) bool { return true }, Tear: func(string, int) int { return sectors }})
		got := reopenAndRead(t, d, "a")[page:]
		cut := k * faultfs.SectorSize
		if cut < 0 {
			cut = 0
		}
		if cut > page {
			cut = page
		}
		want := append(fill('n', cut), fill('o', page-cut)...)
		expectBytes(t, fmt.Sprintf("a page write torn to %d sectors", k), got, want)
	}
}

func TestTearsFallOnAbsoluteSectorBoundariesNotOnTheWritesOwnOffset(t *testing.T) {
	const off, n = 700, 1000
	cases := map[int]int{0: 0, 1: 1024 - off, 2: 1536 - off, 3: n, 50: n}
	for sectors, survive := range cases {
		d := newSynced(t, "a")
		f := mustOpen(t, d, "a")
		mustWrite(t, f, 0, fill('o', 2048))
		mustSync(t, f)
		mustWrite(t, f, off, fill('n', n))
		s := sectors
		d.Crash(faultfs.CrashPlan{Keep: func(string, int) bool { return true }, Tear: func(string, int) int { return s }})
		want := fill('o', 2048)
		copy(want[off:off+survive], fill('n', survive))
		expectBytes(t, fmt.Sprintf("an unaligned write torn to %d sectors", sectors), reopenAndRead(t, d, "a"), want)
	}
}

func TestATornWriteThatExtendsTheFileGrowsItOnlyAsFarAsTheSurvivingSectors(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 100, fill('n', 2000))
	d.Crash(faultfs.CrashPlan{Keep: func(string, int) bool { return true }, Tear: func(string, int) int { return 2 }})
	want := append(make([]byte, 100), fill('n', 1024-100)...)
	expectBytes(t, "an extending write torn to 2 sectors", reopenAndRead(t, d, "a"), want)
}

func TestAProcessKillKeepsUnsyncedWritesButAPowerCutLosesThem(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("synced"))
	mustSync(t, f)
	mustWrite(t, f, 0, []byte("UNSYNC"))
	d.Restart()
	expectBytes(t, "after kill -9", reopenAndRead(t, d, "a"), []byte("UNSYNC"))
	if ops, _ := d.Pending("a"); len(ops) != 1 {
		t.Fatalf("after a restart %d ops are pending, want the 1 unsynced write still waiting in the OS", len(ops))
	}
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after the power cut", reopenAndRead(t, d, "a"), []byte("synced"))
}

func TestRestartClosesEveryOpenHandleWithAnErrClosedStyleError(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("x"))
	unsynced := mustCreate(t, d, "fresh")
	d.Restart()
	checkDead(t, f, faultfs.ErrClosed)
	checkDead(t, unsynced, faultfs.ErrClosed)
	if err := f.Sync(); err == nil || !strings.Contains(err.Error(), "killed") {
		t.Errorf("a handle from before a restart gave %v; want it to say the process was killed", err)
	}
	if errors.Is(f.Sync(), faultfs.ErrCrashed) {
		t.Error("a restart is not a power cut")
	}
	if _, err := d.OpenExisting("fresh"); err != nil {
		t.Errorf("a restart lost a name the OS still has: %v", err)
	}
	if err := f.Close(); !errors.Is(err, faultfs.ErrClosed) {
		t.Errorf("Close of a killed handle gave %v, want ErrClosed", err)
	}
}

func TestAHandleOpenedBeforeARestartStillDiesWithTheRestartErrorAfterALaterCrash(t *testing.T) {
	d := newSynced(t, "a")
	early := mustOpen(t, d, "a")
	d.Restart()
	middle := mustOpen(t, d, "a")
	d.Crash(faultfs.KeepNone())
	checkDead(t, early, faultfs.ErrClosed)
	checkDead(t, middle, faultfs.ErrCrashed)
}

func TestEvictMakesOnePendingOpDurableWithoutASync(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("aa"))
	mustWrite(t, f, 2, []byte("bb"))
	mustWrite(t, f, 4, []byte("cc"))
	if err := d.Evict("a", 1); err != nil {
		t.Fatal(err)
	}
	expectBytes(t, "durable after evicting op 1", durable(t, d, "a"), []byte{0, 0, 'b', 'b'})
	ops, _ := d.Pending("a")
	if len(ops) != 3 || ops[0].Evicted || !ops[1].Evicted || ops[2].Evicted {
		t.Fatalf("pending after evicting op 1 = %+v; numbering must not shift and only op 1 is marked", ops)
	}
	if got := d.SyncCount("a"); got != 1 {
		t.Fatalf("Evict counted as a sync: %d", got)
	}
	if err := d.Evict("a", 1); err != nil {
		t.Fatalf("evicting the same op twice: %v", err)
	}
	var asked []int
	d.Crash(faultfs.CrashPlan{Keep: func(_ string, i int) bool {
		asked = append(asked, i)
		return false
	}})
	if !reflect.DeepEqual(asked, []int{0, 2}) {
		t.Errorf("the plan was asked about %v; an evicted op is already on disk and is not the plan's to drop", asked)
	}
	expectBytes(t, "after a crash", reopenAndRead(t, d, "a"), []byte{0, 0, 'b', 'b'})
}

func TestAnEvictedOpLandsInItsOriginalOrderAmongKeptOps(t *testing.T) {
	for _, c := range []struct {
		evict, keep int
		want        byte
	}{{1, 0, 'B'}, {0, 1, 'B'}} {
		d := newSynced(t, "a")
		f := mustOpen(t, d, "a")
		mustWrite(t, f, 0, fill('A', 8))
		mustWrite(t, f, 0, fill('B', 8))
		if err := d.Evict("a", c.evict); err != nil {
			t.Fatal(err)
		}
		keep := c.keep
		d.Crash(faultfs.CrashPlan{Keep: func(_ string, i int) bool { return i == keep }})
		expectBytes(t, fmt.Sprintf("evict %d keep %d", c.evict, c.keep), reopenAndRead(t, d, "a"), fill(c.want, 8))
	}
}

func TestEvictRefusesAMissingFileOrANumberThatIsNotPending(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("x"))
	if err := d.Evict("missing", 0); err == nil {
		t.Error("Evict of a missing file gave no error")
	}
	for _, i := range []int{-1, 1, 99} {
		if err := d.Evict("a", i); !errors.Is(err, faultfs.ErrNoOp) {
			t.Errorf("Evict(a, %d) with one pending op gave %v, want ErrNoOp", i, err)
		}
	}
}

func TestASyncAfterAnEvictionStillWritesTheOtherOps(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("ab"))
	mustWrite(t, f, 0, []byte("c"))
	if err := d.Evict("a", 1); err != nil {
		t.Fatal(err)
	}
	mustSync(t, f)
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after evict, sync, crash", reopenAndRead(t, d, "a"), []byte("cb"))
}

func TestDurableReturnsACopyTheCallerMayChange(t *testing.T) {
	d := newSynced(t, "a")
	f := mustOpen(t, d, "a")
	mustWrite(t, f, 0, []byte("synced"))
	mustSync(t, f)
	copy(durable(t, d, "a"), "XXXXXX")
	expectBytes(t, "durable after the caller scribbled on an earlier answer", durable(t, d, "a"), []byte("synced"))
	d.Crash(faultfs.KeepNone())
	expectBytes(t, "after a power cut", reopenAndRead(t, d, "a"), []byte("synced"))
}

func TestATearOfAHugeNegativeSectorCountKeepsNothingOfTheWrite(t *testing.T) {
	for _, s := range []int64{-1, math.MinInt64, -(1 << 55) + 100} {
		d := newSynced(t, "a")
		f := mustOpen(t, d, "a")
		mustWrite(t, f, 0, []byte("0123456789"))
		sectors := int(s)
		d.Crash(faultfs.CrashPlan{Keep: func(string, int) bool { return true }, Tear: func(string, int) int { return sectors }})
		expectBytes(t, fmt.Sprintf("a write torn to %d sectors", s), reopenAndRead(t, d, "a"), nil)
	}
}
