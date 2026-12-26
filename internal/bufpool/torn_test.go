package bufpool

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

func tornStore(t *testing.T, disk *faultfs.FS) *pagestore.Store {
	t.Helper()
	f, err := disk.OpenExisting("pool.db")
	if err != nil {
		t.Fatal(err)
	}
	s, err := pagestore.OpenFile(f)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	return s
}

func tornFill(f *Frame, b byte) {
	p := f.Page()
	for i := page.HeaderSize; i < page.Size; i++ {
		p[i] = b + byte(i/faultfs.SectorSize)
	}
}

func tornSetup(t *testing.T) (*faultfs.FS, *pagestore.Store, *Pool, []core.PageID) {
	t.Helper()
	disk := faultfs.New()
	f, err := disk.Create("pool.db")
	if err != nil {
		t.Fatal(err)
	}
	s, err := pagestore.CreateFile(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	p := mustPool(t, s, Options{Frames: 4, Policy: LRU})
	var ids []core.PageID
	for i := 0; i < 3; i++ {
		fr, err := p.NewPage(page.KindBTreeLeaf)
		if err != nil {
			t.Fatal(err)
		}
		tornFill(fr, byte('a'+i))
		ids = append(ids, fr.ID())
		mustUnpin(t, p, fr, true)
	}
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if err := s.SetRoot(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	return disk, s, p, ids
}

func TestThePoolRefusesATornPageAtEverySectorBoundaryAndKeepsNoFrameForIt(t *testing.T) {
	sectors := page.Size / faultfs.SectorSize
	for k := 0; k <= sectors; k++ {
		disk, s, p, ids := tornSetup(t)
		victim := ids[1]
		fr := mustFetch(t, p, victim)
		old := append(page.Page(nil), fr.Page()...)
		tornFill(fr, 'N')
		fresh := append(page.Page(nil), fr.Page()...)
		mustUnpin(t, p, fr, true)
		if err := p.Flush(victim); err != nil {
			t.Fatal(err)
		}
		ops, err := disk.Pending("pool.db")
		if err != nil || len(ops) != 1 || ops[0].Off != page.Offset(victim) {
			t.Fatalf("want exactly the flushed page pending, got %+v, %v", ops, err)
		}
		keep := k
		disk.Crash(faultfs.CrashPlan{
			Keep: func(string, int) bool { return true },
			Tear: func(string, int) int {
				if keep == sectors {
					return math.MaxInt
				}
				return keep
			},
		})
		s.Discard()

		s = tornStore(t, disk)
		p = mustPool(t, s, Options{Frames: 1, Policy: Clock})
		for attempt := 0; attempt < 2; attempt++ {
			got, err := p.Fetch(victim)
			switch {
			case k == 0 || k == sectors:
				want := old
				if k == sectors {
					want = fresh
				}
				if err != nil {
					t.Fatalf("tear %d: Fetch of a whole page gave %v", k, err)
				}
				if !bytes.Equal(got.Page()[page.HeaderSize:], want[page.HeaderSize:]) {
					t.Fatalf("tear %d: the page holds neither whole version it should", k)
				}
				mustUnpin(t, p, got, false)
			default:
				if !errors.Is(err, pagestore.ErrCorrupt) || !errors.Is(err, page.ErrChecksum) {
					t.Fatalf("tear %d: Fetch of a torn page gave %v, want ErrCorrupt and page.ErrChecksum", k, err)
				}
				if got != nil {
					t.Fatalf("tear %d: a failed Fetch handed out a frame", k)
				}
			}
			if p.Pinned() != 0 {
				t.Fatalf("tear %d: %d frames stay pinned after the fetch", k, p.Pinned())
			}
		}
		other := mustFetch(t, p, ids[2])
		if other.Page()[page.HeaderSize] != 'c' {
			t.Fatalf("tear %d: the pool's only frame was not reusable after the failed fetch", k)
		}
		mustUnpin(t, p, other, false)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestATornPageRewrittenWholeIsReadableAgain(t *testing.T) {
	disk, s, p, ids := tornSetup(t)
	fr := mustFetch(t, p, ids[2])
	tornFill(fr, 'T')
	mustUnpin(t, p, fr, true)
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	disk.Crash(faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(string, int) int { return 2 },
	})
	s.Discard()
	s = tornStore(t, disk)
	defer s.Close()
	p = mustPool(t, s, Options{Frames: 2, Policy: LRU})
	if _, err := p.Fetch(ids[2]); !errors.Is(err, page.ErrChecksum) {
		t.Fatalf("the torn page fetched as %v", err)
	}
	whole := page.New(ids[2], page.KindBTreeLeaf)
	copy(whole[page.HeaderSize:], "a full-page image from the log")
	if err := s.Write(whole); err != nil {
		t.Fatal(err)
	}
	got := mustFetch(t, p, ids[2])
	if !bytes.HasPrefix(got.Page()[page.HeaderSize:], []byte("a full-page image from the log")) {
		t.Fatal("the page rewritten whole did not come back")
	}
	mustUnpin(t, p, got, false)
}
