package pagestore

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
)

func reopenArmed(t *testing.T) (*faultfs.FS, *armedFile, *Store) {
	t.Helper()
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
	return disk, armed, s
}

func reopenShown(t *testing.T, s *Store, ids []core.PageID, where string) map[core.PageID]page.Page {
	t.Helper()
	shown := map[core.PageID]page.Page{}
	for _, id := range ids {
		p, err := s.Read(id)
		if err != nil {
			t.Fatalf("%s: page %d: %v", where, id, err)
		}
		shown[id] = p
	}
	return shown
}

func reopenSame(t *testing.T, s *Store, want map[core.PageID]page.Page, where string) {
	t.Helper()
	for id, p := range want {
		got, err := s.Read(id)
		if err != nil {
			t.Fatalf("%s: page %d: %v", where, id, err)
		}
		if !bytes.Equal(got, p) {
			t.Fatalf("%s: the reopened store showed page %d starting %q, yet after a power cut it reads %q "+
				"with a valid checksum", where, id, p[page.HeaderSize:page.HeaderSize+4], got[page.HeaderSize:page.HeaderSize+4])
		}
	}
}

func TestReopeningAfterAFailedFsyncMakesEveryPageTheStoreShowsDurable(t *testing.T) {
	for _, how := range []string{"kill -9", "discard", "failed open"} {
		for failAt := 1; failAt <= 2; failAt++ {
			where := fmt.Sprintf("%s, sync %d of the checkpoint failed", how, failAt)
			if how == "failed open" {
				if failAt == 2 {
					continue
				}
				where = how
			}
			disk, armed, s := reopenArmed(t)
			var ids []core.PageID
			for i := 0; i < 4; i++ {
				ids = append(ids, faultAlloc(t, s, byte('a'+i)))
			}
			if err := s.SetRoot(ids[0]); err != nil {
				t.Fatal(err)
			}
			if err := s.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			for _, id := range []core.PageID{ids[0], ids[3]} {
				if err := s.Write(faultFill(page.New(id, page.KindHeap), 'W')); err != nil {
					t.Fatal(err)
				}
			}
			switch how {
			case "failed open":
				disk.Restart()
				disk.FailSyncs(faultName, 1)
				f, err := disk.OpenExisting(faultName)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := OpenFile(f); !errors.Is(err, faultfs.ErrSyncFailed) {
					t.Fatalf("%s: an open whose fsync failed gave %v", where, err)
				}
				f.Close()
			default:
				armed.failAt = armed.syncs + failAt
				if err := s.Checkpoint(); !errors.Is(err, ErrPoisoned) {
					t.Fatalf("%s: a checkpoint whose fsync failed gave %v, want ErrPoisoned", where, err)
				}
				if how == "kill -9" {
					disk.Restart()
				} else if err := s.Discard(); err != nil {
					t.Fatal(err)
				}
			}

			back := faultReopen(t, disk)
			shown := reopenShown(t, back, ids, where)
			for _, id := range []core.PageID{ids[0], ids[3]} {
				if shown[id][page.HeaderSize] != 'W' {
					t.Fatalf("%s: the cache held the rewrite of page %d, the reopened store should show it", where, id)
				}
			}
			if err := back.Discard(); err != nil {
				t.Fatal(err)
			}
			disk.Crash(faultfs.KeepNone())
			cut := faultReopen(t, disk)
			reopenSame(t, cut, shown, where+", then a power cut straight after the reopen")
			if err := cut.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if err := cut.Close(); err != nil {
				t.Fatal(err)
			}
			disk.Crash(faultfs.KeepNone())
			again := faultReopen(t, disk)
			reopenSame(t, again, shown, where+", then a clean checkpoint, a close and a power cut")
			if err := again.Verify(); err != nil {
				t.Fatal(err)
			}
			again.Close()
		}
	}
}

type recordingFile struct {
	fileio.File
	written map[int64]int
}

func (r *recordingFile) WriteAt(p []byte, off int64) (int, error) {
	for at := off; at < off+int64(len(p)); at += page.Size {
		r.written[at/page.Size]++
	}
	return r.File.WriteAt(p, off)
}

func TestReopeningRewritesEveryHandedOutPageOnceAndNoPageAfterThem(t *testing.T) {
	disk, s := faultCreate(t)
	var ids []core.PageID
	for i := 0; i < 6; i++ {
		ids = append(ids, faultAlloc(t, s, byte('a'+i)))
	}
	if err := s.SetRoot(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.Free(ids[2]); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := disk.OpenExisting(faultName)
	if err != nil {
		t.Fatal(err)
	}
	rec := &recordingFile{File: f, written: map[int64]int{}}
	back, err := OpenFile(rec)
	if err != nil {
		t.Fatal(err)
	}
	defer back.Close()
	m := back.Durable()
	if len(back.ListPages()) == 0 || m.FilePages <= uint32(m.NextPage) {
		t.Fatalf("the test needs a free-list page and pages never handed out: %+v", m)
	}
	for id := int64(0); id < int64(m.FilePages); id++ {
		want := 0
		if id < int64(m.NextPage) {
			want = 1
		}
		if got := rec.written[id]; got != want {
			t.Errorf("Open wrote page %d %d times, want %d (next page is %d)", id, got, want, m.NextPage)
		}
	}
	if ops, err := disk.Pending(faultName); err != nil || len(ops) != 0 {
		t.Fatalf("the open's own fsync must cover its rewrites: %+v %v", ops, err)
	}
}
