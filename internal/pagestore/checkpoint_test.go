package pagestore

import (
	"errors"
	"os"
	"runtime/debug"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func TestAPoisonedCheckpointNeverReportsItsMetaAsDurable(t *testing.T) {
	for failAt := 1; failAt <= 3; failAt++ {
		_, armed, s := reopenArmed(t)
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
		if err := s.Free(ids[2]); err != nil {
			t.Fatal(err)
		}
		if err := s.SetRoot(ids[1]); err != nil {
			t.Fatal(err)
		}
		if err := s.SetRedoLSN(77); err != nil {
			t.Fatal(err)
		}
		if err := s.SetCkptLSN(88); err != nil {
			t.Fatal(err)
		}
		before := s.Durable()
		armed.failAt = armed.syncs + failAt
		if err := s.Checkpoint(); !errors.Is(err, ErrPoisoned) {
			t.Fatalf("sync %d of a checkpoint failed and Checkpoint gave %v, want ErrPoisoned", failAt, err)
		}
		if armed.syncs != armed.failAt {
			t.Fatalf("the checkpoint made %d syncs, the failure was armed for sync %d", armed.syncs, armed.failAt)
		}
		if got := s.Durable(); got != before {
			t.Errorf("sync %d failed, so nothing new is durable, yet Durable() moved from %+v to %+v", failAt, before, got)
		}
		s.Discard()
	}
}

func TestACheckpointFsyncsTwiceWithNothingOnTheFreeListAndThreeTimesWithIt(t *testing.T) {
	_, armed, s := reopenArmed(t)
	defer s.Close()
	root := faultAlloc(t, s, 'r')
	if err := s.SetRoot(root); err != nil {
		t.Fatal(err)
	}
	before := armed.syncs
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if got := armed.syncs - before; got != 2 || len(s.ListPages()) != 0 {
		t.Fatalf("a checkpoint with nothing free made %d fsyncs and %d free-list pages, want 2 and 0",
			got, len(s.ListPages()))
	}
	if err := s.Free(faultAlloc(t, s, 'f')); err != nil {
		t.Fatal(err)
	}
	before = armed.syncs
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if got := armed.syncs - before; got != 3 || len(s.ListPages()) != 1 {
		t.Fatalf("a checkpoint writing one free-list page made %d fsyncs and %d free-list pages, want 3 and 1",
			got, len(s.ListPages()))
	}
}

func TestVerifyReportsAMetaPageDamagedUnderAnOpenStoreAsCorruptAndAsAChecksumFailure(t *testing.T) {
	disk, s := faultCreate(t)
	defer s.Discard()
	if err := s.Verify(); err != nil {
		t.Fatal(err)
	}
	f, err := disk.OpenExisting(faultName)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{0x5A}, 1000); err != nil {
		t.Fatal(err)
	}
	err = s.Verify()
	if !errors.Is(err, ErrCorrupt) || !errors.Is(err, page.ErrChecksum) {
		t.Fatalf("a stray byte in the meta page under an open store gave %v, want ErrCorrupt and page.ErrChecksum", err)
	}
}

func TestARefusedCreateClosesTheFileItOpened(t *testing.T) {
	if _, err := os.ReadDir("/dev/fd"); err != nil {
		t.Skip("this system lists no open files in /dev/fd")
	}
	path := tmpPath(t)
	if err := os.WriteFile(path, []byte("not a database, just some text\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	open := func() int {
		entries, err := os.ReadDir("/dev/fd")
		if err != nil {
			t.Fatal(err)
		}
		return len(entries)
	}
	before := open()
	for i := 0; i < 50; i++ {
		if s, err := Create(path); err == nil {
			s.Discard()
			t.Fatal("Create accepted a file that holds foreign bytes")
		}
	}
	if grew := open() - before; grew >= 25 {
		t.Fatalf("50 refused Creates left %d more files open", grew)
	}
}
