package pagestore

import (
	"errors"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
)

func TestSettingOnlyOneLSNIsEnoughForCloseToPersistIt(t *testing.T) {
	for _, which := range []string{"redo", "checkpoint"} {
		disk, s := faultCreate(t)
		if err := s.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if s.Dirty() {
			t.Fatal("a store is clean straight after a checkpoint")
		}
		set := s.SetCkptLSN
		if which == "redo" {
			set = s.SetRedoLSN
		}
		if err := set(42); err != nil {
			t.Fatal(err)
		}
		if !s.Dirty() {
			t.Fatalf("setting only the %s LSN left the store clean, so Close would skip the checkpoint", which)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		disk.Crash(faultfs.KeepNone())
		back := faultReopen(t, disk)
		got := back.CkptLSN()
		if which == "redo" {
			got = back.RedoLSN()
		}
		if got != 42 {
			t.Errorf("only the %s LSN was set to 42 before Close; after a power cut it is %d", which, got)
		}
		back.Close()
	}
}

func TestVerifyNoticesAMetaPageWhoseLSNsDifferFromTheLastCheckpoint(t *testing.T) {
	disk, s := faultCreate(t)
	defer s.Close()
	if err := s.SetRedoLSN(1000); err != nil {
		t.Fatal(err)
	}
	if err := s.SetCkptLSN(2000); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	f, err := disk.OpenExisting(faultName)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	pf := page.NewFile(f)
	good := s.Durable()
	for _, drift := range []func(*Meta){
		func(m *Meta) { m.RedoLSN++ },
		func(m *Meta) { m.CkptLSN++ },
	} {
		m := good
		drift(&m)
		if err := pf.Write(encodeMeta(m)); err != nil {
			t.Fatal(err)
		}
		if err := s.Verify(); !errors.Is(err, ErrCorrupt) {
			t.Errorf("a sealed meta page with redo LSN %d and checkpoint LSN %d passed Verify against a checkpoint "+
				"that wrote %d and %d: %v", m.RedoLSN, m.CkptLSN, good.RedoLSN, good.CkptLSN, err)
		}
	}
	if err := pf.Write(encodeMeta(good)); err != nil {
		t.Fatal(err)
	}
	if err := s.Verify(); err != nil {
		t.Fatalf("the meta page written back as the checkpoint left it must pass Verify: %v", err)
	}
}

func TestTheLSNAccessorsAreSafeAlongsideCheckpoints(t *testing.T) {
	_, s := faultCreate(t)
	defer s.Close()
	stop := make(chan struct{})
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	spin := func(do func(i uint64) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := uint64(1); ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := do(i); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	spin(s.SetRedoLSN)
	spin(s.SetCkptLSN)
	spin(func(uint64) error { _ = s.RedoLSN(); return nil })
	spin(func(uint64) error { _ = s.CkptLSN(); return nil })
	spin(func(uint64) error { _ = s.Meta(); return nil })
	for i := 0; i < 50; i++ {
		if err := s.Checkpoint(); err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if d := s.Durable(); d.RedoLSN != s.RedoLSN() || d.CkptLSN != s.CkptLSN() {
		t.Fatalf("after the last checkpoint the durable LSNs %d/%d differ from the live ones %d/%d",
			d.RedoLSN, d.CkptLSN, s.RedoLSN(), s.CkptLSN())
	}
}
