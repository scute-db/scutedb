package table

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

type pickySource struct {
	mu    sync.Mutex
	inner *bufpool.MemSource
	bad   map[core.PageID]bool
	alloc int
	frees int
	hook  func()
}

func (s *pickySource) Read(id core.PageID) (page.Page, error) {
	s.mu.Lock()
	bad, hook := s.bad[id], s.hook
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	if bad {
		return nil, errInjected
	}
	return s.inner.Read(id)
}

func (s *pickySource) Write(p page.Page) error { return s.inner.Write(p) }

func (s *pickySource) Allocate(kind page.Kind) (page.Page, error) {
	s.mu.Lock()
	fail := s.alloc > 0
	if fail {
		s.alloc--
	}
	s.mu.Unlock()
	if fail {
		return nil, errInjected
	}
	return s.inner.Allocate(kind)
}

func (s *pickySource) Free(id core.PageID) error {
	s.mu.Lock()
	fail := s.frees > 0
	if fail {
		s.frees--
	}
	s.mu.Unlock()
	if fail {
		return errInjected
	}
	return s.inner.Free(id)
}

func (s *pickySource) setBad(ids []core.PageID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		s.bad[id] = true
	}
}

func (s *pickySource) setHook(h func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = h
}

func pickyEmail(i int64) string { return fmt.Sprintf("e%04d-%s", i, strings.Repeat("x", 200)) }

func pickyWorld(t *testing.T, frames int) (*Table, *bufpool.Pool, *pickySource) {
	t.Helper()
	src := &pickySource{inner: bufpool.NewMemSource(), bad: map[core.PageID]bool{}}
	pool, err := bufpool.New(src, bufpool.Options{Frames: frames})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := Create(pool, usersDef(t, []string{"email"}))
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, tb, user(i, pickyEmail(i), "n", i))
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	return tb, pool, src
}

func TestEveryWriteStepRunsUnderTheExclusiveTableLock(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	mustInsert(t, w.t, user(1, "a", "n", 1))
	var stages, shared []string
	w.t.fault = func(stage string) error {
		stages = append(stages, stage)
		if w.t.mu.TryRLock() {
			w.t.mu.RUnlock()
			shared = append(shared, stage)
		}
		return nil
	}
	mustInsert(t, w.t, user(2, "b", "n", 2))
	if err := w.t.Update(nil, pk(2), user(2, "c", "n", 2)); err != nil {
		t.Fatal(err)
	}
	if err := w.t.Delete(nil, pk(1)); err != nil {
		t.Fatal(err)
	}
	w.t.fault = nil
	if len(stages) < 7 {
		t.Fatalf("only %d write steps seen: %v", len(stages), stages)
	}
	if len(shared) != 0 {
		t.Fatalf("a reader could enter during write steps %v", shared)
	}
}

func TestReadersHoldTheTableReadLockWhileTheyTouchPages(t *testing.T) {
	tb, _, src := pickyWorld(t, 8)
	drain := func(it *Iterator, err error) error {
		if err != nil {
			return err
		}
		for it.Next() {
		}
		return it.Err()
	}
	ops := []struct {
		name string
		run  func() error
	}{
		{"Get", func() error {
			for i := int64(1); i <= 300; i += 7 {
				if _, err := tb.Get(nil, pk(i)); err != nil {
					return err
				}
			}
			return nil
		}},
		{"GetBy", func() error {
			for i := int64(1); i <= 300; i += 7 {
				if _, err := tb.GetBy(nil, "u1", key(tv(pickyEmail(i)))); err != nil {
					return err
				}
			}
			return nil
		}},
		{"Scan", func() error { return drain(tb.Scan(nil)) }},
		{"IndexScan", func() error { return drain(tb.IndexScan(nil, "u1", nil, nil)) }},
	}
	for _, op := range ops {
		reads, unlocked := 0, 0
		src.setHook(func() {
			reads++
			if tb.mu.TryLock() {
				tb.mu.Unlock()
				unlocked++
			}
		})
		err := op.run()
		src.setHook(nil)
		if err != nil {
			t.Fatalf("%s: %v", op.name, err)
		}
		if reads == 0 || unlocked != 0 {
			t.Fatalf("%s: %d page reads, %d of them with the table lock free", op.name, reads, unlocked)
		}
	}
}

func TestASharedHoldLetsReadersInAndKeepsWritersOut(t *testing.T) {
	w := newWorld(t, 32, []string{"email"})
	for i := int64(1); i <= 20; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), "n", i))
	}
	s := w.t.Share()
	if w.t.mu.TryLock() {
		w.t.mu.Unlock()
		s.Release()
		t.Fatal("a writer could take the table while a shared hold was out")
	}
	if _, err := w.t.Get(nil, pk(3)); err != nil {
		t.Fatalf("a reader could not read during a shared hold: %v", err)
	}
	def, err := s.Def()
	if err != nil || def.Name != "users" || len(def.Indexes) != 2 {
		t.Fatalf("Def under a shared hold: %+v %v", def, err)
	}
	rep, err := s.Check()
	if err != nil || rep.Rows != 20 || fmt.Sprint(rep.Entries) != "[20 20]" {
		t.Fatalf("Check under a shared hold: %+v %v", rep, err)
	}
	got, err := s.Pages()
	if err != nil {
		t.Fatal(err)
	}
	s.Release()
	want, err := w.t.Pages()
	if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("Pages under a shared hold %v, without %v (%v)", got, want, err)
	}
	if !w.t.mu.TryLock() {
		t.Fatal("the table stays locked after Release")
	}
	w.t.mu.Unlock()
}

func TestASharedHoldRefusesUseAfterReleaseAndReleasesOnce(t *testing.T) {
	w := newWorld(t, 32)
	s := w.t.Share()
	s.Release()
	s.Release()
	if _, err := s.Def(); !errors.Is(err, ErrReleased) {
		t.Fatalf("Def after Release: %v", err)
	}
	if _, err := s.Check(); !errors.Is(err, ErrReleased) {
		t.Fatalf("Check after Release: %v", err)
	}
	if _, err := s.Pages(); !errors.Is(err, ErrReleased) {
		t.Fatalf("Pages after Release: %v", err)
	}
	mustInsert(t, w.t, user(1, "a", "n", 1))
	if err := w.t.Drop(); err != nil {
		t.Fatal(err)
	}
	s = w.t.Share()
	defer s.Release()
	if _, err := s.Check(); !errors.Is(err, ErrDropped) {
		t.Fatalf("Check of a dropped table under a shared hold: %v", err)
	}
	if _, err := s.Pages(); !errors.Is(err, ErrDropped) {
		t.Fatalf("Pages of a dropped table under a shared hold: %v", err)
	}
}
