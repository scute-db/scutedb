package db

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

type readHook struct {
	mu    sync.Mutex
	inner bufpool.Source
	hook  func(id core.PageID)
}

func (s *readHook) set(h func(id core.PageID)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = h
}

func (s *readHook) Read(id core.PageID) (page.Page, error) {
	s.mu.Lock()
	h := s.hook
	s.mu.Unlock()
	if h != nil {
		h(id)
	}
	return s.inner.Read(id)
}

func (s *readHook) Write(p page.Page) error                 { return s.inner.Write(p) }
func (s *readHook) Allocate(k page.Kind) (page.Page, error) { return s.inner.Allocate(k) }
func (s *readHook) Free(id core.PageID) error               { return s.inner.Free(id) }

func hookedDB(t *testing.T, frames int) (*DB, *readHook) {
	t.Helper()
	var src *readHook
	d, err := CreateWith(filepath.Join(t.TempDir(), "hook.db"), Options{Frames: frames, source: func(s bufpool.Source) bufpool.Source {
		src = &readHook{inner: s}
		return src
	}})
	if err != nil {
		t.Fatal(err)
	}
	return d, src
}

func TestCheckDoesNotCallAHealthyDatabaseCorruptWhenAnotherTableGrowsDuringTheCheck(t *testing.T) {
	d, src := hookedDB(t, 16)
	defer d.Close()
	a := mustCreate(t, d, "a")
	fill(t, a, 0, 3, 0)
	b := mustCreate(t, d, "b")
	fill(t, b, 0, 1500, 40)
	bPages, err := b.Pages()
	if err != nil {
		t.Fatal(err)
	}
	ofB := map[core.PageID]bool{}
	for _, id := range bPages {
		ofB[id] = true
	}
	mustCheck(t, d)
	before := d.store.Meta().NextPage
	var fired atomic.Bool
	wrote := make(chan error, 1)
	var once sync.Once
	src.set(func(id core.PageID) {
		if !ofB[id] {
			return
		}
		once.Do(func() {
			fired.Store(true)
			go func() {
				var err error
				for i := int64(100); i < 104 && err == nil; i++ {
					_, err = a.Insert(nil, user(i, fmt.Sprintf("big-%d-%03000d", i, i), "x", i))
				}
				wrote <- err
			}()
			select {
			case err := <-wrote:
				wrote <- err
			case <-time.After(2 * time.Second):
			}
		})
	})
	first := d.Check()
	src.set(nil)
	if !fired.Load() {
		t.Fatal("Check never read a page of table b")
	}
	if err := <-wrote; err != nil {
		t.Fatalf("the writer on table a failed: %v", err)
	}
	if d.store.Meta().NextPage == before && len(d.store.FreePages()) == 0 {
		t.Fatal("the writer did not allocate a page")
	}
	if second := d.Check(); second != nil {
		t.Fatalf("the database is really damaged: %v", second)
	}
	if first != nil {
		t.Fatalf("Check called a healthy database corrupt because table a grew while table b was being checked: %v", first)
	}
}
