package table

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
)

func TestCheckRunsTheHeapAndTreeValidators(t *testing.T) {
	w := newWorld(t, 64, []string{"email"})
	rids := map[int64]core.RowID{}
	for i := int64(1); i <= 300; i++ {
		rids[i] = mustInsert(t, w.t, user(i, fmt.Sprintf("e%03d-%s", i, strings.Repeat("z", 100)), "n", i))
	}
	mustCheck(t, w.t)
	f, err := w.pool.Fetch(rids[1].Page)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	saved := append([]byte(nil), f.Page()[8:12]...)
	binary.BigEndian.PutUint16(f.Page()[10:], 1)
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Check(); err == nil {
		t.Fatal("check passed a heap page whose free-space end is 1")
	}
	if f, err = w.pool.Fetch(rids[1].Page); err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	copy(f.Page()[8:12], saved)
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	mustCheck(t, w.t)
	ix, err := w.t.find("u1")
	if err != nil {
		t.Fatal(err)
	}
	rf, err := w.pool.Fetch(ix.def.Root)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(rf)
	n, err := nodepage.Load(rf.Page())
	if err != nil || n.Leaf() || n.KeyCount() == 0 {
		w.pool.WUnlatch(rf)
		t.Fatalf("the root should be an internal node: leaf %v, err %v", n.Leaf(), err)
	}
	sep := n.KeyRef(0)
	for i := range sep {
		sep[i] = 0
	}
	w.pool.WUnlatch(rf)
	if err := w.pool.Unpin(rf, true); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Check(); err == nil {
		t.Fatal("check passed a root whose first separator is below every key of its left child")
	}
}

type countingSource struct {
	mu     sync.Mutex
	inner  *bufpool.MemSource
	reads  int
	failAt int
}

func (s *countingSource) Read(id core.PageID) (page.Page, error) {
	s.mu.Lock()
	s.reads++
	fail := s.failAt > 0 && s.reads == s.failAt
	s.mu.Unlock()
	if fail {
		return nil, errInjected
	}
	return s.inner.Read(id)
}

func (s *countingSource) Write(p page.Page) error                    { return s.inner.Write(p) }
func (s *countingSource) Allocate(kind page.Kind) (page.Page, error) { return s.inner.Allocate(kind) }
func (s *countingSource) Free(id core.PageID) error                  { return s.inner.Free(id) }

func (s *countingSource) reset(failAt int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.reads
	s.reads, s.failAt = 0, failAt
	return n
}

func TestACheckCutShortByAReadErrorReportsTheReadError(t *testing.T) {
	src := &countingSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: 8})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := Create(pool, usersDef(t, []string{"email"}))
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 200; i++ {
		mustInsert(t, tb, user(i, fmt.Sprintf("e%03d-%s", i, strings.Repeat("q", 150)), "n", i))
	}
	src.reset(0)
	mustCheck(t, tb)
	total := src.reset(0)
	if total < 20 {
		t.Fatalf("a check through an 8-frame pool made only %d reads", total)
	}
	failed := 0
	for k := 1; k <= total; k++ {
		src.reset(k)
		_, err := tb.Check()
		src.reset(0)
		if err == nil {
			continue
		}
		failed++
		if !errors.Is(err, errInjected) {
			t.Fatalf("read %d failed, and Check blamed the table: %v", k, err)
		}
	}
	if failed == 0 {
		t.Fatal("no failed read ever made Check fail")
	}
	mustCheck(t, tb)
}

func TestCheckNamesTheLowestRowThatLacksAnEntry(t *testing.T) {
	w := newWorld(t, 64, []string{"email"})
	var rids []core.RowID
	for i := int64(1); i <= 120; i++ {
		rids = append(rids, mustInsert(t, w.t, user(i, fmt.Sprintf("e%03d-%s", i, strings.Repeat("m", 100)), "n", i)))
	}
	first, last := rids[0], rids[len(rids)-1]
	if first.Page == last.Page {
		t.Fatal("the rows should span more than one heap page")
	}
	p := w.t.primary()
	for _, i := range []int{len(rids) - 1, 3, 1, 60} {
		k, err := p.key(user(int64(i+1), "", "", 0))
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := p.tree.Delete(entry(k.prefix, rids[i])); !ok || err != nil {
			t.Fatalf("delete entry of row %d: %v %v", i+1, ok, err)
		}
	}
	_, err := w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
	want := fmt.Sprintf("row %v has no entry in index %q (4 rows lack one)", rids[1], "primary")
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("check said %q, want it to contain %q", err, want)
	}
}
