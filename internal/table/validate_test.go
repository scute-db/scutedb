package table

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/recovery"
	"github.com/scute-db/scutedb/internal/wal"
)

func scribble(t *testing.T, pool *bufpool.Pool, id core.PageID) {
	t.Helper()
	m := pool.Begin()
	f, err := m.Fetch(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.WLatch(f); err != nil {
		t.Fatal(err)
	}
	f.Page()[6], f.Page()[7] = 0xFF, 0xFF
	f.Page()[8], f.Page()[9] = 0xFF, 0xF0
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestValidateChecksTheHeapAndEachTreeOnTheirOwnAndNotThatTheyAgree(t *testing.T) {
	w, ix, rids := damaged(t)
	if err := w.t.Validate(); err != nil {
		t.Fatalf("Validate of a healthy table: %v", err)
	}
	if ok, err := ix.tree.Delete(entry(emailKey(t, ix, "e07"), rids[7])); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := w.t.Check(); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("Check of a table with a missing index entry: %v", err)
	}
	if err := w.t.Validate(); err != nil {
		t.Fatalf("a missing index entry breaks no single structure, yet Validate says %v", err)
	}
	s := w.t.Share()
	if err := s.Validate(); err != nil {
		t.Fatalf("Validate through a shared hold: %v", err)
	}
	s.Release()
	if err := s.Validate(); !errors.Is(err, ErrReleased) {
		t.Fatalf("Validate after Release returned %v", err)
	}
	scribble(t, w.pool, ix.def.Root)
	err := w.t.Validate()
	if err == nil || !strings.Contains(err.Error(), `index "u1" of "users"`) {
		t.Fatalf("Validate with a damaged index root returned %v, want an error that names the index", err)
	}

	w, _, _ = damaged(t)
	scribble(t, w.pool, w.t.def.HeapHead)
	err = w.t.Validate()
	if err == nil || !strings.Contains(err.Error(), `heap of "users"`) {
		t.Fatalf("Validate with a damaged heap page returned %v, want an error that names the heap", err)
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.t.Validate(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Validate after Close returned %v", err)
	}
}

func TestValidateSkipsBitmapIndexesWhichHaveNoPages(t *testing.T) {
	w := specsWorld(t, 16, bitmapIx("bm_code", "code"), nonUnique("nu_code", "code"))
	for i := int64(1); i <= 30; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("e%d", i), fmt.Sprintf("n%d", i%3), i%4))
	}
	if err := w.t.Validate(); err != nil {
		t.Fatal(err)
	}
}

func freeEntries(t *testing.T, l *wal.Log, from wal.LSN) map[core.PageID]int {
	t.Helper()
	out := map[core.PageID]int{}
	r := l.Reader(from)
	for {
		rec, _, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if rec.Type != wal.TypeMTR {
			continue
		}
		lr, err := bufpool.DecodeLogRecord(rec.Payload)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range lr.Entries {
			if e.Kind == bufpool.EntryFree {
				out[e.Page]++
			}
		}
	}
}

func TestDropOnALoggingPoolLogsEveryFreeSoARestartFreesThePagesAgain(t *testing.T) {
	d := faultfs.New()
	s, err := recovery.Create(d, "data.db", "data.db.wal", bufpool.Options{Frames: 64})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := Create(s.Pool, usersDef(t, []string{"email"}))
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 200; i++ {
		mustInsert(t, tb, user(i, fmt.Sprintf("e%d", i), strings.Repeat("n", 150), i))
	}
	if _, err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	pages, err := tb.Pages()
	if err != nil {
		t.Fatal(err)
	}
	from := s.Log.Tail()
	if err := tb.Drop(); err != nil {
		t.Fatal(err)
	}
	logged := freeEntries(t, s.Log, from)
	for _, id := range pages {
		if logged[id] != 1 {
			t.Fatalf("page %d of the dropped table has %d FREE entries in the log, want 1", id, logged[id])
		}
		if s.Pages.Allocated(id) {
			t.Fatalf("page %d is still allocated after Drop", id)
		}
	}
	if len(logged) != len(pages) {
		t.Fatalf("Drop logged %d frees for a %d-page table", len(logged), len(pages))
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	d.Crash(faultfs.KeepNone())
	s.Discard()
	back, rep, err := recovery.Open(d, "data.db", "data.db.wal", bufpool.Options{Frames: 64})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Freed != len(pages) {
		t.Fatalf("restart freed %d pages, the dropped table had %d", rep.Freed, len(pages))
	}
	for _, id := range pages {
		if back.Pages.Allocated(id) {
			t.Fatalf("after restart page %d of the dropped table is allocated again: its FREE was not in the log", id)
		}
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFreePageOnAPoolWithoutALogFreesThePageAsBefore(t *testing.T) {
	w := newWorld(t, 16)
	m := w.pool.Begin()
	id, err := m.Alloc(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Commit(); err != nil {
		t.Fatal(err)
	}
	before := w.src.inner.Len()
	if err := FreePage(w.pool, id); err != nil {
		t.Fatal(err)
	}
	if got := w.src.inner.Len(); got != before-1 {
		t.Fatalf("the store holds %d pages after FreePage, want %d", got, before-1)
	}
	f, err := w.pool.Fetch(w.t.def.HeapHead)
	if err != nil {
		t.Fatal(err)
	}
	if err := FreePage(w.pool, w.t.def.HeapHead); !errors.Is(err, bufpool.ErrPinned) {
		t.Fatalf("freeing a pinned page returned %v", err)
	}
	if err := w.pool.Unpin(f, false); err != nil {
		t.Fatal(err)
	}
}
