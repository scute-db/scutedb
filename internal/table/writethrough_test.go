package table

import (
	"errors"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
)

func throughWorld(t testing.TB, frames int, uniques ...[]string) *world {
	t.Helper()
	src := &faultSource{inner: bufpool.NewMemSource()}
	pool, err := bufpool.New(src, bufpool.Options{Frames: frames, Mode: bufpool.WriteThrough})
	if err != nil {
		t.Fatal(err)
	}
	tb, _, err := Create(pool, usersDef(t, uniques...))
	if err != nil {
		t.Fatal(err)
	}
	return &world{t: tb, pool: pool, src: src}
}

func failOneWrite(t *testing.T, w *world, at int, op func() error) error {
	t.Helper()
	w.src.arm(at, false)
	err := op()
	_, tripped := w.src.disarm()
	if !tripped {
		t.Fatalf("disk call %d never happened (err %v)", at, err)
	}
	if !errors.Is(err, errInjected) {
		t.Fatalf("disk call %d failed, and the operation said: %v", at, err)
	}
	if p := w.pool.Pinned(); p != 0 {
		t.Fatalf("%d frames left pinned", p)
	}
	return err
}

func TestAFailedHeapWriteInAWriteThroughPoolLeavesNoOrphanRow(t *testing.T) {
	w := throughWorld(t, 64, []string{"email"})
	mustInsert(t, w.t, user(1, "a@x", "n", 1))
	err := failOneWrite(t, w, 1, func() error {
		_, err := w.t.Insert(nil, user(2, "b@x", "n", 2))
		return err
	})
	if _, gerr := w.t.Get(nil, pk(2)); !errors.Is(gerr, ErrNotFound) {
		t.Fatalf("Get(2) after a failed insert: %v", gerr)
	}
	if rows := scanAll(t, w.t); len(rows) != 1 {
		t.Fatalf("insert failed with %v, yet Scan returns %d rows: %v", err, len(rows), rows)
	}
	if _, cerr := w.t.Check(); cerr != nil {
		t.Fatalf("insert failed with %v, and Check now says: %v", err, cerr)
	}
	mustInsert(t, w.t, user(2, "b@x", "n", 2))
	mustCheck(t, w.t)
}

func TestAFailedIndexWriteInAWriteThroughPoolLeavesNoStaleUniqueEntry(t *testing.T) {
	w := throughWorld(t, 64, []string{"email"})
	mustInsert(t, w.t, user(1, "a@x", "n", 1))
	err := failOneWrite(t, w, 3, func() error {
		_, err := w.t.Insert(nil, user(2, "b@x", "n", 2))
		return err
	})
	if _, cerr := w.t.Check(); cerr != nil {
		t.Fatalf("insert failed with %v, and Check now says: %v", err, cerr)
	}
	if _, ierr := w.t.Insert(nil, user(3, "b@x", "n", 3)); ierr != nil {
		t.Fatalf("no row holds email b@x, yet a new insert of it fails: %v", ierr)
	}
	mustCheck(t, w.t)
}

func TestAFailedHeapWriteDuringUpdateInAWriteThroughPoolKeepsIndexAndHeapInStep(t *testing.T) {
	w := throughWorld(t, 64, []string{"email"})
	mustInsert(t, w.t, user(1, "a@x", "n", 1))
	err := failOneWrite(t, w, 1, func() error {
		return w.t.Update(nil, pk(1), user(1, "changed@x", "n", 1))
	})
	if _, cerr := w.t.Check(); cerr != nil {
		t.Fatalf("update failed with %v, and Check now says: %v", err, cerr)
	}
	r, gerr := w.t.GetBy(nil, "u1", key(tv("a@x")))
	if gerr != nil {
		t.Fatalf("update failed, yet the old email no longer finds the row: %v", gerr)
	}
	if !sameRow(r.Values, user(1, "a@x", "n", 1)) {
		t.Fatalf("update failed, yet the row now holds %v", r.Values)
	}
}

func TestAFailedIndexWriteDuringUpdateInAWriteThroughPoolPutsBackEveryOldKey(t *testing.T) {
	for at := 2; at <= 3; at++ {
		w := throughWorld(t, 64, []string{"email"}, []string{"code"})
		mustInsert(t, w.t, user(1, "a@x", "n", 1))
		before := contentOf(t, w.t)
		err := failOneWrite(t, w, at, func() error {
			return w.t.Update(nil, pk(1), user(1, "changed@x", "n", 9))
		})
		if _, cerr := w.t.Check(); cerr != nil {
			t.Fatalf("write %d failed (%v), and Check now says: %v", at, err, cerr)
		}
		if !contentOf(t, w.t).equal(before) {
			t.Fatalf("write %d failed (%v), yet the table changed", at, err)
		}
	}
}

func TestAFailedHeapWriteDuringDeleteInAWriteThroughPoolLeavesTheRowGoneOrWhole(t *testing.T) {
	for at := 1; at <= 4; at++ {
		w := throughWorld(t, 64, []string{"email"})
		mustInsert(t, w.t, user(1, "a@x", "n", 1))
		mustInsert(t, w.t, user(2, "b@x", "n", 2))
		before := contentOf(t, w.t)
		ref := throughWorld(t, 64, []string{"email"})
		mustInsert(t, ref.t, user(1, "a@x", "n", 1))
		mustInsert(t, ref.t, user(2, "b@x", "n", 2))
		if err := ref.t.Delete(nil, pk(1)); err != nil {
			t.Fatal(err)
		}
		after := contentOf(t, ref.t)
		err := failOneWrite(t, w, at, func() error { return w.t.Delete(nil, pk(1)) })
		if _, cerr := w.t.Check(); cerr != nil {
			t.Fatalf("write %d of a delete failed (%v), and Check now says: %v", at, err, cerr)
		}
		got := contentOf(t, w.t)
		if !got.equal(before) && !got.equal(after) {
			t.Fatalf("write %d of a delete failed (%v), and the table is neither before nor after", at, err)
		}
		st, serr := w.t.heap.Stats()
		if serr != nil || st.Tombstones != 0 {
			t.Fatalf("write %d of a delete failed (%v): heap stats %+v, %v", at, err, st, serr)
		}
	}
}

func TestATableCreateCutShortAtEachDiskCallOfAWriteThroughPoolLeavesNoPages(t *testing.T) {
	points := 0
	for k := 1; ; k++ {
		src := &faultSource{inner: bufpool.NewMemSource()}
		pool, err := bufpool.New(src, bufpool.Options{Frames: 16, Mode: bufpool.WriteThrough})
		if err != nil {
			t.Fatal(err)
		}
		src.arm(k, false)
		tb, _, err := Create(pool, usersDef(t, []string{"email"}, []string{"code"}))
		_, tripped := src.disarm()
		if !tripped {
			if err != nil {
				t.Fatal(err)
			}
			mustCheck(t, tb)
			break
		}
		points++
		if err == nil {
			mustCheck(t, tb)
			continue
		}
		if !errors.Is(err, errInjected) {
			t.Fatalf("disk call %d failed, and Create said: %v", k, err)
		}
		if n := src.inner.Len(); n != 0 {
			t.Fatalf("disk call %d failed (%v), and %d pages stay allocated with no owner", k, err, n)
		}
		if p := pool.Pinned(); p != 0 {
			t.Fatalf("disk call %d: %d frames pinned", k, p)
		}
	}
	if points < 6 {
		t.Fatalf("only %d disk calls while creating a table with three indexes", points)
	}
}
