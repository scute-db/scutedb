package heap

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

type model struct {
	t     testing.TB
	h     *Heap
	pool  *bufpool.Pool
	live  map[core.RowID][]byte
	dead  map[core.RowID]bool
	order []core.RowID
	ver   int
}

func newModel(t testing.TB, frames int) *model {
	h, pool := testHeap(t, frames)
	return &model{t: t, h: h, pool: pool, live: map[core.RowID][]byte{}, dead: map[core.RowID]bool{}}
}

func (md *model) record(size int) []byte {
	md.ver++
	return blob(fmt.Sprintf("v%d|", md.ver), size)
}

func pickSize(r *rand.Rand) int {
	switch r.Intn(10) {
	case 0, 1, 2:
		return r.Intn(60)
	case 3, 4, 5, 6:
		return 100 + r.Intn(500)
	case 7, 8:
		return 1000 + r.Intn(1500)
	}
	return 2500 + r.Intn(MaxRecordSize-2500+1)
}

func (md *model) any(r *rand.Rand) (core.RowID, bool) {
	if len(md.order) == 0 {
		return core.RowID{}, false
	}
	return md.order[r.Intn(len(md.order))], true
}

func (md *model) forget(rid core.RowID) {
	for i, x := range md.order {
		if x == rid {
			md.order = append(md.order[:i], md.order[i+1:]...)
			return
		}
	}
}

func (md *model) step(r *rand.Rand) {
	t, h := md.t, md.h
	switch op := r.Intn(100); {
	case op < 35:
		rec := md.record(pickSize(r))
		rid, err := h.Insert(rec)
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
		if _, ok := md.live[rid]; ok || md.dead[rid] {
			t.Fatalf("insert returned %v, which is still in use", rid)
		}
		md.live[rid] = rec
		md.order = append(md.order, rid)
	case op < 65:
		rid, ok := md.any(r)
		if !ok {
			return
		}
		rec := md.record(pickSize(r))
		got, err := h.Update(rid, rec)
		if md.dead[rid] {
			if !errors.Is(err, ErrNoRow) {
				t.Fatalf("update of tombstone %v: %v", rid, err)
			}
			return
		}
		if err != nil || got != rid {
			t.Fatalf("update %v: got %v, %v", rid, got, err)
		}
		md.live[rid] = rec
	case op < 77:
		rid, ok := md.any(r)
		if !ok {
			return
		}
		err := h.Delete(rid)
		if md.dead[rid] {
			if !errors.Is(err, ErrNoRow) {
				t.Fatalf("delete of tombstone %v: %v", rid, err)
			}
			return
		}
		if err != nil {
			t.Fatalf("delete %v: %v", rid, err)
		}
		delete(md.live, rid)
		md.dead[rid] = true
	case op < 87:
		rid, ok := md.any(r)
		if !ok {
			return
		}
		err := h.Reclaim(rid)
		if !md.dead[rid] {
			if !errors.Is(err, ErrNotTombstone) {
				t.Fatalf("reclaim of live %v: %v", rid, err)
			}
			return
		}
		if err != nil {
			t.Fatalf("reclaim %v: %v", rid, err)
		}
		delete(md.dead, rid)
		md.forget(rid)
	case op < 97:
		rid, ok := md.any(r)
		if !ok {
			return
		}
		got, err := h.Read(rid)
		if md.dead[rid] {
			if !errors.Is(err, ErrNoRow) {
				t.Fatalf("read of tombstone %v: %v", rid, err)
			}
			return
		}
		if err != nil || !bytes.Equal(got, md.live[rid]) {
			t.Fatalf("read %v: %d bytes, %v", rid, len(got), err)
		}
	default:
		md.check()
	}
	noPins(t, md.pool)
}

func (md *model) check() {
	t, h := md.t, md.h
	mustValidate(t, h)
	sameRows(t, h, md.live)
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Rows() != len(md.live) || st.Tombstones != len(md.dead) {
		t.Fatalf("stats %+v, model has %d rows and %d tombstones", st, len(md.live), len(md.dead))
	}
	forwards := 0
	err = h.walk(func(id core.PageID, p page.Page) error {
		for i := 0; i < count(p); i++ {
			if slotAt(p, i).forward() {
				forwards++
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if st.Copies != forwards {
		t.Fatalf("%d copies for %d forwarding slots", st.Copies, forwards)
	}
	noOrphans(t, h)
	for _, ps := range h.FreeSpace() {
		img, err := h.PageImage(ps.Page)
		if err != nil {
			t.Fatal(err)
		}
		if ps.Free != avail(img) {
			t.Fatalf("free space hint for page %d is %d, page has %d", ps.Page, ps.Free, avail(img))
		}
	}
}

func TestRandomOperationsMatchAMapThroughATinyPool(t *testing.T) {
	seeds, steps := 12, 1500
	if testing.Short() {
		seeds, steps = 3, 600
	}
	for seed := 1; seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(int64(seed)))
		md := newModel(t, 4)
		for i := 0; i < steps; i++ {
			md.step(r)
		}
		md.check()
	}
}

func TestRowIDsStayStableThroughAnySequenceOfUpdates(t *testing.T) {
	r := rand.New(rand.NewSource(99))
	h, pool := testHeap(t, 5)
	rids := make([]core.RowID, 25)
	want := map[core.RowID][]byte{}
	for i := range rids {
		rec := blob(fmt.Sprintf("r%d|", i), 50)
		rids[i] = mustInsert(t, h, rec)
		want[rids[i]] = rec
	}
	for i := 0; i < 1200; i++ {
		rid := rids[r.Intn(len(rids))]
		rec := blob(fmt.Sprintf("u%d|", i), pickSize(r))
		mustUpdate(t, h, rid, rec)
		want[rid] = rec
		if i%200 == 0 {
			for _, x := range rids {
				mustRead(t, h, x, want[x])
			}
			mustValidate(t, h)
		}
	}
	order, got := scanAll(t, h)
	if len(order) != len(rids) {
		t.Fatalf("scan saw %d rows", len(order))
	}
	for i := range order {
		if order[i] != rids[i] {
			t.Fatalf("scan order changed: position %d is %v, want %v", i, order[i], rids[i])
		}
		if !bytes.Equal(got[order[i]], want[order[i]]) {
			t.Fatalf("row %v holds the wrong version", order[i])
		}
	}
	noPins(t, pool)
	noOrphans(t, h)
}
