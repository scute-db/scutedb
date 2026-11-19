package heap

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
)

func tagged(rid core.RowID, who string, n int) []byte {
	tag := fmt.Sprintf("%d.%d|%s|", rid.Page, rid.Slot, who)
	if n < len(tag) {
		n = len(tag)
	}
	return blob(tag, n)
}

func owns(rid core.RowID, rec []byte) bool {
	return bytes.HasPrefix(rec, []byte(fmt.Sprintf("%d.%d|", rid.Page, rid.Slot)))
}

func TestConcurrentWritersReadersAndScansKeepEveryRowExactlyOnce(t *testing.T) {
	writers, steps, stableRows := 6, 400, 60
	if testing.Short() {
		steps = 120
	}
	h, pool := testHeap(t, 40)
	stable := make([]core.RowID, stableRows)
	for i := range stable {
		rid := mustInsert(t, h, make([]byte, 80))
		stable[i] = rid
		mustUpdate(t, h, rid, tagged(rid, "init", 80))
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	fail := func(format string, args ...any) {
		select {
		case errs <- fmt.Errorf(format, args...):
		default:
		}
	}
	finals := make([]map[core.RowID][]byte, writers)
	stop := make(chan struct{})
	for w := 0; w < writers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w + 1)))
			mine := map[core.RowID][]byte{}
			var list []core.RowID
			for i := 0; i < steps; i++ {
				switch op := r.Intn(10); {
				case op < 3:
					rid, err := h.Insert(blob("new|", 40))
					if err != nil {
						fail("writer %d insert: %v", w, err)
						return
					}
					rec := tagged(rid, fmt.Sprintf("w%d-%d", w, i), pickSize(r))
					if _, err := h.Update(rid, rec); err != nil {
						fail("writer %d update new %v: %v", w, rid, err)
						return
					}
					mine[rid] = rec
					list = append(list, rid)
				case op < 6 && len(list) > 0:
					rid := list[r.Intn(len(list))]
					rec := tagged(rid, fmt.Sprintf("w%d-%d", w, i), pickSize(r))
					if got, err := h.Update(rid, rec); err != nil || got != rid {
						fail("writer %d update %v: %v %v", w, rid, got, err)
						return
					}
					mine[rid] = rec
				case op < 8:
					rid := stable[r.Intn(len(stable))]
					if _, err := h.Update(rid, tagged(rid, fmt.Sprintf("w%d-%d", w, i), pickSize(r))); err != nil {
						fail("writer %d update stable %v: %v", w, rid, err)
						return
					}
				case len(list) > 0:
					j := r.Intn(len(list))
					rid := list[j]
					if err := h.Delete(rid); err != nil {
						fail("writer %d delete %v: %v", w, rid, err)
						return
					}
					if err := h.Reclaim(rid); err != nil {
						fail("writer %d reclaim %v: %v", w, rid, err)
						return
					}
					delete(mine, rid)
					list = append(list[:j], list[j+1:]...)
				}
				if got, err := h.Read(stable[i%len(stable)]); err != nil || !owns(stable[i%len(stable)], got) {
					fail("writer %d read stable: %v", w, err)
					return
				}
			}
			finals[w] = mine
		}()
	}
	var readers sync.WaitGroup
	for s := 0; s < 2; s++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				it, err := h.Scan()
				if err != nil {
					fail("scan: %v", err)
					return
				}
				seen := map[core.RowID]int{}
				for it.Next() {
					seen[it.RowID()]++
					if !owns(it.RowID(), it.Record()) && !bytes.HasPrefix(it.Record(), []byte("new|")) {
						fail("scan returned %v with bytes of another row: %q", it.RowID(), head(it.Record()))
						return
					}
				}
				if err := it.Err(); err != nil {
					fail("scan: %v", err)
					return
				}
				for rid, n := range seen {
					if n != 1 {
						fail("scan returned %v %d times", rid, n)
						return
					}
				}
				for _, rid := range stable {
					if seen[rid] != 1 {
						fail("scan saw stable row %v %d times", rid, seen[rid])
						return
					}
				}
			}
		}()
	}
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := h.Validate(); err != nil {
				fail("concurrent validate: %v", err)
				return
			}
			if _, err := h.Stats(); err != nil {
				fail("concurrent stats: %v", err)
				return
			}
		}
	}()
	wg.Wait()
	close(stop)
	readers.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	want := map[core.RowID][]byte{}
	for _, m := range finals {
		for rid, rec := range m {
			want[rid] = rec
		}
	}
	_, got := scanAll(t, h)
	for _, rid := range stable {
		g, ok := got[rid]
		if !ok || !owns(rid, g) {
			t.Fatalf("stable row %v lost", rid)
		}
		delete(got, rid)
	}
	if len(got) != len(want) {
		t.Fatalf("heap holds %d writer rows, writers kept %d", len(got), len(want))
	}
	for rid, rec := range want {
		if !bytes.Equal(got[rid], rec) {
			t.Fatalf("row %v: got %q, want %q", rid, head(got[rid]), head(rec))
		}
	}
	noPins(t, pool)
	noOrphans(t, h)
	mustValidate(t, h)
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.Rows() != len(want)+len(stable) || st.Tombstones != 0 {
		t.Fatalf("final stats %+v", st)
	}
}

func TestConcurrentInsertsThatAllExtendBuildOneChain(t *testing.T) {
	h, pool := testHeap(t, 32)
	var wg sync.WaitGroup
	rids := make([][]core.RowID, 8)
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				rid, err := h.Insert(blob(fmt.Sprintf("g%d-%d|", g, i), 700))
				if err != nil {
					errs <- err
					return
				}
				rids[g] = append(rids[g], rid)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	seen := map[core.RowID]bool{}
	for g := range rids {
		for i, rid := range rids[g] {
			if seen[rid] {
				t.Fatalf("RowID %v handed out twice", rid)
			}
			seen[rid] = true
			mustRead(t, h, rid, blob(fmt.Sprintf("g%d-%d|", g, i), 700))
		}
	}
	st, err := h.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if len(h.FreeSpace()) != st.Pages {
		t.Fatalf("map knows %d pages, chain has %d", len(h.FreeSpace()), st.Pages)
	}
	if min := 480 / (EmptyPageFree / (TupleHeaderSize + 700 + SlotSize)); st.Pages > min+8 {
		t.Fatalf("%d pages for 480 rows; at most %d are needed plus one per racing extend", st.Pages, min)
	}
	noPins(t, pool)
	mustValidate(t, h)
	if _, err := h.Read(core.RowID{Page: 999, Slot: 0}); err == nil || errors.Is(err, ErrNoRow) {
		t.Fatalf("read of a page outside the heap: %v", err)
	}
	if strings.Contains(fmt.Sprint(h.FreeSpace()), "999") {
		t.Fatal("unexpected page")
	}
}
