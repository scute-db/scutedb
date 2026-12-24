package recovery

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestCommittersWaitingBehindOneFsyncShareTheNextOne(t *testing.T) {
	for _, n := range []int{1, 2, 16, 64} {
		t.Run(fmt.Sprintf("%d committers", n), func(t *testing.T) {
			d := faultfs.New()
			s := mustCreate(t, d, 64)
			defer s.Close()
			tr, _, err := disktree.CreateWith(s.Pool, disktree.Options{Concurrency: disktree.Crabbing})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Commit(); err != nil {
				t.Fatal(err)
			}
			waits := make(chan wal.LSN, n+1)
			s.Log.SetWaitHook(func(end wal.LSN) { waits <- end })
			defer s.Log.SetWaitHook(nil)
			before := d.SyncCount(logName)
			gate := d.GateSync(logName)
			defer gate.Release()
			put := func(i int) error {
				if err := tr.Put([]byte(fmt.Sprintf("key-%03d", i)), core.RowID{Page: 1, Slot: uint16(i)}); err != nil {
					return err
				}
				return s.Commit()
			}
			first := make(chan error, 1)
			go func() { first <- put(0) }()
			<-waits
			<-gate.Waiting()
			errs := make(chan error, n)
			for i := 1; i <= n; i++ {
				go func(i int) { errs <- put(i) }(i)
			}
			for i := 0; i < n; i++ {
				<-waits
			}
			gate.Release()
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			for i := 0; i < n; i++ {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
			if got := d.SyncCount(logName) - before; got != 2 {
				t.Fatalf("%d commits behind one fsync took %d fsyncs, want 2", n+1, got)
			}
			for i := 0; i <= n; i++ {
				if _, ok, err := tr.Get([]byte(fmt.Sprintf("key-%03d", i))); err != nil || !ok {
					t.Fatalf("key %d missing after its commit: %v", i, err)
				}
			}
		})
	}
}

func TestConcurrentWritersLoseNothingTheyCommittedWhenThePowerFails(t *testing.T) {
	rounds := 2
	if !testing.Short() {
		rounds = 6
	}
	for round := 0; round < rounds; round++ {
		d := faultfs.New()
		s := mustCreate(t, d, 48)
		trees := [2]*disktree.Tree{}
		roots := [2]core.PageID{}
		for i := range trees {
			tr, root, err := disktree.CreateWith(s.Pool, treeOpts[i])
			if err != nil {
				t.Fatal(err)
			}
			trees[i], roots[i] = tr, root
		}
		h, head, err := heap.Create(s.Pool)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Commit(); err != nil {
			t.Fatal(err)
		}
		const workers, perWorker = 6, 60
		var mu sync.Mutex
		committedKeys := map[string]core.RowID{}
		committedRows := map[core.RowID]string{}
		for phase := 0; phase < 2; phase++ {
			var wg sync.WaitGroup
			errs := make(chan error, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					tr := trees[w%2]
					for i := phase * perWorker; i < (phase+1)*perWorker; i++ {
						key := fmt.Sprintf("w%d-k%04d-%020d", w, i, i*w)
						rid := core.RowID{Page: core.PageID(w + 1), Slot: uint16(i)}
						if err := tr.Put([]byte(key), rid); err != nil {
							errs <- err
							return
						}
						row := fmt.Sprintf("worker %d row %d %0*d", w, i, i%200, 0)
						at, err := h.Insert([]byte(row))
						if err != nil {
							errs <- err
							return
						}
						if err := s.Commit(); err != nil {
							errs <- err
							return
						}
						mu.Lock()
						committedKeys[fmt.Sprintf("%d/%s", w%2, key)] = rid
						committedRows[at] = row
						mu.Unlock()
					}
				}(w)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			if phase == 0 && round%2 == 0 {
				if _, err := s.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
		}
		s, _ = crashAndOpen(t, d, s, faultfs.RandomPlan(int64(round)), 48)
		for i := range trees {
			tr, err := disktree.OpenWith(s.Pool, roots[i], treeOpts[i])
			if err != nil {
				t.Fatal(err)
			}
			if err := tr.Validate(); err != nil {
				t.Fatalf("round %d tree %d: %v", round, i, err)
			}
			got, err := treeContents(tr)
			if err != nil {
				t.Fatal(err)
			}
			for k, rid := range committedKeys {
				if k[0] == byte('0'+i) && got[k[2:]] != rid {
					t.Fatalf("round %d: committed key %s is %v after the crash, want %v", round, k, got[k[2:]], rid)
				}
			}
		}
		h, err = heap.Open(s.Pool, head)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.Validate(); err != nil {
			t.Fatal(err)
		}
		for rid, row := range committedRows {
			got, err := h.Read(rid)
			if err != nil || string(got) != row {
				t.Fatalf("round %d: committed row %v is %q (%v), want %q", round, rid, got, err, row)
			}
		}
		if err := s.Close(); err != nil && !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	}
}
