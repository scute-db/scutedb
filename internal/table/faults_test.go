package table

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/record"
)

type content struct {
	rows    []string
	entries []string
}

func contentOf(t testing.TB, tb *Table) content {
	t.Helper()
	c := content{rows: scanAll(t, tb)}
	for _, ix := range tb.indexes {
		it := ix.tree.Scan(nil, nil)
		var es []string
		for it.Next() {
			es = append(es, fmt.Sprintf("%x", it.Key()))
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		c.entries = append(c.entries, strings.Join(es, " "))
	}
	return c
}

func (c content) equal(o content) bool {
	return fmt.Sprint(c.rows) == fmt.Sprint(o.rows) && fmt.Sprint(c.entries) == fmt.Sprint(o.entries)
}

func faultWorld(t testing.TB) *world { return faultWorldIn(t, bufpool.WriteBack) }

func faultWorldIn(t testing.TB, mode bufpool.Mode) *world {
	t.Helper()
	w := newWorld(t, 10, []string{"email"}, []string{"code"})
	if mode == bufpool.WriteThrough {
		w = throughWorld(t, 10, []string{"email"}, []string{"code"})
	}
	for i := int64(1); i <= 160; i++ {
		mustInsert(t, w.t, user(i, fmt.Sprintf("%03d-%s", i, strings.Repeat("e", 600)), "n", i))
	}
	return w
}

type faultOp struct {
	name   string
	run    func(tb *Table) error
	partly bool
}

func faultOps() []faultOp {
	long := func(id int64) []record.Value {
		return with(user(id, fmt.Sprintf("%03d-%s", id, strings.Repeat("e", 600)), "n", id), colBlob, record.BytesValue(bytes.Repeat([]byte{7}, 3000)))
	}
	return []faultOp{
		{name: "insert", run: func(tb *Table) error {
			_, err := tb.Insert(nil, user(500, "000-new", "n", 500))
			return err
		}},
		{name: "insert refused", run: func(tb *Table) error {
			_, err := tb.Insert(nil, user(501, "000-new", "n", 7))
			return err
		}},
		{name: "update keys", run: func(tb *Table) error {
			return tb.Update(nil, pk(35), user(35, "zzz-moved", "n", 900))
		}},
		{name: "update primary key", run: func(tb *Table) error {
			return tb.Update(nil, pk(36), user(600, "036-x", "n", 36))
		}},
		{name: "update that moves the row", run: func(tb *Table) error {
			return tb.Update(nil, pk(20), long(20))
		}},
		{name: "delete", partly: true, run: func(tb *Table) error {
			return tb.Delete(nil, pk(40))
		}},
		{name: "add index", run: func(tb *Table) error {
			def := tb.Def()
			ixd := def.Indexes[1]
			ixd.Name, ixd.ID, ixd.Columns = "by_score", 99, []uint16{5}
			_, err := tb.AddIndex(nil, ixd)
			return err
		}},
	}
}

func ownsEveryPage(t testing.TB, w *world) bool {
	t.Helper()
	ids, err := w.t.Pages()
	if err != nil {
		t.Fatal(err)
	}
	return len(ids) == w.src.inner.Len()
}

func TestEveryOperationCutShortAtEachDiskCallLeavesTheTableBeforeOrAfter(t *testing.T) {
	for _, mode := range []bufpool.Mode{bufpool.WriteBack, bufpool.WriteThrough} {
		t.Run(mode.String(), func(t *testing.T) { cutShortAtEachDiskCall(t, mode) })
	}
}

func cutShortAtEachDiskCall(t *testing.T, mode bufpool.Mode) {
	for _, op := range faultOps() {
		ref := faultWorldIn(t, mode)
		before := contentOf(t, ref.t)
		refErr := op.run(ref.t)
		after := contentOf(t, ref.t)
		points, failures := 0, 0
		for k := 1; ; k++ {
			w := faultWorldIn(t, mode)
			w.src.arm(k, false)
			err := op.run(w.t)
			calls, tripped := w.src.disarm()
			if !tripped {
				if (err == nil) != (refErr == nil) {
					t.Fatalf("%s: no fault, err %v, reference err %v", op.name, err, refErr)
				}
				if !contentOf(t, w.t).equal(after) {
					t.Fatalf("%s: no fault, but the result differs from the reference run", op.name)
				}
				if calls != k-1 {
					t.Fatalf("%s: %d calls with no fault, expected %d", op.name, calls, k-1)
				}
				break
			}
			points++
			if p := w.pool.Pinned(); p != 0 {
				t.Fatalf("%s, fault at call %d: %d frames left pinned", op.name, k, p)
			}
			if _, cerr := w.t.Check(); cerr != nil {
				t.Fatalf("%s, fault at call %d (err %v): check: %v", op.name, k, err, cerr)
			}
			if !ownsEveryPage(t, w) {
				t.Fatalf("%s, fault at call %d (err %v): the source holds pages the table does not own", op.name, k, err)
			}
			got := contentOf(t, w.t)
			switch {
			case err == nil && !got.equal(after):
				t.Fatalf("%s, fault at call %d: success, but the table is not in its after state", op.name, k)
			case err != nil && !errors.Is(err, errInjected) && !errors.Is(err, ErrDuplicate):
				t.Fatalf("%s, fault at call %d: unexpected error %v", op.name, k, err)
			case err != nil && !got.equal(before) && !(op.partly && got.equal(after)):
				t.Fatalf("%s, fault at call %d: error %v, but the table is neither before nor after", op.name, k, err)
			}
			if err != nil {
				failures++
			}
		}
		if points == 0 {
			t.Fatalf("%s made no disk call through a 10-frame pool", op.name)
		}
		t.Logf("%-13s %-26s %3d fault points, %3d made it fail", mode, op.name, points, failures)
	}
}

func TestOperationsUnderAPersistentFaultReturnErrorsAndHoldNoPins(t *testing.T) {
	for _, op := range faultOps() {
		for k := 1; k < 60; k += 3 {
			w := faultWorldIn(t, bufpool.Mode(k%2))
			w.src.arm(k, true)
			err := op.run(w.t)
			_, tripped := w.src.disarm()
			if tripped && err == nil {
				t.Fatalf("%s: every disk call after %d failed, yet it reported success", op.name, k)
			}
			if p := w.pool.Pinned(); p != 0 {
				t.Fatalf("%s, persistent fault from call %d: %d frames pinned", op.name, k, p)
			}
		}
	}
}

type stepFault struct {
	at, calls int
	all       bool
	stages    []string
}

func (f *stepFault) hit(stage string) error {
	f.calls++
	f.stages = append(f.stages, stage)
	if f.calls == f.at || (f.all && f.calls > f.at) {
		return fmt.Errorf("%w at %s", errInjected, stage)
	}
	return nil
}

func TestEveryStepOfEveryWriteCanFailAndTheTableIsBeforeOrAfter(t *testing.T) {
	ref := faultWorld(t)
	for _, op := range faultOps() {
		before := contentOf(t, ref.t)
		probe := &stepFault{}
		ref.t.fault = probe.hit
		refErr := op.run(ref.t)
		ref.t.fault = nil
		after := contentOf(t, ref.t)
		failures := 0
		for k := 1; k <= probe.calls; k++ {
			if k > 4 && k < probe.calls-1 && k != probe.calls/2 {
				continue
			}
			w := faultWorld(t)
			for _, prep := range faultOps() {
				if prep.name == op.name {
					break
				}
				prep.run(w.t)
			}
			if !contentOf(t, w.t).equal(before) {
				t.Fatalf("%s: could not rebuild the starting state", op.name)
			}
			f := &stepFault{at: k}
			w.t.fault = f.hit
			err := op.run(w.t)
			w.t.fault = nil
			if _, cerr := w.t.Check(); cerr != nil {
				t.Fatalf("%s, step %d (%s) failed: check: %v", op.name, k, f.stages[k-1], cerr)
			}
			got := contentOf(t, w.t)
			switch {
			case err == nil:
				t.Fatalf("%s: step %d (%s) failed but the operation reported success", op.name, k, f.stages[k-1])
			case !errors.Is(err, errInjected):
				t.Fatalf("%s, step %d: unexpected error %v", op.name, k, err)
			case !got.equal(before) && !(op.partly && got.equal(after)):
				t.Fatalf("%s, step %d (%s) failed: error %v, but the table is neither before nor after", op.name, k, f.stages[k-1], err)
			}
			failures++
		}
		if (refErr == nil) != (op.name != "insert refused") {
			t.Fatalf("%s: reference run: %v", op.name, refErr)
		}
		if len(probe.stages) > 8 {
			probe.stages = append(probe.stages[:3], fmt.Sprintf("... %d steps in all", len(probe.stages)))
		}
		t.Logf("%-26s %d failed runs, steps %v", op.name, failures, probe.stages)
	}
}

func TestWritesWhoseRollbackAlsoFailsReportBothErrors(t *testing.T) {
	for _, op := range faultOps() {
		for k := 1; k <= 6; k++ {
			w := faultWorld(t)
			f := &stepFault{at: k, all: true}
			w.t.fault = f.hit
			err := op.run(w.t)
			w.t.fault = nil
			if f.calls >= k && err == nil {
				t.Fatalf("%s: every step from %d failed, yet it reported success", op.name, k)
			}
			if f.calls > k && !strings.Contains(err.Error(), f.stages[len(f.stages)-1]) {
				t.Fatalf("%s: the rollback failure at %s is not reported: %v", op.name, f.stages[len(f.stages)-1], err)
			}
		}
	}
}
