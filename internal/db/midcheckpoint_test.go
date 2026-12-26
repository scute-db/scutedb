package db

import (
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
)

const (
	transferAccounts = 40
	transferOpening  = 1000
	transferAmount   = 300
)

func balances(t testing.TB, d *DB) (map[int64]int64, int64) {
	t.Helper()
	it, err := mustTable(t, d, "users").Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	out, sum := map[int64]int64{}, int64(0)
	for it.Next() {
		v := it.Row().Values
		out[v[0].Int()] = v[3].Int()
		sum += v[3].Int()
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return out, sum
}

func cutACheckpointAtItsFirstFsync(t testing.TB, k *disk, d *DB, keep func(writes []faultfs.Op) map[int]bool) []faultfs.Op {
	t.Helper()
	gate := k.fs.GateSync(diskName)
	done := make(chan error, 1)
	go func() { done <- d.Checkpoint() }()
	<-gate.Waiting()
	ops := k.pending(t)
	for i, op := range ops {
		if op.Truncate || op.Len != page.Size || op.Off%page.Size != 0 {
			t.Fatalf("write %d of the checkpoint is not one whole page: %+v", i, op)
		}
	}
	kept := keep(ops)
	k.fs.Crash(faultfs.CrashPlan{Keep: func(_ string, op int) bool { return kept[op] }})
	gate.Release()
	if err := <-done; !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("the checkpoint cut by the power failure returned %v", err)
	}
	if err := d.Close(); err == nil {
		t.Fatal("Close after the power failure returned nil")
	}
	return ops
}

func TestBeforeTheLogAPowerCutInsideACheckpointCanLeaveHalfOfATransferInAFileThatOpensAndPassesEveryCheck(t *testing.T) {
	from, to := int64(0), int64(transferAccounts-1)
	cases := []struct {
		name             string
		keep             []int
		wantFrom, wantTo int64
	}{
		{"no page write reached the drive", nil, transferOpening, transferOpening},
		{"only the first page write reached the drive", []int{0}, transferOpening - transferAmount, transferOpening},
		{"only the second page write reached the drive", []int{1}, transferOpening, transferOpening + transferAmount},
		{"both page writes reached the drive", []int{0, 1}, transferOpening - transferAmount, transferOpening + transferAmount},
	}
	halves := 0
	for _, c := range cases {
		k := newDisk(2048)
		d := k.create(t)
		mustCreate(t, d, "users")
		tx := d.Begin()
		for i := int64(0); i < transferAccounts; i++ {
			if _, err := tx.Insert("users", user(i, fmt.Sprintf("owner-%d", i), strings.Repeat("p", 300), transferOpening)); err != nil {
				t.Fatal(err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		clean := d.Pool().Stats().Writes
		if n, err := tx.Update("users", []exec.Pred{exec.Eq("id", iv(from))}, exec.Set("code", iv(transferOpening-transferAmount))); err != nil || n != 1 {
			t.Fatalf("%s: the debit changed %d rows, %v", c.name, n, err)
		}
		if n, err := tx.Update("users", []exec.Pred{exec.Eq("id", iv(to))}, exec.Set("code", iv(transferOpening+transferAmount))); err != nil || n != 1 {
			t.Fatalf("%s: the credit changed %d rows, %v", c.name, n, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if _, sum := balances(t, d); sum != transferAccounts*transferOpening {
			t.Fatalf("%s: before the power cut the balances sum to %d", c.name, sum)
		}
		if stole(d, clean) || len(k.pending(t)) != 0 {
			t.Fatalf("%s: the pool wrote a page between the checkpoint and the transfer, so the test would not be about the checkpoint", c.name)
		}
		ops := cutACheckpointAtItsFirstFsync(t, k, d, func([]faultfs.Op) map[int]bool {
			kept := map[int]bool{}
			for _, i := range c.keep {
				kept[i] = true
			}
			return kept
		})
		if len(ops) != 2 || ops[0].Off >= ops[1].Off {
			t.Fatalf("%s: the checkpoint of one transfer is expected to write two pages in ascending order before its first fsync, it wrote %+v", c.name, ops)
		}

		back, err := OpenWith(diskName, k.opts)
		if err != nil {
			t.Fatalf("%s: every page in the file is whole, yet the database does not open: %v", c.name, err)
		}
		if err := back.Check(); err != nil {
			t.Fatalf("%s: Check reported %v; before the log nothing is expected to notice a whole page of the wrong age", c.name, err)
		}
		if err := back.store.Verify(); err != nil {
			t.Fatalf("%s: Verify reported %v; before the log nothing is expected to notice a whole page of the wrong age", c.name, err)
		}
		got, sum := balances(t, back)
		if len(got) != transferAccounts {
			t.Fatalf("%s: %d accounts after the power cut, want %d", c.name, len(got), transferAccounts)
		}
		for id, balance := range got {
			want := int64(transferOpening)
			switch id {
			case from:
				want = c.wantFrom
			case to:
				want = c.wantTo
			}
			if balance != want {
				t.Fatalf("%s: account %d reads %d after the power cut, want %d: a page holds either what the last checkpoint wrote or what this one was writing, nothing else", c.name, id, balance, want)
			}
		}
		if sum != transferAccounts*transferOpening {
			halves++
			t.Logf("%s: the file opens and passes Check and Verify with half of the transfer: the balances sum to %d, not %d", c.name, sum, transferAccounts*transferOpening)
		}
		if err := back.Close(); err != nil {
			t.Fatalf("%s: closing the reopened database: %v", c.name, err)
		}
		if n := k.fs.handles(); n != 0 {
			t.Fatalf("%s: %d handles open at the end", c.name, n)
		}
	}
	if halves != 2 {
		t.Fatalf("%d of the 4 power cuts left half of the transfer in a file that opens and checks, want 2: until the write-ahead log this is the limit the step documents, and the test must show it", halves)
	}
}

type cutTally struct {
	old, fresh, mixed, failedCheck, refused int
}

func (c *crashRun) rename(pick int, letter byte) {
	c.t.Helper()
	ids := c.ids()
	if len(ids) == 0 {
		return
	}
	id := ids[pick%len(ids)]
	name := strings.Repeat(string(letter), len(c.model[id][2].Text()))
	n, err := c.d.Begin().Update("users", []exec.Pred{exec.Eq("id", iv(id))}, exec.Set("name", tv(name)))
	if err != nil || n != 1 {
		c.t.Fatalf("rename %d: %d rows, %v", id, n, err)
	}
	row := append([]record.Value(nil), c.model[id]...)
	row[2] = tv(name)
	c.model[id] = row
	c.tally.writes++
}

func rowsMatch(got map[int64]string, want map[int64][]record.Value) bool {
	if len(got) != len(want) {
		return false
	}
	for id, row := range want {
		if got[id] != rowText(row) {
			return false
		}
	}
	return true
}

func (c *crashRun) classify(what string, allowed func(id int64, row string) bool, tally *cutTally) {
	c.t.Helper()
	back, err := OpenWith(diskName, c.k.opts)
	if err != nil {
		tally.refused++
		return
	}
	defer back.store.Discard()
	if err := back.Check(); err != nil {
		tally.failedCheck++
		return
	}
	it, err := mustTable(c.t, back, "users").Scan(nil)
	if err != nil {
		c.t.Fatal(err)
	}
	got := map[int64]string{}
	for it.Next() {
		id, row := it.Row().Values[0].Int(), rowText(it.Row().Values)
		if _, twice := got[id]; twice {
			c.t.Fatalf("%s: Check passed, yet the scan returned row %d twice", what, id)
		}
		if !allowed(id, row) {
			c.t.Fatalf("%s: row %d reads %s, a value nothing ever wrote", what, id, row)
		}
		got[id] = row
	}
	if err := it.Err(); err != nil {
		c.t.Fatalf("%s: Check passed, yet the scan failed: %v", what, err)
	}
	switch {
	case rowsMatch(got, c.durable):
		tally.old++
	case rowsMatch(got, c.model):
		tally.fresh++
	default:
		tally.mixed++
	}
}

func TestBeforeTheLogAPowerCutInsideACheckpointThatKeepsWholePagesNeverInventsARowButIsNotAlwaysReported(t *testing.T) {
	const seeds = int64(60)
	var tally cutTally
	for seed := int64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := newCrashRun(t, 2048, false)
		for step, steps := 0, 40+r.Intn(80); step < steps; step++ {
			switch roll := r.Intn(100); {
			case roll < 45:
				c.insert(r.Intn(260), int64(r.Intn(40)))
			case roll < 55:
				c.update(r.Intn(1<<20), r.Intn(400), int64(r.Intn(40)))
			case roll < 85:
				c.rename(r.Intn(1<<20), byte('a'+r.Intn(26)))
			case roll < 92:
				c.remove(r.Intn(1 << 20))
			default:
				c.checkpoint()
			}
		}
		if seed%2 == 0 {
			c.checkpoint()
			for i, n := 0, 2+r.Intn(6); i < n; i++ {
				c.rename(r.Intn(1<<20), byte('A'+r.Intn(26)))
			}
		}
		if stole(c.d, c.clean) {
			t.Fatalf("seed %d: a 2048-frame pool wrote a page between checkpoints", seed)
		}
		cutACheckpointAtItsFirstFsync(t, c.k, c.d, func(ops []faultfs.Op) map[int]bool {
			kept := map[int]bool{}
			for i := range ops {
				kept[i] = r.Intn(2) == 0
			}
			return kept
		})
		what := fmt.Sprintf("seed %d", seed)
		c.classify(what, func(id int64, row string) bool {
			old, hadOld := c.durable[id]
			fresh, hasFresh := c.model[id]
			return (hadOld && rowText(old) == row) || (hasFresh && rowText(fresh) == row)
		}, &tally)
	}
	if tally.mixed == 0 {
		t.Fatalf("no power cut left a mix that opens and passes Check (%+v): the test did not reach the limit it is about", tally)
	}
	if tally.failedCheck+tally.refused == 0 {
		t.Fatalf("no power cut left damage that Open or Check reported (%+v)", tally)
	}
	t.Logf("%d power cuts inside a checkpoint, each keeping a random half of its whole page writes: %d back at the last checkpoint, %d at the one being written, %d opened and passed Check with a mix of the two, %d failed Check, %d did not open", seeds, tally.old, tally.fresh, tally.mixed, tally.failedCheck, tally.refused)
}

func TestBeforeTheLogAKillAfterAnEarlyPoolWriteCanLeaveAMixThatOpensAndPassesCheck(t *testing.T) {
	const seeds = int64(60)
	var tally cutTally
	for seed := int64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := newCrashRun(t, 6, true)
		for i := 0; i < 120; i++ {
			c.insert(200+r.Intn(60), int64(r.Intn(40)))
		}
		c.checkpoint()
		history := map[int64]map[string]bool{}
		note := func() {
			for id, row := range c.model {
				if history[id] == nil {
					history[id] = map[string]bool{}
				}
				history[id][rowText(row)] = true
			}
		}
		note()
		for i, n := 0, 20+r.Intn(60); i < n; i++ {
			c.rename(r.Intn(1<<20), byte('a'+r.Intn(26)))
			note()
		}
		if !stole(c.d, c.clean) {
			t.Fatalf("seed %d: a 6-frame pool wrote no page between checkpoints, so the kill has nothing early to keep", seed)
		}
		c.k.fs.Restart()
		if err := c.d.Close(); err == nil {
			t.Fatalf("seed %d: the killed database closed without an error", seed)
		}
		c.classify(fmt.Sprintf("seed %d", seed), func(id int64, row string) bool { return history[id][row] }, &tally)
	}
	if tally.mixed == 0 {
		t.Fatalf("no kill left a mix that opens and passes Check (%+v): the test did not reach the limit it is about", tally)
	}
	t.Logf("%d kills after early pool writes: %d back at the last checkpoint, %d with every later change, %d opened and passed Check with only some of the later changes, %d failed Check, %d did not open", seeds, tally.old, tally.fresh, tally.mixed, tally.failedCheck, tally.refused)
}
