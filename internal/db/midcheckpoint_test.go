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
	if n := len(k.pendingLog(t)); n != 0 {
		t.Fatalf("%d log writes are still unsynced when the checkpoint reaches its first data fsync: the log must be durable before it", n)
	}
	k.fs.Crash(faultfs.CrashPlan{Keep: func(name string, op int) bool { return name == diskName && kept[op] }})
	gate.Release()
	if err := <-done; !errors.Is(err, ErrPoisoned) || !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("the checkpoint cut by the power failure returned %v", err)
	}
	if err := d.Close(); err == nil {
		t.Fatal("Close after the power failure returned nil")
	}
	return ops
}

func TestWithTheLogAPowerCutInsideACheckpointNeverLeavesHalfOfACommittedTransfer(t *testing.T) {
	from, to := int64(0), int64(transferAccounts-1)
	cases := []struct {
		name             string
		keep             []int
		diskFrom, diskTo int64
	}{
		{"no page write reached the drive", nil, transferOpening, transferOpening},
		{"only the first page write reached the drive", []int{0}, transferOpening - transferAmount, transferOpening},
		{"only the second page write reached the drive", []int{1}, transferOpening, transferOpening + transferAmount},
		{"both page writes reached the drive", []int{0, 1}, transferOpening - transferAmount, transferOpening + transferAmount},
	}
	halvesOnDisk := 0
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

		if c.diskFrom+c.diskTo != 2*transferOpening {
			halvesOnDisk++
		}
		back, err := OpenWith(diskName, k.opts)
		if err != nil {
			t.Fatalf("%s: every page in the file is whole, yet the database does not open: %v", c.name, err)
		}
		if err := back.Check(); err != nil {
			t.Fatalf("%s: Check reported %v", c.name, err)
		}
		if err := back.store.Verify(); err != nil {
			t.Fatalf("%s: Verify reported %v", c.name, err)
		}
		if rep := back.Recovery(); rep.Images < 2 {
			t.Fatalf("%s: the two pages of the transfer were clean before it, yet restart installed %d full-page images", c.name, rep.Images)
		}
		got, sum := balances(t, back)
		if len(got) != transferAccounts {
			t.Fatalf("%s: %d accounts after the power cut, want %d", c.name, len(got), transferAccounts)
		}
		for id, balance := range got {
			want := int64(transferOpening)
			switch id {
			case from:
				want = transferOpening - transferAmount
			case to:
				want = transferOpening + transferAmount
			}
			if balance != want {
				t.Fatalf("%s: account %d reads %d after the power cut, want %d: the transfer was committed, so redo must bring back both of its pages", c.name, id, balance, want)
			}
		}
		if sum != transferAccounts*transferOpening {
			t.Fatalf("%s: after restart the balances sum to %d, not %d: half of a committed transfer", c.name, sum, transferAccounts*transferOpening)
		}
		if err := back.Close(); err != nil {
			t.Fatalf("%s: closing the reopened database: %v", c.name, err)
		}
		if n := k.fs.handles(); n != 0 {
			t.Fatalf("%s: %d handles open at the end", c.name, n)
		}
	}
	if halvesOnDisk != 2 {
		t.Fatalf("%d of the 4 power cuts left half of the transfer in the data file itself, want 2: the test must cut where only the log can save the transfer", halvesOnDisk)
	}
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
	c.note()
}

func TestWithTheLogAPowerCutInsideACheckpointThatKeepsAnyHalfOfItsPageWritesLosesNoRowChange(t *testing.T) {
	const seeds = int64(60)
	var total crashTally
	pages := 0
	for seed := int64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := newCrashRun(t, 2048)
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
		if len(c.marks) < 2 {
			c.insert(10, 1)
		}
		was := c.facts()
		ops := cutACheckpointAtItsFirstFsync(t, c.k, c.d, func(ops []faultfs.Op) map[int]bool {
			kept := map[int]bool{}
			for i := range ops {
				kept[i] = r.Intn(2) == 0
			}
			return kept
		})
		pages += len(ops)
		last := c.marks[len(c.marks)-1]
		last.lsn = c.d.Log().FlushedLSN()
		c.marks = []crashMark{last}
		was.flushed = last.lsn
		c.recover(fmt.Sprintf("seed %d: a power cut inside a checkpoint", seed), was)
		c.finish()
		total.add(c.tally)
	}
	if total.exact != int(seeds) || total.midOp != 0 || total.lostOps != 0 {
		t.Fatalf("%d power cuts inside a checkpoint: %+v", seeds, total)
	}
	t.Logf("%d power cuts inside a checkpoint, each keeping a random half of its %d whole page writes: every one reopened with every row change made before the checkpoint began, because the checkpoint makes the log durable before its first data fsync", seeds, pages)
}

func TestWithTheLogAKillAfterEarlyPoolWritesReopensAtAnOperationBoundaryNeverAtAMixOfPages(t *testing.T) {
	const seeds = int64(60)
	var total crashTally
	for seed := int64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := newCrashRun(t, 6)
		for i := 0; i < 120; i++ {
			c.insert(200+r.Intn(60), int64(r.Intn(40)))
		}
		c.checkpoint()
		clean := c.d.Pool().Stats().Writes
		for i, n := 0, 20+r.Intn(60); i < n; i++ {
			c.rename(r.Intn(1<<20), byte('a'+r.Intn(26)))
		}
		if !stole(c.d, clean) {
			t.Fatalf("seed %d: a 6-frame pool wrote no page between checkpoints, so the kill has nothing early to keep", seed)
		}
		c.kill()
		c.finish()
		total.add(c.tally)
	}
	if total.midOp != 0 || total.exact != int(seeds) {
		t.Fatalf("a rename is one log record, yet %d of %d kills did not reopen at an operation boundary", total.midOp, seeds)
	}
	if total.partial == 0 {
		t.Fatalf("no kill kept only some of the uncommitted renames (%+v): the test did not reach the case it is about", total)
	}
	t.Logf("%d kills after early pool writes: every one reopened exactly as the table stood after some whole number of renames, never a mix of old and new pages; %d kept only a part of the uncommitted renames, %d renames in all were lost", seeds, total.partial, total.lostOps)
}
