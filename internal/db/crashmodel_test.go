package db

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/wal"
)

type crashTally struct {
	writes, commits, checkpoints, reopens, kills, cuts, ddl int
	exact, lostOps, midOp, partial                          int
}

func (a *crashTally) add(b crashTally) {
	a.writes += b.writes
	a.commits += b.commits
	a.checkpoints += b.checkpoints
	a.reopens += b.reopens
	a.kills += b.kills
	a.cuts += b.cuts
	a.ddl += b.ddl
	a.exact += b.exact
	a.lostOps += b.lostOps
	a.midOp += b.midOp
	a.partial += b.partial
}

type crashMark struct {
	lsn  wal.LSN
	rows map[int64][]record.Value
}

type crashRun struct {
	t      testing.TB
	k      *disk
	d      *DB
	frames int
	next   int64
	model  map[int64][]record.Value
	marks  []crashMark
	tally  crashTally
}

func copyRows(m map[int64][]record.Value) map[int64][]record.Value {
	out := make(map[int64][]record.Value, len(m))
	for id, row := range m {
		out[id] = append([]record.Value(nil), row...)
	}
	return out
}

func newCrashRun(t testing.TB, frames int) *crashRun {
	t.Helper()
	c := &crashRun{t: t, frames: frames}
	c.start()
	return c
}

func (c *crashRun) start() {
	c.t.Helper()
	c.k = newDisk(c.frames)
	c.d = c.k.create(c.t)
	if err := killSchema(c.d); err != nil {
		c.t.Fatal(err)
	}
	c.model = map[int64][]record.Value{}
	c.settle()
}

func (c *crashRun) note() {
	c.marks = append(c.marks, crashMark{lsn: c.d.Log().Tail(), rows: copyRows(c.model)})
}

func (c *crashRun) settle() {
	c.t.Helper()
	if flushed, tail := c.d.Log().FlushedLSN(), c.d.Log().Tail(); flushed != tail {
		c.t.Fatalf("after a commit, a checkpoint or DDL the log is durable to %d, its tail is %d", flushed, tail)
	}
	c.marks = c.marks[:0]
	c.note()
}

func (c *crashRun) ids() []int64 {
	out := make([]int64, 0, len(c.model))
	for id := range c.model {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (c *crashRun) insert(pad int, code int64) {
	c.t.Helper()
	id := c.next
	c.next++
	row := user(id, fmt.Sprintf("u%d@scute.db", id), strings.Repeat("n", pad), code)
	if _, err := c.d.Begin().Insert("users", row); err != nil {
		c.t.Fatalf("insert %d: %v", id, err)
	}
	c.model[id] = row
	c.tally.writes++
	c.note()
}

func (c *crashRun) update(pick, pad int, code int64) {
	c.t.Helper()
	ids := c.ids()
	if len(ids) == 0 {
		return
	}
	id := ids[pick%len(ids)]
	name := strings.Repeat("m", pad)
	n, err := c.d.Begin().Update("users", []exec.Pred{exec.Eq("id", iv(id))}, exec.Set("name", tv(name)), exec.Set("code", iv(code)))
	if err != nil || n != 1 {
		c.t.Fatalf("update %d: %d rows, %v", id, n, err)
	}
	row := append([]record.Value(nil), c.model[id]...)
	row[2], row[3] = tv(name), iv(code)
	c.model[id] = row
	c.tally.writes++
	c.note()
}

func (c *crashRun) remove(pick int) {
	c.t.Helper()
	ids := c.ids()
	if len(ids) == 0 {
		return
	}
	id := ids[pick%len(ids)]
	n, err := c.d.Begin().Delete("users", exec.Eq("id", iv(id)))
	if err != nil || n != 1 {
		c.t.Fatalf("delete %d: %d rows, %v", id, n, err)
	}
	delete(c.model, id)
	c.tally.writes++
	c.note()
}

func (c *crashRun) commit() {
	c.t.Helper()
	writes := c.d.Pool().Stats().Writes
	if err := c.d.Begin().Commit(); err != nil {
		c.t.Fatal(err)
	}
	if got := c.d.Pool().Stats().Writes; got != writes {
		c.t.Fatalf("Commit wrote %d pages; it only has to make the log durable", got-writes)
	}
	c.settle()
	c.tally.commits++
}

func (c *crashRun) checkpoint() {
	c.t.Helper()
	if err := c.d.Checkpoint(); err != nil {
		c.t.Fatal(err)
	}
	c.settle()
	c.tally.checkpoints++
}

func (c *crashRun) toggleIndex() {
	c.t.Helper()
	def, err := c.d.Lookup("users")
	if err != nil {
		c.t.Fatal(err)
	}
	has := false
	for _, ix := range def.Indexes {
		has = has || ix.Name == "by_code"
	}
	if has {
		err = c.d.DropIndex("users", "by_code")
	} else {
		err = c.d.CreateIndex("users", catalog.IndexSpec{Name: "by_code", Columns: []string{"code"}, Kind: catalog.BTree})
	}
	if err != nil {
		c.t.Fatalf("toggling the index by_code (present: %v): %v", has, err)
	}
	c.settle()
	c.tally.ddl++
}

func (c *crashRun) reopen() {
	c.t.Helper()
	if err := c.d.Close(); err != nil {
		c.t.Fatal(err)
	}
	c.d = c.k.open(c.t)
	if rep := c.d.Recovery(); rep.MTRs != 0 {
		c.t.Fatalf("after a clean close restart replayed %d records", rep.MTRs)
	}
	c.settle()
	c.verify("a clean close and reopen")
	c.tally.reopens++
}

func (c *crashRun) verify(what string) {
	c.t.Helper()
	if err := c.d.Check(); err != nil {
		c.t.Fatalf("after %s: check: %v", what, err)
	}
	wantRows(c.t, c.d, c.model)
}

type crashFacts struct {
	flushed   wal.LSN
	evictions uint64
}

func (c *crashRun) facts() crashFacts {
	return crashFacts{flushed: c.d.Log().FlushedLSN(), evictions: c.d.Pool().Stats().Evictions}
}

func (c *crashRun) recover(what string, was crashFacts) {
	c.t.Helper()
	d, err := OpenWith(diskName, c.k.opts)
	if err != nil {
		c.t.Fatalf("after %s the database does not open: %v", what, err)
	}
	c.d = d
	end := d.Recovery().End
	if end < was.flushed {
		c.t.Fatalf("after %s the log ends at %d, yet it was durable to %d before", what, end, was.flushed)
	}
	if end < c.marks[0].lsn {
		c.t.Fatalf("after %s the log ends at %d, before the last commit or checkpoint at %d", what, end, c.marks[0].lsn)
	}
	at, last := -1, -1
	for i, m := range c.marks {
		if m.lsn == end {
			if at < 0 {
				at = i
			}
			last = i
		}
	}
	if at < 0 {
		c.inside(what, end)
		return
	}
	if at != 0 && was.evictions == 0 {
		c.t.Fatalf("after %s %d operations that were never committed came back, yet the pool evicted nothing that could have forced the log out", what, at)
	}
	if at != 0 && last != len(c.marks)-1 {
		c.tally.partial++
	}
	c.tally.lostOps += len(c.marks) - 1 - last
	c.tally.exact++
	c.model = copyRows(c.marks[last].rows)
	c.verify(what)
	if err := d.store.Verify(); err != nil {
		c.t.Fatalf("after %s a page on the disk fails: %v", what, err)
	}
	c.settle()
}

func (c *crashRun) inside(what string, end wal.LSN) {
	c.t.Helper()
	i := 0
	for i+1 < len(c.marks) && c.marks[i+1].lsn < end {
		i++
	}
	if i+1 >= len(c.marks) {
		c.t.Fatalf("after %s the log ends at %d, past everything that was written (%d)", what, end, c.marks[len(c.marks)-1].lsn)
	}
	before, after := c.marks[i].rows, c.marks[i+1].rows
	if err := c.d.Validate(); err != nil {
		c.t.Fatalf("after %s, which cut the log inside one operation, a structure does not validate on its own: %v", what, err)
	}
	rowsBetween(c.t, c.d, "after "+what, before, after)
	if err := c.d.s.Discard(); err != nil {
		c.t.Fatal(err)
	}
	c.tally.midOp++
	c.start()
}

func (c *crashRun) kill() {
	c.t.Helper()
	was := c.facts()
	c.k.fs.Restart()
	if err := c.d.Close(); err == nil {
		c.t.Fatal("after a kill the dead database closed without an error")
	}
	c.recover("a kill", was)
	c.tally.kills++
}

func (c *crashRun) cut(plan faultfs.CrashPlan, name string) {
	c.t.Helper()
	was := c.facts()
	c.k.fs.Crash(plan)
	if err := c.d.Close(); err == nil {
		c.t.Fatal("after a power cut the dead database closed without an error")
	}
	c.recover("a power cut ("+name+")", was)
	c.tally.cuts++
}

func (c *crashRun) finish() {
	c.t.Helper()
	c.reopen()
	if err := c.d.Close(); err != nil {
		c.t.Fatal(err)
	}
	if n := c.k.fs.handles(); n != 0 {
		c.t.Fatalf("%d file handles open at the end", n)
	}
}

func randomCrashRun(t testing.TB, seed int64, frames int, steps int) crashTally {
	r := rand.New(rand.NewSource(seed))
	c := newCrashRun(t, frames)
	for step := 0; step < steps; step++ {
		switch roll := r.Intn(100); {
		case roll < 44:
			c.insert(r.Intn(260), int64(r.Intn(40)))
		case roll < 58:
			c.update(r.Intn(1<<20), r.Intn(400), int64(r.Intn(40)))
		case roll < 66:
			c.remove(r.Intn(1 << 20))
		case roll < 78:
			c.commit()
		case roll < 84:
			c.checkpoint()
		case roll < 86:
			c.toggleIndex()
		case roll < 89:
			c.reopen()
		case roll < 93:
			c.kill()
		case roll < 95:
			c.cut(faultfs.KeepNone(), "keep none")
		case roll < 97:
			c.cut(faultfs.KeepAll(), "keep all")
		default:
			plan := seed*1000 + int64(step)
			c.cut(faultfs.RandomPlan(plan), fmt.Sprintf("random plan %d", plan))
		}
	}
	c.finish()
	return c.tally
}

func TestRandomWorkWithKillsAndPowerCutsAlwaysReopensWithExactlyTheCommittedWork(t *testing.T) {
	seeds := int64(40)
	if testing.Short() {
		seeds = 8
	}
	var total crashTally
	for seed := int64(1); seed <= seeds; seed++ {
		total.add(randomCrashRun(t, seed, 2048, 260))
	}
	if total.kills == 0 || total.cuts == 0 || total.checkpoints == 0 || total.ddl == 0 || total.commits == 0 || total.lostOps == 0 {
		t.Fatalf("the runs never reached a kill, a power cut, a commit, a checkpoint or an uncommitted change to lose: %+v", total)
	}
	if total.midOp != 0 || total.partial != 0 {
		t.Fatalf("a 2048-frame pool never forces the log out, yet %d crashes cut it inside an operation and %d kept some uncommitted work", total.midOp, total.partial)
	}
	t.Logf("%d seeds: %d row changes, %d commits, %d checkpoints, %d index drops and rebuilds, %d clean reopens, %d kills, %d power cuts; every one reopened with exactly what was committed, checkpointed or made durable by DDL, and the %d changes after that point were gone", seeds, total.writes, total.commits, total.checkpoints, total.ddl, total.reopens, total.kills, total.cuts, total.lostOps)
}

func TestASmallPoolThatWritesPagesEarlyStillLosesNothingCommittedUnderAnyCrashPlan(t *testing.T) {
	seeds := int64(20)
	if testing.Short() {
		seeds = 4
	}
	var total crashTally
	for seed := int64(1); seed <= seeds; seed++ {
		total.add(randomCrashRun(t, seed, 3, 300))
	}
	if total.kills == 0 || total.cuts == 0 || total.commits == 0 {
		t.Fatalf("the runs never reached a kill, a power cut or a commit: %+v", total)
	}
	if total.partial == 0 || total.midOp == 0 {
		t.Fatal("a 3-frame pool never forced part of the uncommitted work into the log, so the test did not test stealing")
	}
	t.Logf("%d seeds with a 3-frame pool: %d row changes, %d commits, %d kills, %d power cuts with every crash plan; %d reopened exactly at an operation boundary at or after the last commit (%d of them with some uncommitted work kept), %d found the log cut inside one operation: every structure validated on its own and no row held a value nothing wrote", seeds, total.writes, total.commits, total.kills, total.cuts, total.exact, total.partial, total.midOp)
}

func FuzzAnyCrashReopensTheDatabaseWithExactlyItsCommittedWork(f *testing.F) {
	f.Add(int64(1), []byte{0, 10, 0, 20, 3, 0, 0, 30, 5, 1, 1, 5, 40, 2, 9, 7, 2, 6})
	f.Add(int64(7), []byte{0, 200, 0, 201, 0, 202, 3, 0, 1, 0, 250, 2, 0, 4, 0, 0, 9, 8, 3})
	f.Add(int64(99), []byte{3, 0, 7, 0, 0, 1, 5, 0, 0, 2, 6, 0, 0, 3, 8, 77})
	f.Add(int64(5), []byte{0, 9, 9, 0, 0, 8, 2, 3, 5, 0, 0, 7, 9, 0, 4, 1, 6, 2, 0, 3, 7, 7})
	f.Fuzz(func(t *testing.T, seed int64, script []byte) {
		if len(script) > 400 {
			return
		}
		c := newCrashRun(t, 1024)
		for i := 0; i+1 < len(script); i += 2 {
			arg := int(script[i+1])
			switch script[i] % 10 {
			case 0, 1:
				c.insert(arg, int64(arg%11))
			case 2:
				c.update(arg, (arg*7)%400, int64(arg%13))
			case 3:
				c.checkpoint()
			case 4:
				c.remove(arg)
			case 5:
				c.kill()
			case 6:
				c.cut(faultfs.RandomPlan(seed+int64(i)), "random")
			case 7:
				c.cut(faultfs.KeepAll(), "keep all")
			case 8:
				if arg%2 == 0 {
					c.reopen()
				} else {
					c.toggleIndex()
				}
			case 9:
				c.commit()
			}
		}
		if c.tally.midOp != 0 {
			t.Fatalf("a 1024-frame pool cut the log inside an operation %d times", c.tally.midOp)
		}
		c.finish()
	})
}

func TestAKillBetweenCommitsWithAPoolThatWritesEarlyAlwaysOpensValidatesAndNeverInventsARow(t *testing.T) {
	const seeds = int64(60)
	var total crashTally
	for seed := int64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := newCrashRun(t, 3)
		for step, steps := 0, 60+r.Intn(200); step < steps; step++ {
			switch roll := r.Intn(100); {
			case roll < 56:
				c.insert(r.Intn(260), int64(r.Intn(40)))
			case roll < 76:
				c.update(r.Intn(1<<20), r.Intn(400), int64(r.Intn(40)))
			case roll < 86:
				c.remove(r.Intn(1 << 20))
			case roll < 94:
				c.commit()
			default:
				c.checkpoint()
			}
		}
		c.kill()
		c.finish()
		total.add(c.tally)
	}
	if total.exact+total.midOp != int(seeds) {
		t.Fatalf("%d kills, %d classified", seeds, total.exact+total.midOp)
	}
	if total.partial == 0 || total.lostOps == 0 || total.midOp == 0 {
		t.Fatalf("no kill kept only a part of the uncommitted work, or none cut the log inside an operation (%+v): the test did not reach the cases it is about", total)
	}
	t.Logf("%d kills between commits with a 3-frame pool: every one opened; %d stood exactly at an operation boundary at or after the last commit and passed the full Check (%d of them with some uncommitted operations kept), %d had the log cut inside one operation: every tree, heap and page validated on its own and every row read a value that was written", seeds, total.exact, total.partial, total.midOp)
}
