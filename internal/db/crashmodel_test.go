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
)

type crashTally struct {
	writes, checkpoints, reopens, kills, cuts, ddl int
}

type crashRun struct {
	t       testing.TB
	k       *disk
	d       *DB
	steal   bool
	next    int64
	model   map[int64][]record.Value
	durable map[int64][]record.Value
	clean   uint64
	tally   crashTally
}

func copyRows(m map[int64][]record.Value) map[int64][]record.Value {
	out := make(map[int64][]record.Value, len(m))
	for id, row := range m {
		out[id] = append([]record.Value(nil), row...)
	}
	return out
}

func newCrashRun(t testing.TB, frames int, steal bool) *crashRun {
	t.Helper()
	c := &crashRun{t: t, k: newDisk(frames), steal: steal, model: map[int64][]record.Value{}}
	c.d = c.k.create(t)
	if err := killSchema(c.d); err != nil {
		t.Fatal(err)
	}
	c.mark()
	return c
}

func (c *crashRun) mark() {
	c.durable = copyRows(c.model)
	c.clean = c.d.Pool().Stats().Writes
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
}

func (c *crashRun) checkpoint() {
	c.t.Helper()
	if err := c.d.Checkpoint(); err != nil {
		c.t.Fatal(err)
	}
	c.mark()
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
	c.mark()
	c.tally.ddl++
}

func (c *crashRun) reopen() {
	c.t.Helper()
	if err := c.d.Close(); err != nil {
		c.t.Fatal(err)
	}
	c.d = c.k.open(c.t)
	c.mark()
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

func (c *crashRun) recover(what string) {
	c.t.Helper()
	if err := c.d.Close(); err == nil {
		c.t.Fatalf("after %s the dead database closed without an error", what)
	}
	d, err := OpenWith(diskName, c.k.opts)
	if err != nil {
		c.t.Fatalf("after %s the database does not open: %v", what, err)
	}
	c.d = d
	c.model = copyRows(c.durable)
	c.verify(what)
	c.mark()
}

func (c *crashRun) kill() {
	c.t.Helper()
	if c.steal {
		return
	}
	if stole(c.d, c.clean) {
		c.t.Fatal("the pool wrote pages between checkpoints, so a kill is not expected to be exact")
	}
	c.k.fs.Restart()
	c.recover("a kill")
	c.tally.kills++
}

func (c *crashRun) cut(plan faultfs.CrashPlan, name string) {
	c.t.Helper()
	if c.steal {
		plan, name = faultfs.KeepNone(), "keep none"
	} else if stole(c.d, c.clean) {
		c.t.Fatal("the pool wrote pages between checkpoints, so only a keep-none power cut is expected to be exact")
	}
	c.k.fs.Crash(plan)
	c.recover("a power cut (" + name + ")")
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

func randomCrashRun(t testing.TB, seed int64, frames int, steal bool, steps int) crashTally {
	r := rand.New(rand.NewSource(seed))
	c := newCrashRun(t, frames, steal)
	for step := 0; step < steps; step++ {
		switch roll := r.Intn(100); {
		case roll < 50:
			c.insert(r.Intn(260), int64(r.Intn(40)))
		case roll < 66:
			c.update(r.Intn(1<<20), r.Intn(400), int64(r.Intn(40)))
		case roll < 76:
			c.remove(r.Intn(1 << 20))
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

func TestRandomWorkWithKillsAndPowerCutsAlwaysReopensAtTheLastCheckpoint(t *testing.T) {
	seeds := int64(40)
	if testing.Short() {
		seeds = 8
	}
	var total crashTally
	for seed := int64(1); seed <= seeds; seed++ {
		got := randomCrashRun(t, seed, 2048, false, 260)
		total.writes += got.writes
		total.checkpoints += got.checkpoints
		total.reopens += got.reopens
		total.kills += got.kills
		total.cuts += got.cuts
		total.ddl += got.ddl
	}
	if total.kills == 0 || total.cuts == 0 || total.checkpoints == 0 || total.ddl == 0 {
		t.Fatalf("the runs never reached a kill, a power cut or a checkpoint: %+v", total)
	}
	t.Logf("%d seeds: %d row changes, %d checkpoints, %d index drops and rebuilds, %d clean reopens, %d kills, %d power cuts, every one back at exactly its last checkpoint", seeds, total.writes, total.checkpoints, total.ddl, total.reopens, total.kills, total.cuts)
}

func TestASmallPoolThatWritesPagesEarlyStillLosesNothingCheckpointedWhenNoLateWriteSurvives(t *testing.T) {
	seeds := int64(20)
	if testing.Short() {
		seeds = 4
	}
	var total crashTally
	stolen := false
	for seed := int64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := newCrashRun(t, 6, true)
		for step := 0; step < 300; step++ {
			switch roll := r.Intn(100); {
			case roll < 60:
				c.insert(r.Intn(260), int64(r.Intn(40)))
			case roll < 76:
				c.update(r.Intn(1<<20), r.Intn(400), int64(r.Intn(40)))
			case roll < 84:
				c.remove(r.Intn(1 << 20))
			case roll < 92:
				c.checkpoint()
			default:
				stolen = stolen || stole(c.d, c.clean)
				c.cut(faultfs.KeepNone(), "keep none")
			}
		}
		c.finish()
		total.cuts += c.tally.cuts
		total.writes += c.tally.writes
	}
	if !stolen {
		t.Fatal("a 6-frame pool never wrote a page between checkpoints, so the test did not test stealing")
	}
	t.Logf("%d seeds: %d row changes, %d power cuts that kept no unsynced write, every one back at its last checkpoint", seeds, total.writes, total.cuts)
}

func FuzzAnyCrashReopensTheDatabaseAtItsLastCheckpoint(f *testing.F) {
	f.Add(int64(1), []byte{0, 10, 0, 20, 3, 0, 0, 30, 5, 1, 1, 5, 40, 2, 9, 7, 2, 6})
	f.Add(int64(7), []byte{0, 200, 0, 201, 0, 202, 3, 0, 1, 0, 250, 2, 0, 4, 0, 0, 9, 8, 3})
	f.Add(int64(99), []byte{3, 0, 7, 0, 0, 1, 5, 0, 0, 2, 6, 0, 0, 3, 8, 77})
	f.Fuzz(func(t *testing.T, seed int64, script []byte) {
		if len(script) > 400 {
			return
		}
		c := newCrashRun(t, 1024, false)
		for i := 0; i+1 < len(script); i += 2 {
			arg := int(script[i+1])
			switch script[i] % 9 {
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
			}
		}
		c.finish()
	})
}

func TestAKillBetweenCheckpointsWithAPoolThatWritesEarlyNeverPanicsAndNeverInventsARow(t *testing.T) {
	const seeds = int64(60)
	exact, mixed, refused, failedCheck := 0, 0, 0, 0
	for seed := int64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		c := newCrashRun(t, 6, true)
		history := map[int64]map[string]bool{}
		note := func() {
			for id, row := range c.model {
				if history[id] == nil {
					history[id] = map[string]bool{}
				}
				history[id][rowText(row)] = true
			}
		}
		for step, steps := 0, 60+r.Intn(200); step < steps; step++ {
			switch roll := r.Intn(100); {
			case roll < 60:
				c.insert(r.Intn(260), int64(r.Intn(40)))
			case roll < 80:
				c.update(r.Intn(1<<20), r.Intn(400), int64(r.Intn(40)))
			case roll < 90:
				c.remove(r.Intn(1 << 20))
			default:
				c.checkpoint()
			}
			note()
		}
		c.k.fs.Restart()
		if err := c.d.Close(); err == nil {
			t.Fatalf("seed %d: the killed database closed without an error", seed)
		}
		back, err := OpenWith(diskName, c.k.opts)
		if err != nil {
			refused++
			continue
		}
		if err := back.Check(); err != nil {
			failedCheck++
			back.store.Discard()
			continue
		}
		tb := mustTable(t, back, "users")
		it, err := tb.Scan(nil)
		if err != nil {
			t.Fatal(err)
		}
		same, n := true, 0
		for it.Next() {
			id, got := it.Row().Values[0].Int(), rowText(it.Row().Values)
			if !history[id][got] {
				t.Fatalf("seed %d: after the kill row %d reads %s, a value nothing ever wrote", seed, id, got)
			}
			if want, ok := c.durable[id]; !ok || rowText(want) != got {
				same = false
			}
			n++
		}
		if err := it.Err(); err != nil {
			t.Fatalf("seed %d: Check passed, yet the scan failed: %v", seed, err)
		}
		if same && n == len(c.durable) {
			exact++
		} else {
			mixed++
		}
		back.store.Discard()
	}
	if refused+failedCheck == 0 {
		t.Fatal("no kill left a database that open or Check refused: the test did not reach the damage it is about")
	}
	t.Logf("%d kills between checkpoints with a 6-frame pool: %d reopened exactly at the checkpoint, %d opened and checked with some later rows, %d failed Check, %d did not open", seeds, exact, mixed, failedCheck, refused)
}
