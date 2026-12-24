package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/db"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/record"
)

const durKillEnv = "SCUTEDB_DEMO_KILL_CHILD"

const durTable = "accounts"

var durCols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "owner", Type: record.Text},
	{Name: "balance", Type: record.Int64},
}

func durRow(i int64) []record.Value {
	return []record.Value{record.IntValue(i), record.TextValue(fmt.Sprintf("owner-%06d", i)), record.IntValue(i * 100)}
}

func durSchema(d *db.DB) error {
	if _, err := d.CreateTable(durTable, durCols, []string{"id"}); err != nil {
		return err
	}
	return d.CreateIndex(durTable, catalog.IndexSpec{Name: "by_owner", Columns: []string{"owner"}, Unique: true, Kind: catalog.BTree})
}

func durInsert(d *db.DB, from, to int64) error {
	tx := d.Begin()
	for i := from; i < to; i++ {
		if _, err := tx.Insert(durTable, durRow(i)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func durCount(d *db.DB) (int64, bool, error) {
	op, err := d.Begin().Select(durTable, exec.Query{})
	if err != nil {
		return 0, false, err
	}
	n, exact := int64(0), true
	for op.Next() {
		vals := op.Row().Values
		want := durRow(vals[0].Int())
		for c := range want {
			exact = exact && record.Equal(vals[c], want[c])
		}
		n++
	}
	if err := op.Err(); err != nil {
		return n, false, err
	}
	return n, exact, op.Close()
}

func durKillChild(spec string) {
	var before, after int64
	at := strings.LastIndexByte(spec, ',')
	if at > 0 {
		at = strings.LastIndexByte(spec[:at], ',')
	}
	if at <= 0 {
		os.Exit(3)
	}
	if _, err := fmt.Sscanf(spec[at+1:], "%d,%d", &before, &after); err != nil {
		os.Exit(3)
	}
	out := bufio.NewWriter(os.Stdout)
	say := func(format string, args ...any) {
		fmt.Fprintf(out, format+"\n", args...)
		out.Flush()
	}
	d, err := db.CreateWith(spec[:at], db.Options{Frames: 4096})
	if err == nil {
		err = durSchema(d)
	}
	if err == nil {
		err = durInsert(d, 0, before)
	}
	if err == nil {
		err = d.Checkpoint()
	}
	if err != nil {
		say("failed %v", err)
		os.Exit(3)
	}
	clean := d.Pool().Stats()
	say("checkpointed %d", before)
	flushed := d.Log().FlushedLSN()
	if err := walWrite(d, before, before+after); err != nil {
		say("failed %v", err)
		os.Exit(3)
	}
	seen, _, err := durCount(d)
	if err != nil {
		say("failed %v", err)
		os.Exit(3)
	}
	say("sees %d", seen)
	if now := d.Pool().Stats(); now.Evictions != 0 || now.Writes != clean.Writes || d.Log().FlushedLSN() != flushed {
		say("stole")
		os.Exit(4)
	}
	say("ready")
	io.Copy(io.Discard, os.Stdin)
	os.Exit(5)
}

type durKilled struct {
	checkpointed, seen int64
	ready, killed      bool
}

func durRunChild(path string, before, after int64) durKilled {
	self, err := os.Executable()
	check(err)
	cmd := osexec.Command(self, "durability")
	cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%s,%d,%d", durKillEnv, path, before, after))
	stdin, err := cmd.StdinPipe()
	check(err)
	stdout, err := cmd.StdoutPipe()
	check(err)
	check(cmd.Start())
	var k durKilled
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		line := sc.Text()
		fmt.Sscanf(line, "checkpointed %d", &k.checkpointed)
		fmt.Sscanf(line, "sees %d", &k.seen)
		if line == "ready" {
			k.ready = true
			break
		}
	}
	if k.ready {
		check(cmd.Process.Kill())
	}
	io.Copy(io.Discard, stdout)
	cmd.Wait()
	stdin.Close()
	k.killed = cmd.ProcessState.String() == "signal: killed"
	return k
}

func durKillNine() {
	fmt.Print("5. A REAL kill -9, THROUGH THE DATABASE\n\n")
	fmt.Print("   20 child processes. each one inserts rows, calls Checkpoint, inserts\n")
	fmt.Print("   more rows WITHOUT calling Commit, reads all of them back, says ready\n")
	fmt.Print("   and waits. its buffer pool is big enough that nothing is written\n")
	fmt.Print("   between the checkpoint and the kill (the child checks: 0 evictions,\n")
	fmt.Print("   0 page writes, 0 log writes). the parent sends SIGKILL, reopens the\n")
	fmt.Print("   database and counts.\n\n")
	dir, err := os.MkdirTemp("", "scutedb-kill")
	check(err)
	defer os.RemoveAll(dir)
	fmt.Print("   child   checkpointed   inserted after   read back before the kill   rows after reopen   Check\n")
	const children = 20
	exact := 0
	for i := int64(0); i < children; i++ {
		before, after := 150*i, 100+270*((i*7)%children)
		path := filepath.Join(dir, fmt.Sprintf("kill-%d.db", i))
		k := durRunChild(path, before, after)
		if !k.ready || !k.killed {
			fmt.Printf("   %-7d the child did not get as far as the kill\n", i+1)
			continue
		}
		d, err := db.Open(path)
		check(err)
		verdict := "ok"
		if err := d.Check(); err != nil {
			verdict = err.Error()
		}
		rows, same, err := durCount(d)
		check(err)
		check(d.Close())
		if rows == before && same && verdict == "ok" && k.checkpointed == before && k.seen == before+after {
			exact++
		}
		fmt.Printf("   %-7d %-14d %-16d %-27d %-19d %s\n", i+1, k.checkpointed, after, k.seen, rows, verdict)
	}
	fmt.Printf("\n   %d of %d killed databases reopened with exactly their checkpointed rows.\n", exact, children)
	fmt.Print("   every insert after the checkpoint had returned nil, and every read saw\n")
	fmt.Print("   it. those rows lived only in the buffer pool and in the log's memory\n")
	fmt.Print("   buffer, and both died with the process. since 0x14 a Commit is what\n")
	fmt.Print("   would have saved them: `make demo-wal` kills the same children after\n")
	fmt.Print("   a Commit.\n\n")
}

const durDBFile = "accounts.db"

type durDisk struct {
	fs   *faultfs.FS
	d    *db.DB
	opts db.Options
}

func durBuild(frames int, before, after int64) *durDisk {
	k := &durDisk{fs: faultfs.New()}
	k.opts = db.Options{Frames: frames, FS: k.fs}
	d, err := db.CreateWith(durDBFile, k.opts)
	check(err)
	check(durSchema(d))
	check(durInsert(d, 0, before))
	check(d.Checkpoint())
	check(walWrite(d, before, before+after))
	k.d = d
	return k
}

func (k *durDisk) reopen() (int64, string) {
	k.d.Close()
	d, err := db.OpenWith(durDBFile, k.opts)
	if err != nil {
		return 0, "does not open"
	}
	defer d.Close()
	if err := d.Check(); err != nil {
		return 0, "fails Check"
	}
	rows, same, err := durCount(d)
	if err != nil || !same {
		return rows, "wrong rows"
	}
	return rows, "ok"
}

func (k *durDisk) image() []byte {
	f, err := k.fs.OpenExisting(durDBFile)
	check(err)
	defer f.Close()
	size, err := f.Size()
	check(err)
	b := make([]byte, size)
	_, err = f.ReadAt(b, 0)
	check(err)
	return b
}

func durPagesDiffering(a, b []byte) int {
	n := 0
	for at := 0; at < len(a) || at < len(b); at += page.Size {
		var x, y []byte
		if at < len(a) {
			x = a[at:min(at+page.Size, len(a))]
		}
		if at < len(b) {
			y = b[at:min(at+page.Size, len(b))]
		}
		if !bytes.Equal(x, y) {
			n++
		}
	}
	return n
}

func durPowerCutDB() {
	fmt.Print("6. THE POWER CUT A KILL CANNOT SHOW, THROUGH THE DATABASE\n\n")
	const before, after = 1000, 1000
	fmt.Printf("   the same work on the fake disk: %d rows, Checkpoint, %d more rows\n", before, after)
	fmt.Print("   that are never committed.\n\n")
	fmt.Print("   after                   rows   Check   file pages that differ from the checkpoint\n")
	for _, how := range []string{"kill -9 (cache kept)", "power cut (cache lost)"} {
		k := durBuild(4096, before, after)
		durable, _ := k.fs.Durable(durDBFile)
		if how[0] == 'k' {
			k.fs.Restart()
		} else {
			k.fs.Crash(faultfs.KeepNone())
		}
		late := durPagesDiffering(durable, k.image())
		rows, verdict := k.reopen()
		fmt.Printf("   %-23s %-6d %-7s %d\n", how, rows, verdict, late)
	}
	fmt.Print("\n   the kill leaves the late pages in the file, where the kernel's cache\n")
	fmt.Print("   put them; the power cut does not. the database is the same either\n")
	fmt.Print("   way: those pages are fresh ones the store handed out, the meta page\n")
	fmt.Print("   of the last checkpoint never points at them, and no log record that\n")
	fmt.Print("   reached the disk fills them.\n\n")

	const cuts = 20
	back := 0
	for seed := int64(1); seed <= cuts; seed++ {
		k := durBuild(4096, before, after)
		k.fs.Crash(faultfs.RandomPlan(seed))
		if rows, verdict := k.reopen(); rows == before && verdict == "ok" {
			back++
		}
	}
	fmt.Printf("   %d power cuts that keep a random half of the unsynced writes and tear\n", cuts)
	fmt.Printf("   some of them: %d of %d reopened with exactly the %d checkpointed rows.\n\n", back, cuts, before)

	fmt.Print("   that is exact only while nothing forces the log out. an 8-frame pool\n")
	fmt.Print("   must write pages early to make room, and since 0x14 a page may not\n")
	fmt.Print("   be written before its log record is on the disk. so some of the\n")
	fmt.Print("   uncommitted rows become durable on the way. 20 runs each:\n\n")
	fmt.Print("   crash                         back at the checkpoint   opens with some of the late rows   fails Check   does not open\n")
	for _, how := range []string{"kill -9 (keeps early writes)", "power cut that keeps none"} {
		tally := map[string]int{}
		for seed := int64(1); seed <= cuts; seed++ {
			r := rand.New(rand.NewSource(seed))
			k := durBuild(8, 300, int64(20+r.Intn(400)))
			if how[0] == 'k' {
				k.fs.Restart()
			} else {
				k.fs.Crash(faultfs.KeepNone())
			}
			rows, verdict := k.reopen()
			if verdict == "ok" && rows != 300 {
				verdict = "some late rows"
			}
			tally[verdict]++
		}
		fmt.Printf("   %-29s %-24d %-34d %-13d %d\n", how, tally["ok"], tally["some late rows"], tally["fails Check"], tally["does not open"]+tally["wrong rows"])
	}
	fmt.Print("\n   before the log, a run like these could leave a file that mixed old\n")
	fmt.Print("   and new pages. now the file always opens, and every row in it is a\n")
	fmt.Print("   row that was written. what can still happen: one insert is several\n")
	fmt.Print("   log records (the row, then each index entry), and a crash can fall\n")
	fmt.Print("   between two of them. Check reports that as a row and an index that\n")
	fmt.Print("   disagree. it can only happen to work that was never committed, and\n")
	fmt.Print("   undo (0x15, 0x16) takes such work back.\n\n")
	durHalfTransfer()

	k := durBuild(4096, before, after)
	meta, _ := k.fs.Durable(durDBFile)
	inUse := int64(binary.BigEndian.Uint32(meta[44:48])) * page.Size
	gate := k.fs.GateSync(durDBFile)
	done := make(chan error, 1)
	go func() { done <- k.d.Checkpoint() }()
	<-gate.Waiting()
	ops, err := k.fs.Pending(durDBFile)
	check(err)
	victim, torn := -1, int64(0)
	for i, op := range ops {
		if victim < 0 && !op.Truncate && op.Len == page.Size && op.Off > 0 && op.Off < inUse {
			victim, torn = i, op.Off/page.Size
		}
	}
	k.fs.Crash(faultfs.CrashPlan{
		Keep: func(name string, op int) bool { return name == durDBFile && op == victim },
		Tear: func(string, int) int { return 3 },
	})
	gate.Release()
	cut := <-done
	fmt.Print("   a torn page inside the database. Checkpoint writes the changed pages,\n")
	fmt.Printf("   and the power fails when 3 of the 8 sectors of page %d are on the disk:\n\n", torn)
	fmt.Printf("   Checkpoint -> %v\n", durShort(cut))
	k.d.Close()
	raw, _ := k.fs.Durable(durDBFile)
	fmt.Printf("   the page on the disk -> %v\n", durShort(page.Page(raw[torn*page.Size:(torn+1)*page.Size]).Verify()))
	back2, oerr := db.OpenWith(durDBFile, k.opts)
	fmt.Printf("   Open       -> %v\n", durShort(oerr))
	if oerr == nil {
		oerr = back2.Check()
		fmt.Printf("   Check      -> %v\n", durShort(oerr))
		rows, _, cerr := durCount(back2)
		check(cerr)
		fmt.Printf("   rows       -> %d, full-page images installed by restart: %d\n", rows, back2.Recovery().Images)
		back2.Close()
	}
	fmt.Printf("   errors.Is(err, pagestore.ErrCorrupt) = %v, errors.Is(err, page.ErrChecksum) = %v\n\n", errors.Is(oerr, pagestore.ErrCorrupt), errors.Is(oerr, page.ErrChecksum))
	fmt.Print("   in 0x13 the checksum could only report this page. now the log holds\n")
	fmt.Print("   a full image of every page from its first change after a checkpoint,\n")
	fmt.Print("   and restart writes that image over the torn page without reading it.\n")
	fmt.Print("   the checkpoint had already made the log durable, so the late rows\n")
	fmt.Print("   come back too.\n\n")

	k = durBuild(4096, before, after)
	k.fs.FailSyncs(durDBFile, 1)
	fmt.Print("   and an fsync that fails inside db.Checkpoint:\n\n")
	fmt.Printf("   Checkpoint -> %v\n", durShort(k.d.Checkpoint()))
	syncs := k.fs.SyncCount(durDBFile)
	fmt.Printf("   Checkpoint -> %v\n", durShort(k.d.Checkpoint()))
	_, ierr := k.d.Begin().Insert(durTable, durRow(999999))
	fmt.Printf("   Insert     -> %v\n", durShort(ierr))
	fmt.Printf("   Commit     -> %v\n", durShort(k.d.Begin().Commit()))
	fmt.Printf("   Close      -> %v\n", durShort(k.d.Close()))
	fmt.Printf("\n   fsyncs tried after the failed one: %d. the database is poisoned: no\n", k.fs.SyncCount(durDBFile)-syncs)
	fmt.Print("   later read, write, Commit, Checkpoint or Close can report success,\n")
	fmt.Print("   and only a reopen gets it back.\n\n")
}

func durBalances(d *db.DB, ids ...int64) ([]int64, int64, error) {
	op, err := d.Begin().Select(durTable, exec.Query{})
	if err != nil {
		return nil, 0, err
	}
	picked, sum := make([]int64, len(ids)), int64(0)
	for op.Next() {
		vals := op.Row().Values
		for i, id := range ids {
			if vals[0].Int() == id {
				picked[i] = vals[2].Int()
			}
		}
		sum += vals[2].Int()
	}
	if err := op.Err(); err != nil {
		return nil, 0, err
	}
	return picked, sum, op.Close()
}

func durVerdict(err error) string {
	if err == nil {
		return "ok"
	}
	return "error"
}

func durHalfTransfer() {
	const rows, to, from, amount = 1000, 0, 999, 300
	fmt.Print("   a whole page of the wrong age is not reported by a checksum. take\n")
	fmt.Printf("   %d accounts, Checkpoint, then move %d from account %d to account %d.\n", rows, amount, from, to)
	fmt.Print("   the two rows sit on two pages, and no index holds a balance. the\n")
	fmt.Print("   next Checkpoint writes those two pages over the old ones, and the\n")
	fmt.Print("   power fails before its first fsync. every page is whole:\n\n")
	fmt.Printf("   page writes on the drive   Open   Check   account %-3d   account %-3d   sum of all balances\n", to, from)
	plans := []struct {
		name string
		keep [2]bool
	}{
		{"none", [2]bool{false, false}},
		{"only the first", [2]bool{true, false}},
		{"only the second", [2]bool{false, true}},
		{"both", [2]bool{true, true}},
	}
	silent := 0
	var whole int64
	for _, plan := range plans {
		k := durBuild(4096, rows, 0)
		tx := k.d.Begin()
		for _, move := range []struct{ id, balance int64 }{{to, to*100 + amount}, {from, from*100 - amount}} {
			n, err := tx.Update(durTable, []exec.Pred{exec.Eq("id", record.IntValue(move.id))}, exec.Set("balance", record.IntValue(move.balance)))
			check(err)
			if n != 1 {
				check(fmt.Errorf("the transfer changed %d rows of account %d", n, move.id))
			}
		}
		check(tx.Commit())
		_, sum, err := durBalances(k.d)
		check(err)
		whole = sum
		gate := k.fs.GateSync(durDBFile)
		done := make(chan error, 1)
		go func() { done <- k.d.Checkpoint() }()
		<-gate.Waiting()
		ops, err := k.fs.Pending(durDBFile)
		check(err)
		if len(ops) != 2 {
			check(fmt.Errorf("the checkpoint of one transfer wrote %d pages, the demo expects 2", len(ops)))
		}
		keep := plan.keep
		k.fs.Crash(faultfs.CrashPlan{Keep: func(name string, op int) bool { return name == durDBFile && keep[op] }})
		gate.Release()
		<-done
		k.d.Close()
		back, oerr := db.OpenWith(durDBFile, k.opts)
		if oerr != nil {
			fmt.Printf("   %-26s %s\n", plan.name, durVerdict(oerr))
			continue
		}
		cerr := back.Check()
		picked, sum, err := durBalances(back, to, from)
		check(err)
		check(back.Close())
		if cerr == nil && sum != whole {
			silent++
		}
		fmt.Printf("   %-26s %-6s %-7s %-13s %-13s %s\n", plan.name, durVerdict(oerr), durVerdict(cerr), commas(picked[0]), commas(picked[1]), commas(sum))
	}
	fmt.Printf("\n   before the transfer and after all of it the balances sum to %s.\n", commas(whole))
	fmt.Printf("   %d of the 4 power cuts left half of the transfer in a file that opens\n", silent)
	fmt.Print("   and passes Check. before the log, the two cuts that kept one page\n")
	fmt.Print("   write did exactly that: money made, or money gone, and nothing could\n")
	fmt.Print("   tell. now the transfer's two changes are in the log before either\n")
	fmt.Print("   page is touched, and restart redoes both from there.\n\n")
}

func durShort(err error) string {
	if err == nil {
		return "nil"
	}
	s := strings.ReplaceAll(err.Error(), "\n", "; ")
	if len(s) > 150 {
		s = s[:147] + "..."
	}
	return s
}

func durCost() {
	fmt.Print("7. WHAT DURABILITY COSTS\n\n")
	fmt.Print("   inserts into one table on a real file, with a Checkpoint (which\n")
	fmt.Print("   writes every changed page and fsyncs the data file and the log)\n")
	fmt.Print("   after every row, every 100 rows, every 10,000 rows:\n\n")
	dir, err := os.MkdirTemp("", "scutedb-cost")
	check(err)
	defer os.RemoveAll(dir)
	fmt.Print("   checkpoint every   rows inserted   checkpoints   total time   per row       rows per second   rows a crash can lose\n")
	for _, c := range []struct{ every, rows int }{{1, 200}, {100, 20000}, {10000, 200000}} {
		d, err := db.CreateWith(filepath.Join(dir, fmt.Sprintf("cost-%d.db", c.every)), db.Options{Frames: 16384})
		check(err)
		_, err = d.CreateTable(durTable, durCols, []string{"id"})
		check(err)
		tx := d.Begin()
		checkpoints := 0
		start := time.Now()
		for i := 0; i < c.rows; i++ {
			_, err := tx.Insert(durTable, durRow(int64(i)))
			check(err)
			if (i+1)%c.every == 0 {
				check(d.Checkpoint())
				checkpoints++
			}
		}
		took := time.Since(start)
		check(d.Close())
		per := took / time.Duration(c.rows)
		label := commas(int64(c.every)) + " rows"
		if c.every == 1 {
			label = "1 row"
		}
		fmt.Printf("   %-18s %-15s %-13d %-12s %-13s %-17s up to %s\n", label, commas(int64(c.rows)), checkpoints,
			took.Round(time.Millisecond), per.Round(100*time.Nanosecond), commas(int64(float64(c.rows)/took.Seconds())), commas(int64(c.every-1)))
	}
	fmt.Print("\n   one fsync costs milliseconds; one insert costs microseconds. a\n")
	fmt.Print("   checkpoint after every row buys zero lost rows at a few dozen rows a\n")
	fmt.Print("   second. batching buys speed with a window of rows a crash can take.\n")
	fmt.Print("   the write-ahead log of 0x14 closes the window without a checkpoint\n")
	fmt.Print("   per row: a Commit is one small sequential log write, and many\n")
	fmt.Print("   commits share one fsync (`make demo-wal` measures it).\n\n")
}
