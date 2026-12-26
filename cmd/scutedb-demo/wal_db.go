package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scute-db/scutedb/internal/db"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
)

const walKillEnv = "SCUTEDB_DEMO_WAL_KILL_CHILD"

const walLooseFrom = int64(9_000_000)

func walWrite(d *db.DB, from, to int64) error {
	tx := d.Begin()
	for i := from; i < to; i++ {
		if _, err := tx.Insert(durTable, durRow(i)); err != nil {
			return err
		}
	}
	return nil
}

func walDB() {
	walSequential()
	walGroupDB()
	walKillNine()
	walPowerDB()
}

func walSequential() {
	fmt.Print("6. THROUGH THE DATABASE: ONE LOG WRITE INSTEAD OF MANY PAGE WRITES\n\n")
	fmt.Print("   200 rows into one table with an index, on a real file. first the\n")
	fmt.Print("   way of 0x13: a Checkpoint after every row writes each changed page\n")
	fmt.Print("   at its own place in the data file. then the way of 0x14: a Commit\n")
	fmt.Print("   after every row appends to the end of the log, and no page moves.\n\n")
	dir, err := os.MkdirTemp("", "scutedb-wal-seq")
	check(err)
	defer os.RemoveAll(dir)
	const rows = 200
	fmt.Print("   after every row   per row      rows per second   page writes   log bytes   log fsyncs\n")
	var per [2]time.Duration
	for i, how := range []string{"Checkpoint", "Commit"} {
		d, err := db.CreateWith(filepath.Join(dir, how+".db"), db.Options{Frames: 4096})
		check(err)
		check(durSchema(d))
		pages, log := d.Pool().Stats().Writes, d.Log().Stats()
		start := time.Now()
		for r := int64(0); r < rows; r++ {
			tx := d.Begin()
			_, err := tx.Insert(durTable, durRow(r))
			check(err)
			if how == "Commit" {
				check(tx.Commit())
			} else {
				check(d.Checkpoint())
			}
		}
		took := time.Since(start)
		per[i] = took / rows
		now := d.Log().Stats()
		fmt.Printf("   %-17s %-12s %-17s %-13d %-11s %d\n", how, per[i].Round(10*time.Microsecond), commas(int64(rows/took.Seconds())),
			d.Pool().Stats().Writes-pages, commas(int64(now.BytesWritten-log.BytesWritten)), now.Fsyncs-log.Fsyncs)
		check(d.Close())
	}
	fmt.Printf("\n   a commit was %.1f times cheaper than a checkpoint here, and it wrote\n", float64(per[0])/float64(per[1]))
	fmt.Print("   no page at all. the pages follow later, at the next checkpoint, each\n")
	fmt.Print("   written once however many rows changed it. the log is the database;\n")
	fmt.Print("   the data file is a copy that is allowed to be behind.\n\n")
}

func walGroupDB() {
	fmt.Print("7. GROUP COMMIT THROUGH THE DATABASE\n\n")
	fmt.Print("   640 rows, each inserted and committed by one of N goroutines, on a\n")
	fmt.Print("   real file. a committer that arrives while an fsync is running waits\n")
	fmt.Print("   for the next one and shares it with everyone else who is waiting.\n\n")
	dir, err := os.MkdirTemp("", "scutedb-wal-group")
	check(err)
	defer os.RemoveAll(dir)
	const total = 640
	fmt.Print("   committers   time per commit   commits per second   commits per fsync\n")
	var first float64
	for _, n := range []int{1, 4, 16, 64} {
		d, err := db.CreateWith(filepath.Join(dir, fmt.Sprintf("group-%d.db", n)), db.Options{Frames: 4096})
		check(err)
		check(durSchema(d))
		before := d.Log().Stats().Fsyncs
		var next atomic.Int64
		var wg sync.WaitGroup
		start := time.Now()
		for g := 0; g < n; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := next.Add(1) - 1
					if i >= total {
						return
					}
					tx := d.Begin()
					_, err := tx.Insert(durTable, durRow(i))
					check(err)
					check(tx.Commit())
				}
			}()
		}
		wg.Wait()
		took := time.Since(start)
		rate := total / took.Seconds()
		if n == 1 {
			first = rate
		}
		fsyncs := d.Log().Stats().Fsyncs - before
		fmt.Printf("   %-12d %-17s %-20s %.2f\n", n, (took / total).Round(10*time.Microsecond), commas(int64(rate)), float64(total)/float64(fsyncs))
		if n == 64 {
			fmt.Printf("\n   64 committers got %.0f times the commits per second of one.\n\n", rate/first)
		}
		check(d.Close())
	}
}

func walKillChild(spec string) {
	var before, after, loose int64
	at := strings.LastIndexByte(spec, ',')
	for i := 0; i < 2 && at > 0; i++ {
		at = strings.LastIndexByte(spec[:at], ',')
	}
	if at <= 0 {
		os.Exit(3)
	}
	if _, err := fmt.Sscanf(spec[at+1:], "%d,%d,%d", &before, &after, &loose); err != nil {
		os.Exit(3)
	}
	out := bufio.NewWriter(os.Stdout)
	say := func(format string, args ...any) {
		fmt.Fprintf(out, format+"\n", args...)
		out.Flush()
	}
	fail := func(err error) {
		if err != nil {
			say("failed %v", err)
			os.Exit(3)
		}
	}
	d, err := db.CreateWith(spec[:at], db.Options{Frames: 4096})
	fail(err)
	fail(durSchema(d))
	fail(durInsert(d, 0, before))
	fail(d.Checkpoint())
	say("checkpointed %d", before)
	fail(durInsert(d, before, before+after))
	say("committed %d", after)
	flushed := d.Log().FlushedLSN()
	fail(walWrite(d, walLooseFrom, walLooseFrom+loose))
	if d.Log().FlushedLSN() != flushed {
		say("forced")
		os.Exit(4)
	}
	seen, _, err := durCount(d)
	fail(err)
	say("sees %d", seen)
	say("ready")
	io.Copy(io.Discard, os.Stdin)
	os.Exit(5)
}

type walKilled struct {
	checkpointed, committed, seen int64
	ready, killed                 bool
}

func walRunChild(path string, before, after, loose int64) walKilled {
	self, err := os.Executable()
	check(err)
	cmd := osexec.Command(self, "wal")
	cmd.Env = append(os.Environ(), fmt.Sprintf("%s=%s,%d,%d,%d", walKillEnv, path, before, after, loose))
	stdin, err := cmd.StdinPipe()
	check(err)
	stdout, err := cmd.StdoutPipe()
	check(err)
	check(cmd.Start())
	var k walKilled
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		line := sc.Text()
		fmt.Sscanf(line, "checkpointed %d", &k.checkpointed)
		fmt.Sscanf(line, "committed %d", &k.committed)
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

func walKillNine() {
	fmt.Print("8. A REAL kill -9 KEEPS EVERY COMMITTED ROW\n\n")
	fmt.Print("   20 child processes. each one inserts rows and calls Checkpoint,\n")
	fmt.Print("   inserts more rows and calls Commit, writes still more rows and does\n")
	fmt.Print("   NOT commit them, reads everything back, says ready and waits. the\n")
	fmt.Print("   parent sends SIGKILL, reopens the two files and counts.\n\n")
	dir, err := os.MkdirTemp("", "scutedb-wal-kill")
	check(err)
	defer os.RemoveAll(dir)
	fmt.Print("   child   checkpointed   committed after   never committed   read back   rows after reopen   log records redone   Check\n")
	const children = 20
	exact := 0
	var redone int
	for i := int64(0); i < children; i++ {
		before, after, loose := 150*i, 100+270*((i*7)%children), 40+13*i
		path := filepath.Join(dir, fmt.Sprintf("kill-%d.db", i))
		k := walRunChild(path, before, after, loose)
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
		rep := d.Recovery()
		check(d.Close())
		if rows == before+after && same && verdict == "ok" && k.seen == before+after+loose {
			exact++
		}
		redone += rep.MTRs
		fmt.Printf("   %-7d %-14d %-17d %-17d %-11d %-19d %-20s %s\n", i+1, k.checkpointed, k.committed, loose, k.seen, rows, commas(int64(rep.MTRs)), verdict)
	}
	fmt.Printf("\n   %d of %d killed databases reopened with exactly their checkpointed and\n", exact, children)
	fmt.Printf("   committed rows, after redoing %s log records in all. before the\n", commas(int64(redone)))
	fmt.Print("   log only the checkpointed rows could come back. the rows that were\n")
	fmt.Print("   never committed are gone: their records were still in the log's\n")
	fmt.Print("   memory buffer, and a buffer dies with its process.\n\n")
}

func walPowerDB() {
	fmt.Print("9. POWER CUTS WITH A POOL THAT WRITES PAGES EARLY\n\n")
	fmt.Print("   an 8-frame pool cannot hold the work, so it writes pages to the\n")
	fmt.Print("   data file long before any checkpoint. before the log, a crash after\n")
	fmt.Print("   such a write left a file that mixed old and new pages. now each\n")
	fmt.Print("   page waits until its log record is on the disk.\n")
	fmt.Print("   300 rows, Checkpoint, more rows, Commit, then the power fails and\n")
	fmt.Print("   keeps a random half of the unsynced page writes, some of them torn:\n\n")
	const cuts = 20
	exact, torn, images := 0, 0, 0
	var early uint64
	for seed := int64(1); seed <= cuts; seed++ {
		k := &durDisk{fs: faultfs.New()}
		k.opts = db.Options{Frames: 8, FS: k.fs}
		d, err := db.CreateWith(durDBFile, k.opts)
		check(err)
		check(durSchema(d))
		check(durInsert(d, 0, 300))
		check(d.Checkpoint())
		clean := d.Pool().Stats().Writes
		after := 200 + 37*seed
		check(durInsert(d, 300, 300+after))
		early += d.Pool().Stats().Writes - clean
		k.d = d
		k.fs.Crash(faultfs.RandomPlan(seed))
		img, _ := k.fs.Durable(durDBFile)
		for at := page.Size; at+page.Size <= len(img); at += page.Size {
			if page.Page(img[at:at+page.Size]).Verify() != nil {
				torn++
			}
		}
		d.Close()
		back, err := db.OpenWith(durDBFile, k.opts)
		check(err)
		rows, same, err := durCount(back)
		check(err)
		if back.Check() == nil && same && rows == 300+after {
			exact++
		}
		images += back.Recovery().Images
		check(back.Close())
	}
	fmt.Printf("   %d of %d reopened with every committed row and passed Check.\n", exact, cuts)
	fmt.Printf("   the pools had written %s pages early; the cuts left %d pages torn\n", commas(int64(early)), torn)
	fmt.Printf("   on the disk, and restart installed %s full-page images over them.\n\n", commas(int64(images)))
}
