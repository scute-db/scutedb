package db

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/record"
)

const killChildEnv = "SCUTEDB_DB_KILL_CHILD"

const killLooseFrom = int64(5_000_000)

const (
	killExitFailed = 3
	killExitStole  = 4
	killExitStdin  = 5
)

type killPlan struct {
	path   string
	before int64
	after  int64
	frames int
	loose  int64
}

func (p killPlan) String() string {
	return fmt.Sprintf("%s,%d,%d,%d,%d", p.path, p.before, p.after, p.frames, p.loose)
}

func parseKillPlan(s string) (killPlan, error) {
	var p killPlan
	at := strings.LastIndexByte(s, ',')
	for i := 0; i < 3 && at >= 0; i++ {
		at = strings.LastIndexByte(s[:at], ',')
	}
	if at < 0 {
		return p, fmt.Errorf("kill plan %q has too few fields", s)
	}
	p.path = s[:at]
	if _, err := fmt.Sscanf(s[at+1:], "%d,%d,%d,%d", &p.before, &p.after, &p.frames, &p.loose); err != nil {
		return p, fmt.Errorf("kill plan %q: %w", s, err)
	}
	return p, nil
}

func killRow(i int64) []record.Value {
	return user(i, fmt.Sprintf("u%d@scute.db", i), fmt.Sprintf("name-%d", i%23), i*7)
}

func killRows(n int64) map[int64][]record.Value {
	out := make(map[int64][]record.Value, n)
	for i := int64(0); i < n; i++ {
		out[i] = killRow(i)
	}
	return out
}

func killLateRows(p killPlan) map[int64][]record.Value {
	out := make(map[int64][]record.Value, p.before/2+p.after+1)
	for i := p.before / 2; i < p.before; i++ {
		row := killRow(i)
		row[2] = tv("changed after the checkpoint")
		out[i] = row
	}
	for i := p.before; i < p.before+p.after; i++ {
		out[i] = killRow(i)
	}
	return out
}

func killSchema(d *DB) error {
	if _, err := d.CreateTable("users", userCols, []string{"id"}); err != nil {
		return err
	}
	if err := d.CreateIndex("users", unique("by_email", "email")); err != nil {
		return err
	}
	return d.CreateIndex("users", catalog.IndexSpec{Name: "by_code", Columns: []string{"code"}, Kind: catalog.BTree})
}

func killInsert(d *DB, from, to int64) error {
	tx := d.Begin()
	for i := from; i < to; i++ {
		if _, err := tx.Insert("users", killRow(i)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func killLateWork(d *DB, p killPlan) (int, error) {
	if err := killInsert(d, p.before, p.before+p.after); err != nil {
		return 0, err
	}
	tx := d.Begin()
	if _, err := tx.Update("users", []exec.Pred{exec.Lt("id", iv(p.before))}, exec.Set("name", tv("changed after the checkpoint"))); err != nil {
		return 0, err
	}
	if _, err := tx.Delete("users", exec.Lt("id", iv(p.before/2))); err != nil {
		return 0, err
	}
	op, err := tx.Select("users", exec.Query{})
	if err != nil {
		return 0, err
	}
	rows, err := exec.Drain(op)
	if err != nil {
		return 0, err
	}
	return len(rows), tx.Commit()
}

func killChild(p killPlan, out io.Writer, stdin io.Reader) int {
	fail := func(err error) int {
		fmt.Fprintln(out, "failed", err)
		return killExitFailed
	}
	d, err := CreateWith(p.path, Options{Frames: p.frames})
	if err != nil {
		return fail(err)
	}
	if err := killSchema(d); err != nil {
		return fail(err)
	}
	if err := killInsert(d, 0, p.before); err != nil {
		return fail(err)
	}
	if err := d.Checkpoint(); err != nil {
		return fail(err)
	}
	clean := d.Pool().Stats()
	fmt.Fprintln(out, "checkpointed", p.before)
	seen, err := killLateWork(d, p)
	if err != nil {
		return fail(err)
	}
	fmt.Fprintln(out, "sees", seen)
	if p.loose > 0 {
		flushed := d.Log().FlushedLSN()
		tx := d.Begin()
		for i := killLooseFrom; i < killLooseFrom+p.loose; i++ {
			if _, err := tx.Insert("users", killRow(i)); err != nil {
				return fail(err)
			}
		}
		if got := d.Log().FlushedLSN(); got != flushed {
			fmt.Fprintf(out, "forced the log from %d to %d with rows that were never committed\n", flushed, got)
			return killExitStole
		}
		fmt.Fprintln(out, "uncommitted", p.loose)
	}
	if now := d.Pool().Stats(); now.Evictions != 0 || now.Writes != clean.Writes {
		fmt.Fprintf(out, "stole %d evictions, %d page writes since the checkpoint\n", now.Evictions, now.Writes-clean.Writes)
	}
	fmt.Fprintln(out, "ready")
	io.Copy(io.Discard, stdin)
	return killExitStdin
}

func TestKillNineChildWritesCheckpointsWritesAgainAndWaitsToBeKilled(t *testing.T) {
	spec := os.Getenv(killChildEnv)
	if spec == "" {
		t.Skip("runs only as the child process of the kill -9 tests")
	}
	p, err := parseKillPlan(spec)
	if err != nil {
		fmt.Println("failed", err)
		os.Exit(killExitFailed)
	}
	os.Exit(killChild(p, os.Stdout, os.Stdin))
}

type killed struct {
	lines    []string
	ready    bool
	signaled bool
	code     int
	stderr   string
}

func (k killed) value(word string) (int64, bool) {
	for _, l := range k.lines {
		var v int64
		if strings.HasPrefix(l, word+" ") {
			if _, err := fmt.Sscanf(l[len(word)+1:], "%d", &v); err == nil {
				return v, true
			}
		}
	}
	return 0, false
}

func runKillChild(t testing.TB, p killPlan) killed {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := osexec.CommandContext(ctx, os.Args[0], "-test.run=^TestKillNineChildWritesCheckpointsWritesAgainAndWaitsToBeKilled$", "-test.count=1")
	cmd.Env = append(os.Environ(), killChildEnv+"="+p.String())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var k killed
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		k.lines = append(k.lines, sc.Text())
		if sc.Text() == "ready" {
			k.ready = true
			break
		}
	}
	if k.ready {
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
	}
	io.Copy(io.Discard, stdout)
	cmd.Wait()
	stdin.Close()
	if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok {
		k.signaled = ws.Signaled() && ws.Signal() == syscall.SIGKILL
	}
	k.code = cmd.ProcessState.ExitCode()
	k.stderr = stderr.String()
	return k
}

func wantRows(t testing.TB, d *DB, want map[int64][]record.Value) {
	t.Helper()
	tb := mustTable(t, d, "users")
	it, err := tb.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.Next() {
		id := it.Row().Values[0].Int()
		w, ok := want[id]
		if !ok {
			t.Fatalf("row %d is in the table, but it is not among the rows that must be there: %s", id, rowText(it.Row().Values))
		}
		if rowText(w) != rowText(it.Row().Values) {
			t.Fatalf("row %d reads %s, want %s", id, rowText(it.Row().Values), rowText(w))
		}
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if n != len(want) {
		t.Fatalf("the table holds %d rows, want %d", n, len(want))
	}
	for _, ix := range tb.Def().Indexes {
		it, err := tb.IndexScan(nil, ix.Name, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		entries := 0
		for it.Next() {
			entries++
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		if entries != len(want) {
			t.Fatalf("index %s holds %d entries, want one for each of the %d rows", ix.Name, entries, len(want))
		}
	}
}

func TestARealKillNineKeepsEveryCommittedRowAndDropsTheRowsThatWereNeverCommitted(t *testing.T) {
	if os.Getenv(killChildEnv) != "" {
		t.Skip("this is the child")
	}
	if testing.Short() {
		t.Skip("starts real child processes")
	}
	plans := []killPlan{
		{before: 0, after: 40},
		{before: 1, after: 300, loose: 25},
		{before: 250, after: 1, loose: 1},
		{before: 600, after: 600},
		{before: 1500, after: 900, loose: 400},
	}
	for run, p := range plans {
		p.path = filepath.Join(t.TempDir(), "kill.db")
		p.frames = 4096
		k := runKillChild(t, p)
		if !k.ready {
			t.Fatalf("run %d: the child never said ready (exit %d): %v\n%s", run, k.code, k.lines, k.stderr)
		}
		if !k.signaled {
			t.Fatalf("run %d: the child was not ended by SIGKILL (exit %d)", run, k.code)
		}
		if n, ok := k.value("checkpointed"); !ok || n != p.before {
			t.Fatalf("run %d: the child reported %d checkpointed rows (%v), want %d", run, n, ok, p.before)
		}
		wantSeen := p.before - p.before/2 + p.after
		if seen, ok := k.value("sees"); !ok || seen != wantSeen {
			t.Fatalf("run %d: before the kill the child read %d rows (%v), want %d: every write had returned nil", run, seen, ok, wantSeen)
		}
		if n, ok := k.value("uncommitted"); (p.loose > 0) != ok || n != p.loose {
			t.Fatalf("run %d: the child reported %d uncommitted rows (%v), want %d", run, n, ok, p.loose)
		}
		d, err := OpenWith(p.path, Options{Frames: 128})
		if err != nil {
			t.Fatalf("run %d: after kill -9 the database does not open: %v", run, err)
		}
		if err := d.Check(); err != nil {
			t.Fatalf("run %d: after kill -9 the database does not check: %v", run, err)
		}
		want := killLateRows(p)
		wantRows(t, d, want)
		rep := d.Recovery()
		if rep.MTRs == 0 {
			t.Fatalf("run %d: the committed rows are back, yet restart replayed no record: %+v", run, rep)
		}
		if err := killInsert(d, killLooseFrom, killLooseFrom+50); err != nil {
			t.Fatalf("run %d: the recovered database refuses new rows: %v", run, err)
		}
		for i := killLooseFrom; i < killLooseFrom+50; i++ {
			want[i] = killRow(i)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		d, err = OpenWith(p.path, Options{Frames: 128})
		if err != nil {
			t.Fatal(err)
		}
		mustCheck(t, d)
		wantRows(t, d, want)
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		t.Logf("run %d: %4d rows checkpointed, then %4d inserted, %4d renamed and %4d deleted and committed, %4d more never committed, kill -9: %4d rows after reopen, redo replayed %d records", run, p.before, p.after, p.before-p.before/2, p.before/2, p.loose, len(want)-50, rep.MTRs)
	}
}

func TestARealKillNineWithAPoolThatWrotePagesEarlyStillKeepsEveryCommittedRow(t *testing.T) {
	if os.Getenv(killChildEnv) != "" {
		t.Skip("this is the child")
	}
	if testing.Short() {
		t.Skip("starts a real child process")
	}
	p := killPlan{path: filepath.Join(t.TempDir(), "steal.db"), before: 400, after: 2500, frames: 12}
	k := runKillChild(t, p)
	if !k.ready || !k.signaled {
		t.Fatalf("the child did not say ready and die by SIGKILL (exit %d): %v\n%s", k.code, k.lines, k.stderr)
	}
	stole := false
	for _, l := range k.lines {
		stole = stole || strings.HasPrefix(l, "stole ")
	}
	if !stole {
		t.Fatalf("a 12-frame pool cannot hold 2,500 new rows without writing pages, yet the child reported no stolen page: %v", k.lines)
	}
	d, err := OpenWith(p.path, Options{Frames: 128})
	if err != nil {
		t.Fatalf("after kill -9 the database does not open: %v", err)
	}
	mustCheck(t, d)
	wantRows(t, d, killLateRows(p))
	if err := d.store.Verify(); err != nil {
		t.Fatalf("after kill -9 and restart a page on the disk fails: %v", err)
	}
	rep := d.Recovery()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s; after kill -9 all %d committed rows are there, redo replayed %d records (%d images, %d diffs)", k.lines[len(k.lines)-2], len(killLateRows(p)), rep.MTRs, rep.Images, rep.Diffs)
}

func TestAKillPlanSurvivesTheTripThroughTheEnvironment(t *testing.T) {
	for _, p := range []killPlan{
		{path: "/tmp/a.db", before: 0, after: 1, frames: 8},
		{path: "/tmp/with,comma/b.db", before: 12, after: 3400, frames: 4096, loose: 77},
	} {
		got, err := parseKillPlan(p.String())
		if err != nil || got != p {
			t.Fatalf("%q parsed as %+v, %v", p.String(), got, err)
		}
	}
	for _, bad := range []string{"", "onlyapath", "a,1,2", "a,1,2,3", "a,x,2,3,4"} {
		if _, err := parseKillPlan(bad); err == nil {
			t.Fatalf("the plan %q was accepted", bad)
		}
	}
}

func TestTheKillChildReportsAFailureInsteadOfSayingReady(t *testing.T) {
	dir := t.TempDir()
	taken := filepath.Join(dir, "taken.db")
	if err := os.WriteFile(taken, []byte("these bytes are not a database"), 0o644); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := killChild(killPlan{path: taken, before: 1, after: 1, frames: 64}, &out, strings.NewReader("")); code != killExitFailed {
		t.Fatalf("a child that cannot create its file exited %d: %s", code, out.String())
	}
	if strings.Contains(out.String(), "ready\n") || !strings.HasPrefix(out.String(), "failed ") {
		t.Fatalf("the child printed %q", out.String())
	}
	out.Reset()
	if code := killChild(killPlan{path: filepath.Join(dir, "ok.db"), before: 30, after: 20, frames: 256}, &out, strings.NewReader("")); code != killExitStdin {
		t.Fatalf("a child whose stdin closed exited %d: %s", code, out.String())
	}
	if want := "checkpointed 30\nsees 35\nready\n"; out.String() != want {
		t.Fatalf("the child printed %q, want %q", out.String(), want)
	}
}
