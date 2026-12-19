package db

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/faultfs"
)

func poolFactsOfAKillPlan(p killPlan) (evictions, written uint64, err error) {
	d, err := CreateWith(diskName, newDisk(p.frames).opts)
	if err != nil {
		return 0, 0, err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	if err := killSchema(d); err != nil {
		return 0, 0, err
	}
	if err := killInsert(d, 0, p.before); err != nil {
		return 0, 0, err
	}
	if err := d.Checkpoint(); err != nil {
		return 0, 0, err
	}
	clean := d.Pool().Stats().Writes
	if _, err := killLateWork(d, p); err != nil {
		return 0, 0, err
	}
	now := d.Pool().Stats()
	return now.Evictions, now.Writes - clean, nil
}

func TestTheKillChildRefusesToSayReadyWhenItsPoolEvictedPagesEvenIfNoneWasWrittenSinceTheCheckpoint(t *testing.T) {
	p := killPlan{before: 30, after: 20}
	var evictions uint64
	for frames := 2; frames <= 32 && p.frames == 0; frames++ {
		probe := p
		probe.frames = frames
		ev, written, err := poolFactsOfAKillPlan(probe)
		if err == nil && ev != 0 && written == 0 {
			p.frames, evictions = frames, ev
		}
	}
	if p.frames == 0 {
		t.Fatal("no pool of 2 to 32 frames evicts a page and still writes none after the checkpoint, so this case needs a new plan")
	}
	p.path = filepath.Join(t.TempDir(), "evicted.db")
	var out bytes.Buffer
	code := killChild(p, &out, strings.NewReader(""))
	if code != killExitStole {
		t.Fatalf("a %d-frame pool evicted %d pages, yet the child exited %d, want %d: %s", p.frames, evictions, code, killExitStole, out.String())
	}
	want := fmt.Sprintf("checkpointed 30\nsees 35\nstole %d evictions, 0 page writes since the checkpoint\n", evictions)
	if out.String() != want {
		t.Fatalf("with %d frames the child printed %q, want %q", p.frames, out.String(), want)
	}
	t.Logf("%d frames: %d evictions, 0 page writes after the checkpoint, the child refused to say ready", p.frames, evictions)
}

func TestTheLateWorkRenamesEveryCheckpointedRowItKeepsAndAPowerCutBringsTheOldNamesBack(t *testing.T) {
	const before, after = 120, 80
	const lateName = "changed after the checkpoint"
	renamed := []exec.Pred{exec.Eq("name", tv(lateName))}
	k := newDisk(2048)
	d := k.seeded(t, before)
	if got := selectAll(t, d.Begin(), exec.Query{Where: renamed}); len(got) != 0 {
		t.Fatalf("%d rows already carry the late name at the checkpoint: %v", len(got), got)
	}
	clean := d.Pool().Stats().Writes
	seen, err := killLateWork(d, killPlan{before: before, after: after})
	if err != nil {
		t.Fatal(err)
	}
	if want := before - before/2 + after; seen != want {
		t.Fatalf("the late work read %d rows back, want %d", seen, want)
	}
	if stole(d, clean) {
		t.Fatal("a 2048-frame pool wrote pages between checkpoints")
	}
	var wantRenamed, wantAll []string
	for i := int64(before / 2); i < before; i++ {
		row := killRow(i)
		row[2] = tv(lateName)
		wantRenamed = append(wantRenamed, rowText(row))
	}
	wantAll = append(wantAll, wantRenamed...)
	for i := int64(before); i < before+after; i++ {
		wantAll = append(wantAll, rowText(killRow(i)))
	}
	sort.Strings(wantRenamed)
	sort.Strings(wantAll)
	if got := selectAll(t, d.Begin(), exec.Query{Where: renamed}); strings.Join(got, "\n") != strings.Join(wantRenamed, "\n") {
		t.Fatalf("after the late work %d rows carry the late name, want the %d checkpointed rows it did not delete:\n%s", len(got), len(wantRenamed), strings.Join(got, "\n"))
	}
	if got := selectAll(t, d.Begin(), exec.Query{}); strings.Join(got, "\n") != strings.Join(wantAll, "\n") {
		t.Fatalf("after the late work the table reads\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantAll, "\n"))
	}
	k.fs.Crash(faultfs.KeepNone())
	back := k.open(t)
	mustCheck(t, back)
	if got := selectAll(t, back.Begin(), exec.Query{Where: renamed}); len(got) != 0 {
		t.Fatalf("after the power cut %d rows still carry a name that was never checkpointed: %v", len(got), got)
	}
	wantRows(t, back, killRows(before))
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAKillPlanWithAnEmptyPathSurvivesTheTripThroughTheEnvironment(t *testing.T) {
	for _, p := range []killPlan{
		{},
		{before: 1, after: 2, frames: 3},
		{path: ",", before: 4, after: 5, frames: 6},
	} {
		got, err := parseKillPlan(p.String())
		if err != nil || got != p {
			t.Fatalf("%q parsed as %+v, %v, want %+v", p.String(), got, err, p)
		}
	}
	if got, err := parseKillPlan("1,2,3"); err == nil {
		t.Fatalf("three numbers with no path field were accepted as %+v", got)
	}
}
