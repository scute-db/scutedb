package recovery_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/db"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/recovery"
)

const (
	bigName  = "big.db"
	bigLimit = 32
)

var bigCols = []catalog.ColumnSpec{
	{Name: "id", Type: record.Int64},
	{Name: "pad", Type: record.Text},
}

func insertBig(t *testing.T, d *db.DB, from, to int64) {
	t.Helper()
	pad := strings.Repeat("p", 2100)
	tx := d.Begin()
	for i := from; i < to; i++ {
		if _, err := tx.Insert("big", []record.Value{record.IntValue(i), record.TextValue(fmt.Sprintf("%d-%s", i, pad))}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit of rows %d to %d: %v", from, to, err)
	}
}

func expectBig(t *testing.T, d *db.DB, rows int64) {
	t.Helper()
	tx := d.Begin()
	for i := int64(0); i < rows; i++ {
		if _, err := tx.Get("big", record.IntValue(i)); err != nil {
			t.Fatalf("committed row %d of %d: %v", i, rows, err)
		}
	}
	if err := d.Check(); err != nil {
		t.Fatalf("check: %v", err)
	}
}

func TestADatabaseThatChangedMorePagesThanOneCheckpointRecordHoldsStillCheckpointsClosesAndReopens(t *testing.T) {
	defer recovery.LowerMaxDPT(bigLimit)()
	fsys := faultfs.New()
	opts := db.Options{Frames: 16, FS: fsys}
	d, err := db.CreateWith(bigName, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateTable("big", bigCols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	const rows = 4 * bigLimit
	insertBig(t, d, 0, rows)
	if dirty := len(d.Pool().DirtyPages()); dirty <= bigLimit {
		t.Fatalf("%d pages changed since the last checkpoint, the test needs more than the %d one CKPT_BEGIN holds", dirty, bigLimit)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after a committed load: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("a second Checkpoint: %v", err)
	}
	insertBig(t, d, rows, 2*rows)
	if err := d.Close(); err != nil {
		t.Fatalf("Close after a committed load: %v", err)
	}
	fsys.Crash(faultfs.KeepAll())
	back, err := db.OpenWith(bigName, opts)
	if err != nil {
		t.Fatalf("the database with %d committed rows does not open again: %v", 2*rows, err)
	}
	expectBig(t, back, 2*rows)
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestADatabaseKilledWithMoreChangedPagesThanOneCheckpointRecordHoldsOpensWithEveryCommittedRow(t *testing.T) {
	defer recovery.LowerMaxDPT(bigLimit)()
	fsys := faultfs.New()
	opts := db.Options{Frames: 16, FS: fsys}
	d, err := db.CreateWith(bigName, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateTable("big", bigCols, []string{"id"}); err != nil {
		t.Fatal(err)
	}
	const rows = 4 * bigLimit
	insertBig(t, d, 0, rows)
	dirty := len(d.Pool().DirtyPages())
	if dirty <= bigLimit {
		t.Fatalf("%d pages changed since the last checkpoint, the test needs more than the %d one CKPT_BEGIN holds", dirty, bigLimit)
	}
	fsys.Crash(faultfs.KeepAll())
	d.Close()
	for round := 0; round < 2; round++ {
		back, err := db.OpenWith(bigName, opts)
		if err != nil {
			t.Fatalf("open %d after a power cut with %d changed pages and %d to a CKPT_BEGIN: %v", round, dirty, bigLimit, err)
		}
		if rep := back.Recovery(); round == 0 && rep.MTRs == 0 {
			t.Fatalf("restart replayed nothing: %+v", rep)
		}
		expectBig(t, back, rows)
		if err := back.Close(); err != nil {
			t.Fatalf("close %d: %v", round, err)
		}
	}
}
