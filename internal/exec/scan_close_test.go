package exec

import (
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

const scanlifeRows = 24

func scanlifeWorld(t testing.TB) *world {
	t.Helper()
	w := newWorld(t, 32, allSpecs...)
	for i := 0; i < scanlifeRows; i++ {
		row := []record.Value{iv(int64(i)), tv(cities[i%4]), iv(int64(i % 10)), fv(float64(i)), bv(i%2 == 0), tv(fmt.Sprintf("p%d", i))}
		if _, err := w.t.Insert(nil, row); err != nil {
			t.Fatal(err)
		}
		w.model[int64(i)] = row
	}
	return w
}

type scanlifeCase struct {
	name    string
	op      Operator
	peak    peaker
	rows    int
	buffers bool
}

func scanlifeScans(t testing.TB, ctx *Ctx, w *world) []scanlifeCase {
	t.Helper()
	seq := NewSeqScan(ctx, w.t)
	ix, err := NewIndexScan(ctx, w.t, "by_age", Range{})
	if err != nil {
		t.Fatal(err)
	}
	bm, err := NewBitmapAnd(ctx, w.t, []IndexEq{{"bm_city", tv("ams")}})
	if err != nil {
		t.Fatal(err)
	}
	return []scanlifeCase{
		{"seq scan", seq, &seq.scan, scanlifeRows, true},
		{"index scan", ix, &ix.scan, scanlifeRows, true},
		{"bitmap and", bm, &bm.scan, scanlifeRows / 4, false},
	}
}

func scanlifeEmpty(r Row) bool {
	return r.ID == (core.RowID{}) && r.Values == nil
}

func TestAScanReportsTheEntriesItStillHoldsAndNoneOnceItIsExhausted(t *testing.T) {
	w := scanlifeWorld(t)
	for _, c := range scanlifeScans(t, nil, w) {
		if !c.buffers {
			continue
		}
		seen := 0
		for c.op.Next() {
			seen++
			b := c.op.Buffered()
			if b < 0 || b > c.rows-seen {
				t.Fatalf("%s: %d entries buffered after row %d of %d", c.name, b, seen, c.rows)
			}
			if seen == 1 && b == 0 {
				t.Fatalf("%s: the first row of a full page left nothing buffered", c.name)
			}
		}
		if err := c.op.Err(); err != nil || seen != c.rows {
			t.Fatalf("%s: %d rows, want %d: %v", c.name, seen, c.rows, err)
		}
		if b := c.op.Buffered(); b != 0 {
			t.Fatalf("%s: %d entries buffered after the last row", c.name, b)
		}
	}
}

func TestAnExhaustedScanHandsBackAnEmptyRow(t *testing.T) {
	w := scanlifeWorld(t)
	for _, c := range scanlifeScans(t, nil, w) {
		seen := 0
		for c.op.Next() {
			seen++
			if scanlifeEmpty(c.op.Row()) {
				t.Fatalf("%s: row %d is empty", c.name, seen)
			}
		}
		if err := c.op.Err(); err != nil || seen != c.rows {
			t.Fatalf("%s: %d rows, want %d: %v", c.name, seen, c.rows, err)
		}
		if r := c.op.Row(); !scanlifeEmpty(r) {
			t.Fatalf("%s: the row after the end is %v", c.name, r.Values)
		}
		if err := c.op.Close(); err != nil {
			t.Fatalf("%s: close after the end: %v", c.name, err)
		}
		if c.op.Next() || !scanlifeEmpty(c.op.Row()) || c.op.Err() != nil {
			t.Fatalf("%s: a finished scan came back to life: %v", c.name, c.op.Err())
		}
	}
}

func TestClosingAScanMidStreamDropsItsRowAndItsBufferedPage(t *testing.T) {
	w := scanlifeWorld(t)
	for _, c := range scanlifeScans(t, nil, w) {
		if !c.op.Next() || scanlifeEmpty(c.op.Row()) {
			t.Fatalf("%s: no first row: %v", c.name, c.op.Err())
		}
		if c.buffers && c.op.Buffered() == 0 {
			t.Fatalf("%s: nothing buffered after the first row", c.name)
		}
		if err := c.op.Close(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if r := c.op.Row(); !scanlifeEmpty(r) {
			t.Fatalf("%s: a closed scan still holds the row %v", c.name, r.Values)
		}
		if b := c.op.Buffered(); b != 0 {
			t.Fatalf("%s: a closed scan still buffers %d entries", c.name, b)
		}
		if c.op.Next() || c.op.Err() != nil {
			t.Fatalf("%s: a closed scan returned a row or an error: %v", c.name, c.op.Err())
		}
		if err := c.op.Close(); err != nil {
			t.Fatalf("%s: second close: %v", c.name, err)
		}
	}
}

func TestAScanThatFailsMidStreamReleasesItsRowAndItsBufferedPage(t *testing.T) {
	w := scanlifeWorld(t)
	open := scanlifeScans(t, nil, w)
	for _, c := range open {
		if !c.op.Next() {
			t.Fatalf("%s: no first row: %v", c.name, c.op.Err())
		}
		if c.buffers && c.op.Buffered() == 0 {
			t.Fatalf("%s: nothing buffered after the first row", c.name)
		}
	}
	if err := w.t.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range open {
		if c.op.Next() || !errors.Is(c.op.Err(), table.ErrClosed) {
			t.Fatalf("%s: after the table closed: %v", c.name, c.op.Err())
		}
		if r := c.op.Row(); !scanlifeEmpty(r) {
			t.Fatalf("%s: a failed scan still holds the row %v", c.name, r.Values)
		}
		if b := c.op.Buffered(); b != 0 {
			t.Fatalf("%s: a failed scan still buffers %d entries", c.name, b)
		}
		if err := c.op.Close(); err != nil {
			t.Fatalf("%s: close after the failure: %v", c.name, err)
		}
		if !errors.Is(c.op.Err(), table.ErrClosed) {
			t.Fatalf("%s: close wiped the error: %v", c.name, c.op.Err())
		}
	}
}

func TestTheBufferPeakIsTheSameWhetherOrNotRowsAreHidden(t *testing.T) {
	w := scanlifeWorld(t)
	plain := scanlifeScans(t, nil, w)
	rec := &recorder{hide: func(core.RowID) bool { return true }}
	hidden := scanlifeScans(t, rec.ctx(), w)
	for i, c := range plain {
		if !c.buffers {
			continue
		}
		if got := len(drain(t, c.op)); got != c.rows {
			t.Fatalf("%s: %d rows, want %d", c.name, got, c.rows)
		}
		want := c.peak.Peak()
		if want < 1 || want > c.rows {
			t.Fatalf("%s: peak buffer %d over %d rows", c.name, want, c.rows)
		}
		h := hidden[i]
		if got := len(drain(t, h.op)); got != 0 {
			t.Fatalf("%s: %d hidden rows came back", h.name, got)
		}
		if got := h.peak.Peak(); got != want {
			t.Fatalf("%s: peak buffer %d with every row hidden, %d with none hidden", h.name, got, want)
		}
	}
	if len(rec.seen) != scanlifeRows {
		t.Fatalf("the hook saw %d rows, want %d", len(rec.seen), scanlifeRows)
	}
}
