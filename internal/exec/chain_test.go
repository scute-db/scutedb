package exec

import (
	"errors"
	"math/rand"
	"reflect"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/record"
)

type tapeChild struct {
	names    []string
	rows     []Row
	at       int
	ended    bool
	endErr   error
	closeErr error
	held     int
	nexts    int
	closes   int
}

func newTape(n int) *tapeChild {
	c := &tapeChild{names: []string{"id", "age"}, held: 7}
	for i := 1; i <= n; i++ {
		c.rows = append(c.rows, Row{
			ID:     core.RowID{Page: 3, Slot: uint16(i)},
			Header: heap.TupleHeader{Xmin: uint64(100 + i)},
			Values: []record.Value{iv(int64(i)), iv(int64(10 * i))},
		})
	}
	return c
}

func (c *tapeChild) Columns() []string             { return c.names }
func (c *tapeChild) Buffered() int                 { return c.held }
func (c *tapeChild) explain() (string, []Operator) { return "Tape", nil }

func (c *tapeChild) Next() bool {
	c.nexts++
	if c.at >= len(c.rows) {
		c.ended = true
		return false
	}
	c.at++
	return true
}

func (c *tapeChild) Row() Row {
	if c.at == 0 {
		return Row{}
	}
	return c.rows[c.at-1]
}

func (c *tapeChild) Err() error {
	if c.ended {
		return c.endErr
	}
	return nil
}

func (c *tapeChild) Close() error {
	c.closes++
	return c.closeErr
}

func blankRow(r Row) bool { return reflect.DeepEqual(r, Row{}) }

type tapeWrap struct {
	name string
	wrap func(t testing.TB, child Operator) Operator
}

var tapeFilter = tapeWrap{"Filter", func(t testing.TB, child Operator) Operator {
	t.Helper()
	f, err := NewFilter(child, newWorld(t, 32).t, []Pred{Gte("id", iv(-1<<40))})
	if err != nil {
		t.Fatal(err)
	}
	return f
}}

var tapeProject = tapeWrap{"Project", func(t testing.TB, child Operator) Operator {
	t.Helper()
	p, err := NewProject(child, []string{"id", "age"})
	if err != nil {
		t.Fatal(err)
	}
	return p
}}

var tapeLimit = tapeWrap{"Limit", func(t testing.TB, child Operator) Operator {
	t.Helper()
	l, err := NewLimit(child, 100)
	if err != nil {
		t.Fatal(err)
	}
	return l
}}

func TestFilterProjectAndLimitReportWhatTheirChildHasBuffered(t *testing.T) {
	w := newWorld(t, 32)
	w.fill(t, rand.New(rand.NewSource(41)), 30)
	for _, tw := range []tapeWrap{tapeFilter, tapeProject, tapeLimit} {
		if got := tw.wrap(t, newTape(3)).Buffered(); got != 7 {
			t.Fatalf("%s reports %d buffered entries, its child holds 7", tw.name, got)
		}
		s := NewSeqScan(nil, w.t)
		op := tw.wrap(t, s)
		if !op.Next() {
			t.Fatalf("%s: no first row: %v", tw.name, op.Err())
		}
		if s.Buffered() == 0 || op.Buffered() != s.Buffered() {
			t.Fatalf("%s reports %d buffered entries, its scan holds %d", tw.name, op.Buffered(), s.Buffered())
		}
	}
}

func TestFilterProjectAndLimitShowNoRowOnceTheirChildRunsOut(t *testing.T) {
	for _, tw := range []tapeWrap{tapeFilter, tapeProject, tapeLimit} {
		c := newTape(2)
		op := tw.wrap(t, c)
		for i := 0; i < 2; i++ {
			if !op.Next() || !reflect.DeepEqual(op.Row(), c.rows[i]) {
				t.Fatalf("%s: row %d is %v", tw.name, i, op.Row())
			}
		}
		if op.Next() || op.Err() != nil {
			t.Fatalf("%s: a third row or an error: %v", tw.name, op.Err())
		}
		if !blankRow(op.Row()) {
			t.Fatalf("%s still shows %v after the end", tw.name, op.Row())
		}
	}
}

func TestAFilterOrLimitWhoseChildRanOutStaysFinishedWithoutAskingAgain(t *testing.T) {
	boom := errors.New("child broke")
	for _, tw := range []tapeWrap{tapeFilter, tapeLimit} {
		c := newTape(2)
		c.endErr = boom
		op := tw.wrap(t, c)
		for op.Next() {
		}
		if !errors.Is(op.Err(), boom) || c.nexts != 3 {
			t.Fatalf("%s: error %v after %d child calls", tw.name, op.Err(), c.nexts)
		}
		c.rows = append(c.rows, c.rows...)
		if op.Next() || c.nexts != 3 || !errors.Is(op.Err(), boom) || !blankRow(op.Row()) {
			t.Fatalf("%s: a finished operator asked its child again (%d calls, error %v)", tw.name, c.nexts, op.Err())
		}
	}
}

func TestClosingAFilterOrALimitEndsItAndClosesItsChild(t *testing.T) {
	boom := errors.New("close failed")
	for _, tw := range []tapeWrap{tapeFilter, tapeLimit} {
		c := newTape(5)
		c.closeErr = boom
		op := tw.wrap(t, c)
		if !op.Next() || blankRow(op.Row()) {
			t.Fatalf("%s: no first row", tw.name)
		}
		if err := op.Close(); !errors.Is(err, boom) || c.closes != 1 {
			t.Fatalf("%s: close gave %v after closing its child %d times", tw.name, err, c.closes)
		}
		if !blankRow(op.Row()) {
			t.Fatalf("%s still shows %v after Close", tw.name, op.Row())
		}
		if op.Next() || c.nexts != 1 || !blankRow(op.Row()) {
			t.Fatalf("%s: a closed operator asked its child again (%d calls)", tw.name, c.nexts)
		}
	}
	w := newWorld(t, 32)
	w.fill(t, rand.New(rand.NewSource(42)), 30)
	s := NewSeqScan(nil, w.t)
	f := tapeFilter.wrap(t, s)
	if !f.Next() {
		t.Fatal(f.Err())
	}
	if err := f.Close(); err != nil || s.Next() || s.Buffered() != 0 {
		t.Fatalf("closing a filter left its scan open: %v", err)
	}
}

func TestALimitThatReachesItsCountClosesItsChildOnceAndShowsNoRow(t *testing.T) {
	c := newTape(5)
	l, err := NewLimit(c, 2)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if !l.Next() || !reflect.DeepEqual(l.Row(), c.rows[i]) || c.closes != 0 {
			t.Fatalf("row %d is %v with %d closes", i, l.Row(), c.closes)
		}
	}
	for i := 0; i < 3; i++ {
		if l.Next() || l.Err() != nil {
			t.Fatalf("a row or an error past the limit: %v", l.Err())
		}
		if c.closes != 1 || c.nexts != 2 {
			t.Fatalf("past the limit the child saw %d closes and %d reads", c.closes, c.nexts)
		}
		if !blankRow(l.Row()) {
			t.Fatalf("the limit still shows %v", l.Row())
		}
	}
	w := newWorld(t, 32)
	w.fill(t, rand.New(rand.NewSource(43)), 30)
	s := NewSeqScan(nil, w.t)
	one, _ := NewLimit(s, 1)
	if !one.Next() || one.Next() || one.Err() != nil {
		t.Fatalf("limit 1 over a scan: %v", one.Err())
	}
	if s.Next() {
		t.Fatal("a limit that reached its count left its scan open")
	}
}

func TestALimitReportsTheErrorOfClosingItsChildAtTheLimit(t *testing.T) {
	boom := errors.New("close failed")
	c := newTape(3)
	c.closeErr = boom
	l, _ := NewLimit(c, 1)
	if !l.Next() || l.Err() != nil {
		t.Fatalf("first row: %v", l.Err())
	}
	if l.Next() || !errors.Is(l.Err(), boom) {
		t.Fatalf("the close error was lost: %v", l.Err())
	}
	c.closeErr = nil
	if l.Next() || !errors.Is(l.Err(), boom) {
		t.Fatalf("the close error did not stick: %v", l.Err())
	}
}

func TestProjectKeepsTheRowIDAndTupleHeaderOfEachRow(t *testing.T) {
	c := newTape(3)
	p, err := NewProject(c, []string{"age"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range c.rows {
		if !p.Next() {
			t.Fatal(p.Err())
		}
		got := p.Row()
		if got.ID != want.ID || got.Header != want.Header {
			t.Fatalf("got id %v header %+v, want id %v header %+v", got.ID, got.Header, want.ID, want.Header)
		}
		if len(got.Values) != 1 || rowKey(got.Values) != rowKey(want.Values[1:]) {
			t.Fatalf("got values %v, want %v", got.Values, want.Values[1:])
		}
	}
}

func TestProjectBindsANameToTheFirstMatchingColumn(t *testing.T) {
	c := newTape(1)
	c.names = []string{"age", "AGE"}
	p, err := NewProject(c, []string{"Age"})
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Columns(); len(got) != 1 || got[0] != "age" {
		t.Fatalf("columns %v", got)
	}
	if !p.Next() || rowKey(p.Row().Values) != rowKey(c.rows[0].Values[:1]) {
		t.Fatalf("got %v, want the first column of %v", p.Row().Values, c.rows[0].Values)
	}
}

func TestDrainReturnsTheOperatorErrorAndTheCloseErrorAndClosesIt(t *testing.T) {
	broke, stuck := errors.New("read failed"), errors.New("close failed")
	for _, tc := range []struct {
		name          string
		endErr, close error
	}{
		{"clean", nil, nil},
		{"read error", broke, nil},
		{"close error", nil, stuck},
		{"both", broke, stuck},
	} {
		c := newTape(4)
		c.endErr, c.closeErr = tc.endErr, tc.close
		rows, err := Drain(c)
		if len(rows) != 4 || c.closes != 1 {
			t.Fatalf("%s: %d rows and %d closes", tc.name, len(rows), c.closes)
		}
		if (err == nil) != (tc.endErr == nil && tc.close == nil) {
			t.Fatalf("%s: error %v", tc.name, err)
		}
		if tc.endErr != nil && !errors.Is(err, broke) {
			t.Fatalf("%s: the read error was swallowed: %v", tc.name, err)
		}
		if tc.close != nil && !errors.Is(err, stuck) {
			t.Fatalf("%s: the close error was swallowed: %v", tc.name, err)
		}
	}
	w := newWorld(t, 32)
	w.fill(t, rand.New(rand.NewSource(44)), 30)
	rec := &recorder{fail: broke}
	rows, err := Drain(tapeFilter.wrap(t, NewSeqScan(rec.ctx(), w.t)))
	if len(rows) != 0 || !errors.Is(err, broke) {
		t.Fatalf("draining a refused read gave %d rows and %v", len(rows), err)
	}
}
