package db

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/catalog"
	"github.com/scute-db/scutedb/internal/exec"
	"github.com/scute-db/scutedb/internal/record"
)

func iv(v int64) record.Value  { return record.IntValue(v) }
func tv(s string) record.Value { return record.TextValue(s) }

func txWorld(t testing.TB) (*env, *DB) {
	t.Helper()
	e := newEnv(t, 64)
	d := e.create(t)
	mustCreate(t, d, "users")
	for _, s := range []catalog.IndexSpec{
		unique("by_email", "email"),
		{Name: "by_code", Columns: []string{"code"}, Kind: catalog.BTree},
		{Name: "bm_name", Columns: []string{"name"}, Kind: catalog.Bitmap},
	} {
		if err := d.CreateIndex("users", s); err != nil {
			t.Fatal(err)
		}
	}
	return e, d
}

func selectAll(t testing.TB, tx *Tx, q exec.Query) []string {
	t.Helper()
	op, err := tx.Select("users", q)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := exec.Drain(op)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = rowText(r.Values)
	}
	sort.Strings(out)
	return out
}

func TestATransactionInsertsReadsUpdatesAndDeletesThroughThePlanner(t *testing.T) {
	e, d := txWorld(t)
	tx := d.Begin()
	for i := int64(0); i < 300; i++ {
		if _, err := tx.Insert("users", user(i, fmt.Sprintf("u%d@x.io", i), fmt.Sprintf("n%d", i%5), i%17)); err != nil {
			t.Fatal(err)
		}
	}
	r, err := tx.Get("users", iv(42))
	if err != nil || r.Values[1].Text() != "u42@x.io" {
		t.Fatalf("get: %v %v", r.Values, err)
	}
	plan, err := tx.Explain("users", exec.Query{Where: []exec.Pred{exec.Eq("email", tv("u7@x.io"))}, Columns: []string{"id"}})
	if err != nil || plan != "Project (id)\n  -> IndexScan users using by_email (email = \"u7@x.io\")\n" {
		t.Fatalf("explain:\n%s%v", plan, err)
	}
	if got := selectAll(t, tx, exec.Query{Where: []exec.Pred{exec.Eq("code", iv(3)), exec.Gte("id", iv(100))}}); len(got) != 12 {
		t.Fatalf("code = 3 AND id >= 100: %d rows", len(got))
	}
	n, err := tx.Update("users", []exec.Pred{exec.Eq("name", tv("n2")), exec.Lt("code", iv(5))}, exec.Set("code", iv(99)), exec.Set("name", tv("moved")))
	if err != nil || n != 18 {
		t.Fatalf("update: %d %v", n, err)
	}
	if got := selectAll(t, tx, exec.Query{Where: []exec.Pred{exec.Eq("name", tv("moved")), exec.Eq("code", iv(99))}}); len(got) != 18 {
		t.Fatalf("after update: %d rows", len(got))
	}
	n, err = tx.Delete("users", exec.Gte("code", iv(16)))
	if err != nil || n != 35 {
		t.Fatalf("delete: %d %v", n, err)
	}
	mustCheck(t, d)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	before := state(t, d)
	d = e.reopen(t, d)
	defer d.Close()
	if after := state(t, d); after != before {
		t.Fatal("a reopened database differs")
	}
	mustCheck(t, d)
	if got := selectAll(t, d.Begin(), exec.Query{}); len(got) != 265 {
		t.Fatalf("%d rows after reopen", len(got))
	}
}

func TestCommitIsANoOpOnceAndAbortIsNotSupportedYet(t *testing.T) {
	_, d := txWorld(t)
	defer d.Close()
	tx := d.Begin()
	if _, err := tx.Insert("users", user(1, "a", "b", 2)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Abort(); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("abort: %v", err)
	}
	if _, err := tx.Get("users", iv(1)); err != nil {
		t.Fatalf("a refused abort leaves the transaction open and the row in place: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
	if err := tx.Abort(); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
	if _, err := tx.Insert("users", user(2, "c", "d", 3)); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
	if _, err := tx.Get("users", iv(1)); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
	if _, err := tx.Select("users", exec.Query{}); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
	if _, err := tx.Explain("users", exec.Query{}); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
	if _, err := tx.Update("users", nil, exec.Set("code", iv(1))); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
	if _, err := tx.Delete("users"); !errors.Is(err, ErrTxDone) {
		t.Fatal(err)
	}
}

func TestTransactionCallsReportUnknownTablesBadQueriesAndAClosedDatabase(t *testing.T) {
	_, d := txWorld(t)
	tx := d.Begin()
	if _, err := tx.Insert("nope", user(1, "a", "b", 2)); !errors.Is(err, catalog.ErrNoTable) {
		t.Fatalf("insert: %v", err)
	}
	if _, err := tx.Get("nope", iv(1)); !errors.Is(err, catalog.ErrNoTable) {
		t.Fatal(err)
	}
	if _, err := tx.Select("nope", exec.Query{}); !errors.Is(err, catalog.ErrNoTable) {
		t.Fatal(err)
	}
	if _, err := tx.Explain("nope", exec.Query{}); !errors.Is(err, catalog.ErrNoTable) {
		t.Fatal(err)
	}
	if _, err := tx.Update("nope", nil, exec.Set("code", iv(1))); !errors.Is(err, catalog.ErrNoTable) {
		t.Fatal(err)
	}
	if _, err := tx.Delete("nope"); !errors.Is(err, catalog.ErrNoTable) {
		t.Fatal(err)
	}
	if _, err := tx.Explain("users", exec.Query{Where: []exec.Pred{exec.Eq("zz", iv(1))}}); !errors.Is(err, exec.ErrNoColumn) {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Get("users", iv(1)); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if _, err := d.Begin().Select("users", exec.Query{}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestATransactionPassesItsHooksToEveryRead(t *testing.T) {
	_, d := txWorld(t)
	defer d.Close()
	tx := d.Begin()
	var reads []string
	tx.ctx.OnRead = func(tbl, index string, lo, hi []byte) error {
		reads = append(reads, tbl+"."+index)
		return nil
	}
	if _, err := tx.Insert("users", user(1, "a", "b", 2)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Get("users", iv(1)); err != nil {
		t.Fatal(err)
	}
	selectAll(t, tx, exec.Query{Where: []exec.Pred{exec.Eq("email", tv("a"))}})
	selectAll(t, tx, exec.Query{})
	if _, err := tx.Update("users", []exec.Pred{exec.Eq("code", iv(2))}, exec.Set("code", iv(3))); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Delete("users", exec.Eq("name", tv("b"))); err != nil {
		t.Fatal(err)
	}
	pkey := mustTable(t, d, "users").Def().Primary().Name
	want := "users." + pkey + " users.by_email users. users.by_code users.bm_name"
	if got := strings.Join(reads, " "); got != want {
		t.Fatalf("reads %q, want %q", got, want)
	}
}

func TestRandomTransactionsAgreeWithAModelAcrossReopens(t *testing.T) {
	e, d := txWorld(t)
	r := rand.New(rand.NewSource(71))
	model := map[int64][]record.Value{}
	steps := 300
	if testing.Short() {
		steps = 100
	}
	cond := func() []exec.Pred {
		switch r.Intn(4) {
		case 0:
			return []exec.Pred{exec.Eq("name", tv(fmt.Sprintf("n%d", r.Intn(6))))}
		case 1:
			return []exec.Pred{exec.Gte("code", iv(int64(r.Intn(20)))), exec.Lt("code", iv(int64(r.Intn(20))))}
		case 2:
			return []exec.Pred{exec.Eq("name", tv(fmt.Sprintf("n%d", r.Intn(6)))), exec.Lte("id", iv(int64(r.Intn(400))))}
		}
		return []exec.Pred{exec.Gt("id", iv(int64(r.Intn(400))))}
	}
	holds := func(row []record.Value, preds []exec.Pred) bool {
		for _, p := range preds {
			c := map[string]int{"id": 0, "email": 1, "name": 2, "code": 3}[p.Column]
			if !p.Holds(row[c]) {
				return false
			}
		}
		return true
	}
	next := int64(0)
	for step := 0; step < steps; step++ {
		tx := d.Begin()
		for k := 0; k < 1+r.Intn(4); k++ {
			switch r.Intn(5) {
			case 0, 1:
				next++
				row := user(next, fmt.Sprintf("e%d", next), fmt.Sprintf("n%d", r.Intn(6)), int64(r.Intn(20)))
				if _, err := tx.Insert("users", row); err != nil {
					t.Fatal(err)
				}
				model[next] = row
			case 2:
				where := cond()
				code := iv(int64(r.Intn(20)))
				n, err := tx.Update("users", where, exec.Set("code", code))
				want := 0
				for id, row := range model {
					if holds(row, where) {
						row = append([]record.Value(nil), row...)
						row[3] = code
						model[id] = row
						want++
					}
				}
				if err != nil || n != want {
					t.Fatalf("step %d update: %d of %d, %v", step, n, want, err)
				}
			case 3:
				where := cond()
				n, err := tx.Delete("users", where...)
				want := 0
				for id, row := range model {
					if holds(row, where) {
						delete(model, id)
						want++
					}
				}
				if err != nil || n != want {
					t.Fatalf("step %d delete: %d of %d, %v", step, n, want, err)
				}
			default:
				where := cond()
				got := selectAll(t, tx, exec.Query{Where: where})
				var want []string
				for _, row := range model {
					if holds(row, where) {
						want = append(want, rowText(row))
					}
				}
				sort.Strings(want)
				if strings.Join(got, "\n") != strings.Join(want, "\n") {
					t.Fatalf("step %d select: %d rows, want %d", step, len(got), len(want))
				}
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if step%25 == 24 {
			mustCheck(t, d)
			d = e.reopen(t, d)
		}
	}
	mustCheck(t, d)
	if got := selectAll(t, d.Begin(), exec.Query{}); len(got) != len(model) {
		t.Fatalf("%d rows, model %d", len(got), len(model))
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}
