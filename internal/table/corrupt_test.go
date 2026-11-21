package table

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/record"
)

func damaged(t *testing.T) (*world, *index, map[int64]core.RowID) {
	t.Helper()
	w := newWorld(t, 32, []string{"email"})
	rids := map[int64]core.RowID{}
	for i := int64(1); i <= 40; i++ {
		rids[i] = mustInsert(t, w.t, user(i, fmt.Sprintf("e%02d", i), "n", i))
	}
	ix, err := w.t.find("u1")
	if err != nil {
		t.Fatal(err)
	}
	return w, ix, rids
}

func emailKey(t *testing.T, ix *index, s string) []byte {
	t.Helper()
	k, err := ix.encode([]record.Value{tv(s)})
	if err != nil {
		t.Fatal(err)
	}
	return k.prefix
}

func mustFail(t *testing.T, what string, err error, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("%s: got %v, want %v", what, err, want)
	}
}

func TestCheckFindsAnIndexEntryThatIsMissing(t *testing.T) {
	w, ix, rids := damaged(t)
	if ok, err := ix.tree.Delete(entry(emailKey(t, ix, "e07"), rids[7])); !ok || err != nil {
		t.Fatal(ok, err)
	}
	_, err := w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
	mustFail(t, "update of the damaged row", w.t.Update(nil, pk(7), user(7, "new", "n", 7)), ErrInconsistent)
	mustFail(t, "delete of the damaged row", w.t.Delete(nil, pk(7)), ErrInconsistent)
	got, err := w.t.Get(nil, pk(7))
	if err != nil || got.Values[colEmail].Text() != "e07" {
		t.Fatalf("a refused update changed the row: %v %v", got.Values, err)
	}
	if _, err := w.t.GetBy(nil, "u2", nil); !errors.Is(err, ErrNoIndex) {
		t.Fatal(err)
	}
}

func TestCheckFindsAnEntryWhoseRowIsGone(t *testing.T) {
	w, ix, rids := damaged(t)
	dead := core.RowID{Page: rids[1].Page, Slot: 999}
	if err := ix.tree.Put(entry(emailKey(t, ix, "zz"), dead), dead); err != nil {
		t.Fatal(err)
	}
	_, err := w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
	_, err = w.t.GetBy(nil, "u1", key(tv("zz")))
	mustFail(t, "lookup", err, ErrInconsistent)
	_, err = w.t.Insert(nil, user(100, "zz", "n", 100))
	mustFail(t, "insert over the stale entry", err, ErrDuplicate)
	rows := collect(t)(w.t.IndexScan(nil, "u1", nil, nil))
	if len(rows) != 40 {
		t.Fatalf("an index scan returned %d rows; it must skip entries whose row is gone", len(rows))
	}
}

func TestCheckFindsAnEntryWithTheWrongKey(t *testing.T) {
	w, ix, rids := damaged(t)
	if err := ix.tree.Put(entry(emailKey(t, ix, "e05x"), rids[5]), rids[5]); err != nil {
		t.Fatal(err)
	}
	_, err := w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
	_, err = w.t.GetBy(nil, "u1", key(tv("e05x")))
	mustFail(t, "lookup", err, ErrInconsistent)
	rows := collect(t)(w.t.IndexScan(nil, "u1", nil, nil))
	if len(rows) != 40 {
		t.Fatalf("an index scan returned %d rows; it must skip an entry whose row has another key", len(rows))
	}
}

func TestCheckFindsAnEntryWhoseRowIDSuffixDisagrees(t *testing.T) {
	w, ix, rids := damaged(t)
	if err := ix.tree.Put(entry(emailKey(t, ix, "e06"), rids[6]), rids[8]); err != nil {
		t.Fatal(err)
	}
	_, err := w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
	it, err := w.t.IndexScan(nil, "u1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for it.Next() {
	}
	mustFail(t, "scan", it.Err(), ErrInconsistent)
}

func TestCheckFindsAnEntryTooShortToHoldARowID(t *testing.T) {
	w, ix, rids := damaged(t)
	if err := ix.tree.Put([]byte{0x01, 0x02}, rids[2]); err != nil {
		t.Fatal(err)
	}
	_, err := w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
}

func TestTheProbeRejectsAnEntryLongerThanItsKey(t *testing.T) {
	w := newWorld(t, 32)
	mustInsert(t, w.t, user(1, "a", "a", 1))
	p := w.t.primary()
	k, err := p.encode(pk(5))
	if err != nil {
		t.Fatal(err)
	}
	bogus := append(append([]byte(nil), k.prefix...), 0, 0, 0, 0, 0, 0, 7)
	if err := p.tree.Put(bogus, core.RowID{Page: 1, Slot: 7}); err != nil {
		t.Fatal(err)
	}
	_, err = w.t.Get(nil, pk(5))
	mustFail(t, "Get", err, ErrInconsistent)
	_, err = w.t.Insert(nil, user(5, "b", "b", 5))
	mustFail(t, "Insert", err, ErrInconsistent)
}

func TestCheckFindsTwoRowsSharingAUniqueKey(t *testing.T) {
	w, _, _ := damaged(t)
	row := user(50, "e09", "n", 50)
	rec, err := record.Encode(w.t.def.Current(), row)
	if err != nil {
		t.Fatal(err)
	}
	rid, err := w.t.heap.Insert(rec)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := keysOf(w.t.indexes, row)
	if err != nil {
		t.Fatal(err)
	}
	for i, x := range w.t.indexes {
		if err := x.tree.Put(entry(keys[i].prefix, rid), rid); err != nil {
			t.Fatal(err)
		}
	}
	_, err = w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
}

func TestCheckFindsAHeapRowWithNoEntries(t *testing.T) {
	w, _, _ := damaged(t)
	rec, err := record.Encode(w.t.def.Current(), user(60, "e60", "n", 60))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.heap.Insert(rec); err != nil {
		t.Fatal(err)
	}
	_, err = w.t.Check()
	mustFail(t, "check", err, ErrInconsistent)
}

func TestRowsThatDoNotDecodeAreReportedNotReturned(t *testing.T) {
	w, _, _ := damaged(t)
	rid, err := w.t.heap.Insert([]byte{0, 9, 0, 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = w.t.Check()
	mustFail(t, "check", err, record.ErrUnknownVersion)
	it, err := w.t.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	for it.Next() {
	}
	mustFail(t, "scan", it.Err(), record.ErrUnknownVersion)
	p := w.t.primary()
	k, _ := p.encode(pk(70))
	if err := p.tree.Put(entry(k.prefix, rid), rid); err != nil {
		t.Fatal(err)
	}
	_, err = w.t.Get(nil, pk(70))
	mustFail(t, "Get", err, record.ErrUnknownVersion)
	it, err = w.t.IndexScan(nil, "primary", key(iv(70)), nil)
	if err != nil {
		t.Fatal(err)
	}
	for it.Next() {
	}
	mustFail(t, "index scan", it.Err(), record.ErrUnknownVersion)
	if _, err := w.t.AddIndex(nil, indexDef(t, w.t, "by_code", true, 1, "code")); !errors.Is(err, record.ErrUnknownVersion) {
		t.Fatalf("backfill over a bad row: %v", err)
	}
}

func TestADamagedTreePageIsReportedByPagesAndByDrop(t *testing.T) {
	w, ix, _ := damaged(t)
	f, err := w.pool.Fetch(ix.def.Root)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	f.Page()[4] = 99
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Pages(); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("Pages: %v", err)
	}
	if _, err := w.t.Check(); err == nil {
		t.Fatal("check passed a damaged tree")
	}
	if err := w.t.DropIndex(nil, "u1"); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("DropIndex: %v", err)
	}
	if err := w.t.Drop(); err != nil {
		t.Fatalf("Drop after the damaged index left: %v", err)
	}
}

func TestADamagedHeapPageIsReportedByPagesAndCheck(t *testing.T) {
	w, _, rids := damaged(t)
	f, err := w.pool.Fetch(rids[1].Page)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	f.Page()[4] = 99
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	if _, err := w.t.Pages(); err == nil {
		t.Fatal("Pages passed a damaged heap")
	}
	if _, err := w.t.Check(); err == nil {
		t.Fatal("check passed a damaged heap")
	}
	if err := w.t.Drop(); err == nil {
		t.Fatal("Drop could list a damaged heap")
	}
}

func TestCyclesInTheHeapChainOrInTheTreeAreReported(t *testing.T) {
	w := newWorld(t, 32)
	for i := int64(1); i <= 300; i++ {
		mustInsert(t, w.t, user(i, "e", "n", i))
	}
	pages, err := heapPages(w.t.heap)
	if err != nil || len(pages) < 2 {
		t.Fatal(pages, err)
	}
	p := w.t.primary()
	trees, err := treePages(w.pool, p.def.Root)
	if err != nil || len(trees) < 3 {
		t.Fatal(trees, err)
	}
	f, err := w.pool.Fetch(p.def.Root)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	n, err := nodepage.Load(f.Page())
	if err != nil {
		t.Fatal(err)
	}
	if err := n.SetChild(1, n.Child(0)); err != nil {
		t.Fatal(err)
	}
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	if _, err := treePages(w.pool, p.def.Root); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("a child listed twice: %v", err)
	}
	last := pages[len(pages)-1]
	f, err = w.pool.Fetch(last)
	if err != nil {
		t.Fatal(err)
	}
	w.pool.WLatch(f)
	binary.BigEndian.PutUint32(f.Page()[page.HeaderSize:], uint32(pages[0]))
	w.pool.WUnlatch(f)
	if err := w.pool.Unpin(f, true); err != nil {
		t.Fatal(err)
	}
	if _, err := heapPages(w.t.heap); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("a heap chain that loops: %v", err)
	}
}
