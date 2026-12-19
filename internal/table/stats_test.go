package table

import (
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/record"
)

func TestTheCountersMeasurePagesChangedPerLogicalWrite(t *testing.T) {
	sets := [][][]string{nil, {{"email"}}, {{"email"}, {"code"}}, {{"email"}, {"code"}, {"name"}}}
	for k, uniques := range sets {
		w := newWorld(t, 32, uniques...)
		mustInsert(t, w.t, user(1, "a", "a", 1))
		st := w.t.Stats()
		if st.Inserts != 1 || st.HeapPages != 1 || st.IndexPages != uint64(1+k) {
			t.Fatalf("%d secondary indexes, first insert: %+v", k, st)
		}
		if _, err := w.t.Insert(nil, user(1, "b", "b", 2)); err == nil {
			t.Fatal("duplicate accepted")
		}
		if st2 := w.t.Stats(); st2.Duplicates != 1 || st2.HeapPages != st.HeapPages || st2.IndexPages != st.IndexPages {
			t.Fatalf("a refused insert counted page changes: %+v", st2)
		}
		if err := w.t.Update(nil, pk(1), with(user(1, "a", "a", 1), colScore, record.FloatValue(5))); err != nil {
			t.Fatal(err)
		}
		if st3 := w.t.Stats(); st3.HeapPages != 2 || st3.IndexPages != st.IndexPages {
			t.Fatalf("an update of a non-key column: %+v", st3)
		}
		if k > 0 {
			if err := w.t.Update(nil, pk(1), user(1, "z", "a", 1)); err != nil {
				t.Fatal(err)
			}
			if st4 := w.t.Stats(); st4.IndexPages != st.IndexPages+1 {
				t.Fatalf("an update of the email only: %+v", st4)
			}
		}
		if err := w.t.Delete(nil, pk(1)); err != nil {
			t.Fatal(err)
		}
		if st5 := w.t.Stats(); st5.Deletes != 1 {
			t.Fatalf("delete: %+v", st5)
		}
	}
}

func TestBulkInsertWriteAmplificationGrowsWithEveryIndex(t *testing.T) {
	sets := [][][]string{nil, {{"email"}}, {{"email"}, {"code"}}, {{"email"}, {"code"}, {"name"}}}
	var prev float64
	for k, uniques := range sets {
		w := newWorld(t, 64, uniques...)
		const n = 2000
		for i := int64(0); i < n; i++ {
			mustInsert(t, w.t, user(i, fmt.Sprintf("user%05d@example.com", (i*7919)%n), fmt.Sprintf("name%05d", (i*104729)%n), (i*31)%n))
		}
		st := w.t.Stats()
		per := float64(st.HeapPages+st.IndexPages) / n
		if per <= prev {
			t.Fatalf("%d secondary indexes: %.2f pages per insert, not more than %.2f", k, per, prev)
		}
		prev = per
		t.Logf("%d secondary indexes: heap %.2f + index %.3f = %.3f page changes per insert", k,
			float64(st.HeapPages)/n, float64(st.IndexPages)/n, per)
	}
}
