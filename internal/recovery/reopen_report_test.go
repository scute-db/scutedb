package recovery

import (
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestACheckpointReportsOnlyThePagesItWroteItself(t *testing.T) {
	d := faultfs.New()
	s := mustCreate(t, d, 16)
	defer s.Discard()
	steps := []struct {
		name    string
		before  int
		flushed bool
		want    uint64
	}{
		{"the first checkpoint", 3, false, 3},
		{"a checkpoint after an earlier one wrote pages", 2, false, 2},
		{"a checkpoint after the pool already flushed everything", 4, true, 0},
		{"a checkpoint with nothing dirty", 0, false, 0},
	}
	for _, st := range steps {
		for i := 0; i < st.before; i++ {
			newPageWith(t, s, byte(i+1))
		}
		if st.flushed {
			if err := s.Pool.FlushAll(); err != nil {
				t.Fatalf("%s: FlushAll: %v", st.name, err)
			}
		}
		res, err := s.Checkpoint()
		if err != nil {
			t.Fatalf("%s: %v", st.name, err)
		}
		if res.Written != st.want {
			t.Errorf("%s: Written = %d, want %d (the pool has written %d pages in all)", st.name, res.Written, st.want, s.Pool.Stats().Writes)
		}
	}
}

func TestRestartReportsHowManyMiniTransactionsItReadFromTheLog(t *testing.T) {
	for _, n := range []int{0, 1, 5} {
		d := faultfs.New()
		s := mustCreate(t, d, 16)
		for i := 0; i < n; i++ {
			newPageWith(t, s, byte(i+1))
		}
		if err := s.Commit(); err != nil {
			t.Fatal(err)
		}
		s, rep := crashAndOpen(t, d, s, faultfs.KeepNone(), 16)
		if rep.MTRs != n {
			t.Errorf("after %d mini-transactions the report says MTRs = %d", n, rep.MTRs)
		}
		if rep.Records != n+2 {
			t.Errorf("after %d mini-transactions the report says Records = %d, want them and the two checkpoint records", n, rep.Records)
		}
		s.Discard()
	}
}

func TestACkptEndThatNamesNoCkptBeginInTheLogIsIgnored(t *testing.T) {
	for _, off := range []wal.LSN{1, 1 << 30} {
		d := faultfs.New()
		s := mustCreate(t, d, 16)
		id := newPageWith(t, s, 7)
		res, err := s.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		later := newPageWith(t, s, 9)
		appendRaw(t, s, wal.Record{Type: wal.TypeCkptEnd, Payload: EncodeEnd(End{Begin: res.BeginLSN + off})})
		s, rep, err := Open(crashed(d, s), dataName, logName, opts(16))
		if err != nil {
			t.Fatalf("Open after a CKPT_END naming %d = %v, want it ignored", res.BeginLSN+off, err)
		}
		if rep.Checkpoint != res.BeginLSN {
			t.Errorf("restart used the checkpoint at %d, want the last real one at %d", rep.Checkpoint, res.BeginLSN)
		}
		if a, b := firstByte(t, s, id), firstByte(t, s, later); a != 7 || b != 9 {
			t.Errorf("the pages came back holding %d and %d, want 7 and 9", a, b)
		}
		s.Discard()
	}
}

func crashed(d *faultfs.FS, s *Store) *faultfs.FS {
	d.Crash(faultfs.KeepNone())
	s.Discard()
	return d
}
