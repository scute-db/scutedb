package wal

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func FuzzOpenNeverPanicsAndWhatItKeepsReadsBackIdentically(f *testing.F) {
	rng := rand.New(rand.NewSource(3))
	good := chain(rec(1, 1, "alpha"), rec(2, 1, ""), randomRecord(rng, 700), rec(3, 2, "omega"))
	file := buildLog(good)
	f.Add([]byte{})
	f.Add(encodeHeader())
	f.Add(encodeHeader()[:20])
	f.Add(file)
	f.Add(file[:len(file)-3])
	f.Add(append(append([]byte(nil), file...), make([]byte, 64)...))
	f.Add(flip(file, int(good[1].lsn)+offCRC))
	f.Add(flip(file, int(good[2].lsn)+offPrev+7))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4*MaxRecordSize {
			return
		}
		d := faultfs.New()
		writeRaw(t, d, data)
		l, err := Open(d, logName)
		if err != nil {
			if !errors.Is(err, ErrBadHeader) && !errors.Is(err, ErrBadVersion) {
				t.Fatalf("Open gave an unexpected error %v", err)
			}
			return
		}
		got := readFrom(t, l, 0)
		if l.Tail() != endOf(got) || l.FlushedLSN() != endOf(got) {
			t.Fatalf("tail %d, flushed %d, records end at %d", l.Tail(), l.FlushedLSN(), endOf(got))
		}
		kept := fileBytes(t, d)
		if !bytes.Equal(kept, data[:len(kept)]) || LSN(len(kept)) != endOf(got) {
			t.Fatalf("Open kept %d bytes that are not a prefix of the input or not the record end %d", len(kept), endOf(got))
		}
		if !bytes.Equal(buildLog(got), kept) {
			t.Fatalf("re-encoding the %d records Open accepted does not give the kept bytes", len(got))
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		l2, err := Open(d, logName)
		if err != nil {
			t.Fatalf("reopening what Open kept: %v", err)
		}
		defer l2.Close()
		expectEntries(t, "a second Open", readFrom(t, l2, 0), got)
		if !bytes.Equal(fileBytes(t, d), kept) {
			t.Fatalf("a second Open changed the file")
		}
	})
}
