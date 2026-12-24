package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io/fs"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
)

func unhex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

const (
	goldenHeader  = "53 43 55 54 45 57 41 4c 00 00 00 01 00 00 00 20 dd a1 c3 5a 00 00 00 00 00 00 00 00 00 00 00 00"
	goldenFirst   = "00 00 00 2b 26 c4 f8 45 00 00 00 00 00 00 00 20 00 00 00 00 00 00 00 00 07 00 00 00 00 00 00 00 2a 00 00 00 00 00 00 00 00 68 69"
	goldenSecond  = "00 00 00 29 13 5d cb 78 00 00 00 00 00 00 00 4b 00 00 00 00 00 00 00 20 09 00 00 00 00 00 00 00 2a 00 00 00 00 00 00 00 20"
	goldenLogSize = HeaderSize + 43 + 41
)

func TestAFreshLogFileIsExactlyTheGoldenHeaderAndRecordBytes(t *testing.T) {
	d, l := newDisk(t)
	a := mustAppend(t, l, Record{Type: 7, Txn: 42, Payload: []byte("hi")})
	b := mustAppend(t, l, Record{Type: 9, Txn: 42, TxnPrevLSN: a.lsn})
	mustFlushAll(t, l)
	if a.lsn != HeaderSize || b.lsn != HeaderSize+43 {
		t.Fatalf("LSNs %d and %d, want %d and %d", a.lsn, b.lsn, HeaderSize, HeaderSize+43)
	}
	want := append(append(unhex(t, goldenHeader), unhex(t, goldenFirst)...), unhex(t, goldenSecond)...)
	if len(want) != goldenLogSize {
		t.Fatalf("golden is %d bytes, want %d", len(want), goldenLogSize)
	}
	if got := fileBytes(t, d); !bytes.Equal(got, want) {
		t.Fatalf("log file\n got % x\nwant % x", got, want)
	}
	if got := durableImage(t, d); !bytes.Equal(got, want) {
		t.Fatalf("durable image\n got % x\nwant % x", got, want)
	}
}

func TestTheRecordChecksumIsCRC32CastagnoliOverEverythingAfterTheChecksumField(t *testing.T) {
	raw := unhex(t, goldenFirst)
	if got := binary.BigEndian.Uint32(raw[offCRC:]); got != 0x26c4f845 {
		t.Fatalf("stored checksum %08x", got)
	}
	for i := offCRC; i < len(raw); i++ {
		for bit := 0; bit < 8; bit++ {
			bad := append([]byte(nil), raw...)
			bad[i] ^= 1 << bit
			if _, _, err := decodeRecord(bad, HeaderSize); err != errChecksum {
				t.Fatalf("flipping bit %d of byte %d gave %v, want a checksum failure", bit, i, err)
			}
		}
	}
	if _, _, err := decodeRecord(raw, HeaderSize); err != nil {
		t.Fatalf("the golden record does not decode: %v", err)
	}
}

func TestEachRecordCheckRejectsTheBytesItGuards(t *testing.T) {
	good := appendRecord(nil, 100, 32, rec(3, 5, "payload"))
	cases := []struct {
		name string
		raw  []byte
		pos  LSN
		want error
	}{
		{"an lsn field that is not the offset", good, 101, errLSN},
		{"type zero, checksum valid", appendRecord(nil, 100, 32, Record{Type: 0, Payload: []byte("x")}), 100, errType},
		{"one flipped payload bit", flip(good, len(good)-1), 100, errChecksum},
		{"a flipped prevRecLSN", flip(good, offPrev+7), 100, errChecksum},
	}
	for _, c := range cases {
		if _, _, err := decodeRecord(c.raw, c.pos); err != c.want {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
	lengths := []struct {
		name  string
		n     uint32
		avail int64
		want  error
	}{
		{"zero", 0, 1000, errLength},
		{"one short of a header", RecordHeaderSize - 1, 1000, errLength},
		{"over the maximum", MaxRecordSize + 1, 1 << 30, errLength},
		{"past the end of the log", 200, 199, errShort},
		{"fewer bytes than a header left", 41, 40, errShort},
	}
	for _, c := range lengths {
		hdr := make([]byte, RecordHeaderSize)
		binary.BigEndian.PutUint32(hdr, c.n)
		if _, err := recordLen(hdr, c.avail); err != c.want {
			t.Errorf("length %s: got %v, want %v", c.name, err, c.want)
		}
	}
	hdr := make([]byte, RecordHeaderSize)
	binary.BigEndian.PutUint32(hdr, MaxRecordSize)
	if n, err := recordLen(hdr, MaxRecordSize); err != nil || n != MaxRecordSize {
		t.Fatalf("a max-size length gave %d, %v", n, err)
	}
	if _, err := recordLen(hdr[:10], 1000); err != errShort {
		t.Fatalf("a 10-byte header gave %v", err)
	}
	if got := errShort.Error(); !strings.Contains(got, "past the end") {
		t.Fatalf("errShort says %q", got)
	}
}

func flip(b []byte, i int) []byte {
	out := append([]byte(nil), b...)
	out[i] ^= 1
	return out
}

func TestOpenRejectsAFileWhoseHeaderIsWrong(t *testing.T) {
	header := unhex(t, goldenHeader)
	withCRC := func(h []byte) []byte {
		binary.BigEndian.PutUint32(h[offHeaderCRC:], headerCRC(h))
		return h
	}
	version2 := append([]byte(nil), header...)
	binary.BigEndian.PutUint32(version2[offVersion:], 2)
	size64 := append([]byte(nil), header...)
	binary.BigEndian.PutUint32(size64[offHeaderSize:], 64)
	reserved := append([]byte(nil), header...)
	reserved[HeaderSize-1] = 1
	cases := []struct {
		name string
		data []byte
		want error
	}{
		{"an empty file", nil, ErrBadHeader},
		{"ten bytes", header[:10], ErrBadHeader},
		{"one byte short of a header", header[:HeaderSize-1], ErrBadHeader},
		{"another file's magic", append([]byte("SCUTEDB\x00"), header[8:]...), ErrBadHeader},
		{"version 2, checksum fixed", withCRC(append([]byte(nil), version2...)), ErrBadVersion},
		{"version 2, checksum stale", version2, ErrBadVersion},
		{"a 64-byte header size", withCRC(size64), ErrBadHeader},
		{"a flipped checksum", flip(header, offHeaderCRC), ErrBadHeader},
		{"a reserved byte set, checksum stale", reserved, ErrBadHeader},
		{"a reserved byte set, checksum fixed", withCRC(append([]byte(nil), reserved...)), ErrBadHeader},
	}
	for _, stale := range [][]byte{version2, reserved} {
		if binary.BigEndian.Uint32(stale[offHeaderCRC:]) == headerCRC(stale) {
			t.Fatalf("a checksum-stale case has a valid checksum: % x", stale)
		}
	}
	for _, c := range cases {
		d := faultfs.New()
		writeRaw(t, d, c.data)
		l, err := Open(d, logName)
		if !errors.Is(err, c.want) {
			if l != nil {
				l.Close()
			}
			t.Errorf("%s: Open gave %v, want %v", c.name, err, c.want)
		}
	}
}

func TestOpenOfAMissingFileWrapsNotExist(t *testing.T) {
	if _, err := Open(faultfs.New(), logName); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open of a missing log gave %v", err)
	}
}

func TestCreateRefusesAFileThatAlreadyHoldsData(t *testing.T) {
	d := faultfs.New()
	writeRaw(t, d, []byte("precious"))
	if _, err := Create(d, logName); !errors.Is(err, ErrExists) {
		t.Fatalf("Create over a non-empty file gave %v, want ErrExists", err)
	}
	if got := fileBytes(t, d); string(got) != "precious" {
		t.Fatalf("the file now holds %q", got)
	}
	d2, l := newDisk(t)
	l.Close()
	if _, err := Create(d2, logName); !errors.Is(err, ErrExists) {
		t.Fatalf("Create over an existing log gave %v, want ErrExists", err)
	}
}

func TestCreateMakesTheNameAndTheHeaderDurableBeforeReturning(t *testing.T) {
	d, l := newDisk(t)
	if got := d.DirSyncCount("."); got != 1 {
		t.Fatalf("Create synced the directory %d times, want 1", got)
	}
	expectNothingPending(t, d, "after Create")
	d.Crash(faultfs.KeepNone())
	l.Close()
	l2 := mustOpenLog(t, d)
	if l2.Tail() != HeaderSize || l2.FlushedLSN() != HeaderSize {
		t.Fatalf("a fresh log reopened with tail %d, flushed %d", l2.Tail(), l2.FlushedLSN())
	}
	if got := readFrom(t, l2, 0); len(got) != 0 {
		t.Fatalf("a fresh log holds %d records", len(got))
	}
}

func TestCreateInADirectorySyncsThatDirectory(t *testing.T) {
	d := faultfs.New()
	l, err := Create(d, "data/wal")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if d.DirSyncCount("data") != 1 || d.DirSyncCount(".") != 0 {
		t.Fatalf("dir syncs: data %d, . %d", d.DirSyncCount("data"), d.DirSyncCount("."))
	}
}

func TestParseHeaderRefusesEveryTooShortHeaderWithoutPanicking(t *testing.T) {
	h := encodeHeader()
	for n := 0; n < HeaderSize; n++ {
		if err := parseHeader(h[:n]); !errors.Is(err, ErrBadHeader) {
			t.Fatalf("a %d-byte header gave %v", n, err)
		}
	}
}

func TestOpenRefusesAForeignMagicEvenWhenTheHeaderChecksumMatches(t *testing.T) {
	for _, magic := range []string{"SCUTEDB\x00", "SCUTEWAX", "XCUTEWAL", "scutewal", "\x00\x00\x00\x00\x00\x00\x00\x00"} {
		h := encodeHeader()
		copy(h[offMagic:], magic)
		binary.BigEndian.PutUint32(h[offHeaderCRC:], headerCRC(h))
		d := faultfs.New()
		writeRaw(t, d, h)
		if l, err := Open(d, logName); !errors.Is(err, ErrBadHeader) {
			if l != nil {
				l.Close()
			}
			t.Fatalf("magic %q with a matching checksum gave %v", magic, err)
		}
	}
}

func TestOpenRefusesEveryReservedHeaderByteEvenWhenTheHeaderChecksumMatches(t *testing.T) {
	for i := offHeaderCRC + 4; i < HeaderSize; i++ {
		h := encodeHeader()
		h[i] = 1
		binary.BigEndian.PutUint32(h[offHeaderCRC:], headerCRC(h))
		d := faultfs.New()
		writeRaw(t, d, h)
		if l, err := Open(d, logName); !errors.Is(err, ErrBadHeader) {
			if l != nil {
				l.Close()
			}
			t.Fatalf("reserved byte %d set with a matching checksum gave %v", i, err)
		}
	}
}

func TestRecordLenRefusesASliceShorterThanARecordHeaderWhateverItsLengthSays(t *testing.T) {
	hdr := make([]byte, RecordHeaderSize)
	binary.BigEndian.PutUint32(hdr, 50)
	for n := 0; n < RecordHeaderSize; n++ {
		if _, err := recordLen(hdr[:n], 1000); err != errShort {
			t.Fatalf("a %d-byte header slice with length field 50 gave %v, want errShort", n, err)
		}
	}
}

func TestAPowerCutInsideCreateNeverLeavesADurableNameWithoutItsHeader(t *testing.T) {
	d := faultfs.New()
	gate := d.GateSync(logName)
	defer gate.Release()
	done := make(chan error, 1)
	go func() {
		l, err := Create(d, logName)
		if err == nil {
			l.Close()
		}
		done <- err
	}()
	heldFsync(t, gate, done)
	if img, ok := d.Durable(logName); ok {
		t.Fatalf("while the header fsync is held the name is already durable, holding %d bytes", len(img))
	}
	d.Crash(faultfs.KeepNone())
	gate.Release()
	if err := receive(t, done, "Create"); !errors.Is(err, faultfs.ErrCrashed) {
		t.Fatalf("Create cut by a power failure gave %v", err)
	}
	if _, err := Open(d, logName); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open after the cut gave %v, want no such file", err)
	}
	l, err := Create(d, logName)
	if err != nil {
		t.Fatalf("a second Create after the cut: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}
