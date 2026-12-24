package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/scute-db/scutedb/internal/fileio"
)

const (
	offMagic      = 0
	offVersion    = 8
	offHeaderSize = 12
	offHeaderCRC  = 16
)

const (
	offLength  = 0
	offCRC     = 4
	offLSN     = 8
	offPrev    = 16
	offType    = 24
	offTxn     = 25
	offTxnPrev = 33
)

type badRecord string

func (b badRecord) Error() string { return string(b) }

const (
	errShort    badRecord = "the record runs past the end of the log"
	errLength   badRecord = "the length field is out of range"
	errChecksum badRecord = "the checksum does not match"
	errLSN      badRecord = "the lsn field does not match the record's offset"
	errLink     badRecord = "prevRecLSN does not name the previous record"
	errType     badRecord = "type 0 is not a record"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func encodeHeader() []byte {
	h := make([]byte, HeaderSize)
	copy(h[offMagic:], Magic)
	binary.BigEndian.PutUint32(h[offVersion:], Version)
	binary.BigEndian.PutUint32(h[offHeaderSize:], HeaderSize)
	binary.BigEndian.PutUint32(h[offHeaderCRC:], headerCRC(h))
	return h
}

func headerCRC(h []byte) uint32 {
	c := crc32.Update(0, castagnoli, h[:offHeaderCRC])
	return crc32.Update(c, castagnoli, h[offHeaderCRC+4:HeaderSize])
}

func parseHeader(h []byte) error {
	if len(h) < HeaderSize {
		return fmt.Errorf("%w: the file is %d bytes, shorter than the %d-byte header", ErrBadHeader, len(h), HeaderSize)
	}
	if string(h[offMagic:offMagic+len(Magic)]) != Magic {
		return fmt.Errorf("%w: bad magic %q", ErrBadHeader, h[offMagic:offMagic+len(Magic)])
	}
	if v := binary.BigEndian.Uint32(h[offVersion:]); v != Version {
		return fmt.Errorf("%w: version %d, this build reads %d", ErrBadVersion, v, Version)
	}
	if s := binary.BigEndian.Uint32(h[offHeaderSize:]); s != HeaderSize {
		return fmt.Errorf("%w: header size %d, want %d", ErrBadHeader, s, HeaderSize)
	}
	if got, want := binary.BigEndian.Uint32(h[offHeaderCRC:]), headerCRC(h); got != want {
		return fmt.Errorf("%w: header checksum %08x, computed %08x", ErrBadHeader, got, want)
	}
	for i := offHeaderCRC + 4; i < HeaderSize; i++ {
		if h[i] != 0 {
			return fmt.Errorf("%w: reserved header byte %d is %#x, not zero", ErrBadHeader, i, h[i])
		}
	}
	return nil
}

func appendRecord(dst []byte, lsn, prev LSN, rec Record) []byte {
	start := len(dst)
	dst = binary.BigEndian.AppendUint32(dst, uint32(RecordHeaderSize+len(rec.Payload)))
	dst = binary.BigEndian.AppendUint32(dst, 0)
	dst = binary.BigEndian.AppendUint64(dst, uint64(lsn))
	dst = binary.BigEndian.AppendUint64(dst, uint64(prev))
	dst = append(dst, rec.Type)
	dst = binary.BigEndian.AppendUint64(dst, rec.Txn)
	dst = binary.BigEndian.AppendUint64(dst, uint64(rec.TxnPrevLSN))
	dst = append(dst, rec.Payload...)
	binary.BigEndian.PutUint32(dst[start+offCRC:], crc32.Checksum(dst[start+offLSN:], castagnoli))
	return dst
}

func recordLen(hdr []byte, avail int64) (int, error) {
	if avail < RecordHeaderSize || len(hdr) < RecordHeaderSize {
		return 0, errShort
	}
	n := binary.BigEndian.Uint32(hdr[offLength:])
	if n < RecordHeaderSize || n > MaxRecordSize {
		return 0, errLength
	}
	if int64(n) > avail {
		return 0, errShort
	}
	return int(n), nil
}

func decodeRecord(raw []byte, pos LSN) (Record, LSN, error) {
	if crc32.Checksum(raw[offLSN:], castagnoli) != binary.BigEndian.Uint32(raw[offCRC:]) {
		return Record{}, 0, errChecksum
	}
	if LSN(binary.BigEndian.Uint64(raw[offLSN:])) != pos {
		return Record{}, 0, errLSN
	}
	if raw[offType] == 0 {
		return Record{}, 0, errType
	}
	rec := Record{
		Type:       raw[offType],
		Txn:        binary.BigEndian.Uint64(raw[offTxn:]),
		TxnPrevLSN: LSN(binary.BigEndian.Uint64(raw[offTxnPrev:])),
		Payload:    raw[RecordHeaderSize:],
	}
	return rec, LSN(binary.BigEndian.Uint64(raw[offPrev:])), nil
}

func readFull(f fileio.File, p []byte, off int64) error {
	n, err := f.ReadAt(p, off)
	if n == len(p) {
		return nil
	}
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	return err
}

func readRaw(f fileio.File, pos, limit LSN, buf []byte) ([]byte, error) {
	avail := int64(limit) - int64(pos)
	if avail < RecordHeaderSize {
		return nil, errShort
	}
	hdr := grow(buf, RecordHeaderSize)
	if err := readFull(f, hdr, int64(pos)); err != nil {
		return nil, err
	}
	n, err := recordLen(hdr, avail)
	if err != nil {
		return nil, err
	}
	raw := grow(hdr, n)
	if err := readFull(f, raw[RecordHeaderSize:], int64(pos)+RecordHeaderSize); err != nil {
		return nil, err
	}
	return raw, nil
}

func grow(b []byte, n int) []byte {
	if cap(b) >= n {
		return b[:n]
	}
	out := make([]byte, n)
	copy(out, b)
	return out
}

type scanResult struct {
	end  LSN
	last LSN
	stop error
}

func scan(f fileio.File, size int64) (scanResult, error) {
	res := scanResult{end: HeaderSize}
	var buf []byte
	for {
		raw, err := readRaw(f, res.end, LSN(size), buf)
		if err == nil {
			var prev LSN
			_, prev, err = decodeRecord(raw, res.end)
			if err == nil && prev != res.last {
				err = errLink
			}
		}
		if _, bad := err.(badRecord); bad {
			if int64(res.end) < size {
				res.stop = err
			}
			return res, nil
		}
		if err != nil {
			return res, err
		}
		buf = raw
		res.last = res.end
		res.end += LSN(len(raw))
	}
}
