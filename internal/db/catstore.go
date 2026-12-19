package db

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/heap"
)

const (
	ChunkHeaderSize = 16
	ChunkDataSize   = heap.MaxRecordSize - ChunkHeaderSize
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type chunkHeader struct {
	seq, count, total, crc uint32
}

func encodeChunks(b []byte) [][]byte {
	n := (len(b) + ChunkDataSize - 1) / ChunkDataSize
	if n == 0 {
		n = 1
	}
	sum := crc32.Checksum(b, castagnoli)
	out := make([][]byte, n)
	for i := range out {
		lo := i * ChunkDataSize
		hi := lo + ChunkDataSize
		if hi > len(b) {
			hi = len(b)
		}
		rec := make([]byte, ChunkHeaderSize+hi-lo)
		binary.BigEndian.PutUint32(rec[0:], uint32(i))
		binary.BigEndian.PutUint32(rec[4:], uint32(n))
		binary.BigEndian.PutUint32(rec[8:], uint32(len(b)))
		binary.BigEndian.PutUint32(rec[12:], sum)
		copy(rec[ChunkHeaderSize:], b[lo:hi])
		out[i] = rec
	}
	return out
}

func readChunkHeader(rec []byte) (chunkHeader, error) {
	if len(rec) < ChunkHeaderSize {
		return chunkHeader{}, fmt.Errorf("%w: a catalog row of %d bytes is shorter than its %d-byte header", ErrBadCatalog, len(rec), ChunkHeaderSize)
	}
	return chunkHeader{
		seq:   binary.BigEndian.Uint32(rec[0:]),
		count: binary.BigEndian.Uint32(rec[4:]),
		total: binary.BigEndian.Uint32(rec[8:]),
		crc:   binary.BigEndian.Uint32(rec[12:]),
	}, nil
}

func decodeChunks(recs [][]byte) ([]byte, []int, error) {
	if len(recs) == 0 {
		return nil, nil, fmt.Errorf("%w: the catalog heap holds no rows", ErrBadCatalog)
	}
	first, err := readChunkHeader(recs[0])
	if err != nil {
		return nil, nil, err
	}
	if int64(first.count) != int64(len(recs)) {
		return nil, nil, fmt.Errorf("%w: %d catalog rows, the first says %d", ErrBadCatalog, len(recs), first.count)
	}
	order := make([]int, len(recs))
	for i := range order {
		order[i] = -1
	}
	for i, rec := range recs {
		h, err := readChunkHeader(rec)
		if err != nil {
			return nil, nil, err
		}
		if h.count != first.count || h.total != first.total || h.crc != first.crc {
			return nil, nil, fmt.Errorf("%w: catalog rows disagree about the catalog they belong to", ErrBadCatalog)
		}
		if h.seq >= h.count || order[h.seq] >= 0 {
			return nil, nil, fmt.Errorf("%w: catalog chunk %d of %d is out of range or repeated", ErrBadCatalog, h.seq, h.count)
		}
		order[h.seq] = i
	}
	out := make([]byte, 0, len(recs)*ChunkDataSize)
	for _, i := range order {
		out = append(out, recs[i][ChunkHeaderSize:]...)
	}
	if int64(len(out)) != int64(first.total) {
		return nil, nil, fmt.Errorf("%w: catalog chunks hold %d bytes, their headers say %d", ErrBadCatalog, len(out), first.total)
	}
	if crc32.Checksum(out, castagnoli) != first.crc {
		return nil, nil, fmt.Errorf("%w: catalog checksum mismatch", ErrBadCatalog)
	}
	for k, i := range order {
		n, last := len(recs[i])-ChunkHeaderSize, k == len(order)-1
		if n > ChunkDataSize || (!last && n != ChunkDataSize) || (last && k > 0 && n == 0) {
			return nil, nil, fmt.Errorf("%w: catalog chunk %d of %d has the wrong size", ErrBadCatalog, k, len(order))
		}
	}
	return out, order, nil
}

type catStore struct {
	heap  *heap.Heap
	rows  []core.RowID
	bytes []byte
}

func loadCatalog(h *heap.Heap) (*catStore, error) {
	it, err := h.Scan()
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var recs [][]byte
	var rids []core.RowID
	for it.Next() {
		recs = append(recs, it.Record())
		rids = append(rids, it.RowID())
	}
	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadCatalog, err)
	}
	b, order, err := decodeChunks(recs)
	if err != nil {
		return nil, err
	}
	cs := &catStore{heap: h, bytes: b, rows: make([]core.RowID, len(order))}
	for k, i := range order {
		cs.rows[k] = rids[i]
	}
	return cs, nil
}

func (c *catStore) write(b []byte) error {
	recs := encodeChunks(b)
	for i, rec := range recs {
		if i < len(c.rows) {
			if _, err := c.heap.Update(c.rows[i], rec); err != nil {
				return err
			}
			continue
		}
		rid, err := c.heap.Insert(rec)
		if err != nil {
			return err
		}
		c.rows = append(c.rows, rid)
	}
	for len(c.rows) > len(recs) {
		last := c.rows[len(c.rows)-1]
		if err := c.heap.Delete(last); err != nil {
			return err
		}
		c.rows = c.rows[:len(c.rows)-1]
		if err := c.heap.Reclaim(last); err != nil {
			return err
		}
	}
	c.bytes = append([]byte(nil), b...)
	return nil
}
