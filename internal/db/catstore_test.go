package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestCatalogChunksRoundTripAtEverySizeBoundary(t *testing.T) {
	for _, n := range []int{0, 1, 14, ChunkDataSize - 1, ChunkDataSize, ChunkDataSize + 1, 2 * ChunkDataSize, 5*ChunkDataSize + 17} {
		b := bytes.Repeat([]byte{0xA5}, n)
		for i := range b {
			b[i] = byte(i * 7)
		}
		recs := encodeChunks(b)
		want := (n + ChunkDataSize - 1) / ChunkDataSize
		if want == 0 {
			want = 1
		}
		if len(recs) != want {
			t.Fatalf("%d bytes in %d chunks, want %d", n, len(recs), want)
		}
		rev := make([][]byte, len(recs))
		for i := range recs {
			rev[len(recs)-1-i] = recs[i]
		}
		got, order, err := decodeChunks(rev)
		if err != nil || !bytes.Equal(got, b) {
			t.Fatalf("%d bytes: %v", n, err)
		}
		for k, i := range order {
			if i != len(recs)-1-k {
				t.Fatalf("%d bytes: order %v", n, order)
			}
		}
	}
}

func TestDamagedCatalogChunksAreRejected(t *testing.T) {
	b := bytes.Repeat([]byte("catalog!"), ChunkDataSize/3)
	good := encodeChunks(b)
	if len(good) != 3 {
		t.Fatalf("%d chunks", len(good))
	}
	clone := func() [][]byte {
		out := make([][]byte, len(good))
		for i, r := range good {
			out[i] = append([]byte(nil), r...)
		}
		return out
	}
	cases := map[string]func() [][]byte{
		"no rows":          func() [][]byte { return nil },
		"short row":        func() [][]byte { r := clone(); r[1] = r[1][:ChunkHeaderSize-1]; return r },
		"missing chunk":    func() [][]byte { return clone()[:2] },
		"extra chunk":      func() [][]byte { r := clone(); return append(r, r[0]) },
		"repeated seq":     func() [][]byte { r := clone(); binary.BigEndian.PutUint32(r[2], 1); return r },
		"seq out of range": func() [][]byte { r := clone(); binary.BigEndian.PutUint32(r[2], 7); return r },
		"count disagrees":  func() [][]byte { r := clone(); binary.BigEndian.PutUint32(r[1][4:], 4); return r },
		"first count off":  func() [][]byte { r := clone(); binary.BigEndian.PutUint32(r[0][4:], 2); return r },
		"total disagrees":  func() [][]byte { r := clone(); binary.BigEndian.PutUint32(r[1][8:], 5); return r },
		"crc disagrees":    func() [][]byte { r := clone(); r[2][12] ^= 1; return r },
		"bad crc":          func() [][]byte { r := clone(); r[1][40] ^= 1; return r },
		"total wrong": func() [][]byte {
			r := clone()
			for _, x := range r {
				binary.BigEndian.PutUint32(x[8:], uint32(len(b)+1))
			}
			return r
		},
		"middle chunk short": func() [][]byte {
			r := encodeChunks(b)
			moved := r[1][len(r[1])-1]
			r[1] = r[1][:len(r[1])-1]
			r[2] = append(append(append([]byte(nil), r[2][:ChunkHeaderSize]...), moved), r[2][ChunkHeaderSize:]...)
			return r
		},
		"empty last chunk": func() [][]byte {
			r := encodeChunks(bytes.Repeat([]byte{1}, ChunkDataSize))
			for _, x := range r {
				binary.BigEndian.PutUint32(x[4:], 2)
			}
			last := append([]byte(nil), r[0][:ChunkHeaderSize]...)
			binary.BigEndian.PutUint32(last, 1)
			return append(r, last)
		},
		"oversized last chunk": func() [][]byte {
			big := bytes.Repeat([]byte{3}, ChunkDataSize+1)
			r := encodeChunks(big[:1])
			r[0] = append(r[0][:ChunkHeaderSize], big...)
			binary.BigEndian.PutUint32(r[0][8:], uint32(len(big)))
			return r
		},
	}
	for name, mk := range cases {
		if _, _, err := decodeChunks(mk()); !errors.Is(err, ErrBadCatalog) {
			t.Fatalf("%s: got %v", name, err)
		}
	}
}

func FuzzCatalogChunksDecodeOnlyCanonicalInput(f *testing.F) {
	for _, n := range []int{0, 14, 300, ChunkDataSize + 5} {
		var joined []byte
		for _, r := range encodeChunks(bytes.Repeat([]byte{9}, n)) {
			joined = binary.BigEndian.AppendUint16(joined, uint16(len(r)))
			joined = append(joined, r...)
		}
		f.Add(joined)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var recs [][]byte
		for len(data) >= 2 {
			n := int(binary.BigEndian.Uint16(data))
			data = data[2:]
			if n > len(data) {
				n = len(data)
			}
			recs = append(recs, data[:n])
			data = data[n:]
		}
		b, order, err := decodeChunks(recs)
		if err != nil {
			if !errors.Is(err, ErrBadCatalog) {
				t.Fatalf("error without ErrBadCatalog: %v", err)
			}
			return
		}
		again := encodeChunks(b)
		if len(again) != len(recs) {
			t.Fatalf("%d chunks decoded, %d re-encoded", len(recs), len(again))
		}
		for k, i := range order {
			if !bytes.Equal(again[k], recs[i]) {
				t.Fatalf("chunk %d is not canonical", k)
			}
		}
	})
}
