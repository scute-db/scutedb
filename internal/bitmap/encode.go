package bitmap

import (
	"encoding/binary"
	"fmt"
	"math/bits"
)

const (
	headerBytes    = 9
	containerBytes = 9
	minContainer   = containerBytes + 2
	bitmapBytes    = bitmapWords * 8
	kindArray      = 0
	kindBitmap     = 1
)

func (b *Bitmap) encodedSize() int {
	cs := b.list()
	n := headerBytes
	for i := range cs {
		n += containerBytes
		if cs[i].words == nil {
			n += 2 * len(cs[i].array)
		} else {
			n += bitmapBytes
		}
	}
	return n
}

func (b *Bitmap) Encode() []byte {
	cs := b.list()
	out := make([]byte, 0, b.encodedSize())
	out = append(out, FormatVersion)
	out = binary.BigEndian.AppendUint64(out, uint64(len(cs)))
	for i := range cs {
		c := &cs[i]
		k := c.key
		out = append(out, byte(k>>40), byte(k>>32), byte(k>>24), byte(k>>16), byte(k>>8), byte(k))
		if c.words == nil {
			out = append(out, kindArray)
			out = binary.BigEndian.AppendUint16(out, uint16(len(c.array)-1))
			for _, v := range c.array {
				out = binary.BigEndian.AppendUint16(out, v)
			}
			continue
		}
		out = append(out, kindBitmap)
		out = binary.BigEndian.AppendUint16(out, uint16(c.n-1))
		for _, w := range c.words {
			out = binary.BigEndian.AppendUint64(out, w)
		}
	}
	return out
}

func Decode(data []byte) (*Bitmap, error) {
	count, err := validate(data)
	if err != nil {
		return nil, err
	}
	return build(data[headerBytes:], count), nil
}

func readKey(b []byte) uint64 {
	return uint64(b[0])<<40 | uint64(b[1])<<32 | uint64(b[2])<<24 | uint64(b[3])<<16 | uint64(b[4])<<8 | uint64(b[5])
}

func validate(data []byte) (int, error) {
	if len(data) < headerBytes {
		return 0, fmt.Errorf("%w: %d bytes is shorter than the %d-byte header", ErrTruncated, len(data), headerBytes)
	}
	if data[0] != FormatVersion {
		return 0, fmt.Errorf("%w: version %d, want %d", ErrBadVersion, data[0], FormatVersion)
	}
	count := binary.BigEndian.Uint64(data[1:headerBytes])
	rest := data[headerBytes:]
	if count > uint64(len(rest))/minContainer {
		return 0, fmt.Errorf("%w: %d containers cannot fit in %d bytes", ErrTruncated, count, len(rest))
	}
	var prev uint64
	for i := 0; i < int(count); i++ {
		if len(rest) < containerBytes {
			return 0, fmt.Errorf("%w: container %d header needs %d bytes, %d left", ErrTruncated, i, containerBytes, len(rest))
		}
		key, kind := readKey(rest), rest[6]
		card := int(binary.BigEndian.Uint16(rest[7:9])) + 1
		rest = rest[containerBytes:]
		if i > 0 && key <= prev {
			return 0, fmt.Errorf("%w: container %d has key %d after key %d", ErrCorrupt, i, key, prev)
		}
		prev = key
		switch kind {
		case kindArray:
			if card > MaxArray {
				return 0, fmt.Errorf("%w: container %d is an array of %d values, more than %d", ErrCorrupt, i, card, MaxArray)
			}
			if len(rest) < 2*card {
				return 0, fmt.Errorf("%w: container %d needs %d array bytes, %d left", ErrTruncated, i, 2*card, len(rest))
			}
			for k := 1; k < card; k++ {
				v, before := binary.BigEndian.Uint16(rest[2*k:]), binary.BigEndian.Uint16(rest[2*k-2:])
				if v <= before {
					return 0, fmt.Errorf("%w: container %d value %d is %d after %d", ErrCorrupt, i, k, v, before)
				}
			}
			rest = rest[2*card:]
		case kindBitmap:
			if card <= MaxArray {
				return 0, fmt.Errorf("%w: container %d is a bitmap of only %d values", ErrCorrupt, i, card)
			}
			if len(rest) < bitmapBytes {
				return 0, fmt.Errorf("%w: container %d needs %d bitmap bytes, %d left", ErrTruncated, i, bitmapBytes, len(rest))
			}
			n := 0
			for k := 0; k < bitmapWords; k++ {
				n += bits.OnesCount64(binary.BigEndian.Uint64(rest[8*k:]))
			}
			if n != card {
				return 0, fmt.Errorf("%w: container %d says %d values, its bits hold %d", ErrCorrupt, i, card, n)
			}
			rest = rest[bitmapBytes:]
		default:
			return 0, fmt.Errorf("%w: container %d has unknown kind %d", ErrCorrupt, i, kind)
		}
	}
	if len(rest) != 0 {
		return 0, fmt.Errorf("%w: %d bytes", ErrTrailing, len(rest))
	}
	return int(count), nil
}

func build(rest []byte, count int) *Bitmap {
	b := &Bitmap{cs: make([]container, count)}
	for i := range b.cs {
		c := container{key: readKey(rest)}
		card := int(binary.BigEndian.Uint16(rest[7:9])) + 1
		kind := rest[6]
		rest = rest[containerBytes:]
		if kind == kindArray {
			c.array = make([]uint16, card)
			for k := range c.array {
				c.array[k] = binary.BigEndian.Uint16(rest[2*k:])
			}
			rest = rest[2*card:]
		} else {
			c.words = make([]uint64, bitmapWords)
			for k := range c.words {
				c.words[k] = binary.BigEndian.Uint64(rest[8*k:])
			}
			c.n = card
			rest = rest[bitmapBytes:]
		}
		b.cs[i] = c
	}
	return b
}
