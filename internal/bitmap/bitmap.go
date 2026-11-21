package bitmap

import (
	"errors"
	"math/bits"
)

const (
	MaxArray      = 4096
	FormatVersion = 1
	bitmapWords   = 1024
)

var (
	ErrTruncated  = errors.New("scutedb/bitmap: encoding ends before its fields do")
	ErrBadVersion = errors.New("scutedb/bitmap: unsupported encoding version")
	ErrCorrupt    = errors.New("scutedb/bitmap: corrupt or non-canonical encoding")
	ErrTrailing   = errors.New("scutedb/bitmap: bytes left over after the last container")
)

type Bitmap struct {
	cs []container
}

type Stats struct {
	Containers       int
	ArrayContainers  int
	BitmapContainers int
	Bytes            int
}

func New() *Bitmap { return &Bitmap{} }

func (b *Bitmap) list() []container {
	if b == nil {
		return nil
	}
	return b.cs
}

func (b *Bitmap) find(key uint64) (int, bool) {
	lo, hi := 0, len(b.cs)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if b.cs[m].key < key {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo, lo < len(b.cs) && b.cs[lo].key == key
}

func (b *Bitmap) Add(v uint64) bool {
	key, low := v>>16, uint16(v)
	i, ok := b.find(key)
	if ok {
		return b.cs[i].add(low)
	}
	b.cs = append(b.cs, container{})
	copy(b.cs[i+1:], b.cs[i:])
	b.cs[i] = container{key: key, array: []uint16{low}}
	return true
}

func (b *Bitmap) Remove(v uint64) bool {
	i, ok := b.find(v >> 16)
	if !ok || !b.cs[i].remove(uint16(v)) {
		return false
	}
	if b.cs[i].card() == 0 {
		copy(b.cs[i:], b.cs[i+1:])
		b.cs[len(b.cs)-1] = container{}
		b.cs = b.cs[:len(b.cs)-1]
	}
	return true
}

func (b *Bitmap) Contains(v uint64) bool {
	if b == nil {
		return false
	}
	i, ok := b.find(v >> 16)
	return ok && b.cs[i].contains(uint16(v))
}

func (b *Bitmap) Cardinality() uint64 {
	cs := b.list()
	var n uint64
	for i := range cs {
		n += uint64(cs[i].card())
	}
	return n
}

func (b *Bitmap) IsEmpty() bool { return len(b.list()) == 0 }

func (b *Bitmap) Min() (uint64, bool) {
	cs := b.list()
	if len(cs) == 0 {
		return 0, false
	}
	c := &cs[0]
	return c.key<<16 | uint64(c.first()), true
}

func (b *Bitmap) Max() (uint64, bool) {
	cs := b.list()
	if len(cs) == 0 {
		return 0, false
	}
	c := &cs[len(cs)-1]
	return c.key<<16 | uint64(c.last()), true
}

func (b *Bitmap) Clone() *Bitmap {
	cs := b.list()
	out := &Bitmap{cs: make([]container, len(cs))}
	for i := range cs {
		out.cs[i] = cs[i].clone()
	}
	return out
}

func (b *Bitmap) Equal(o *Bitmap) bool {
	x, y := b.list(), o.list()
	if len(x) != len(y) {
		return false
	}
	for i := range x {
		if !x[i].equal(&y[i]) {
			return false
		}
	}
	return true
}

func (b *Bitmap) ForEach(f func(uint64) bool) {
	cs := b.list()
	for i := range cs {
		c := &cs[i]
		high := c.key << 16
		if c.words == nil {
			for _, v := range c.array {
				if !f(high | uint64(v)) {
					return
				}
			}
			continue
		}
		for w, word := range c.words {
			for word != 0 {
				if !f(high | uint64(w<<6+bits.TrailingZeros64(word))) {
					return
				}
				word &= word - 1
			}
		}
	}
}

func (b *Bitmap) ToSlice() []uint64 {
	out := make([]uint64, 0, b.Cardinality())
	b.ForEach(func(v uint64) bool {
		out = append(out, v)
		return true
	})
	return out
}

func (b *Bitmap) Stats() Stats {
	cs := b.list()
	s := Stats{Containers: len(cs), Bytes: b.encodedSize()}
	for i := range cs {
		if cs[i].words == nil {
			s.ArrayContainers++
		} else {
			s.BitmapContainers++
		}
	}
	return s
}
