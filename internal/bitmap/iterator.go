package bitmap

import (
	"math"
	"math/bits"
)

type Iterator struct {
	b    *Bitmap
	ci   int
	ai   int
	word uint64
}

func (b *Bitmap) Iterator() *Iterator {
	if b == nil {
		return &Iterator{b: &Bitmap{}}
	}
	return &Iterator{b: b}
}

func (it *Iterator) Next() (uint64, bool) {
	for it.ci < len(it.b.cs) {
		c := &it.b.cs[it.ci]
		if c.words == nil {
			if it.ai < len(c.array) {
				v := c.key<<16 | uint64(c.array[it.ai])
				it.ai++
				return v, true
			}
		} else {
			for it.word == 0 && it.ai < bitmapWords {
				it.word = c.words[it.ai]
				it.ai++
			}
			if it.word != 0 {
				t := bits.TrailingZeros64(it.word)
				it.word &= it.word - 1
				return c.key<<16 | uint64((it.ai-1)<<6+t), true
			}
		}
		it.ci, it.ai, it.word = it.ci+1, 0, 0
	}
	return 0, false
}

func (it *Iterator) Seek(v uint64) {
	key, low := v>>16, uint16(v)
	i, ok := it.b.find(key)
	it.ci, it.ai, it.word = i, 0, 0
	if !ok {
		return
	}
	c := &it.b.cs[i]
	if c.words == nil {
		it.ai, _ = c.search(low)
		return
	}
	w := int(low >> 6)
	it.ai = w + 1
	it.word = c.words[w] & (^uint64(0) << (low & 63))
}

func (it *Iterator) SeekAfter(v uint64) {
	if v == math.MaxUint64 {
		it.ci, it.ai, it.word = len(it.b.cs), 0, 0
		return
	}
	it.Seek(v + 1)
}
