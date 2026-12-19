package bitmap

import "math/bits"

type container struct {
	key   uint64
	array []uint16
	words []uint64
	n     int
}

func (c *container) card() int {
	if c.words != nil {
		return c.n
	}
	return len(c.array)
}

func (c *container) search(low uint16) (int, bool) {
	lo, hi := 0, len(c.array)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if c.array[m] < low {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo, lo < len(c.array) && c.array[lo] == low
}

func (c *container) contains(low uint16) bool {
	if c.words != nil {
		return c.words[low>>6]&(1<<(low&63)) != 0
	}
	_, ok := c.search(low)
	return ok
}

func (c *container) add(low uint16) bool {
	if c.words != nil {
		w, m := low>>6, uint64(1)<<(low&63)
		if c.words[w]&m != 0 {
			return false
		}
		c.words[w] |= m
		c.n++
		return true
	}
	i, ok := c.search(low)
	if ok {
		return false
	}
	if len(c.array) == MaxArray {
		c.toBitmap()
		return c.add(low)
	}
	c.array = append(c.array, 0)
	copy(c.array[i+1:], c.array[i:])
	c.array[i] = low
	return true
}

func (c *container) remove(low uint16) bool {
	if c.words != nil {
		w, m := low>>6, uint64(1)<<(low&63)
		if c.words[w]&m == 0 {
			return false
		}
		c.words[w] &^= m
		c.n--
		c.settle()
		return true
	}
	i, ok := c.search(low)
	if !ok {
		return false
	}
	copy(c.array[i:], c.array[i+1:])
	c.array = c.array[:len(c.array)-1]
	return true
}

func (c *container) settle() {
	switch {
	case c.words != nil && c.n <= MaxArray:
		c.toArray()
	case c.words == nil && len(c.array) > MaxArray:
		c.toBitmap()
	}
}

func (c *container) toBitmap() {
	words := make([]uint64, bitmapWords)
	for _, v := range c.array {
		words[v>>6] |= 1 << (v & 63)
	}
	c.words, c.n, c.array = words, len(c.array), nil
}

func (c *container) toArray() {
	arr := make([]uint16, 0, c.n)
	for w, word := range c.words {
		for word != 0 {
			arr = append(arr, uint16(w<<6+bits.TrailingZeros64(word)))
			word &= word - 1
		}
	}
	c.array, c.words, c.n = arr, nil, 0
}

func (c *container) first() uint16 {
	if c.words == nil {
		return c.array[0]
	}
	for w, word := range c.words {
		if word != 0 {
			return uint16(w<<6 + bits.TrailingZeros64(word))
		}
	}
	return 0
}

func (c *container) last() uint16 {
	if c.words == nil {
		return c.array[len(c.array)-1]
	}
	for w := bitmapWords - 1; w > 0; w-- {
		if word := c.words[w]; word != 0 {
			return uint16(w<<6 + 63 - bits.LeadingZeros64(word))
		}
	}
	return uint16(63 - bits.LeadingZeros64(c.words[0]))
}

func (c *container) clone() container {
	out := container{key: c.key, n: c.n}
	if c.words != nil {
		out.words = make([]uint64, bitmapWords)
		copy(out.words, c.words)
		return out
	}
	out.array = make([]uint16, len(c.array))
	copy(out.array, c.array)
	return out
}

func (c *container) equal(o *container) bool {
	if c.key != o.key || c.card() != o.card() || (c.words == nil) != (o.words == nil) {
		return false
	}
	if c.words != nil {
		for i, w := range c.words {
			if o.words[i] != w {
				return false
			}
		}
		return true
	}
	for i, v := range c.array {
		if o.array[i] != v {
			return false
		}
	}
	return true
}

func popcount(words []uint64) int {
	n := 0
	for _, w := range words {
		n += bits.OnesCount64(w)
	}
	return n
}

func (c *container) andWith(o *container) {
	switch {
	case c.words != nil && o.words != nil:
		for i := range c.words {
			c.words[i] &= o.words[i]
		}
		c.n = popcount(c.words)
	case c.words != nil:
		n := 0
		for _, v := range o.array {
			if c.contains(v) {
				n++
			}
		}
		arr := make([]uint16, 0, n)
		for _, v := range o.array {
			if c.contains(v) {
				arr = append(arr, v)
			}
		}
		c.array, c.words, c.n = arr, nil, 0
	case o.words != nil:
		k := 0
		for _, v := range c.array {
			if o.contains(v) {
				c.array[k] = v
				k++
			}
		}
		c.array = c.array[:k]
	default:
		a, b := c.array, o.array
		k, i, j := 0, 0, 0
		for i < len(a) && j < len(b) {
			switch {
			case a[i] < b[j]:
				i++
			case a[i] > b[j]:
				j++
			default:
				a[k] = a[i]
				k, i, j = k+1, i+1, j+1
			}
		}
		c.array = a[:k]
	}
	c.settle()
	c.fit()
}

func (c *container) orWith(o *container) {
	switch {
	case c.words != nil && o.words != nil:
		for i := range c.words {
			c.words[i] |= o.words[i]
		}
		c.n = popcount(c.words)
	case c.words != nil:
		for _, v := range o.array {
			c.words[v>>6] |= 1 << (v & 63)
		}
		c.n = popcount(c.words)
	case o.words != nil:
		words := make([]uint64, bitmapWords)
		copy(words, o.words)
		for _, v := range c.array {
			words[v>>6] |= 1 << (v & 63)
		}
		c.array, c.words, c.n = nil, words, popcount(words)
	default:
		c.array = union(c.array, o.array)
	}
	c.settle()
}

func (c *container) andNotWith(o *container) {
	switch {
	case c.words != nil && o.words != nil:
		for i := range c.words {
			c.words[i] &^= o.words[i]
		}
		c.n = popcount(c.words)
	case c.words != nil:
		for _, v := range o.array {
			c.words[v>>6] &^= 1 << (v & 63)
		}
		c.n = popcount(c.words)
	case o.words != nil:
		k := 0
		for _, v := range c.array {
			if !o.contains(v) {
				c.array[k] = v
				k++
			}
		}
		c.array = c.array[:k]
	default:
		a, b := c.array, o.array
		k, j := 0, 0
		for _, v := range a {
			for j < len(b) && b[j] < v {
				j++
			}
			if j < len(b) && b[j] == v {
				continue
			}
			a[k] = v
			k++
		}
		c.array = a[:k]
	}
	c.settle()
	c.fit()
}

func union(a, b []uint16) []uint16 {
	out := make([]uint16, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case a[i] > b[j]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i, j = i+1, j+1
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
}

func (c *container) fit() {
	if c.words == nil && cap(c.array) > 2*len(c.array) {
		c.array = append(make([]uint16, 0, len(c.array)), c.array...)
	}
}
