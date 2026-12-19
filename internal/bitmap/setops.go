package bitmap

func And(a, b *Bitmap) *Bitmap {
	out := &Bitmap{}
	as, bs := a.list(), b.list()
	i, j := 0, 0
	for i < len(as) && j < len(bs) {
		x, y := &as[i], &bs[j]
		switch {
		case x.key < y.key:
			i++
		case x.key > y.key:
			j++
		default:
			if x.words != nil && y.words == nil {
				x, y = y, x
			}
			c := x.clone()
			c.andWith(y)
			if c.card() > 0 {
				out.cs = append(out.cs, c)
			}
			i, j = i+1, j+1
		}
	}
	return out
}

func Or(a, b *Bitmap) *Bitmap {
	out := a.Clone()
	out.OrWith(b)
	return out
}

func AndNot(a, b *Bitmap) *Bitmap {
	out := a.Clone()
	out.AndNotWith(b)
	return out
}

func (b *Bitmap) AndWith(o *Bitmap) {
	if b == o {
		return
	}
	ocs := o.list()
	k, i, j := 0, 0, 0
	for i < len(b.cs) && j < len(ocs) {
		x, y := &b.cs[i], &ocs[j]
		switch {
		case x.key < y.key:
			i++
		case x.key > y.key:
			j++
		default:
			x.andWith(y)
			if x.card() > 0 {
				b.cs[k] = *x
				k++
			}
			i, j = i+1, j+1
		}
	}
	b.shrink(k)
}

func (b *Bitmap) OrWith(o *Bitmap) {
	if b == o {
		return
	}
	ocs := o.list()
	out := make([]container, 0, len(b.cs)+len(ocs))
	i, j := 0, 0
	for i < len(b.cs) || j < len(ocs) {
		switch {
		case j == len(ocs) || (i < len(b.cs) && b.cs[i].key < ocs[j].key):
			out = append(out, b.cs[i])
			i++
		case i == len(b.cs) || b.cs[i].key > ocs[j].key:
			out = append(out, ocs[j].clone())
			j++
		default:
			b.cs[i].orWith(&ocs[j])
			out = append(out, b.cs[i])
			i, j = i+1, j+1
		}
	}
	b.cs = out
}

func (b *Bitmap) AndNotWith(o *Bitmap) {
	if b == o {
		b.shrink(0)
		return
	}
	ocs := o.list()
	k, j := 0, 0
	for i := range b.cs {
		x := &b.cs[i]
		for j < len(ocs) && ocs[j].key < x.key {
			j++
		}
		if j < len(ocs) && ocs[j].key == x.key {
			x.andNotWith(&ocs[j])
		}
		if x.card() > 0 {
			b.cs[k] = *x
			k++
		}
	}
	b.shrink(k)
}

func (b *Bitmap) shrink(k int) {
	clear(b.cs[k:])
	b.cs = b.cs[:k]
	if cap(b.cs) > 2*k {
		b.cs = append(make([]container, 0, k), b.cs...)
	}
}
