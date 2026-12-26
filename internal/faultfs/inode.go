package faultfs

type op struct {
	id      uint64
	trunc   bool
	off     int64
	data    []byte
	evicted bool
}

type inode struct {
	name    string
	cache   []byte
	base    []byte
	pending []op
	nextID  uint64
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }

func resize(img []byte, size int64) []byte {
	if size <= int64(len(img)) {
		return img[:size]
	}
	return append(img, make([]byte, size-int64(len(img)))...)
}

func (o op) apply(img []byte, n int) []byte {
	if o.trunc {
		return resize(img, o.off)
	}
	if n <= 0 {
		return img
	}
	end := o.off + int64(n)
	if end > int64(len(img)) {
		img = resize(img, end)
	}
	copy(img[o.off:end], o.data[:n])
	return img
}

func (n *inode) record(o op) {
	o.id = n.nextID
	n.nextID++
	n.cache = o.apply(n.cache, len(o.data))
	n.pending = append(n.pending, o)
}

func (n *inode) settle(upto uint64, durable bool) {
	k := 0
	for k < len(n.pending) && n.pending[k].id < upto {
		if o := n.pending[k]; durable || o.evicted {
			n.base = o.apply(n.base, len(o.data))
		}
		k++
	}
	n.pending = append([]op(nil), n.pending[k:]...)
}

func (n *inode) durableView() []byte {
	img := clone(n.base)
	for _, o := range n.pending {
		if o.evicted {
			img = o.apply(img, len(o.data))
		}
	}
	return img
}

func (n *inode) crashImage(plan CrashPlan) []byte {
	img := n.base
	for i, o := range n.pending {
		size := len(o.data)
		keep := o.evicted
		if !keep && plan.Keep != nil && plan.Keep(n.name, i) {
			keep = true
			if !o.trunc && plan.Tear != nil {
				size = tornLen(o.off, size, plan.Tear(n.name, i))
			}
		}
		if keep {
			img = o.apply(img, size)
		}
	}
	return img
}

func tornLen(off int64, n int, sectors int) int {
	if sectors <= 0 {
		return 0
	}
	first := off / SectorSize
	last := (off + int64(n) - 1) / SectorSize
	if int64(sectors) > last-first {
		return n
	}
	return int((first+int64(sectors))*SectorSize - off)
}
