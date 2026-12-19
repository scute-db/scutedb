package disktree

import (
	"errors"
	"math/rand"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/hostile"
	"github.com/scute-db/scutedb/internal/nodepage"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

type fileTree struct {
	t      *testing.T
	disk   *hostile.Disk
	root   core.PageID
	pages  int
	opts   Options
	reseal bool
}

func buildFileTree(t *testing.T, o Options, n int, reseal bool) *fileTree {
	t.Helper()
	disk := hostile.New()
	store, err := disk.Create()
	if err != nil {
		t.Fatal(err)
	}
	tr, root, err := CreateWith(newPool(t, store, 8, bufpool.LRU, bufpool.WriteBack), o)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetRoot(root); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		mustPut(t, tr, wideKey(i), ridOf(i))
	}
	if s := mustValidate(t, tr); s.Height != 3 {
		t.Fatalf("test tree has height %d, want 3", s.Height)
	}
	if err := tr.Pool().FlushAll(); err != nil {
		t.Fatal(err)
	}
	pages := int(store.Meta().NextPage)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return &fileTree{t: t, disk: disk, root: root, pages: pages, opts: o, reseal: reseal}
}

func (d *fileTree) node(id core.PageID) nodepage.Node {
	d.t.Helper()
	p, err := d.disk.Read(id)
	if err != nil {
		d.t.Fatal(err)
	}
	n, err := nodepage.Load(p)
	if err != nil {
		d.t.Fatal(err)
	}
	return n
}

func (d *fileTree) put(n nodepage.Node) {
	d.t.Helper()
	if err := d.disk.Damage(n.Page.ID(), d.reseal, hostile.Replace(n.Page)); err != nil {
		d.t.Fatal(err)
	}
}

func (d *fileTree) leaves() []core.PageID {
	id := d.root
	n := d.node(id)
	for !n.Leaf() {
		id = n.Child(0)
		n = d.node(id)
	}
	var out []core.PageID
	for id != 0 {
		out = append(out, id)
		id = d.node(id).Next()
	}
	return out
}

func (d *fileTree) validate() error {
	d.t.Helper()
	store, err := d.disk.Open()
	if err != nil {
		d.t.Fatalf("the page store itself refused the file: %v", err)
	}
	defer store.Discard()
	tr, err := OpenWith(newPool(d.t, store, 5, bufpool.LRU, bufpool.WriteBack), d.root, d.opts)
	if err != nil {
		return err
	}
	err = tr.Validate()
	noPins(d.t, tr, "Validate")
	poke(d.t, tr)
	return err
}

func TestTreeDamageInARealFileIsCaughtByTheChecksumAndUnderARestampByValidate(t *testing.T) {
	eachMode(t, func(t *testing.T, o Options) {
		cases := []struct {
			name    string
			corrupt func(d *fileTree)
			want    error
		}{
			{"a leaf link skips its neighbour", func(d *fileTree) {
				l := d.leaves()
				n := d.node(l[3])
				n.SetNext(l[5])
				d.put(n)
			}, ErrCorrupt},
			{"the last leaf links back to the first", func(d *fileTree) {
				l := d.leaves()
				n := d.node(l[len(l)-1])
				n.SetNext(l[0])
				d.put(n)
			}, ErrCorrupt},
			{"a child sits at the wrong level", func(d *fileTree) {
				root := d.node(d.root)
				if err := root.SetChild(0, d.leaves()[0]); err != nil {
					d.t.Fatal(err)
				}
				d.put(root)
			}, ErrCorrupt},
			{"a child points back at the root", func(d *fileTree) {
				mid := d.node(d.node(d.root).Child(1))
				if err := mid.SetChild(0, d.root); err != nil {
					d.t.Fatal(err)
				}
				d.put(mid)
			}, ErrCorrupt},
			{"two children point at the same page", func(d *fileTree) {
				root := d.node(d.root)
				if err := root.SetChild(1, root.Child(0)); err != nil {
					d.t.Fatal(err)
				}
				d.put(root)
			}, ErrCorrupt},
			{"a leaf is full of garbage", func(d *fileTree) {
				n := d.node(d.leaves()[2])
				rand.New(rand.NewSource(1)).Read(n.Page[page.HeaderSize:])
				d.put(n)
			}, ErrCorrupt},
			{"a leaf now says it is a heap page", func(d *fileTree) {
				n := d.node(d.leaves()[1])
				n.SetKind(page.KindHeap)
				d.put(n)
			}, nodepage.ErrBadKind},
			{"a child points at a page the store never handed out", func(d *fileTree) {
				mid := d.node(d.node(d.root).Child(0))
				if err := mid.SetChild(1, 9999); err != nil {
					d.t.Fatal(err)
				}
				d.put(mid)
			}, pagestore.ErrBadPageID},
		}
		for _, c := range cases {
			raw := buildFileTree(t, o, 2000, false)
			c.corrupt(raw)
			if err := raw.validate(); !errors.Is(err, page.ErrChecksum) || !errors.Is(err, pagestore.ErrCorrupt) || errors.Is(err, nodepage.ErrBadKind) || errors.Is(err, pagestore.ErrBadPageID) {
				t.Fatalf("%s, old checksum kept: Validate gave %v, want only the checksum error", c.name, err)
			}
			sealed := buildFileTree(t, o, 2000, true)
			c.corrupt(sealed)
			err := sealed.validate()
			if errors.Is(err, page.ErrChecksum) {
				t.Fatalf("%s, checksum restamped: a read still failed the checksum: %v", c.name, err)
			}
			if !errors.Is(err, c.want) {
				t.Fatalf("%s, checksum restamped: Validate gave %v, want %v", c.name, err, c.want)
			}
		}
	})
}

func TestRandomBytesFlippedInATreeFileNeverPanicAndNeverSlipPastAnHonestChecksum(t *testing.T) {
	r := rand.New(rand.NewSource(29))
	rounds := 120
	if testing.Short() {
		rounds = 30
	}
	caught, silent := 0, 0
	for i := 0; i < rounds; i++ {
		o := Options{Concurrency: modes[i%len(modes)]}
		raw := buildFileTree(t, o, 2000, false)
		id := core.PageID(1 + r.Intn(raw.pages-1))
		mask := make([]byte, 1+r.Intn(4))
		for j := range mask {
			mask[j] = byte(1 + r.Intn(255))
		}
		at := page.HeaderSize + r.Intn(page.Size-page.HeaderSize)
		if r.Intn(3) == 0 {
			at = r.Intn(12)
		}
		edit := hostile.Xor(at, mask...)
		if err := raw.disk.Damage(id, false, edit); err != nil {
			t.Fatal(err)
		}
		if err := raw.validate(); !errors.Is(err, page.ErrChecksum) {
			t.Fatalf("round %d, page %d, byte %d: a flip under the old checksum gave %v", i, id, at, err)
		}
		sealed := buildFileTree(t, o, 2000, true)
		if err := sealed.disk.Damage(id, true, edit); err != nil {
			t.Fatal(err)
		}
		switch err := sealed.validate(); {
		case errors.Is(err, page.ErrChecksum):
			t.Fatalf("round %d, page %d, byte %d: restamped, yet the checksum failed: %v", i, id, at, err)
		case err == nil:
			silent++
		default:
			caught++
		}
	}
	if caught == 0 {
		t.Fatal("no restamped flip was caught by the tree's own checks")
	}
	t.Logf("%d flips: the old checksum caught all %d; restamped, Validate caught %d and %d fell in bytes no rule covers", rounds, rounds, caught, silent)
}
