package heap

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func fuzzSeedPage() page.Page {
	p := emptyPage()
	insertAt(p, live("alpha", 20), 0)
	b, _ := insertAt(p, live("bravo", 40), 0)
	insertAt(p, copyForm(core.RowID{Page: 2, Slot: 1}, TupleHeader{}, []byte("copy")), flagCopy)
	c, _ := insertAt(p, live("charlie", 10), 0)
	forward(p, int(b), core.RowID{Page: 9, Slot: 3})
	bury(p, int(c))
	return p
}

func fuzzBases() []page.Page {
	full := emptyPage()
	for i := 0; ; i++ {
		if _, ok := insertAt(full, live("f", i%90), 0); !ok {
			break
		}
	}
	holes := append(page.Page(nil), full...)
	for i := 0; i < count(holes); i += 2 {
		release(holes, i)
	}
	return []page.Page{fuzzSeedPage(), emptyPage(), full, holes}
}

func FuzzSlottedPageValidateNeverPanics(f *testing.F) {
	f.Add(uint8(0), []byte{})
	f.Add(uint8(1), []byte{0, 7, 3})
	f.Add(uint8(2), []byte{0, 24, 0xFF, 0x0F, 0xF0, 1})
	f.Add(uint8(3), []byte{0, 31, 2, 0, 9, 0xFF})
	bases := fuzzBases()
	f.Fuzz(func(t *testing.T, base uint8, patch []byte) {
		p := append(page.Page(nil), bases[int(base)%len(bases)]...)
		for i := 0; i+2 < len(patch); i += 3 {
			p[(int(patch[i])<<8|int(patch[i+1]))%page.Size] = patch[i+2]
		}
		id := p.ID()
		if ValidatePage(p, id) != nil {
			if _, err := Inspect(p); err == nil {
				t.Fatal("inspect accepted a page validate refused")
			}
			return
		}
		info, err := Inspect(p)
		if err != nil {
			t.Fatalf("inspect refused a valid page: %v", err)
		}
		before := views(p)
		free := avail(p)
		q := append(page.Page(nil), p...)
		compact(q)
		if err := ValidatePage(q, id); err != nil {
			t.Fatalf("compacting a valid page broke it: %v", err)
		}
		if fmt.Sprint(views(q)) != fmt.Sprint(before) || avail(q) != free {
			t.Fatal("compaction changed slot contents or free space")
		}
		if gap(q) != free {
			t.Fatalf("after compaction the gap is %d, free space is %d", gap(q), free)
		}
		if i, ok := insertAt(q, live("fuzz", 30), 0); ok {
			if err := ValidatePage(q, id); err != nil {
				t.Fatalf("insert into a valid page broke it: %v", err)
			}
			if slotAt(q, int(i)).state != Live {
				t.Fatal("inserted slot is not live")
			}
		}
		for _, s := range info.Slots {
			if s.State != Live || s.Copy {
				continue
			}
			r := append(page.Page(nil), p...)
			if rewrite(r, int(s.Slot), live("grown", 200)) {
				if err := ValidatePage(r, id); err != nil {
					t.Fatalf("rewrite of slot %d broke the page: %v", s.Slot, err)
				}
			}
			break
		}
	})
}

func FuzzHeapMatchesAMap(f *testing.F) {
	f.Add([]byte{0, 10, 0, 200, 1, 0, 90, 2, 0, 3, 0, 4, 0})
	f.Add(bytes.Repeat([]byte{0, 250, 1, 1, 250}, 30))
	f.Fuzz(func(t *testing.T, script []byte) {
		md := newModel(t, 4)
		for i := 0; i+2 < len(script) && i < 600; i += 3 {
			op, a, b := script[i]%5, int(script[i+1]), int(script[i+2])
			size := a * b % (MaxRecordSize + 1)
			pick := func() (core.RowID, bool) {
				if len(md.order) == 0 {
					return core.RowID{}, false
				}
				return md.order[a%len(md.order)], true
			}
			switch op {
			case 0:
				rec := md.record(size)
				rid, err := md.h.Insert(rec)
				if err != nil {
					t.Fatal(err)
				}
				md.live[rid] = rec
				md.order = append(md.order, rid)
			case 1:
				if rid, ok := pick(); ok && !md.dead[rid] {
					rec := md.record(size)
					mustUpdate(t, md.h, rid, rec)
					md.live[rid] = rec
				}
			case 2:
				if rid, ok := pick(); ok && !md.dead[rid] {
					if err := md.h.Delete(rid); err != nil {
						t.Fatal(err)
					}
					delete(md.live, rid)
					md.dead[rid] = true
				}
			case 3:
				if rid, ok := pick(); ok && md.dead[rid] {
					if err := md.h.Reclaim(rid); err != nil {
						t.Fatal(err)
					}
					delete(md.dead, rid)
					md.forget(rid)
				}
			case 4:
				if rid, ok := pick(); ok && !md.dead[rid] {
					mustRead(t, md.h, rid, md.live[rid])
				}
			}
			noPins(t, md.pool)
		}
		md.check()
	})
}
