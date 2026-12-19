package db

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/scute-db/scutedb/internal/page"
)

func damagedSeed(f *testing.F) []byte {
	path := filepath.Join(f.TempDir(), "seed.db")
	d, err := CreateWith(path, Options{Frames: 32})
	if err != nil {
		f.Fatal(err)
	}
	tb, err := d.CreateTable("users", userCols, []string{"id"})
	if err != nil {
		f.Fatal(err)
	}
	if err := d.CreateIndex("users", unique("by_email", "email")); err != nil {
		f.Fatal(err)
	}
	fill(f, tb, 0, 120, 40)
	if err := d.Close(); err != nil {
		f.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		f.Fatal(err)
	}
	return b
}

func FuzzOpenNeverPanicsOnADamagedFile(f *testing.F) {
	seed := damagedSeed(f)
	pages := len(seed) / page.Size
	for p := 0; p < pages && p < 12; p++ {
		f.Add(uint16(p), uint16(20), []byte{0xFF})
		f.Add(uint16(p), uint16(4), []byte{0x01})
		f.Add(uint16(p), uint16(page.Size-40), []byte{0x80, 0x01, 0x02})
	}
	f.Fuzz(func(t *testing.T, which uint16, off uint16, mask []byte) {
		b := append([]byte(nil), seed...)
		at := int(which)%pages*page.Size + int(off)%page.Size
		for i, m := range mask {
			if at+i < len(b) {
				b[at+i] ^= m
			}
		}
		path := filepath.Join(t.TempDir(), "x.db")
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenWith(path, Options{Frames: 16})
		if err != nil {
			return
		}
		_ = d.Check()
		for _, name := range d.Tables() {
			tb, err := d.Table(name)
			if err != nil {
				continue
			}
			for _, ix := range tb.Def().Indexes {
				if it, err := tb.IndexScan(nil, ix.Name, nil, nil); err == nil {
					for it.Next() {
					}
				}
			}
			if it, err := tb.Scan(nil); err == nil {
				for it.Next() {
				}
			}
			_, _ = tb.Get(nil, pk(7))
		}
		_ = d.store.Discard()
	})
}
