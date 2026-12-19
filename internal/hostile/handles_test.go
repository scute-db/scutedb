package hostile

import (
	"bytes"
	"errors"
	"io/fs"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

type death struct {
	name string
	kill func(*faultfs.FS)
	want error
}

var deaths = []death{
	{"the process is killed", func(f *faultfs.FS) { f.Restart() }, faultfs.ErrClosed},
	{"the power fails", func(f *faultfs.FS) { f.Crash(faultfs.KeepAll()) }, faultfs.ErrCrashed},
}

func failedOps(err error, op string) int {
	if err == nil {
		return 0
	}
	n := 0
	if pe, ok := err.(*fs.PathError); ok && pe.Op == op {
		n++
	}
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			n += failedOps(e, op)
		}
	case interface{ Unwrap() error }:
		n += failedOps(u.Unwrap(), op)
	}
	return n
}

type opened struct {
	s   *pagestore.Store
	err error
}

func dieInsideTheFirstSync(t *testing.T, d *Disk, kill func(*faultfs.FS), call func() (*pagestore.Store, error)) opened {
	t.Helper()
	g := d.FS.GateSync(d.Name)
	done := make(chan opened, 1)
	go func() {
		s, err := call()
		done <- opened{s, err}
	}()
	select {
	case <-g.Waiting():
	case r := <-done:
		t.Fatalf("the call returned (%v) without ever syncing the file", r.err)
	}
	kill(d.FS)
	g.Release()
	return <-done
}

func TestCreateClosesTheFileAStoreCouldNotBeBuiltOnAndReportsThatClose(t *testing.T) {
	for _, way := range deaths {
		t.Run(way.name, func(t *testing.T) {
			d := New()
			r := dieInsideTheFirstSync(t, d, way.kill, d.Create)
			if r.s != nil || !errors.Is(r.err, way.want) {
				t.Fatalf("Create that died inside its sync gave store %v, error %v", r.s != nil, r.err)
			}
			if n := failedOps(r.err, "sync"); n != 1 {
				t.Fatalf("the error names %d failed syncs, want 1: %v", n, r.err)
			}
			if n := failedOps(r.err, "close"); n != 1 {
				t.Fatalf("Create closed its file %d times after the store refused it, want 1: %v", n, r.err)
			}
		})
	}
}

func TestOpenClosesTheFileAStoreCouldNotBeLoadedFromAndReportsThatClose(t *testing.T) {
	for _, way := range deaths {
		t.Run(way.name, func(t *testing.T) {
			d, id, clean := seeded(t)
			r := dieInsideTheFirstSync(t, d, way.kill, d.Open)
			if r.s != nil || !errors.Is(r.err, way.want) {
				t.Fatalf("Open that died inside its sync gave store %v, error %v", r.s != nil, r.err)
			}
			if n := failedOps(r.err, "sync"); n != 1 {
				t.Fatalf("the error names %d failed syncs, want 1: %v", n, r.err)
			}
			if n := failedOps(r.err, "close"); n != 1 {
				t.Fatalf("Open closed its file %d times after the store refused it, want 1: %v", n, r.err)
			}
			s, err := d.Open()
			if err != nil {
				t.Fatalf("the file does not open after the failed Open: %v", err)
			}
			p, err := s.Read(id)
			if err != nil || !bytes.Equal(p[page.HeaderSize:], clean[page.HeaderSize:]) || s.Root() != id {
				t.Fatalf("the failed Open changed the checkpointed page: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDamageClosesItsFileEvenWhenThePatchFailsAndReportsBothFailures(t *testing.T) {
	for _, way := range deaths {
		t.Run(way.name, func(t *testing.T) {
			d, id, _ := seeded(t)
			before, err := d.Read(id)
			if err != nil {
				t.Fatal(err)
			}
			edits := 0
			err = d.Damage(id, true, func(p page.Page) {
				edits++
				Xor(page.HeaderSize, 0xFF)(p)
				way.kill(d.FS)
			})
			if edits != 1 || !errors.Is(err, way.want) {
				t.Fatalf("Damage that died after its edit ran the edit %d times and gave %v", edits, err)
			}
			if n := failedOps(err, "write"); n != 1 {
				t.Fatalf("the error names %d failed writes, want 1: %v", n, err)
			}
			if n := failedOps(err, "close"); n != 1 {
				t.Fatalf("Damage closed its file %d times after the failed patch, want 1: %v", n, err)
			}
			after, err := d.Read(id)
			if err != nil || !bytes.Equal(after, before) {
				t.Fatalf("the patch that failed still changed the page: %v", err)
			}
		})
	}
}

func TestACleanDamageAndACleanReadReportNoCloseFailure(t *testing.T) {
	d, id, _ := seeded(t)
	if err := d.Damage(id, true, Xor(page.HeaderSize, 0x01)); err != nil {
		t.Fatalf("a clean Damage gave %v", err)
	}
	p, err := d.Read(id)
	if err != nil || p.Verify() != nil {
		t.Fatalf("a clean Read gave %v, verify %v", err, p.Verify())
	}
	if _, err := d.Read(4000); !errors.Is(err, ErrNoPage) || failedOps(err, "close") != 0 {
		t.Fatalf("a Read past the end gave %v", err)
	}
}
