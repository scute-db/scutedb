package db

import (
	"errors"
	"reflect"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/recovery"
)

type gap1NoRoom struct {
	bufpool.Source
}

func (gap1NoRoom) Allocate(page.Kind) (page.Page, error) { return nil, errInjected }

func TestTheLogFileOfADatabaseIsItsPathWithTheLogSuffix(t *testing.T) {
	for _, path := range []string{diskName, "dir/other.scute", "plain"} {
		if got, want := LogPath(path), path+LogSuffix; got != want {
			t.Fatalf("LogPath(%q) is %q, want %q", path, got, want)
		}
	}
	k := newDisk(64)
	d := k.create(t)
	if want := []string{diskName, diskName + LogSuffix}; !reflect.DeepEqual(k.fs.created, want) {
		t.Fatalf("Create made the files %q, want %q", k.fs.created, want)
	}
	if _, ok := k.fs.Durable(diskName + LogSuffix); !ok {
		t.Fatalf("after Create no file named %q is on the disk", diskName+LogSuffix)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	back := k.open(t)
	if want := []string{diskName, diskName + LogSuffix}; !reflect.DeepEqual(k.fs.opened, want) {
		t.Fatalf("Open opened the files %q, want %q", k.fs.opened, want)
	}
	if err := back.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestThePoolOfADatabaseUsesTheEvictionPolicyTheCallerAskedFor(t *testing.T) {
	for _, policy := range []bufpool.Policy{bufpool.LRU, bufpool.Clock, bufpool.LRUK} {
		t.Run(policy.String(), func(t *testing.T) {
			k := newDisk(64)
			k.opts.Policy = policy
			d := k.create(t)
			if got := d.Pool().Options().Policy; got != policy {
				t.Fatalf("a database created with the policy %s has a pool that evicts by %s", policy, got)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			back := k.open(t)
			if got := back.Pool().Options().Policy; got != policy {
				t.Fatalf("a database opened with the policy %s has a pool that evicts by %s", policy, got)
			}
			if err := back.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
	k := newDisk(64)
	k.opts.Policy = bufpool.Policy(77)
	if d, err := CreateWith(diskName, k.opts); d != nil || !errors.Is(err, bufpool.ErrBadOptions) {
		t.Fatalf("Create with a policy that does not exist returned %v, %v, want ErrBadOptions", d, err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open after the refused Create", n)
	}
}

func TestACreateThatFailsWhileWritingTheCatalogClosesBothFiles(t *testing.T) {
	k := newDisk(64)
	k.opts.source = func(s bufpool.Source) bufpool.Source { return gap1NoRoom{Source: s} }
	d, err := CreateWith(diskName, k.opts)
	if d != nil || !errors.Is(err, errInjected) {
		t.Fatalf("Create whose first catalog page could not be allocated returned %v, %v", d, err)
	}
	if want := []string{diskName, diskName + LogSuffix}; !reflect.DeepEqual(k.fs.created, want) {
		t.Fatalf("the failed Create made the files %q, want %q", k.fs.created, want)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles are still open after the failed Create, want none", n)
	}
}

func TestAnOpenThatFindsNoCatalogClosesBothFiles(t *testing.T) {
	k := newDisk(64)
	s, err := recovery.Create(k.fs, diskName, LogPath(diskName), bufpool.Options{Frames: 64})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles open before the Open under test", n)
	}
	d, err := OpenWith(diskName, k.opts)
	if d != nil || !errors.Is(err, ErrNoCatalog) {
		t.Fatalf("Open of a file that has pages and a log but no catalog returned %v, %v, want ErrNoCatalog", d, err)
	}
	if want := []string{diskName, diskName + LogSuffix}; !reflect.DeepEqual(k.fs.opened, want) {
		t.Fatalf("the failed Open opened the files %q, want %q", k.fs.opened, want)
	}
	if n := k.fs.handles(); n != 0 {
		t.Fatalf("%d handles are still open after the failed Open, want none", n)
	}
}
