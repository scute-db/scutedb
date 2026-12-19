package main

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

func expDurability() {
	if spec := os.Getenv(durKillEnv); spec != "" {
		durKillChild(spec)
		return
	}
	fmt.Print("STEP 0x13  Durability, and the lie of Write()\n\n")
	durChecksum()
	durTorn()
	durLie()
	durFsyncgate()
	durKillNine()
	durPowerCutDB()
	durCost()
	fmt.Print("8. WHAT IS PROMISED NOW\n\n")
	fmt.Print("   until the write-ahead log arrives in 0x14, a database file is\n")
	fmt.Print("   consistent only after a clean Checkpoint or Close. rows written\n")
	fmt.Print("   after the last checkpoint are lost by any crash, and a crash while\n")
	fmt.Print("   pages are being written in place can damage the file. a torn page is\n")
	fmt.Print("   caught by its checksum, but nothing can repair it yet: that is the\n")
	fmt.Print("   job of the log's full-page images. a whole page of the wrong age is\n")
	fmt.Print("   caught only when rows and indexes stop agreeing; when they still\n")
	fmt.Print("   agree, the file opens with a mix of old and new rows and says nothing.\n")
}

const durFile = "data.db"

func durStore() (*faultfs.FS, *pagestore.Store) {
	disk := faultfs.New()
	f, err := disk.Create(durFile)
	check(err)
	s, err := pagestore.CreateFile(f)
	check(err)
	check(disk.SyncDir("."))
	return disk, s
}

func durReopen(disk *faultfs.FS) *pagestore.Store {
	f, err := disk.OpenExisting(durFile)
	check(err)
	s, err := pagestore.OpenFile(f)
	check(err)
	return s
}

func durRaw(disk *faultfs.FS, id core.PageID) page.Page {
	f, err := disk.OpenExisting(durFile)
	check(err)
	defer f.Close()
	p, err := page.NewFile(f).ReadRaw(id)
	if err != nil {
		return make(page.Page, page.Size)
	}
	return p
}

func durFill(p page.Page, text string) page.Page {
	for at := page.HeaderSize; at < page.Size; at += len(text) {
		copy(p[at:], text)
	}
	return p
}

func durChecksum() {
	fmt.Print("1. A CHECKSUM IN EVERY PAGE HEADER\n\n")
	p := durFill(page.New(5, page.KindHeap), "scute ")
	p.SetItemCount(3)
	fmt.Printf("   a heap page in memory:   % 02X\n", []byte(p[:page.HeaderSize]))
	sealed := append(page.Page(nil), p...)
	sealed.Seal()
	fmt.Printf("   the same page on disk:   % 02X\n", []byte(sealed[:page.HeaderSize]))
	fmt.Printf("                            %s^^ ^^ ^^ ^^ CRC32-C = %08X\n\n", spaces(36), sealed.Checksum())
	fmt.Print("   page.File.Write copies the page, stamps the copy, writes the copy.\n")
	fmt.Print("   the caller's page keeps 00 00 00 00 there, so readers of a buffer\n")
	fmt.Print("   pool frame never see it change under them.\n\n")

	const rounds = 200000
	start := time.Now()
	var sink uint32
	for i := 0; i < rounds; i++ {
		sink ^= p.Sum()
	}
	per := time.Since(start) / rounds
	if sink == 1 {
		fmt.Print(" ")
	}
	fmt.Printf("   computing it costs %d ns per 4096-byte page (average of %d).\n\n", per.Nanoseconds(), rounds)
}

func spaces(n int) string { return string(bytes.Repeat([]byte{' '}, n)) }

func durTornOnce(sectors int) (page.Page, page.Page, page.Page, error) {
	disk, s := durStore()
	p, err := s.Allocate(page.KindBTreeLeaf)
	check(err)
	check(s.Write(durFill(p, "old version  ")))
	check(s.SetRoot(p.ID()))
	check(s.Checkpoint())
	old, err := s.Read(p.ID())
	check(err)
	fresh := durFill(page.New(p.ID(), page.KindBTreeLeaf), "NEW VERSION  ")
	fresh.SetItemCount(7)
	check(s.Write(fresh))
	disk.Crash(faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(string, int) int { return sectors },
	})
	back := durReopen(disk)
	defer back.Close()
	_, err = back.Read(p.ID())
	sealed := append(page.Page(nil), fresh...)
	sealed.Seal()
	return old, sealed, durRaw(disk, p.ID()), err
}

func durTorn() {
	fmt.Print("2. A TORN PAGE, CAUGHT\n\n")
	fmt.Print("   a checkpointed leaf is rewritten in place, and the power fails\n")
	fmt.Print("   after 3 of its 8 sectors reached the platter (fake disk, faultfs).\n\n")
	old, fresh, raw, err := durTornOnce(3)
	fmt.Print("   sector   bytes        holds\n")
	for sec := 0; sec < page.Size/faultfs.SectorSize; sec++ {
		lo, hi := sec*faultfs.SectorSize, (sec+1)*faultfs.SectorSize
		what := "?"
		switch {
		case bytes.Equal(raw[lo:hi], fresh[lo:hi]):
			what = "new"
		case bytes.Equal(raw[lo:hi], old[lo:hi]):
			what = "old"
		}
		fmt.Printf("   %d        %4d..%-4d   %s\n", sec, lo, hi-1, what)
	}
	fmt.Printf("\n   the header is in sector 0, so it is all new: kind %s, %d items.\n", raw.Kind(), raw.ItemCount())
	fmt.Printf("   it stores checksum %08X; the bytes on disk sum to %08X.\n", raw.Checksum(), raw.Sum())
	fmt.Printf("   Read says: %v\n\n", err)

	fmt.Print("   the same crash, keeping 0 to 8 sectors:\n\n")
	fmt.Print("   sectors kept   Read gives\n")
	caught := 0
	for k := 0; k <= page.Size/faultfs.SectorSize; k++ {
		keep := k
		if k == page.Size/faultfs.SectorSize {
			keep = math.MaxInt
		}
		old, fresh, raw, err := durTornOnce(keep)
		what := "?"
		switch {
		case errors.Is(err, page.ErrChecksum):
			what = "ErrChecksum (wrapped in pagestore.ErrCorrupt)"
			caught++
		case err == nil && bytes.Equal(raw, old):
			what = "the old page, whole"
		case err == nil && bytes.Equal(raw, fresh):
			what = "the new page, whole"
		}
		fmt.Printf("   %d              %s\n", k, what)
	}
	fmt.Printf("\n   %d of the 7 torn versions caught; 0 and 8 are not torn at all.\n\n", caught)
}

func durLie() {
	fmt.Print("3. THE LIE OF WRITE()\n\n")
	const n = 100
	results := map[string][2]int{}
	for _, how := range []string{"kill -9", "power cut"} {
		disk, s := durStore()
		var kept []core.PageID
		for i := 0; i < n; i++ {
			p, err := s.Allocate(page.KindHeap)
			check(err)
			check(s.Write(durFill(p, fmt.Sprintf("checkpointed %d ", i))))
			kept = append(kept, p.ID())
		}
		check(s.SetRoot(kept[0]))
		check(s.Checkpoint())
		var late []core.PageID
		for i := 0; i < n; i++ {
			p, err := s.Allocate(page.KindHeap)
			check(err)
			check(s.Write(durFill(p, fmt.Sprintf("written late %d ", i))))
			late = append(late, p.ID())
		}
		ops, err := disk.Pending(durFile)
		check(err)
		if how == "kill -9" {
			fmt.Printf("   %d checkpointed pages, then %d more written. every Write returned nil.\n", n, n)
			fmt.Printf("   %d writes (growth, allocations, contents) sit in the cache, none on disk.\n\n", len(ops))
			disk.Restart()
		} else {
			disk.Crash(faultfs.KeepNone())
		}
		back := durReopen(disk)
		inFile := 0
		for _, id := range late {
			if bytes.Contains(durRaw(disk, id), []byte("written late")) {
				inFile++
			}
		}
		intact := 0
		for i, id := range kept {
			p, err := back.Read(id)
			if err == nil && bytes.Contains(p, []byte(fmt.Sprintf("checkpointed %d ", i))) {
				intact++
			}
		}
		results[how] = [2]int{inFile, intact}
		check(back.Close())
	}
	fmt.Print("   after          late pages in the file   checkpointed pages intact\n")
	for _, how := range []string{"kill -9", "power cut"} {
		fmt.Printf("   %-14s %3d of %d                %3d of %d\n", how, results[how][0], n, results[how][1], n)
	}
	fmt.Print("\n   a kill ends the process, not the kernel: its cache still writes the\n")
	fmt.Print("   late pages out. a power cut loses the cache. either way the meta\n")
	fmt.Print("   page never heard of the late pages, so the store reopens at its\n")
	fmt.Print("   last checkpoint.\n\n")

	survived := 0
	const cuts = 20
	for seed := int64(1); seed <= cuts; seed++ {
		disk, s := durStore()
		var ids []core.PageID
		for i := 0; i < 10; i++ {
			p, err := s.Allocate(page.KindHeap)
			check(err)
			check(s.Write(durFill(p, fmt.Sprintf("page %d ", i))))
			ids = append(ids, p.ID())
		}
		check(s.SetRoot(ids[0]))
		check(s.Checkpoint())
		for i := 0; i < 10; i++ {
			p, err := s.Allocate(page.KindHeap)
			check(err)
			check(s.Write(durFill(p, "after ")))
		}
		disk.Crash(faultfs.RandomPlan(seed))
		back := durReopen(disk)
		ok := back.Root() == ids[0] && back.Verify() == nil
		for i, id := range ids {
			p, err := back.Read(id)
			ok = ok && err == nil && bytes.Contains(p, []byte(fmt.Sprintf("page %d ", i)))
		}
		if ok {
			survived++
		}
		check(back.Close())
	}
	fmt.Printf("   %d power cuts with random kept and torn writes after a checkpoint:\n", cuts)
	fmt.Printf("   %d of %d reopened with every checkpointed page whole.\n\n", survived, cuts)
}

func durFsyncgate() {
	fmt.Print("4. FSYNCGATE: A FAILED FSYNC, THEN A RETRY THAT LIES\n\n")
	disk, s := durStore()
	var ids []core.PageID
	for i := 0; i < 10; i++ {
		p, err := s.Allocate(page.KindHeap)
		check(err)
		check(s.Write(durFill(p, "precious ")))
		ids = append(ids, p.ID())
	}
	disk.FailSyncs(durFile, 1)
	err := s.Checkpoint()
	fmt.Printf("   Checkpoint      -> %v\n", err)
	fmt.Printf("   Checkpoint      -> %v\n", s.Checkpoint())
	f, ferr := disk.OpenExisting(durFile)
	check(ferr)
	fmt.Printf("   raw fsync retry -> %v   (it 'succeeds')\n", f.Sync())
	cached := 0
	for _, id := range ids {
		b := make([]byte, page.Size)
		_, rerr := f.ReadAt(b, page.Offset(id))
		check(rerr)
		if bytes.Contains(b, []byte("precious")) {
			cached++
		}
	}
	check(f.Close())
	s.Discard()
	disk.Crash(faultfs.KeepAll())
	onDisk := 0
	for _, id := range ids {
		if bytes.Contains(durRaw(disk, id), []byte("precious")) {
			onDisk++
		}
	}
	fmt.Printf("\n   before the power cut, reads showed %d of %d pages.\n", cached, len(ids))
	fmt.Printf("   after it, %d of %d were on the disk. the retry wrote nothing.\n", onDisk, len(ids))
	fmt.Print("   so the store poisons itself on the first failed fsync and never\n")
	fmt.Print("   retries.\n\n")
	durReopenAfterFsyncgate()
}

func durReopenAfterFsyncgate() {
	disk, s := durStore()
	var ids []core.PageID
	for i := 0; i < 10; i++ {
		p, err := s.Allocate(page.KindHeap)
		check(err)
		check(s.Write(durFill(p, "checkpointed ")))
		ids = append(ids, p.ID())
	}
	check(s.SetRoot(ids[0]))
	check(s.Checkpoint())
	for _, id := range ids {
		check(s.Write(durFill(page.New(id, page.KindHeap), "rewritten ")))
	}
	disk.FailSyncs(durFile, 1)
	err := s.Checkpoint()
	fmt.Printf("   the way back is a reopen. %d checkpointed pages are rewritten in\n", len(ids))
	fmt.Print("   place, then a checkpoint's fsync fails:\n\n")
	fmt.Printf("   Checkpoint      -> %v\n\n", err)
	fmt.Print("   then a kill -9 and a reopen.\n\n")
	disk.Restart()
	count := func(st *pagestore.Store) int {
		n := 0
		for _, id := range ids {
			p, err := st.Read(id)
			if err == nil && bytes.Contains(p, []byte("rewritten ")) {
				n++
			}
		}
		return n
	}
	back := durReopen(disk)
	shown := count(back)
	check(back.Discard())
	disk.Crash(faultfs.KeepNone())
	after := durReopen(disk)
	kept := count(after)
	check(after.Close())
	fmt.Printf("   the reopened store shows the rewrite on %d of %d pages, and after\n", shown, len(ids))
	fmt.Printf("   a power cut straight after the reopen, %d of %d still read back that way.\n", kept, len(ids))
	fmt.Print("   the failed fsync had dropped those writes from the disk while the\n")
	fmt.Print("   cache kept showing them. Open writes every page it hands out back\n")
	fmt.Print("   from the cache and fsyncs once, so what it shows is what is on disk.\n\n")
}
