package main

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/disktree"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/heap"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/recovery"
	"github.com/scute-db/scutedb/internal/wal"
)

const (
	walData = "data.db"
	walLog  = "wal"
)

func expWAL() {
	if spec := os.Getenv(walKillEnv); spec != "" {
		walKillChild(spec)
		return
	}
	fmt.Print("STEP 0x14  Write-ahead log\n\n")
	walRecord()
	walRule()
	walCrash()
	walTorn()
	walGroup()
	walDB()
	fmt.Print("10. WHAT IS PROMISED NOW\n\n")
	fmt.Print("   Commit returns when the log is on the disk. from then on every\n")
	fmt.Print("   change made before it survives a kill and a power cut: restart\n")
	fmt.Print("   replays the log over the data file, repairs torn pages from full\n")
	fmt.Print("   images, and ends with a checkpoint. every mini-transaction whose\n")
	fmt.Print("   log record reached the disk is there, and every tree and heap\n")
	fmt.Print("   checks out on its own. there are no transactions yet: an insert is\n")
	fmt.Print("   one record for the row and one for each index entry, and a crash\n")
	fmt.Print("   between two of them, in work that was never committed, leaves a row\n")
	fmt.Print("   without an entry. taking back half-done work is undo: 0x15 and 0x16.\n")
}

func walStore(d fileio.FS, frames int) *recovery.Store {
	s, err := recovery.Create(d, walData, walLog, bufpool.Options{Frames: frames})
	check(err)
	return s
}

func walOpen(d fileio.FS, frames int) (*recovery.Store, recovery.Report) {
	s, rep, err := recovery.Open(d, walData, walLog, bufpool.Options{Frames: frames})
	check(err)
	return s, rep
}

func walLast(s *recovery.Store, from wal.LSN) (wal.Record, wal.LSN) {
	r := s.Log.Reader(from)
	var last wal.Record
	var at wal.LSN
	for {
		rec, lsn, err := r.Next()
		if errors.Is(err, io.EOF) {
			return last, at
		}
		check(err)
		last, at = rec, lsn
	}
}

func walDescribe(rec wal.Record, lsn wal.LSN) {
	lr, err := bufpool.DecodeLogRecord(rec.Payload)
	check(err)
	fmt.Printf("   record at LSN %d: type %s, %d bytes (41 header + %d payload), %d entries\n",
		lsn, wal.TypeName(rec.Type), wal.RecordHeaderSize+len(rec.Payload), len(rec.Payload), len(lr.Entries))
	for _, e := range lr.Entries {
		switch e.Kind {
		case bufpool.EntryImage:
			fmt.Printf("     %-5s page %d: the whole %d-byte page\n", e.Kind, e.Page, len(e.Image))
		case bufpool.EntryDiff:
			fmt.Printf("     %-5s page %d: %d changed byte ranges\n", e.Kind, e.Page, len(e.Ranges))
			for i, r := range e.Ranges {
				if i == 4 {
					fmt.Printf("            ... %d more\n", len(e.Ranges)-4)
					break
				}
				show := r.Data
				if len(show) > 12 {
					show = show[:12]
				}
				fmt.Printf("            at %4d, %3d bytes: % 02X\n", r.Off, len(r.Data), show)
			}
		case bufpool.EntryAlloc:
			fmt.Printf("     %-5s page %d as a %s page\n", e.Kind, e.Page, e.PageKind)
		default:
			fmt.Printf("     %-5s page %d\n", e.Kind, e.Page)
		}
	}
}

func walRecord() {
	fmt.Print("1. ONE MINI-TRANSACTION, ONE LOG RECORD\n\n")
	d := faultfs.New()
	s := walStore(d, 16)
	tr, root, err := disktree.Create(s.Pool)
	check(err)
	rec, lsn := walLast(s, 0)
	fmt.Print("   creating a B+Tree allocates its root leaf:\n")
	walDescribe(rec, lsn)
	_, err = s.Checkpoint()
	check(err)
	fmt.Print("\n   after a checkpoint every page is clean. the first change to the\n")
	fmt.Print("   root logs a full image of it (Postgres's full_page_writes):\n")
	tail := s.Log.Tail()
	check(tr.Put([]byte("apple"), core.RowID{Page: 7, Slot: 1}))
	rec, lsn = walLast(s, tail)
	walDescribe(rec, lsn)
	fmt.Print("\n   the next change to the same page logs only the bytes that moved:\n")
	tail = s.Log.Tail()
	check(tr.Put([]byte("banana"), core.RowID{Page: 7, Slot: 2}))
	rec, lsn = walLast(s, tail)
	walDescribe(rec, lsn)
	fmt.Printf("\n   root page %d, pageLSN %d: the frame remembers its last record.\n\n", root, walPageLSN(s, root))
	check(s.Close())
}

func walPageLSN(s *recovery.Store, id core.PageID) wal.LSN {
	f, err := s.Pool.Fetch(id)
	check(err)
	lsn := f.PageLSN()
	check(s.Pool.Unpin(f, false))
	return lsn
}

type walEvent struct {
	sync bool
	page core.PageID
	at   int
	need wal.LSN
}

type walFS struct {
	*faultfs.FS
	mu     sync.Mutex
	events []walEvent
	log    *wal.Log
	cursor wal.LSN
	last   map[core.PageID]wal.LSN
}

type walFile struct {
	fileio.File
	fs   *walFS
	name string
}

func (w *walFS) Create(name string) (fileio.File, error) {
	f, err := w.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &walFile{File: f, fs: w, name: name}, nil
}

func (w *walFS) catchUp() {
	r := w.log.Reader(w.cursor)
	for {
		rec, lsn, err := r.Next()
		if errors.Is(err, io.EOF) {
			return
		}
		check(err)
		w.cursor = lsn + wal.LSN(wal.RecordHeaderSize+len(rec.Payload))
		if rec.Type != wal.TypeMTR {
			continue
		}
		lr, err := bufpool.DecodeLogRecord(rec.Payload)
		check(err)
		for _, e := range lr.Entries {
			w.last[e.Page] = w.cursor
		}
	}
}

func (f *walFile) WriteAt(p []byte, off int64) (int, error) {
	if f.name == walData && off > 0 && off%page.Size == 0 && len(p) == page.Size {
		f.fs.mu.Lock()
		e := walEvent{page: core.PageID(off / page.Size)}
		if f.fs.log != nil {
			f.fs.catchUp()
			e.need = f.fs.last[e.page]
			img, _ := f.fs.Durable(walLog)
			e.at = len(img)
		}
		f.fs.events = append(f.fs.events, e)
		f.fs.mu.Unlock()
	}
	return f.File.WriteAt(p, off)
}

func (f *walFile) Datasync() error {
	err := f.File.Datasync()
	if err == nil && f.name == walLog {
		img, _ := f.fs.Durable(walLog)
		f.fs.mu.Lock()
		f.fs.events = append(f.fs.events, walEvent{sync: true, at: len(img)})
		f.fs.mu.Unlock()
	}
	return err
}

func walRule() {
	fmt.Print("2. THE WRITE-AHEAD RULE, SEEN IN THE ORDER OF WRITES\n\n")
	fmt.Print("   a pool of 3 frames and a growing heap: new pages push old ones out,\n")
	fmt.Print("   and a page may reach the data file only after the log on disk holds\n")
	fmt.Print("   the last record that changed it.\n\n")
	d := &walFS{FS: faultfs.New(), last: map[core.PageID]wal.LSN{}}
	s := walStore(d, 3)
	d.mu.Lock()
	d.log, d.cursor, d.events = s.Log, wal.HeaderSize, nil
	d.mu.Unlock()
	h, _, err := heap.Create(s.Pool)
	check(err)
	for i := 0; i < 40; i++ {
		_, err := h.Insert(make([]byte, 600))
		check(err)
	}
	check(s.Pool.FlushAll())
	d.mu.Lock()
	events := d.events
	d.mu.Unlock()
	shown, writes, logged, broken := 0, 0, 0, 0
	for _, e := range events {
		if e.sync {
			if shown < 14 {
				fmt.Printf("   log fsync       the log is durable to byte %d\n", e.at)
				shown++
			}
			continue
		}
		writes++
		note := "no record yet: a fresh page the store formats"
		if e.need != 0 {
			logged++
			note = fmt.Sprintf("its last record ends at %d, the log is durable to %d", e.need, e.at)
			if wal.LSN(e.at) < e.need {
				broken++
			}
		}
		if shown < 14 {
			fmt.Printf("   write page %-3d  %s\n", e.page, note)
			shown++
		}
	}
	fmt.Printf("   ... %d events in all: %d page writes, %d of them of logged pages,\n", len(events), writes, logged)
	fmt.Printf("   %d written before the log covered them.\n\n", broken)
	check(s.Close())
}

func walCrash() {
	fmt.Print("3. A POWER CUT, THEN REDO\n\n")
	type row struct {
		rid core.RowID
		v   string
	}
	totalKeys, found, totalRows, foundRows, tail, tailKept := 0, 0, 0, 0, 0, 0
	var sum recovery.Report
	for seed := int64(1); seed <= 20; seed++ {
		d := faultfs.New()
		s := walStore(d, 24)
		tr, root, err := disktree.Create(s.Pool)
		check(err)
		h, head, err := heap.Create(s.Pool)
		check(err)
		check(s.Commit())
		keys := map[string]core.RowID{}
		rows := map[core.RowID]string{}
		var pending []row
		for i := 0; i < 420; i++ {
			check(tr.Put([]byte(fmt.Sprintf("key-%05d", (i*7919+int(seed))%5000)), core.RowID{Page: core.PageID(i), Slot: 1}))
			v := fmt.Sprintf("row %d of run %d %080d", i, seed, i)
			rid, err := h.Insert([]byte(v))
			check(err)
			pending = append(pending, row{rid, v})
			if i%50 == 49 {
				check(s.Commit())
				keys = pendingKeys(tr)
				for _, r := range pending {
					rows[r.rid] = r.v
				}
				pending = nil
			}
			if i == 150 {
				_, err := s.Checkpoint()
				check(err)
			}
		}
		d.Crash(faultfs.RandomPlan(seed))
		s.Discard()
		s, rep := walOpen(d, 24)
		sum.Records += rep.Records
		sum.Images += rep.Images
		sum.Diffs += rep.Diffs
		sum.Formats += rep.Formats
		sum.Skipped += rep.Skipped
		sum.Reads += rep.Reads
		tr, err = disktree.Open(s.Pool, root)
		check(err)
		check(tr.Validate())
		h, err = heap.Open(s.Pool, head)
		check(err)
		check(h.Validate())
		for k, rid := range keys {
			totalKeys++
			got, ok, err := tr.Get([]byte(k))
			check(err)
			if ok && got == rid {
				found++
			}
		}
		for rid, v := range rows {
			totalRows++
			if got, err := h.Read(rid); err == nil && string(got) == v {
				foundRows++
			}
		}
		for _, r := range pending {
			tail++
			if got, err := h.Read(r.rid); err == nil && string(got) == r.v {
				tailKept++
			}
		}
		check(s.Close())
	}
	fmt.Print("   20 runs: a B+Tree and a heap, 420 puts and 420 inserts each, a commit\n")
	fmt.Print("   (one log flush) every 50, one checkpoint, then a power cut that keeps a\n")
	fmt.Print("   random subset of the unsynced writes and tears some of them.\n\n")
	fmt.Printf("   redo scanned %d records: installed %d full images, applied %d diffs,\n", sum.Records, sum.Images, sum.Diffs)
	fmt.Printf("   formatted %d new pages, skipped %d entries, read %d pages from disk\n", sum.Formats, sum.Skipped, sum.Reads)
	fmt.Printf("   committed tree keys present after restart:   %d of %d\n", found, totalKeys)
	fmt.Printf("   committed heap rows present after restart:   %d of %d\n", foundRows, totalRows)
	fmt.Printf("   rows written after the last commit that came back anyway: %d of %d\n", tailKept, tail)
	fmt.Print("   every tree and heap validated after every restart.\n\n")
}

func pendingKeys(tr *disktree.Tree) map[string]core.RowID {
	out := map[string]core.RowID{}
	it := tr.Scan(nil, nil)
	for it.Next() {
		out[string(it.Key())] = it.RowID()
	}
	check(it.Err())
	check(it.Close())
	return out
}

func walTorn() {
	fmt.Print("4. A TORN PAGE, REPAIRED BY ITS FULL-PAGE IMAGE\n\n")
	d := faultfs.New()
	s := walStore(d, 16)
	tr, root, err := disktree.Create(s.Pool)
	check(err)
	_, err = s.Checkpoint()
	check(err)
	for i := 0; i < 60; i++ {
		check(tr.Put([]byte(fmt.Sprintf("key-%03d", i)), core.RowID{Page: 9, Slot: uint16(i)}))
	}
	check(s.Commit())
	check(s.Pool.Flush(root))
	ops, err := d.Pending(walData)
	check(err)
	victim := -1
	for i, o := range ops {
		if o.Off == int64(root)*page.Size {
			victim = i
		}
	}
	d.Crash(faultfs.CrashPlan{
		Keep: func(string, int) bool { return true },
		Tear: func(file string, op int) int {
			if file == walData && op == victim {
				return 3
			}
			return math.MaxInt
		},
	})
	s.Discard()
	img, _ := d.Durable(walData)
	torn := page.Page(img[int(root)*page.Size : int(root+1)*page.Size])
	fmt.Printf("   the root leaf (page %d) was being rewritten when the power failed:\n", root)
	fmt.Printf("   3 of its 8 sectors are new. Verify says:\n     %v\n\n", torn.Verify())
	s, rep := walOpen(d, 16)
	tr, err = disktree.Open(s.Pool, root)
	check(err)
	check(tr.Validate())
	n := len(pendingKeys(tr))
	fmt.Printf("   restart installed %d full image(s) without reading the torn page,\n", rep.Images)
	fmt.Printf("   applied %d diff(s); the tree validates and holds %d of 60 keys.\n", rep.Diffs, n)
	check(s.Close())
	img, _ = d.Durable(walData)
	fmt.Printf("   after the restart's checkpoint, Verify on disk says: %v\n\n", page.Page(img[int(root)*page.Size:int(root+1)*page.Size]).Verify())
}

func walGroup() {
	fmt.Print("5. GROUP COMMIT ON A REAL FILE\n\n")
	dir, err := os.MkdirTemp("", "scutedb-wal-demo")
	check(err)
	defer os.RemoveAll(dir)
	fmt.Print("   committers   commits   time per commit   commits per fsync\n")
	for _, n := range []int{1, 4, 16} {
		sub := filepath.Join(dir, fmt.Sprint(n))
		check(os.Mkdir(sub, 0o755))
		s, err := recovery.Create(fileio.OS, filepath.Join(sub, walData), filepath.Join(sub, walLog), bufpool.Options{Frames: 64})
		check(err)
		tr, _, err := disktree.CreateWith(s.Pool, disktree.Options{Concurrency: disktree.Crabbing})
		check(err)
		check(s.Commit())
		const total = 160
		before := s.Log.Stats().Fsyncs
		var wg sync.WaitGroup
		start := time.Now()
		for w := 0; w < n; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := w; i < total; i += n {
					check(tr.Put([]byte(fmt.Sprintf("k%05d", i)), core.RowID{Page: 1, Slot: uint16(i)}))
					check(s.Commit())
				}
			}(w)
		}
		wg.Wait()
		el := time.Since(start)
		fsyncs := s.Log.Stats().Fsyncs - before
		fmt.Printf("   %10d   %7d   %12.2f ms   %17.2f\n", n, total, float64(el.Microseconds())/1000/total, float64(total)/float64(fsyncs))
		check(s.Close())
	}
	fmt.Print("\n   one fsync costs the same however many records it carries, so\n")
	fmt.Print("   committers that arrive while one is running share the next.\n\n")
}
