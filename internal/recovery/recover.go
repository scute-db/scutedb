package recovery

import (
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

type Report struct {
	Start      wal.LSN
	RedoFrom   wal.LSN
	End        wal.LSN
	Checkpoint wal.LSN
	Records    int
	MTRs       int
	Images     int
	Diffs      int
	Formats    int
	Skipped    int
	Reads      int
	Allocated  int
	Freed      int
	NextTxnID  uint64
	Final      CheckpointResult
}

type lifetime struct {
	lsn  wal.LSN
	kind page.Kind
	free bool
}

type analysis struct {
	life     map[core.PageID]lifetime
	begins   map[wal.LSN]Begin
	last     *Begin
	lastAt   wal.LSN
	maxTxn   uint64
	nextTxn  uint64
	records  int
	mtrs     int
	tail     wal.LSN
	redoFrom wal.LSN
	whole    map[core.PageID]bool
}

func Recover(st *pagestore.Store, pool *bufpool.Pool, log *wal.Log) (Report, error) {
	var rep Report
	if err := attached(pool, log); err != nil {
		return rep, err
	}
	rep.Start = wal.LSN(st.RedoLSN())
	if rep.Start == 0 {
		rep.Start = firstRecord
	}
	a, err := analyze(log, rep.Start)
	if err != nil {
		return rep, err
	}
	rep.End, rep.Records, rep.MTRs, rep.RedoFrom = a.tail, a.records, a.mtrs, a.redoFrom
	rep.Checkpoint = a.lastAt
	rep.NextTxnID = a.nextTxn
	if a.maxTxn >= rep.NextTxnID {
		rep.NextTxnID = a.maxTxn + 1
	}
	if err := lifetimes(st, a, &rep); err != nil {
		return rep, err
	}
	if err := redo(pool, log, a, &rep); err != nil {
		return rep, err
	}
	rep.Final, err = Checkpoint(st, pool, log)
	return rep, err
}

func analyze(log *wal.Log, start wal.LSN) (*analysis, error) {
	a := &analysis{life: map[core.PageID]lifetime{}, begins: map[wal.LSN]Begin{}, whole: map[core.PageID]bool{}, tail: log.Tail()}
	if start > a.tail {
		return nil, fmt.Errorf("%w: the data file says redo starts at %d, the log ends at %d", ErrCorrupt, start, a.tail)
	}
	r := log.Reader(start)
	for {
		rec, lsn, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%w: reading the log from %d: %w", ErrCorrupt, start, err)
		}
		a.records++
		if rec.Txn > a.maxTxn {
			a.maxTxn = rec.Txn
		}
		if err := a.note(rec, lsn); err != nil {
			return nil, err
		}
	}
	a.redoFrom = start
	if a.last != nil {
		a.redoFrom = a.last.RedoLSN
		if a.lastAt == start {
			return a, nil
		}
		for _, d := range a.last.DPT {
			if d.RecLSN < a.redoFrom {
				a.redoFrom = d.RecLSN
			}
		}
		if a.redoFrom < start {
			return nil, fmt.Errorf("%w: the checkpoint at %d needs redo from %d, before the durable redo point %d", ErrCorrupt, a.lastAt, a.redoFrom, start)
		}
	}
	return a, nil
}

func (a *analysis) note(rec wal.Record, lsn wal.LSN) error {
	switch rec.Type {
	case wal.TypeMTR:
		lr, err := bufpool.DecodeLogRecord(rec.Payload)
		if err != nil {
			return fmt.Errorf("%w: record %d: %w", ErrCorrupt, lsn, err)
		}
		a.mtrs++
		for _, e := range lr.Entries {
			switch e.Kind {
			case bufpool.EntryAlloc:
				a.life[e.Page] = lifetime{lsn: lsn, kind: e.PageKind}
			case bufpool.EntryFree:
				a.life[e.Page] = lifetime{lsn: lsn, free: true}
			}
		}
	case wal.TypeCkptBegin:
		b, err := DecodeBegin(rec.Payload)
		if err != nil {
			return fmt.Errorf("%w: record %d: %w", ErrCorrupt, lsn, err)
		}
		if b.RedoLSN != lsn {
			return fmt.Errorf("%w: the CKPT_BEGIN at %d says its redo point is %d", ErrCorrupt, lsn, b.RedoLSN)
		}
		a.begins[lsn] = b
	case wal.TypeCkptEnd:
		e, err := DecodeEnd(rec.Payload)
		if err != nil {
			return fmt.Errorf("%w: record %d: %w", ErrCorrupt, lsn, err)
		}
		if b, ok := a.begins[e.Begin]; ok {
			a.last, a.lastAt = &b, e.Begin
			if b.NextTxnID > a.nextTxn {
				a.nextTxn = b.NextTxnID
			}
		}
	default:
		return fmt.Errorf("%w: record %d has type %d", ErrCorrupt, lsn, rec.Type)
	}
	return nil
}

func lifetimes(st *pagestore.Store, a *analysis, rep *Report) error {
	ids := make([]core.PageID, 0, len(a.life))
	for id := range a.life {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		l := a.life[id]
		if l.free {
			if err := st.EnsureFreedAt(id, uint64(l.lsn)); err != nil {
				return fmt.Errorf("scutedb/recovery: redo the free of page %d at %d: %w", id, l.lsn, err)
			}
			rep.Freed++
			continue
		}
		if err := st.EnsureAllocated(id, l.kind); err != nil {
			return fmt.Errorf("scutedb/recovery: redo the allocation of page %d at %d: %w", id, l.lsn, err)
		}
		rep.Allocated++
	}
	return nil
}

func redo(pool *bufpool.Pool, log *wal.Log, a *analysis, rep *Report) error {
	r := log.Reader(a.redoFrom)
	for {
		rec, lsn, err := r.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: reading the log from %d: %w", ErrCorrupt, a.redoFrom, err)
		}
		if rec.Type != wal.TypeMTR {
			continue
		}
		lr, err := bufpool.DecodeLogRecord(rec.Payload)
		if err != nil {
			return fmt.Errorf("%w: record %d: %w", ErrCorrupt, lsn, err)
		}
		for _, e := range lr.Entries {
			if err := a.apply(pool, e, lsn, rep); err != nil {
				return fmt.Errorf("scutedb/recovery: redo record %d, %s of page %d: %w", lsn, e.Kind, e.Page, err)
			}
		}
	}
}

func (a *analysis) apply(pool *bufpool.Pool, e bufpool.Entry, lsn wal.LSN, rep *Report) error {
	l, known := a.life[e.Page]
	switch e.Kind {
	case bufpool.EntryFree:
		return nil
	case bufpool.EntryAlloc:
		if !known || l.free || l.lsn != lsn {
			rep.Skipped++
			return nil
		}
		rep.Formats++
		a.whole[e.Page] = true
		return pool.Install(page.New(e.Page, e.PageKind), lsn)
	}
	if known && (l.free || lsn < l.lsn) {
		rep.Skipped++
		return nil
	}
	if e.Kind == bufpool.EntryImage {
		rep.Images++
		a.whole[e.Page] = true
		return pool.Install(e.Image, lsn)
	}
	rep.Diffs++
	if !a.whole[e.Page] {
		a.whole[e.Page] = true
		rep.Reads++
	}
	return pool.Redo(e.Page, lsn, func(p page.Page) error { return bufpool.ApplyRanges(p, e.Ranges) })
}
