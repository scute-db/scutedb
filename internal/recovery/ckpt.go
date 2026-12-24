package recovery

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/pagestore"
	"github.com/scute-db/scutedb/internal/wal"
)

var (
	ErrBadRecord   = errors.New("scutedb/recovery: checkpoint record is malformed")
	ErrCorrupt     = errors.New("scutedb/recovery: the log and the data file do not fit together")
	ErrNotAttached = errors.New("scutedb/recovery: the buffer pool is not logging to this log")
)

const (
	beginFixed  = 8 + 8 + 4 + 4
	attEntry    = 8 + 8
	dptEntry    = 4 + 8
	endSize     = 8
	MaxDPT      = (wal.MaxPayloadSize - beginFixed) / dptEntry
	MaxATT      = (wal.MaxPayloadSize - beginFixed) / attEntry
	firstRecord = wal.LSN(wal.HeaderSize)
)

var maxDPT = MaxDPT

type TxnEntry struct {
	Txn     uint64
	LastLSN wal.LSN
}

type Begin struct {
	RedoLSN   wal.LSN
	NextTxnID uint64
	ATT       []TxnEntry
	DPT       []bufpool.DirtyPage
}

type End struct {
	Begin wal.LSN
}

func EncodeBegin(b Begin) ([]byte, error) {
	if len(b.ATT) > MaxATT {
		return nil, fmt.Errorf("%w: %d active transactions, at most %d", ErrBadRecord, len(b.ATT), MaxATT)
	}
	if len(b.DPT) > maxDPT || len(b.ATT)*attEntry+len(b.DPT)*dptEntry > wal.MaxPayloadSize-beginFixed {
		return nil, fmt.Errorf("%w: %d dirty pages and %d transactions do not fit in one record", ErrBadRecord, len(b.DPT), len(b.ATT))
	}
	out := make([]byte, 0, beginFixed+len(b.ATT)*attEntry+len(b.DPT)*dptEntry)
	out = binary.BigEndian.AppendUint64(out, uint64(b.RedoLSN))
	out = binary.BigEndian.AppendUint64(out, b.NextTxnID)
	out = binary.BigEndian.AppendUint32(out, uint32(len(b.ATT)))
	for _, a := range b.ATT {
		out = binary.BigEndian.AppendUint64(out, a.Txn)
		out = binary.BigEndian.AppendUint64(out, uint64(a.LastLSN))
	}
	out = binary.BigEndian.AppendUint32(out, uint32(len(b.DPT)))
	for _, d := range b.DPT {
		out = binary.BigEndian.AppendUint32(out, uint32(d.ID))
		out = binary.BigEndian.AppendUint64(out, uint64(d.RecLSN))
	}
	return out, nil
}

func DecodeBegin(p []byte) (Begin, error) {
	var b Begin
	if len(p) < beginFixed {
		return b, fmt.Errorf("%w: a CKPT_BEGIN of %d bytes, at least %d", ErrBadRecord, len(p), beginFixed)
	}
	if len(p) > wal.MaxPayloadSize {
		return b, fmt.Errorf("%w: a CKPT_BEGIN of %d bytes, at most %d", ErrBadRecord, len(p), wal.MaxPayloadSize)
	}
	b.RedoLSN = wal.LSN(binary.BigEndian.Uint64(p))
	b.NextTxnID = binary.BigEndian.Uint64(p[8:])
	n := int(binary.BigEndian.Uint32(p[16:]))
	rest := p[20:]
	if n > MaxATT || n*attEntry > len(rest)-4 {
		return Begin{}, fmt.Errorf("%w: %d active transactions in %d bytes", ErrBadRecord, n, len(rest))
	}
	for i := 0; i < n; i++ {
		b.ATT = append(b.ATT, TxnEntry{Txn: binary.BigEndian.Uint64(rest), LastLSN: wal.LSN(binary.BigEndian.Uint64(rest[8:]))})
		rest = rest[attEntry:]
	}
	d := int(binary.BigEndian.Uint32(rest))
	rest = rest[4:]
	if d > MaxDPT || d*dptEntry != len(rest) {
		return Begin{}, fmt.Errorf("%w: %d dirty pages in %d bytes", ErrBadRecord, d, len(rest))
	}
	seen := make(map[core.PageID]bool, d)
	for i := 0; i < d; i++ {
		e := bufpool.DirtyPage{ID: core.PageID(binary.BigEndian.Uint32(rest)), RecLSN: wal.LSN(binary.BigEndian.Uint64(rest[4:]))}
		rest = rest[dptEntry:]
		if e.ID == pagestore.MetaPage || seen[e.ID] {
			return Begin{}, fmt.Errorf("%w: dirty page %d is the meta page or listed twice", ErrBadRecord, e.ID)
		}
		if e.RecLSN < firstRecord || e.RecLSN >= b.RedoLSN {
			return Begin{}, fmt.Errorf("%w: dirty page %d has recLSN %d, outside [%d, %d)", ErrBadRecord, e.ID, e.RecLSN, firstRecord, b.RedoLSN)
		}
		seen[e.ID] = true
		b.DPT = append(b.DPT, e)
	}
	return b, nil
}

func EncodeEnd(e End) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(e.Begin))
}

func DecodeEnd(p []byte) (End, error) {
	if len(p) != endSize {
		return End{}, fmt.Errorf("%w: a CKPT_END of %d bytes, want %d", ErrBadRecord, len(p), endSize)
	}
	return End{Begin: wal.LSN(binary.BigEndian.Uint64(p))}, nil
}

type CheckpointResult struct {
	RedoLSN  wal.LSN
	BeginLSN wal.LSN
	EndLSN   wal.LSN
	Dirty    int
	Written  uint64
	Cleaned  int
}

func attached(pool *bufpool.Pool, log *wal.Log) error {
	if pool == nil || log == nil || pool.Log() != bufpool.Log(log) {
		return ErrNotAttached
	}
	return nil
}

func syncPages(st *pagestore.Store, pool *bufpool.Pool) (int, error) {
	if err := pool.FlushAll(); err != nil {
		return 0, fmt.Errorf("scutedb/recovery: checkpoint flush: %w", err)
	}
	mark := pool.WriteMark()
	if err := st.Sync(); err != nil {
		return 0, fmt.Errorf("scutedb/recovery: checkpoint pages: %w", err)
	}
	return pool.MarkSynced(mark), nil
}

func Checkpoint(st *pagestore.Store, pool *bufpool.Pool, log *wal.Log) (CheckpointResult, error) {
	var res CheckpointResult
	if err := attached(pool, log); err != nil {
		return res, err
	}
	writes := pool.Stats().Writes
	if len(pool.DirtyPages()) > maxDPT {
		n, err := syncPages(st, pool)
		res.Cleaned = n
		if err != nil {
			return res, err
		}
	}
	res.RedoLSN = log.Tail()
	dpt := pool.DirtyPages()
	res.Dirty = len(dpt)
	payload, err := EncodeBegin(Begin{RedoLSN: res.RedoLSN, DPT: dpt})
	if err != nil {
		return res, err
	}
	if res.BeginLSN, err = log.Append(wal.Record{Type: wal.TypeCkptBegin, Payload: payload}); err != nil {
		return res, fmt.Errorf("scutedb/recovery: checkpoint begin: %w", err)
	}
	if err := pool.FlushAll(); err != nil {
		return res, fmt.Errorf("scutedb/recovery: checkpoint flush: %w", err)
	}
	res.Written = pool.Stats().Writes - writes
	if err := log.FlushAll(); err != nil {
		return res, fmt.Errorf("scutedb/recovery: checkpoint log flush: %w", err)
	}
	mark := pool.WriteMark()
	if err := st.Checkpoint(); err != nil {
		return res, fmt.Errorf("scutedb/recovery: checkpoint pages: %w", err)
	}
	res.Cleaned += pool.MarkSynced(mark)
	if res.EndLSN, err = log.Append(wal.Record{Type: wal.TypeCkptEnd, Payload: EncodeEnd(End{Begin: res.BeginLSN})}); err != nil {
		return res, fmt.Errorf("scutedb/recovery: checkpoint end: %w", err)
	}
	if err := log.Flush(res.EndLSN); err != nil {
		return res, fmt.Errorf("scutedb/recovery: checkpoint end: %w", err)
	}
	if err := st.SetRedoLSN(uint64(res.RedoLSN)); err != nil {
		return res, err
	}
	return res, st.SetCkptLSN(uint64(res.EndLSN))
}
