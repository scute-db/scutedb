package wal

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"

	"github.com/scute-db/scutedb/internal/fileio"
)

type LSN uint64

const (
	Magic            = "SCUTEWAL"
	Version          = 1
	HeaderSize       = 32
	RecordHeaderSize = 41
	MaxRecordSize    = 1 << 20
	MaxPayloadSize   = MaxRecordSize - RecordHeaderSize
	rewriteChunk     = 1 << 20
)

var (
	ErrBadHeader  = errors.New("scutedb/wal: not a scutedb log file")
	ErrBadVersion = errors.New("scutedb/wal: unsupported log format version")
	ErrExists     = errors.New("scutedb/wal: the file already holds data")
	ErrBadType    = errors.New("scutedb/wal: record type 0 is reserved")
	ErrTooLarge   = errors.New("scutedb/wal: record is larger than MaxRecordSize")
	ErrBadLSN     = errors.New("scutedb/wal: no record starts at this LSN")
	ErrCorrupt    = errors.New("scutedb/wal: log record is corrupt")
	ErrPoisoned   = errors.New("scutedb/wal: a log write or fsync failed; nothing after it can be trusted until a restart")
	ErrClosed     = errors.New("scutedb/wal: log is closed")
)

type Record struct {
	Type       uint8
	Txn        uint64
	TxnPrevLSN LSN
	Payload    []byte
}

type Stats struct {
	Appends      uint64
	Flushes      uint64
	Fsyncs       uint64
	BytesWritten uint64
}

type Log struct {
	file     fileio.File
	mu       sync.Mutex
	work     sync.Cond
	progress sync.Cond
	tail     LSN
	last     LSN
	flushed  LSN
	want     LSN
	buf      []byte
	inflight []byte
	poisoned error
	closed   bool
	dropped  bool
	stats    Stats
	exited   chan struct{}
	onWait   func(LSN)
}

func Create(fsys fileio.FS, name string) (*Log, error) {
	f, err := fsys.Create(name)
	if err != nil {
		return nil, err
	}
	size, err := f.Size()
	if err == nil && size != 0 {
		err = fmt.Errorf("%w: %s is %d bytes long", ErrExists, name, size)
	}
	if err == nil {
		err = writeHeader(f)
	}
	if err == nil {
		err = fsys.SyncDir(filepath.Dir(name))
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return start(f, HeaderSize, 0), nil
}

func writeHeader(f fileio.File) error {
	h := encodeHeader()
	n, err := f.WriteAt(h, 0)
	if err == nil && n != len(h) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("%w: %w", ErrPoisoned, err)
	}
	return nil
}

func Open(fsys fileio.FS, name string) (*Log, error) {
	f, err := fsys.OpenExisting(name)
	if err != nil {
		return nil, err
	}
	res, err := recoverTail(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	return start(f, res.end, res.last), nil
}

func recoverTail(f fileio.File) (scanResult, error) {
	size, err := f.Size()
	if err != nil {
		return scanResult{}, err
	}
	h := make([]byte, HeaderSize)
	if size >= HeaderSize {
		if err := readFull(f, h, 0); err != nil {
			return scanResult{}, err
		}
	} else {
		h = h[:size]
	}
	if err := parseHeader(h); err != nil {
		return scanResult{}, err
	}
	res, err := scan(f, size)
	if err != nil {
		return scanResult{}, err
	}
	if err := f.Truncate(int64(res.end)); err != nil {
		return scanResult{}, err
	}
	if err := rewrite(f, int64(res.end)); err != nil {
		return scanResult{}, err
	}
	if err := f.Sync(); err != nil {
		return scanResult{}, fmt.Errorf("%w: %w", ErrPoisoned, err)
	}
	return res, nil
}

func rewrite(f fileio.File, end int64) error {
	buf := make([]byte, min(end, rewriteChunk))
	for off := int64(0); off < end; off += int64(len(buf)) {
		part := buf[:min(end-off, int64(len(buf)))]
		if err := readFull(f, part, off); err != nil {
			return err
		}
		n, err := f.WriteAt(part, off)
		if err == nil && n != len(part) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func start(f fileio.File, end, last LSN) *Log {
	l := &Log{file: f, tail: end, last: last, flushed: end, want: end, exited: make(chan struct{})}
	l.work.L = &l.mu
	l.progress.L = &l.mu
	go l.flusher()
	return l
}

func (l *Log) usable() error {
	if l.poisoned != nil {
		return fmt.Errorf("%w: %w", ErrPoisoned, l.poisoned)
	}
	if l.closed {
		return ErrClosed
	}
	return nil
}

func (l *Log) Append(rec Record) (LSN, error) {
	if rec.Type == 0 {
		return 0, ErrBadType
	}
	if len(rec.Payload) > MaxPayloadSize {
		return 0, fmt.Errorf("%w: a %d-byte payload, at most %d", ErrTooLarge, len(rec.Payload), MaxPayloadSize)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.usable(); err != nil {
		return 0, err
	}
	lsn := l.tail
	l.buf = appendRecord(l.buf, lsn, l.last, rec)
	l.last = lsn
	l.tail += LSN(RecordHeaderSize + len(rec.Payload))
	l.stats.Appends++
	return lsn, nil
}

func (l *Log) Tail() LSN {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tail
}

func (l *Log) FlushedLSN() LSN {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.flushed
}

func (l *Log) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

func (l *Log) Flush(lsn LSN) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.usable(); err != nil {
		return err
	}
	if lsn >= l.tail {
		return fmt.Errorf("%w: Flush(%d) with the tail at %d", ErrBadLSN, lsn, l.tail)
	}
	return l.waitDurable(lsn + 1)
}

func (l *Log) FlushAll() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.usable(); err != nil {
		return err
	}
	return l.waitDurable(l.tail)
}

func (l *Log) waitDurable(end LSN) error {
	if l.flushed < end {
		if end > l.want {
			l.want = end
			l.work.Signal()
		}
		if l.onWait != nil {
			l.onWait(end)
		}
		for l.flushed < end {
			if l.poisoned != nil {
				return fmt.Errorf("%w: %w", ErrPoisoned, l.poisoned)
			}
			if l.dropped && l.inflight == nil {
				return ErrClosed
			}
			l.progress.Wait()
		}
	}
	l.stats.Flushes++
	return nil
}

func (l *Log) flusher() {
	defer close(l.exited)
	l.mu.Lock()
	defer l.mu.Unlock()
	for {
		for l.poisoned == nil && !l.closed && l.want <= l.flushed {
			l.work.Wait()
		}
		if l.poisoned != nil || l.dropped || l.flushed == l.tail {
			return
		}
		batch, at, end := l.buf, l.flushed, l.tail
		l.inflight, l.buf = batch, nil
		l.mu.Unlock()
		err := writeBatch(l.file, batch, at)
		l.mu.Lock()
		l.inflight = nil
		if err != nil {
			l.poisoned = err
			l.progress.Broadcast()
			continue
		}
		l.flushed = end
		l.stats.Fsyncs++
		l.stats.BytesWritten += uint64(len(batch))
		l.progress.Broadcast()
	}
}

func writeBatch(f fileio.File, batch []byte, at LSN) error {
	n, err := f.WriteAt(batch, int64(at))
	if err == nil && n != len(batch) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return err
	}
	return f.Datasync()
}

func (l *Log) Close() error { return l.shut(false) }

func (l *Log) Discard() error { return l.shut(true) }

func (l *Log) shut(drop bool) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	l.closed = true
	l.dropped = drop
	l.work.Signal()
	l.progress.Broadcast()
	l.mu.Unlock()
	<-l.exited
	cerr := l.file.Close()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.poisoned != nil {
		return fmt.Errorf("%w: %w", ErrPoisoned, l.poisoned)
	}
	return cerr
}
