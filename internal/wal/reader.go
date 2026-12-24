package wal

import (
	"fmt"
	"io"
)

type Reader struct {
	log     *Log
	pos     LSN
	prev    LSN
	started bool
}

func (l *Log) Reader(from LSN) *Reader {
	if from == 0 {
		from = HeaderSize
	}
	return &Reader{log: l, pos: from}
}

func (r *Reader) Next() (Record, LSN, error) {
	raw, err := r.log.rawAt(r.pos)
	if err != nil {
		return Record{}, 0, r.fail(err)
	}
	rec, prev, err := decodeRecord(raw, r.pos)
	if err == nil && r.started && prev != r.prev {
		err = errLink
	}
	if err != nil {
		return Record{}, 0, r.fail(err)
	}
	lsn := r.pos
	r.started = true
	r.prev = lsn
	r.pos += LSN(len(raw))
	return rec, lsn, nil
}

func (r *Reader) fail(err error) error {
	if _, bad := err.(badRecord); !bad {
		return err
	}
	if !r.started {
		return fmt.Errorf("%w: %d: %w", ErrBadLSN, r.pos, err)
	}
	return fmt.Errorf("%w: at %d: %w", ErrCorrupt, r.pos, err)
}

func (l *Log) rawAt(pos LSN) ([]byte, error) {
	l.mu.Lock()
	if err := l.usable(); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	if pos == l.tail {
		l.mu.Unlock()
		return nil, io.EOF
	}
	if pos < HeaderSize || pos > l.tail {
		tail := l.tail
		l.mu.Unlock()
		return nil, fmt.Errorf("%w: %d is outside the log [%d, %d]", ErrBadLSN, pos, HeaderSize, tail)
	}
	if pos >= l.flushed {
		defer l.mu.Unlock()
		return l.memRaw(pos)
	}
	f, limit := l.file, l.flushed
	l.mu.Unlock()
	return readRaw(f, pos, limit, nil)
}

func (l *Log) memRaw(pos LSN) ([]byte, error) {
	var src []byte
	if bufStart := l.flushed + LSN(len(l.inflight)); pos >= bufStart {
		src = l.buf[pos-bufStart:]
	} else {
		src = l.inflight[pos-l.flushed:]
	}
	n, err := recordLen(src, int64(len(src)))
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), src[:n]...), nil
}
