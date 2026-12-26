package wal

const (
	TypeMTR       uint8 = 1
	TypeCkptBegin uint8 = 2
	TypeCkptEnd   uint8 = 3
)

func TypeName(t uint8) string {
	switch t {
	case TypeMTR:
		return "MTR"
	case TypeCkptBegin:
		return "CKPT_BEGIN"
	case TypeCkptEnd:
		return "CKPT_END"
	}
	return "unknown"
}

func (l *Log) SetWaitHook(fn func(LSN)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.onWait = fn
}
