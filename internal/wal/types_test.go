package wal

import "testing"

func TestTheRecordTypeNumbersArePartOfTheFileFormat(t *testing.T) {
	want := map[uint8]string{0: "unknown", 1: "MTR", 2: "CKPT_BEGIN", 3: "CKPT_END", 4: "unknown", 255: "unknown"}
	for typ, name := range want {
		if got := TypeName(typ); got != name {
			t.Errorf("TypeName(%d) = %q, want %q", typ, got, name)
		}
	}
	if TypeMTR != 1 || TypeCkptBegin != 2 || TypeCkptEnd != 3 {
		t.Fatalf("record types are %d %d %d, the log format fixes them at 1 2 3", TypeMTR, TypeCkptBegin, TypeCkptEnd)
	}
}

func TestTheWaitHookReportsEveryCallerThatHasToWaitForAnFsync(t *testing.T) {
	d, l := newDisk(t)
	gate := d.GateSync(logName)
	defer gate.Release()
	ch := make(chan LSN, 4)
	l.SetWaitHook(func(end LSN) { ch <- end })
	lsn, err := l.Append(Record{Type: TypeMTR, Payload: []byte("a")})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	done := flushAsync(l)
	if got := <-ch; got != lsn+RecordHeaderSize+1 {
		t.Fatalf("the hook saw end %d, want %d", got, lsn+RecordHeaderSize+1)
	}
	<-gate.Waiting()
	gate.Release()
	if err := <-done; err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	l.SetWaitHook(nil)
	if err := l.FlushAll(); err != nil {
		t.Fatalf("FlushAll with nothing to do: %v", err)
	}
	select {
	case got := <-ch:
		t.Fatalf("a flush with nothing to wait for called the hook with %d", got)
	default:
	}
}
