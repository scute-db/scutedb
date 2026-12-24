package recovery

import (
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/wal"
)

func rawBegin(redo wal.LSN, txns, pages int) []byte {
	p := make([]byte, 0, beginFixed+txns*attEntry+pages*dptEntry)
	p = binary.BigEndian.AppendUint64(p, uint64(redo))
	p = binary.BigEndian.AppendUint64(p, uint64(txns)+1)
	p = binary.BigEndian.AppendUint32(p, uint32(txns))
	for i := 0; i < txns; i++ {
		p = binary.BigEndian.AppendUint64(p, uint64(i)+1)
		p = binary.BigEndian.AppendUint64(p, uint64(firstRecord))
	}
	p = binary.BigEndian.AppendUint32(p, uint32(pages))
	for i := 0; i < pages; i++ {
		p = binary.BigEndian.AppendUint32(p, uint32(i)+1)
		p = binary.BigEndian.AppendUint64(p, uint64(firstRecord))
	}
	return p
}

func TestTheMostTransactionsACheckpointBeginHoldsIsWhatFitsInOneLogRecord(t *testing.T) {
	if size := beginFixed + MaxATT*attEntry; size > wal.MaxPayloadSize {
		t.Fatalf("a CKPT_BEGIN with MaxATT (%d) transactions is %d bytes, a record holds %d", MaxATT, size, wal.MaxPayloadSize)
	}
	if size := beginFixed + (MaxATT+1)*attEntry; size <= wal.MaxPayloadSize {
		t.Fatalf("a CKPT_BEGIN with MaxATT+1 (%d) transactions is %d bytes and still fits in a record of %d", MaxATT+1, size, wal.MaxPayloadSize)
	}
	if MaxATT != 65531 {
		t.Fatalf("MaxATT = %d, want 65531", MaxATT)
	}
}

func TestACheckpointBeginWithExactlyTheMostTransactionsAllowedRoundTrips(t *testing.T) {
	b := Begin{RedoLSN: 1 << 40, NextTxnID: MaxATT + 1, ATT: make([]TxnEntry, MaxATT)}
	for i := range b.ATT {
		b.ATT[i] = TxnEntry{Txn: uint64(i + 1), LastLSN: firstRecord + wal.LSN(i)}
	}
	payload, err := EncodeBegin(b)
	if err != nil {
		t.Fatalf("EncodeBegin with MaxATT (%d) transactions = %v, want success", MaxATT, err)
	}
	if len(payload) > wal.MaxPayloadSize {
		t.Fatalf("a CKPT_BEGIN with MaxATT transactions is %d bytes, a record holds %d", len(payload), wal.MaxPayloadSize)
	}
	back, err := DecodeBegin(payload)
	if err != nil {
		t.Fatalf("DecodeBegin with MaxATT (%d) transactions = %v, want success", MaxATT, err)
	}
	if !reflect.DeepEqual(back, b) {
		t.Fatalf("the round trip changed the record: %d transactions came back", len(back.ATT))
	}
}

func TestACheckpointBeginTooLargeForOneLogRecordIsRefusedWhenDecoded(t *testing.T) {
	cases := map[string][]byte{
		"one transaction too many":            rawBegin(1<<40, MaxATT+1, 0),
		"65536 transactions":                  rawBegin(1<<40, 1<<16, 0),
		"one transaction and the most pages":  rawBegin(1<<40, 1, MaxDPT),
		"the most transactions and two pages": rawBegin(1<<40, MaxATT, 2),
	}
	for name, p := range cases {
		if len(p) <= wal.MaxPayloadSize {
			t.Fatalf("%s: the payload is %d bytes, which fits in a record of %d", name, len(p), wal.MaxPayloadSize)
		}
		b, err := DecodeBegin(p)
		if !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s: DecodeBegin of %d bytes (a record holds %d) = %d transactions, %d dirty pages, %v, want ErrBadRecord", name, len(p), wal.MaxPayloadSize, len(b.ATT), len(b.DPT), err)
		}
	}
}

func TestTheLargestCheckpointBeginThatFitsInOneLogRecordDecodesAndEncodesBack(t *testing.T) {
	p := rawBegin(1<<40, MaxATT, 1)
	if len(p) > wal.MaxPayloadSize {
		t.Fatalf("the payload is %d bytes, a record holds %d", len(p), wal.MaxPayloadSize)
	}
	b, err := DecodeBegin(p)
	if err != nil {
		t.Fatalf("DecodeBegin of %d bytes = %v, want success", len(p), err)
	}
	if len(b.ATT) != MaxATT || !reflect.DeepEqual(b.DPT, []bufpool.DirtyPage{{ID: core.PageID(1), RecLSN: firstRecord}}) {
		t.Fatalf("DecodeBegin gave %d transactions and dirty pages %+v", len(b.ATT), b.DPT)
	}
	again, err := EncodeBegin(b)
	if err != nil || !reflect.DeepEqual(again, p) {
		t.Fatalf("EncodeBegin of the decoded record = %d bytes, %v, want the same %d bytes", len(again), err, len(p))
	}
}
