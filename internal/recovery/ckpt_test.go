package recovery

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestACheckpointBeginRecordHasAFixedByteLayout(t *testing.T) {
	b := Begin{
		RedoLSN:   0x1000,
		NextTxnID: 7,
		ATT:       []TxnEntry{{Txn: 5, LastLSN: 0x900}},
		DPT:       []bufpool.DirtyPage{{ID: 3, RecLSN: 0x800}, {ID: 9, RecLSN: 0x20}},
	}
	got, err := EncodeBegin(b)
	if err != nil {
		t.Fatal(err)
	}
	want := "0000000000001000" + "0000000000000007" + "00000001" + "0000000000000005" + "0000000000000900" +
		"00000002" + "00000003" + "0000000000000800" + "00000009" + "0000000000000020"
	if hex.EncodeToString(got) != want {
		t.Fatalf("CKPT_BEGIN bytes\n got %x\nwant %s", got, want)
	}
	back, err := DecodeBegin(got)
	if err != nil || fmt.Sprint(back) != fmt.Sprint(b) {
		t.Fatalf("round trip gave %+v, %v", back, err)
	}
	empty, err := EncodeBegin(Begin{RedoLSN: 32})
	if err != nil || len(empty) != beginFixed {
		t.Fatalf("an empty CKPT_BEGIN is %d bytes (%v), want %d", len(empty), err, beginFixed)
	}
	end := EncodeEnd(End{Begin: 0x1000})
	if hex.EncodeToString(end) != "0000000000001000" {
		t.Fatalf("CKPT_END bytes %x", end)
	}
	if e, err := DecodeEnd(end); err != nil || e.Begin != 0x1000 {
		t.Fatalf("DecodeEnd = %+v, %v", e, err)
	}
}

func TestCheckpointRecordsThatCannotBeTrustedAreRefused(t *testing.T) {
	good, _ := EncodeBegin(Begin{RedoLSN: 0x1000, ATT: []TxnEntry{{Txn: 1}}, DPT: []bufpool.DirtyPage{{ID: 3, RecLSN: 0x800}}})
	patch := func(at int, b ...byte) []byte {
		out := append([]byte(nil), good...)
		copy(out[at:], b)
		return out
	}
	cases := map[string][]byte{
		"too short":                       good[:beginFixed-1],
		"an ATT count past the end":       patch(19, 9),
		"an ATT count over the limit":     patch(16, 0x7f, 0xff, 0xff, 0xff),
		"a DPT count that does not match": patch(39, 2),
		"a trailing byte":                 append(append([]byte(nil), good...), 0),
		"a dirty meta page":               patch(43, 0),
		"a recLSN inside the log header":  patch(44, 0, 0, 0, 0, 0, 0, 0, 0x10),
		"a recLSN after the redo point":   patch(44, 0, 0, 0, 0, 0, 0, 0x10, 0x00),
	}
	for name, b := range cases {
		if _, err := DecodeBegin(b); !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s: DecodeBegin = %v, want ErrBadRecord", name, err)
		}
	}
	dup, _ := EncodeBegin(Begin{RedoLSN: 0x1000, DPT: []bufpool.DirtyPage{{ID: 3, RecLSN: 0x800}, {ID: 3, RecLSN: 0x900}}})
	if _, err := DecodeBegin(dup); !errors.Is(err, ErrBadRecord) {
		t.Errorf("a page listed twice: %v", err)
	}
	for _, n := range []int{0, 7, 9} {
		if _, err := DecodeEnd(make([]byte, n)); !errors.Is(err, ErrBadRecord) {
			t.Errorf("a %d-byte CKPT_END: %v", n, err)
		}
	}
	if _, err := EncodeBegin(Begin{ATT: make([]TxnEntry, MaxATT+1)}); !errors.Is(err, ErrBadRecord) {
		t.Errorf("too many transactions: %v", err)
	}
	if _, err := EncodeBegin(Begin{DPT: make([]bufpool.DirtyPage, MaxDPT+1)}); !errors.Is(err, ErrBadRecord) {
		t.Errorf("too many dirty pages: %v", err)
	}
	if _, err := EncodeBegin(Begin{ATT: make([]TxnEntry, MaxATT), DPT: make([]bufpool.DirtyPage, MaxDPT-10)}); !errors.Is(err, ErrBadRecord) {
		t.Errorf("transactions and dirty pages that together overflow a record: %v", err)
	}
	if MaxDPT*dptEntry+beginFixed > wal.MaxPayloadSize {
		t.Fatalf("MaxDPT %d does not fit in one record", MaxDPT)
	}
}

func FuzzCheckpointRecordsNeverPanicAndRoundTrip(f *testing.F) {
	good, _ := EncodeBegin(Begin{RedoLSN: 0x1000, NextTxnID: 3, ATT: []TxnEntry{{Txn: 1, LastLSN: 40}}, DPT: []bufpool.DirtyPage{{ID: 3, RecLSN: 0x800}}})
	f.Add(good)
	f.Add(EncodeEnd(End{Begin: 99}))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		if e, err := DecodeEnd(b); err == nil {
			if !bytes.Equal(EncodeEnd(e), b) {
				t.Fatalf("CKPT_END round trip changed the bytes")
			}
		} else if !errors.Is(err, ErrBadRecord) {
			t.Fatalf("DecodeEnd error %v", err)
		}
		g, err := DecodeBegin(b)
		if err != nil {
			if !errors.Is(err, ErrBadRecord) {
				t.Fatalf("DecodeBegin error %v", err)
			}
			return
		}
		again, err := EncodeBegin(g)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("CKPT_BEGIN round trip: %v\n% x\n% x", err, b, again)
		}
	})
}
