package recovery

import (
	"reflect"
	"testing"

	"github.com/scute-db/scutedb/internal/bufpool"
	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/wal"
)

func TestACheckpointBeginWithExactlyTheMostDirtyPagesAllowedRoundTrips(t *testing.T) {
	b := Begin{RedoLSN: 1 << 40, DPT: make([]bufpool.DirtyPage, MaxDPT)}
	for i := range b.DPT {
		b.DPT[i] = bufpool.DirtyPage{ID: core.PageID(i + 1), RecLSN: firstRecord + wal.LSN(i)}
	}
	payload, err := EncodeBegin(b)
	if err != nil {
		t.Fatalf("EncodeBegin with MaxDPT (%d) dirty pages = %v, want success", MaxDPT, err)
	}
	if len(payload) > wal.MaxPayloadSize {
		t.Fatalf("a CKPT_BEGIN with MaxDPT dirty pages is %d bytes, a record holds %d", len(payload), wal.MaxPayloadSize)
	}
	back, err := DecodeBegin(payload)
	if err != nil {
		t.Fatalf("DecodeBegin with MaxDPT (%d) dirty pages = %v, want success", MaxDPT, err)
	}
	if !reflect.DeepEqual(back, b) {
		t.Fatalf("the round trip changed the record: %d dirty pages came back, first %+v, last %+v", len(back.DPT), back.DPT[0], back.DPT[len(back.DPT)-1])
	}
}
