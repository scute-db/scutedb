package bitmap

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand"
	"runtime"
	"strings"
	"testing"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.Join(strings.Fields(s), ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func rawEncoding(count uint64, containers ...[]byte) []byte {
	out := []byte{FormatVersion}
	out = binary.BigEndian.AppendUint64(out, count)
	for _, c := range containers {
		out = append(out, c...)
	}
	return out
}

func rawHeader(key uint64, kind byte, cardField int) []byte {
	out := []byte{byte(key >> 40), byte(key >> 32), byte(key >> 24), byte(key >> 16), byte(key >> 8), byte(key), kind}
	return binary.BigEndian.AppendUint16(out, uint16(cardField-1))
}

func rawArray(key uint64, cardField int, values ...uint16) []byte {
	out := rawHeader(key, kindArray, cardField)
	for _, v := range values {
		out = binary.BigEndian.AppendUint16(out, v)
	}
	return out
}

func rawBitmap(key uint64, cardField int, lows ...int) []byte {
	words := make([]uint64, bitmapWords)
	for _, v := range lows {
		words[v>>6] |= 1 << (v & 63)
	}
	out := rawHeader(key, kindBitmap, cardField)
	for _, w := range words {
		out = binary.BigEndian.AppendUint64(out, w)
	}
	return out
}

func lowsUpTo(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func arrayUpTo(n int) []uint16 {
	out := make([]uint16, n)
	for i := range out {
		out[i] = uint16(i)
	}
	return out
}

func TestGoldenArrayEncoding(t *testing.T) {
	b := of(1<<16|5, 2, 1)
	want := unhex(t, `
		01
		00 00 00 00 00 00 00 02
		00 00 00 00 00 00  00  00 01  00 01 00 02
		00 00 00 00 00 01  00  00 00  00 05
	`)
	got := b.Encode()
	if !bytes.Equal(got, want) {
		t.Fatalf("encoding is\n% X\nwant\n% X", got, want)
	}
	back, err := Decode(want)
	if err != nil {
		t.Fatal(err)
	}
	assertMatches(t, back, model{1: true, 2: true, 1<<16 | 5: true})
}

func TestGoldenBitmapEncoding(t *testing.T) {
	b := New()
	for _, v := range span(1<<48-1, 0, MaxArray+1) {
		b.Add(v)
	}
	got := b.Encode()
	if len(got) != headerBytes+containerBytes+8192 {
		t.Fatalf("encoding is %d bytes, want %d", len(got), headerBytes+containerBytes+8192)
	}
	wantHead := unhex(t, `
		01
		00 00 00 00 00 00 00 01
		FF FF FF FF FF FF  01  10 00
		FF FF FF FF FF FF FF FF
	`)
	if !bytes.Equal(got[:len(wantHead)], wantHead) {
		t.Fatalf("encoding starts\n% X\nwant\n% X", got[:len(wantHead)], wantHead)
	}
	word64 := headerBytes + containerBytes + 64*8
	if w := got[word64 : word64+8]; !bytes.Equal(w, []byte{0, 0, 0, 0, 0, 0, 0, 1}) {
		t.Fatalf("word 64 is % X, want the single bit for value 4096", w)
	}
	if !bytes.Equal(got, rawEncoding(1, rawBitmap(1<<48-1, MaxArray+1, lowsUpTo(MaxArray+1)...))) {
		t.Fatalf("the hand-built encoding differs from Encode")
	}
}

func TestTheHandBuiltEncodingsUsedBelowAreValid(t *testing.T) {
	valid := map[string][]byte{
		"two arrays":           rawEncoding(2, rawArray(1, 1, 1), rawArray(2, 1, 2)),
		"array of 4096":        rawEncoding(1, rawArray(0, MaxArray, arrayUpTo(MaxArray)...)),
		"bitmap of 4097":       rawEncoding(1, rawBitmap(0, MaxArray+1, lowsUpTo(MaxArray+1)...)),
		"bitmap of 5000":       rawEncoding(1, rawBitmap(0, 5000, lowsUpTo(5000)...)),
		"bitmap then an array": rawEncoding(2, rawBitmap(0, 5000, lowsUpTo(5000)...), rawArray(1<<48-1, 2, 3, 0xFFFF)),
		"sorted array":         rawEncoding(1, rawArray(0, 2, 3, 5)),
		"empty":                rawEncoding(0),
	}
	for name, data := range valid {
		b, err := Decode(data)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		checkCanonical(t, b)
		if !bytes.Equal(b.Encode(), data) {
			t.Fatalf("%s: re-encoding changed the bytes", name)
		}
	}
}

func TestDecodeRejectsEveryBrokenRule(t *testing.T) {
	bitmap4097 := rawBitmap(0, MaxArray+1, lowsUpTo(MaxArray+1)...)
	cases := []struct {
		name string
		data []byte
		want error
	}{
		{"no bytes at all", nil, ErrTruncated},
		{"eight of the nine header bytes", rawEncoding(0)[:8], ErrTruncated},
		{"version 0", append([]byte{0}, rawEncoding(0)[1:]...), ErrBadVersion},
		{"version 2", append([]byte{2}, rawEncoding(0)[1:]...), ErrBadVersion},
		{"a count larger than the containers present", rawEncoding(2, rawArray(0, 1, 1)), ErrTruncated},
		{"a count of 2^64-1", rawEncoding(1<<64 - 1), ErrTruncated},
		{"array values cut short", rawEncoding(1, rawArray(0, 5, 1, 2, 3, 4)), ErrTruncated},
		{"bitmap words cut short", rawEncoding(1, bitmap4097[:containerBytes+800]), ErrTruncated},
		{"second container header cut short", rawEncoding(2, bitmap4097, []byte{0, 0, 0}), ErrTruncated},
		{"duplicate keys", rawEncoding(2, rawArray(1, 1, 1), rawArray(1, 1, 2)), ErrCorrupt},
		{"descending keys", rawEncoding(2, rawArray(2, 1, 1), rawArray(1, 1, 2)), ErrCorrupt},
		{"unknown container kind", rawEncoding(1, append(rawHeader(0, 2, 1), 0, 1)), ErrCorrupt},
		{"an array of 4097 values", rawEncoding(1, rawArray(0, MaxArray+1, arrayUpTo(MaxArray+1)...)), ErrCorrupt},
		{"a bitmap of 4096 values", rawEncoding(1, rawBitmap(0, MaxArray, lowsUpTo(MaxArray)...)), ErrCorrupt},
		{"a bitmap of one value", rawEncoding(1, rawBitmap(0, 1, 9)), ErrCorrupt},
		{"array values out of order", rawEncoding(1, rawArray(0, 2, 5, 3)), ErrCorrupt},
		{"a duplicate array value", rawEncoding(1, rawArray(0, 2, 5, 5)), ErrCorrupt},
		{"a bitmap count one too high", rawEncoding(1, rawBitmap(0, 5001, lowsUpTo(5000)...)), ErrCorrupt},
		{"a bitmap count one too low", rawEncoding(1, rawBitmap(0, 4999, lowsUpTo(5000)...)), ErrCorrupt},
		{"one trailing byte", append(rawEncoding(1, rawArray(0, 1, 1)), 0), ErrTrailing},
		{"a trailing empty container header", append(rawEncoding(0), rawHeader(0, kindArray, 1)...), ErrTrailing},
	}
	for _, c := range cases {
		b, err := Decode(c.data)
		if !errors.Is(err, c.want) {
			t.Fatalf("%s: Decode error = %v, want %v", c.name, err, c.want)
		}
		if b != nil {
			t.Fatalf("%s: Decode returned a bitmap alongside an error", c.name)
		}
	}
}

func TestEveryPrefixOfAValidEncodingIsTruncated(t *testing.T) {
	b := of(1, 2, 3, 2<<16|9)
	for _, v := range span(1, 0, MaxArray+1) {
		b.Add(v)
	}
	enc := b.Encode()
	for n := 0; n < len(enc); n++ {
		if _, err := Decode(enc[:n]); !errors.Is(err, ErrTruncated) {
			t.Fatalf("prefix of %d/%d bytes: error %v, want ErrTruncated", n, len(enc), err)
		}
	}
	for _, extra := range []byte{0, 1, 0xFF} {
		if _, err := Decode(append(append([]byte(nil), enc...), extra)); !errors.Is(err, ErrTrailing) {
			t.Fatalf("one extra byte %#x: error %v, want ErrTrailing", extra, err)
		}
	}
}

func TestDecodeRefusesAHugeCountBeforeAllocatingForIt(t *testing.T) {
	data := rawEncoding(1<<20, rawArray(0, 1, 1))
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	b, err := Decode(data)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrTruncated) || b != nil {
		t.Fatalf("Decode = (%v, %v), want ErrTruncated", b, err)
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 64<<10 {
		t.Fatalf("Decode allocated %d bytes for a 20-byte input claiming 2^20 containers", grew)
	}
}

func TestDecodedBitmapsDoNotShareMemoryWithTheInput(t *testing.T) {
	src := of(1, 2, 3)
	for _, v := range span(1, 0, MaxArray+1) {
		src.Add(v)
	}
	data := src.Encode()
	b, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	for i := range data {
		data[i] = 0xAA
	}
	if !b.Equal(src) {
		t.Fatalf("scribbling over the input changed the decoded bitmap")
	}
}

func TestRandomBitmapsRoundTripThroughEncode(t *testing.T) {
	r := rand.New(rand.NewSource(0xe0c))
	keys := []uint64{0, 3, 1 << 30, 1<<48 - 2, 1<<48 - 1}
	for trial := 0; trial < 16; trial++ {
		b, m := randomSet(r, keys)
		enc := b.Encode()
		back, err := Decode(enc)
		if err != nil {
			t.Fatalf("trial %d: %v", trial, err)
		}
		assertMatches(t, back, m)
		if !bytes.Equal(back.Encode(), enc) {
			t.Fatalf("trial %d: re-encoding changed the bytes", trial)
		}
	}
}

func TestACountTooBigForTheBytesIsTruncatedEvenWhenTheBytesStartWithAValidContainer(t *testing.T) {
	smallest := containerBytes + 2
	one, err := Decode(rawEncoding(1, make([]byte, smallest)))
	if err != nil {
		t.Fatalf("%d zero bytes should be one valid container holding 0: %v", smallest, err)
	}
	assertMatches(t, one, model{0: true})

	b, err := Decode(rawEncoding(2, make([]byte, 2*smallest-2)))
	if !errors.Is(err, ErrTruncated) || b != nil {
		t.Fatalf("2 containers in %d bytes: Decode = (%v, %v), want ErrTruncated before any container is read", 2*smallest-2, b, err)
	}
}

func TestACompleteContainerHeaderIsJudgedBeforeItsMissingPayload(t *testing.T) {
	bitmap4097 := rawBitmap(0, MaxArray+1, lowsUpTo(MaxArray+1)...)
	cases := []struct {
		name   string
		header []byte
	}{
		{"an unknown kind", rawHeader(1, 7, 1)},
		{"a bitmap of one value", rawHeader(1, kindBitmap, 1)},
		{"an array of 4097 values", rawHeader(1, kindArray, MaxArray+1)},
		{"a key that repeats", rawHeader(0, kindArray, 1)},
	}
	for _, c := range cases {
		b, err := Decode(rawEncoding(2, bitmap4097, c.header))
		if !errors.Is(err, ErrCorrupt) || b != nil {
			t.Fatalf("last header is %s with no payload: Decode = (%v, %v), want ErrCorrupt", c.name, b, err)
		}
	}
}

func TestDecodeAllocatesOneSliceForAllContainers(t *testing.T) {
	const containers = 64
	src := New()
	for key := uint64(0); key < containers; key++ {
		src.Add(key<<16 | key)
	}
	data := src.Encode()
	var got *Bitmap
	allocs := testing.AllocsPerRun(20, func() {
		b, err := Decode(data)
		if err != nil {
			t.Fatal(err)
		}
		got = b
	})
	if !got.Equal(src) {
		t.Fatalf("Decode gave a different bitmap")
	}
	if want := float64(containers + 2); allocs > want {
		t.Fatalf("Decode of %d one-value containers made %.0f allocations, want at most %.0f (the bitmap, one container slice, one array each)", containers, allocs, want)
	}
}
