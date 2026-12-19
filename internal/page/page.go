package page

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/fileio"
)

const Size = 4096

const HeaderSize = 16

const Usable = Size - HeaderSize

const ChecksumOffset = offChecksum

var ErrChecksum = errors.New("scutedb/page: checksum mismatch, the page is torn or corrupt")

type Kind uint8

const (
	KindFree Kind = iota
	KindMeta
	KindHeap
	KindBTreeLeaf
	KindBTreeInternal
	KindFreeList
)

func (k Kind) String() string {
	switch k {
	case KindFree:
		return "free"
	case KindMeta:
		return "meta"
	case KindHeap:
		return "heap"
	case KindBTreeLeaf:
		return "btree-leaf"
	case KindBTreeInternal:
		return "btree-internal"
	case KindFreeList:
		return "free-list"
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

const (
	offID        = 0
	offKind      = 4
	offFlags     = 5
	offItemCount = 6
	offFreeStart = 8
	offFreeEnd   = 10
	offChecksum  = 12
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type Page []byte

func New(id core.PageID, kind Kind) Page {
	p := make(Page, Size)
	p.SetID(id)
	p.SetKind(kind)
	p.SetFreeStart(HeaderSize)
	p.SetFreeEnd(Size)
	return p
}

func (p Page) ID() core.PageID   { return core.PageID(binary.BigEndian.Uint32(p[offID:])) }
func (p Page) Kind() Kind        { return Kind(p[offKind]) }
func (p Page) Flags() uint8      { return p[offFlags] }
func (p Page) ItemCount() uint16 { return binary.BigEndian.Uint16(p[offItemCount:]) }
func (p Page) FreeStart() uint16 { return binary.BigEndian.Uint16(p[offFreeStart:]) }
func (p Page) FreeEnd() uint16   { return binary.BigEndian.Uint16(p[offFreeEnd:]) }
func (p Page) FreeSpace() int    { return int(p.FreeEnd()) - int(p.FreeStart()) }
func (p Page) Data() []byte      { return p[HeaderSize:] }

func (p Page) SetID(id core.PageID)  { binary.BigEndian.PutUint32(p[offID:], uint32(id)) }
func (p Page) SetKind(k Kind)        { p[offKind] = byte(k) }
func (p Page) SetFlags(f uint8)      { p[offFlags] = f }
func (p Page) SetItemCount(n uint16) { binary.BigEndian.PutUint16(p[offItemCount:], n) }
func (p Page) SetFreeStart(n uint16) { binary.BigEndian.PutUint16(p[offFreeStart:], n) }
func (p Page) SetFreeEnd(n uint16)   { binary.BigEndian.PutUint16(p[offFreeEnd:], n) }

func (p Page) Checksum() uint32     { return binary.BigEndian.Uint32(p[offChecksum:]) }
func (p Page) SetChecksum(c uint32) { binary.BigEndian.PutUint32(p[offChecksum:], c) }

func (p Page) Sum() uint32 {
	c := crc32.Update(0, castagnoli, p[:offChecksum])
	return crc32.Update(c, castagnoli, p[offChecksum+4:])
}

func (p Page) Seal() { p.SetChecksum(p.Sum()) }

func (p Page) IsZero() bool {
	for _, b := range p {
		if b != 0 {
			return false
		}
	}
	return true
}

func (p Page) Verify() error {
	if len(p) != Size {
		return fmt.Errorf("%w: the page is %d bytes, want %d", ErrChecksum, len(p), Size)
	}
	if stored, sum, ok := p.check(); !ok {
		return fmt.Errorf("%w: the page stores %08X, its bytes sum to %08X", ErrChecksum, stored, sum)
	}
	return nil
}

func (p Page) check() (uint32, uint32, bool) {
	stored, sum := p.Checksum(), p.Sum()
	return stored, sum, stored == sum || p.IsZero()
}

func (p Page) Append(b []byte) (uint16, error) {
	if len(b) > p.FreeSpace() {
		return 0, fmt.Errorf("scutedb: %d bytes will not fit in %d free", len(b), p.FreeSpace())
	}
	at := p.FreeStart()
	copy(p[at:], b)
	p.SetFreeStart(at + uint16(len(b)))
	p.SetItemCount(p.ItemCount() + 1)
	return at, nil
}

func Offset(id core.PageID) int64 { return int64(id) * Size }

type File struct{ f fileio.File }

func Open(path string) (*File, error) {
	f, err := fileio.Open(path)
	if err != nil {
		return nil, err
	}
	return &File{f: f}, nil
}

func NewFile(f fileio.File) *File { return &File{f: f} }

func (pf *File) PageCount() (uint32, error) {
	size, err := pf.f.Size()
	if err != nil {
		return 0, err
	}
	n := size / Size
	if n > math.MaxUint32 {
		n = math.MaxUint32
	}
	return uint32(n), nil
}

func (pf *File) Read(id core.PageID) (Page, error) {
	p, err := pf.ReadRaw(id)
	if err != nil {
		return nil, err
	}
	if stored, sum, ok := p.check(); !ok {
		return nil, fmt.Errorf("%w: page %d stores %08X, its bytes sum to %08X", ErrChecksum, id, stored, sum)
	}
	return p, nil
}

func (pf *File) ReadRaw(id core.PageID) (Page, error) {
	p := make(Page, Size)
	n, err := pf.f.ReadAt(p, Offset(id))
	if err != nil && n != Size {
		return nil, err
	}
	if n != Size {
		return nil, core.ErrShortPage
	}
	return p, nil
}

func (pf *File) Write(p Page) error {
	if len(p) != Size {
		return fmt.Errorf("scutedb: page is %d bytes, want %d", len(p), Size)
	}
	img := make(Page, Size)
	copy(img, p)
	img.Seal()
	_, err := pf.f.WriteAt(img, Offset(img.ID()))
	return err
}

const growPiece = 256

func (pf *File) Grow(from, to uint32) error {
	if to <= from {
		return nil
	}
	n := to - from
	if n > growPiece {
		n = growPiece
	}
	zero := make([]byte, int(n)*Size)
	for at := from; at < to; {
		step := to - at
		if step > growPiece {
			step = growPiece
		}
		if _, err := pf.f.WriteAt(zero[:int(step)*Size], Offset(core.PageID(at))); err != nil {
			return err
		}
		at += step
	}
	return nil
}

func (pf *File) Rewrite(from, to uint32) error {
	if to <= from {
		return nil
	}
	n := to - from
	if n > growPiece {
		n = growPiece
	}
	buf := make([]byte, int(n)*Size)
	for at := from; at < to; {
		step := to - at
		if step > growPiece {
			step = growPiece
		}
		b := buf[:int(step)*Size]
		off := Offset(core.PageID(at))
		if got, err := pf.f.ReadAt(b, off); got != len(b) {
			if err == nil {
				err = core.ErrShortPage
			}
			return err
		}
		if _, err := pf.f.WriteAt(b, off); err != nil {
			return err
		}
		at += step
	}
	return nil
}

func (pf *File) Allocate(kind Kind) (Page, error) {
	n, err := pf.PageCount()
	if err != nil {
		return nil, err
	}
	p := New(core.PageID(n), kind)
	if err := pf.Write(p); err != nil {
		return nil, err
	}
	return p, nil
}

func (pf *File) Sync() error  { return pf.f.Sync() }
func (pf *File) Close() error { return pf.f.Close() }
