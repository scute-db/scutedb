package hostile

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
	"github.com/scute-db/scutedb/internal/page"
	"github.com/scute-db/scutedb/internal/pagestore"
)

const DefaultName = "hostile.db"

var ErrNoPage = errors.New("scutedb/hostile: the file does not hold that page")

type Disk struct {
	FS   *faultfs.FS
	Name string
}

func New() *Disk { return &Disk{FS: faultfs.New(), Name: DefaultName} }

func (d *Disk) Create() (*pagestore.Store, error) {
	f, err := d.FS.Create(d.Name)
	if err != nil {
		return nil, err
	}
	s, err := pagestore.CreateFile(f)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return s, d.FS.SyncDir(filepath.Dir(d.Name))
}

func (d *Disk) Open() (*pagestore.Store, error) {
	f, err := d.FS.OpenExisting(d.Name)
	if err != nil {
		return nil, err
	}
	s, err := pagestore.OpenFile(f)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return s, nil
}

func (d *Disk) Read(id core.PageID) (page.Page, error) {
	f, err := d.FS.OpenExisting(d.Name)
	if err != nil {
		return nil, err
	}
	p, err := read(f, id)
	return p, errors.Join(err, f.Close())
}

func (d *Disk) Damage(id core.PageID, reseal bool, edit func(page.Page)) error {
	f, err := d.FS.OpenExisting(d.Name)
	if err != nil {
		return err
	}
	return errors.Join(Patch(f, id, reseal, edit), f.Close())
}

func read(f fileio.File, id core.PageID) (page.Page, error) {
	p := make(page.Page, page.Size)
	if n, err := f.ReadAt(p, page.Offset(id)); n != page.Size {
		return nil, fmt.Errorf("%w: page %d: read %d of %d bytes (%v)", ErrNoPage, id, n, page.Size, err)
	}
	return p, nil
}

func Patch(f fileio.File, id core.PageID, reseal bool, edit func(page.Page)) error {
	p, err := read(f, id)
	if err != nil {
		return err
	}
	edit(p)
	if reseal {
		p.Seal()
	}
	_, err = f.WriteAt(p, page.Offset(id))
	return err
}

func Xor(at int, mask ...byte) func(page.Page) {
	return func(p page.Page) {
		for i, m := range mask {
			if j := at + i; j >= 0 && j < len(p) {
				p[j] ^= m
			}
		}
	}
}

func Replace(img page.Page) func(page.Page) {
	return func(p page.Page) {
		sum := p.Checksum()
		copy(p, img)
		p.SetChecksum(sum)
	}
}
