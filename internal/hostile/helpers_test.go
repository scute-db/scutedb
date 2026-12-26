package hostile

import (
	"errors"

	"github.com/scute-db/scutedb/internal/fileio"
)

var errReadOnly = errors.New("read-only file")

type readOnly struct{ fileio.File }

func (readOnly) WriteAt([]byte, int64) (int, error) { return 0, errReadOnly }
