package nodepage

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/page"
)

func checksumRow(t *testing.T, out string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "12..15") {
			return line
		}
	}
	t.Fatalf("Describe has no row for bytes 12..15:\n%s", out)
	return ""
}

func TestDescribeOfANodeReadFromDiskNamesItsChecksum(t *testing.T) {
	pf, err := page.Open(filepath.Join(t.TempDir(), "n.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer pf.Close()
	leaf := NewLeaf(0)
	if err := leaf.AppendLeaf([]byte("key"), core.RowID{Page: 3, Slot: 4}); err != nil {
		t.Fatal(err)
	}
	if got := checksumRow(t, leaf.Describe()); !strings.Contains(got, "CRC32-C checksum not set yet, Write stamps") {
		t.Errorf("a node only in memory has no checksum yet, Describe says:\n%s", got)
	}
	if err := pf.Write(leaf.Page); err != nil {
		t.Fatal(err)
	}
	raw, err := pf.Read(0)
	if err != nil {
		t.Fatal(err)
	}
	back, err := Load(raw)
	if err != nil {
		t.Fatal(err)
	}
	if back.Checksum() == 0 {
		t.Fatal("the page read back carries no checksum")
	}
	got := checksumRow(t, back.Describe())
	if strings.Contains(got, "reserved") || !strings.Contains(got, "CRC32-C checksum, matches the bytes") ||
		!strings.Contains(got, fmt.Sprintf("% 02X", raw[page.ChecksumOffset:page.ChecksumOffset+4])) {
		t.Errorf("Describe of a node read from disk must name its stored CRC32-C:\n%s", got)
	}
	back.Page[3000] ^= 1
	if got := checksumRow(t, back.Describe()); !strings.Contains(got, "torn or corrupt") {
		t.Errorf("Describe of a damaged node must say its checksum does not match:\n%s", got)
	}
}
