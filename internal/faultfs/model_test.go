package faultfs_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/fileio"
)

type refOp struct {
	id    int
	trunc bool
	off   int64
	data  []byte
}

type refFile struct {
	name    string
	cache   []byte
	pending []refOp
	evicted map[int]bool
	disk    []refOp
	next    int
}

func newRefFile(name string) *refFile { return &refFile{name: name, evicted: map[int]bool{}} }

func refPut(img []byte, o refOp) []byte {
	if o.trunc {
		out := make([]byte, o.off)
		copy(out, img)
		return out
	}
	if end := int(o.off) + len(o.data); end > len(img) {
		grown := make([]byte, end)
		copy(grown, img)
		img = grown
	}
	copy(img[o.off:], o.data)
	return img
}

func (r *refFile) add(o refOp) {
	o.id = r.next
	r.next++
	r.cache = refPut(r.cache, o)
	r.pending = append(r.pending, o)
}

func (r *refFile) image() []byte {
	ops := append([]refOp(nil), r.disk...)
	sort.Slice(ops, func(a, b int) bool { return ops[a].id < ops[b].id })
	var img []byte
	for _, o := range ops {
		img = refPut(img, o)
	}
	return img
}

func (r *refFile) sync(ok bool) {
	for _, o := range r.pending {
		if ok && !r.evicted[o.id] {
			r.disk = append(r.disk, o)
		}
	}
	r.pending = nil
}

func (r *refFile) evict(i int) {
	o := r.pending[i]
	if !r.evicted[o.id] {
		r.evicted[o.id] = true
		r.disk = append(r.disk, o)
	}
}

type refDecision struct {
	keep    bool
	sectors int
}

func survivingPrefix(off int64, data []byte, sectors int) []byte {
	n := 0
	for n < len(data) && (off+int64(n))/faultfs.SectorSize-off/faultfs.SectorSize < int64(sectors) {
		n++
	}
	return data[:n]
}

func (r *refFile) crash(dec map[int]refDecision, seen map[string]int) {
	for i, o := range r.pending {
		if r.evicted[o.id] {
			seen["evicted-at-crash"]++
			continue
		}
		if !dec[i].keep {
			seen["dropped-at-crash"]++
			continue
		}
		if !o.trunc {
			full := len(o.data)
			o.data = survivingPrefix(o.off, o.data, dec[i].sectors)
			if len(o.data) > 0 && len(o.data) < full {
				seen["torn-partly-kept"]++
			}
			if len(o.data) == 0 {
				continue
			}
		}
		r.disk = append(r.disk, o)
	}
	r.pending = nil
	r.cache = r.image()
}

type source interface{ intn(n int) int }

type randSource struct{ r *rand.Rand }

func (s randSource) intn(n int) int { return s.r.Intn(n) }

type byteSource struct {
	b []byte
	i int
}

func (s *byteSource) intn(n int) int {
	if s.i >= len(s.b) {
		return 0
	}
	v := int(s.b[s.i])
	s.i++
	if n > 256 && s.i < len(s.b) {
		v = v<<8 | int(s.b[s.i])
		s.i++
	}
	return v % n
}

var modelNames = []string{"d1/a", "d1/b", "d2/c", "log"}
var modelDirs = []string{"d1", "d2", "."}

type liveHandle struct {
	f    fileio.File
	ref  *refFile
	dead error
}

type model struct {
	t       testing.TB
	src     source
	d       *faultfs.FS
	names   map[string]*refFile
	durable map[string]*refFile
	syncs   map[string]int
	hs      map[string]*liveHandle
	dead    []*liveHandle
	writes  int
	log     []string
	seen    map[string]int
}

func newModel(t testing.TB, src source) *model {
	return &model{
		t: t, src: src, d: faultfs.New(),
		names: map[string]*refFile{}, durable: map[string]*refFile{}, syncs: map[string]int{},
		hs: map[string]*liveHandle{}, seen: map[string]int{},
	}
}

func (m *model) failf(format string, args ...interface{}) {
	m.t.Helper()
	tail := m.log
	if len(tail) > 12 {
		tail = tail[len(tail)-12:]
	}
	m.t.Fatalf("after steps ...%s:\n%s", strings.Join(tail, "; "), fmt.Sprintf(format, args...))
}

func (m *model) note(format string, args ...interface{}) {
	l := fmt.Sprintf(format, args...)
	m.log = append(m.log, l)
	m.seen[strings.Fields(l)[0]]++
}

func (m *model) kill(why error) {
	for _, h := range m.hs {
		h.dead = why
		m.dead = append(m.dead, h)
	}
	m.hs = map[string]*liveHandle{}
}

func (m *model) handle(name string) *liveHandle {
	if h := m.hs[name]; h != nil {
		return h
	}
	var f fileio.File
	var err error
	rf := m.names[name]
	if rf != nil {
		f, err = m.d.OpenExisting(name)
	} else {
		f, err = m.d.Create(name)
		rf = newRefFile(name)
		m.names[name] = rf
	}
	if err != nil {
		m.failf("opening %s: %v", name, err)
	}
	h := &liveHandle{f: f, ref: rf}
	m.hs[name] = h
	return h
}

func (m *model) step() {
	name := modelNames[m.src.intn(len(modelNames))]
	switch m.src.intn(16) {
	case 0:
		if h := m.hs[name]; h != nil {
			h.f.Close()
			delete(m.hs, name)
		}
		f, err := m.d.Create(name)
		if err != nil {
			m.failf("Create(%s): %v", name, err)
		}
		if m.names[name] == nil {
			m.names[name] = newRefFile(name)
		}
		m.hs[name] = &liveHandle{f: f, ref: m.names[name]}
		m.note("create %s", name)
	case 1:
		f, err := m.d.OpenExisting(name)
		if m.names[name] == nil {
			if !errors.Is(err, fs.ErrNotExist) {
				m.failf("OpenExisting(%s) of a missing name gave %v", name, err)
			}
			m.note("open-missing %s", name)
			return
		}
		if err != nil {
			m.failf("OpenExisting(%s): %v", name, err)
		}
		if h := m.hs[name]; h != nil {
			h.f.Close()
		}
		m.hs[name] = &liveHandle{f: f, ref: m.names[name]}
		m.note("open %s", name)
	case 2:
		err := m.d.Remove(name)
		if m.names[name] == nil {
			if !errors.Is(err, fs.ErrNotExist) {
				m.failf("Remove(%s) of a missing name gave %v", name, err)
			}
		} else if err != nil {
			m.failf("Remove(%s): %v", name, err)
		}
		delete(m.names, name)
		m.note("remove %s", name)
	case 3:
		dir := modelDirs[m.src.intn(len(modelDirs))]
		if err := m.d.SyncDir(dir); err != nil {
			m.failf("SyncDir(%s): %v", dir, err)
		}
		for _, n := range modelNames {
			if dirOf(n) != dir {
				continue
			}
			if rf := m.names[n]; rf != nil {
				m.durable[n] = rf
			} else {
				delete(m.durable, n)
			}
		}
		m.note("syncdir %s", dir)
	case 4, 5, 6:
		h := m.handle(name)
		off := int64(m.src.intn(5000))
		data := make([]byte, 1+m.src.intn(1500))
		m.writes++
		for j := range data {
			data[j] = byte(m.writes*31 + j*7 + 1)
		}
		if n, err := h.f.WriteAt(data, off); err != nil || n != len(data) {
			m.failf("WriteAt(%s, %d bytes at %d) = %d, %v", name, len(data), off, n, err)
		}
		h.ref.add(refOp{off: off, data: data})
		m.note("write %s %d+%d", name, off, len(data))
	case 7:
		h := m.handle(name)
		size := int64(m.src.intn(6000))
		if err := h.f.Truncate(size); err != nil {
			m.failf("Truncate(%s, %d): %v", name, size, err)
		}
		h.ref.add(refOp{trunc: true, off: size})
		m.note("truncate %s %d", name, size)
	case 8, 9:
		h := m.handle(name)
		var err error
		if m.src.intn(2) == 0 {
			err = h.f.Sync()
		} else {
			err = h.f.Datasync()
		}
		if err != nil {
			m.failf("sync %s: %v", name, err)
		}
		m.syncs[name]++
		h.ref.sync(true)
		m.note("sync %s", name)
	case 10:
		h := m.handle(name)
		m.d.FailSyncs(name, 1)
		if err := h.f.Sync(); !errors.Is(err, faultfs.ErrSyncFailed) {
			m.failf("an injected failing sync of %s gave %v", name, err)
		}
		m.syncs[name]++
		h.ref.sync(false)
		m.note("failsync %s", name)
	case 11:
		rf := m.names[name]
		if rf == nil {
			if err := m.d.Evict(name, 0); !errors.Is(err, fs.ErrNotExist) {
				m.failf("Evict of missing %s gave %v", name, err)
			}
			return
		}
		if len(rf.pending) == 0 {
			if err := m.d.Evict(name, 0); !errors.Is(err, faultfs.ErrNoOp) {
				m.failf("Evict(%s, 0) with nothing pending gave %v", name, err)
			}
			return
		}
		i := m.src.intn(len(rf.pending))
		if err := m.d.Evict(name, i); err != nil {
			m.failf("Evict(%s, %d): %v", name, i, err)
		}
		rf.evict(i)
		m.note("evict %s %d", name, i)
	case 12:
		if h := m.hs[name]; h != nil {
			if err := h.f.Close(); err != nil {
				m.failf("Close(%s): %v", name, err)
			}
			h.dead = faultfs.ErrClosed
			m.dead = append(m.dead, h)
			delete(m.hs, name)
			m.note("close %s", name)
		}
	case 13:
		m.d.Restart()
		m.kill(faultfs.ErrClosed)
		m.note("restart")
	case 14, 15:
		m.crash()
	}
}

func dirOf(name string) string {
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		return name[:i]
	}
	return "."
}

func (m *model) crash() {
	files := make([]string, 0, len(m.durable))
	for n := range m.durable {
		files = append(files, n)
	}
	sort.Strings(files)
	decisions := map[string]map[int]refDecision{}
	var wantKeep, wantTear []string
	for _, n := range files {
		rf := m.durable[n]
		decisions[n] = map[int]refDecision{}
		for i, o := range rf.pending {
			if rf.evicted[o.id] {
				continue
			}
			d := refDecision{keep: m.src.intn(3) != 0, sectors: math.MaxInt}
			if t := m.src.intn(6); t < 4 {
				d.sectors = t
			}
			decisions[n][i] = d
			wantKeep = append(wantKeep, fmt.Sprintf("%s#%d", n, i))
			if d.keep && !o.trunc {
				wantTear = append(wantTear, fmt.Sprintf("%s#%d", n, i))
			}
		}
	}
	var gotKeep, gotTear []string
	m.d.Crash(faultfs.CrashPlan{
		Keep: func(file string, i int) bool {
			gotKeep = append(gotKeep, fmt.Sprintf("%s#%d", file, i))
			return decisions[file][i].keep
		},
		Tear: func(file string, i int) int {
			gotTear = append(gotTear, fmt.Sprintf("%s#%d", file, i))
			return decisions[file][i].sectors
		},
	})
	if strings.Join(gotKeep, " ") != strings.Join(wantKeep, " ") {
		m.failf("Crash asked Keep about %v, want %v", gotKeep, wantKeep)
	}
	if strings.Join(gotTear, " ") != strings.Join(wantTear, " ") {
		m.failf("Crash asked Tear about %v, want %v", gotTear, wantTear)
	}
	for _, n := range files {
		if m.names[n] != m.durable[n] {
			m.seen["revived-by-crash"]++
		}
	}
	for n := range m.names {
		if m.durable[n] == nil {
			m.seen["lost-by-crash"]++
		}
	}
	m.names = map[string]*refFile{}
	for _, n := range files {
		m.durable[n].crash(decisions[n], m.seen)
		m.names[n] = m.durable[n]
	}
	m.kill(faultfs.ErrCrashed)
	m.note("crash %v", decisions)
}

func (m *model) verify() {
	m.t.Helper()
	for _, n := range modelNames {
		rf := m.names[n]
		f, err := m.d.OpenExisting(n)
		if rf == nil {
			if !errors.Is(err, fs.ErrNotExist) {
				m.failf("%s should not exist, OpenExisting gave %v", n, err)
			}
			if _, err := m.d.Pending(n); !errors.Is(err, fs.ErrNotExist) {
				m.failf("Pending of missing %s gave %v", n, err)
			}
		} else {
			if err != nil {
				m.failf("%s should exist: %v", n, err)
			}
			if len(rf.cache) > 0 {
				m.seen["nonempty-read"]++
			}
			if got := readAll(m.t, f); !bytes.Equal(got, rf.cache) {
				m.failf("%s reads %d bytes %s, the rules say %d bytes %s", n, len(got), preview(got), len(rf.cache), preview(rf.cache))
			}
			f.Close()
			ops, err := m.d.Pending(n)
			if err != nil {
				m.failf("Pending(%s): %v", n, err)
			}
			if len(ops) != len(rf.pending) {
				m.failf("%s has %d pending ops, the rules say %d", n, len(ops), len(rf.pending))
			}
			for i, o := range rf.pending {
				want := faultfs.Op{Off: o.off, Len: len(o.data), Evicted: rf.evicted[o.id]}
				if o.trunc {
					want = faultfs.Op{Truncate: true, Size: o.off, Evicted: rf.evicted[o.id]}
				}
				if ops[i] != want {
					m.failf("%s pending op %d is %+v, the rules say %+v", n, i, ops[i], want)
				}
			}
		}
		img, ok := m.d.Durable(n)
		rd := m.durable[n]
		if ok != (rd != nil) {
			m.failf("%s durable entry = %v, the rules say %v", n, ok, rd != nil)
		}
		if rd != nil {
			if want := rd.image(); !bytes.Equal(img, want) {
				m.failf("%s disk holds %d bytes %s, the rules say %d bytes %s", n, len(img), preview(img), len(want), preview(want))
			}
		}
		if got := m.d.SyncCount(n); got != m.syncs[n] {
			m.failf("SyncCount(%s) = %d, want %d", n, got, m.syncs[n])
		}
	}
	for n, h := range m.hs {
		if got := readAll(m.t, h.f); !bytes.Equal(got, h.ref.cache) {
			m.failf("the open handle for %s reads %s, want %s", n, preview(got), preview(h.ref.cache))
		}
	}
	for _, h := range m.dead {
		if _, err := h.f.Size(); !errors.Is(err, h.dead) {
			m.failf("a dead handle gave %v, want %v", err, h.dead)
		}
	}
	m.dead = nil
}

func TestTheFakeDiskAgreesWithASimpleReferenceOverRandomRuns(t *testing.T) {
	seeds, steps := 200, 500
	if testing.Short() {
		seeds, steps = 40, 300
	}
	total := map[string]int{}
	for seed := 1; seed <= seeds; seed++ {
		m := newModel(t, randSource{rand.New(rand.NewSource(int64(seed)))})
		for i := 0; i < steps; i++ {
			m.step()
			m.verify()
		}
		for k, v := range m.seen {
			total[k] += v
		}
	}
	keys := make([]string, 0, len(total))
	for k := range total {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, " %s=%d", k, total[k])
	}
	t.Logf("%d runs of %d steps:%s", seeds, steps, b.String())
	for _, k := range []string{"create", "open", "open-missing", "remove", "syncdir", "write", "truncate", "sync", "failsync", "evict", "close", "restart", "crash", "torn-partly-kept", "evicted-at-crash", "dropped-at-crash", "revived-by-crash", "lost-by-crash", "nonempty-read"} {
		if total[k] < 10 {
			t.Errorf("%s happened only %d times in %d runs; the random runs no longer reach it", k, total[k], seeds)
		}
	}
}
