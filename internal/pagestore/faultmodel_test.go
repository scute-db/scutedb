package pagestore

import (
	"bytes"
	"errors"
	"math/rand"
	"sort"
	"testing"

	"github.com/scute-db/scutedb/internal/core"
	"github.com/scute-db/scutedb/internal/faultfs"
	"github.com/scute-db/scutedb/internal/page"
)

type faultState struct {
	gen        uint32
	root       core.PageID
	redo, ckpt uint64
	pages      map[core.PageID]page.Page
}

func (st faultState) clone() faultState {
	out := st
	out.pages = make(map[core.PageID]page.Page, len(st.pages))
	for id, p := range st.pages {
		out.pages[id] = p
	}
	return out
}

type faultModel struct {
	t         *testing.T
	rng       *rand.Rand
	disk      *faultfs.FS
	armed     *armedFile
	s         *Store
	live      faultState
	committed faultState
	fresh     map[core.PageID]bool
	stamp     byte
	stats     struct{ kills, cuts, failed, adopted, torn int }
}

func newFaultModel(t *testing.T, seed int64) *faultModel {
	m := &faultModel{t: t, rng: rand.New(rand.NewSource(seed)), disk: faultfs.New(), fresh: map[core.PageID]bool{}}
	raw, err := m.disk.Create(faultName)
	if err != nil {
		t.Fatal(err)
	}
	m.armed = &armedFile{File: raw, disk: m.disk}
	if m.s, err = CreateFile(m.armed); err != nil {
		t.Fatal(err)
	}
	if err := m.disk.SyncDir("."); err != nil {
		t.Fatal(err)
	}
	m.live = faultState{gen: m.s.Durable().Checkpoint, pages: map[core.PageID]page.Page{}}
	m.committed = m.live.clone()
	return m
}

func (m *faultModel) ids() []core.PageID {
	out := make([]core.PageID, 0, len(m.live.pages))
	for id := range m.live.pages {
		out = append(out, id)
	}
	sort.Slice(out, func(a, b int) bool { return out[a] < out[b] })
	return out
}

func (m *faultModel) write(id core.PageID, kind page.Kind) {
	m.stamp++
	p := faultFill(page.New(id, kind), m.stamp)
	if err := m.s.Write(p); err != nil {
		m.t.Fatalf("Write(%d): %v", id, err)
	}
	m.live.pages[id] = faultSealed(p)
}

func (m *faultModel) allocate() {
	p, err := m.s.Allocate(page.KindBTreeLeaf)
	if err != nil {
		m.t.Fatalf("Allocate: %v", err)
	}
	if _, taken := m.live.pages[p.ID()]; taken {
		m.t.Fatalf("Allocate handed out page %d, which is in use", p.ID())
	}
	if _, durable := m.committed.pages[p.ID()]; durable {
		m.t.Fatalf("Allocate handed out page %d, which the last checkpoint still holds", p.ID())
	}
	m.fresh[p.ID()] = true
	m.write(p.ID(), page.KindBTreeLeaf)
}

func (m *faultModel) rewrite() {
	var fresh []core.PageID
	for _, id := range m.ids() {
		if m.fresh[id] {
			fresh = append(fresh, id)
		}
	}
	if len(fresh) > 0 {
		m.write(fresh[m.rng.Intn(len(fresh))], page.KindHeap)
	}
}

func (m *faultModel) free() {
	ids := m.ids()
	if len(ids) == 0 {
		return
	}
	id := ids[m.rng.Intn(len(ids))]
	if id == m.live.root {
		return
	}
	if err := m.s.Free(id); err != nil {
		m.t.Fatalf("Free(%d): %v", id, err)
	}
	delete(m.live.pages, id)
	delete(m.fresh, id)
}

func (m *faultModel) setRoot() {
	ids := m.ids()
	id := NoPage
	if len(ids) > 0 && m.rng.Intn(4) != 0 {
		id = ids[m.rng.Intn(len(ids))]
	}
	if err := m.s.SetRoot(id); err != nil {
		m.t.Fatalf("SetRoot(%d): %v", id, err)
	}
	m.live.root = id
}

func (m *faultModel) setLSNs() {
	m.live.redo, m.live.ckpt = m.rng.Uint64(), m.rng.Uint64()
	if err := m.s.SetRedoLSN(m.live.redo); err != nil {
		m.t.Fatal(err)
	}
	if err := m.s.SetCkptLSN(m.live.ckpt); err != nil {
		m.t.Fatal(err)
	}
}

func (m *faultModel) checkpoint() {
	if err := m.s.Checkpoint(); err != nil {
		m.t.Fatalf("Checkpoint: %v", err)
	}
	m.live.gen++
	m.committed = m.live.clone()
	m.fresh = map[core.PageID]bool{}
}

func (m *faultModel) reopen(allowed ...faultState) {
	m.s = nil
	f, err := m.disk.OpenExisting(faultName)
	if err != nil {
		m.t.Fatal(err)
	}
	m.armed = &armedFile{File: f, disk: m.disk}
	if m.s, err = OpenFile(m.armed); err != nil {
		m.t.Fatalf("reopen: %v", err)
	}
	got := m.s.Durable()
	var want *faultState
	for i := range allowed {
		if allowed[i].gen == got.Checkpoint {
			want = &allowed[i]
		}
	}
	if want == nil {
		m.t.Fatalf("reopened at checkpoint %d, which is none of the allowed ones", got.Checkpoint)
	}
	if got.Root != want.root || got.RedoLSN != want.redo || got.CkptLSN != want.ckpt {
		m.t.Fatalf("reopened at %+v, want root %d, redo %d, ckpt %d", got, want.root, want.redo, want.ckpt)
	}
	for id, p := range want.pages {
		back, err := m.s.Read(id)
		if err != nil {
			m.t.Fatalf("checkpointed page %d: %v", id, err)
		}
		if !bytes.Equal(back, p) {
			m.t.Fatalf("checkpointed page %d changed", id)
		}
	}
	if err := m.s.Verify(); err != nil {
		m.t.Fatal(err)
	}
	for id := core.PageID(1); uint32(id) < got.FilePages; id++ {
		if _, ok := want.pages[id]; ok {
			continue
		}
		if _, err := m.s.pf.Read(id); errors.Is(err, page.ErrChecksum) {
			m.stats.torn++
		}
	}
	m.live = want.clone()
	m.committed = want.clone()
	m.fresh = map[core.PageID]bool{}
}

func (m *faultModel) kill() {
	m.stats.kills++
	m.disk.Restart()
	m.reopen(m.committed)
}

func (m *faultModel) powerCut() {
	m.stats.cuts++
	m.disk.Crash(faultfs.RandomPlan(m.rng.Int63()))
	m.reopen(m.committed)
}

func (m *faultModel) failedCheckpoint() {
	candidate := m.live.clone()
	candidate.gen++
	m.armed.failAt = m.armed.syncs + 1 + m.rng.Intn(3)
	err := m.s.Checkpoint()
	failed := m.armed.syncs >= m.armed.failAt
	m.armed.failAt = 0
	if !failed {
		if err != nil {
			m.t.Fatalf("Checkpoint: %v", err)
		}
		m.committed = candidate
		m.live = candidate.clone()
		m.fresh = map[core.PageID]bool{}
		return
	}
	m.stats.failed++
	if !errors.Is(err, ErrPoisoned) {
		m.t.Fatalf("a checkpoint whose fsync failed gave %v, want ErrPoisoned", err)
	}
	if err := m.s.Write(page.New(1, page.KindHeap)); !errors.Is(err, ErrPoisoned) {
		m.t.Fatalf("a poisoned store accepted a write: %v", err)
	}
	if m.rng.Intn(2) == 0 {
		m.disk.Crash(faultfs.RandomPlan(m.rng.Int63()))
		m.reopen(m.committed)
		return
	}
	m.disk.Restart()
	m.reopen(m.committed, candidate)
	if m.s.Durable().Checkpoint == candidate.gen {
		m.stats.adopted++
	}
}

func (m *faultModel) step() {
	switch op := m.rng.Intn(20); {
	case op < 6:
		m.allocate()
	case op < 8:
		m.rewrite()
	case op < 10:
		m.free()
	case op < 11:
		m.setRoot()
	case op < 12:
		m.setLSNs()
	case op < 15:
		m.checkpoint()
	case op < 16:
		m.kill()
	case op < 18:
		m.powerCut()
	default:
		m.failedCheckpoint()
	}
}

func TestRandomCopyOnWriteWorkAlwaysReopensAtACheckpointAfterKillsCutsAndFailedSyncs(t *testing.T) {
	seeds, steps := int64(60), 250
	if testing.Short() {
		seeds = 15
	}
	var kills, cuts, failed, adopted, torn int
	for seed := int64(1); seed <= seeds; seed++ {
		m := newFaultModel(t, seed)
		for i := 0; i < steps; i++ {
			m.step()
		}
		m.checkpoint()
		m.powerCut()
		if err := m.s.Close(); err != nil {
			t.Fatal(err)
		}
		kills += m.stats.kills
		cuts += m.stats.cuts
		failed += m.stats.failed
		adopted += m.stats.adopted
		torn += m.stats.torn
	}
	if cuts == 0 || kills == 0 || failed == 0 || adopted == 0 || torn == 0 {
		t.Fatalf("the random runs missed a case: %d kills, %d power cuts, %d failed checkpoints, %d adopted, %d torn",
			kills, cuts, failed, adopted, torn)
	}
	t.Logf("%d kills, %d power cuts, %d failed checkpoints (%d adopted on restart), %d reads of uncommitted pages failed their checksum",
		kills, cuts, failed, adopted, torn)
}
