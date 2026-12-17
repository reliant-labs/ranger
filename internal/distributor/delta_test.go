package distributor

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/forge/pkg/testkit"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// history builds a job's generations as real assignments: gen(1) is a
// bootstrap of nTasks × perTask ranges, and each next generation moves about
// churn of the ranges to other tasks.
type history struct {
	t     *testing.T
	rng   *rand.Rand
	model *keyspace.Assignment
}

func newHistory(t *testing.T, job string, nTasks, perTask int, leased bool) *history {
	t.Helper()
	a := &keyspace.Assignment{JobID: job, Namespace: "ns", JobName: "kv", Generation: 1, Leased: leased, Tasks: map[keyspace.TaskID]keyspace.Task{}}
	if leased {
		a.PublishID = "pub-1"
	}
	ids := make([]keyspace.TaskID, nTasks)
	for i := range ids {
		ids[i] = keyspace.TaskID(fmt.Sprintf("task-%03d", i))
		a.Tasks[ids[i]] = keyspace.Task{ID: ids[i], Incarnation: "inc", Address: fmt.Sprintf("10.0.0.%d:80", i)}
	}
	n := nTasks * perTask
	step := keyspace.Size / uint64(n)
	for i := range n {
		a.Ranges = append(a.Ranges, keyspace.RangeAssignment{Start: uint64(i) * step, Replicas: []keyspace.Replica{{Task: ids[i%nTasks], Since: 1}}})
	}
	return &history{t: t, rng: rand.New(rand.NewSource(int64(len(job)))), model: a}
}

// wire is the current generation as the store holds it.
func (h *history) wire() *sharedv1.Assignment {
	h.t.Helper()
	p, err := h.model.ToProto()
	if err != nil {
		h.t.Fatal(err)
	}
	return p
}

// next advances to the next generation, moving churn of the ranges.
func (h *history) next(churn float64) *sharedv1.Assignment {
	a := h.model.Clone()
	a.Generation++
	if a.Leased {
		a.PublishID = fmt.Sprintf("pub-%d-%x", a.Generation, h.rng.Int63())
	}
	ids := slices.Sorted(func(yield func(keyspace.TaskID) bool) {
		for id := range a.Tasks {
			if !yield(id) {
				return
			}
		}
	})
	for range int(churn * float64(len(a.Ranges))) {
		i := h.rng.Intn(len(a.Ranges))
		a.Ranges[i].Replicas = []keyspace.Replica{{Task: ids[h.rng.Intn(len(ids))], Since: a.Generation}}
	}
	h.model = a
	return h.wire()
}

// replaced is a complete rewrite at the next generation: every range moves.
func (h *history) replaced() *sharedv1.Assignment {
	h.next(0)
	a := h.model
	ids := slices.Collect(func(yield func(keyspace.TaskID) bool) {
		for id := range a.Tasks {
			if !yield(id) {
				return
			}
		}
	})
	for i := range a.Ranges {
		a.Ranges[i].Replicas = []keyspace.Replica{{Task: ids[(i*7+3)%len(ids)], Since: a.Generation}}
	}
	return h.wire()
}

// cv is a Version with the decoded assignment the cache entry would keep
// beside it.
type cv struct {
	*Version
	m *keyspace.Assignment
}

// build is newVersion over cv: the next version from prev.
func build(prev cv, a *sharedv1.Assignment, deltas bool) cv {
	v, m := newVersion(prev.Version, prev.m, a, deltas)
	return cv{v, m}
}

func digestOf(t *testing.T, v cv) keyspace.Digest {
	t.Helper()
	d, ok := v.Digest()
	if !ok {
		t.Fatalf("version of generation %d has no digest", v.Wire().GetGeneration())
	}
	return d
}

func heldAt(t *testing.T, v cv) Held {
	return Held{JobID: v.Wire().GetJobId(), Generation: v.Wire().GetGeneration(), Digest: digestOf(t, v), HasDigest: true}
}

// follow applies p's deltas to the model of from and checks the result is
// exactly to.
func follow(t *testing.T, from, to cv, p Plan) {
	t.Helper()
	if p.Fallback != "" {
		t.Fatalf("plan falls back (%s), want deltas", p.Fallback)
	}
	cur, d := from.m, digestOf(t, from)
	for _, delta := range p.Deltas {
		next, nd, err := keyspace.ApplyDelta(cur, d, delta)
		if err != nil {
			t.Fatalf("apply delta to generation %d: %v", delta.GetGeneration(), err)
		}
		cur, d = next, nd
	}
	if d != digestOf(t, to) {
		t.Fatalf("deltas reached digest %x, want %x", d, digestOf(t, to))
	}
}

// TestVersionChain: each version carries the deltas from the generations
// before it, so a watcher at the previous generation gets one small delta,
// one a few behind gets several, and the chain stays bounded.
func TestVersionChain(t *testing.T) {
	h := newHistory(t, "job-a", 20, 50, false)
	versions := []cv{build(cv{}, h.wire(), true)}
	for range 12 {
		versions = append(versions, build(versions[len(versions)-1], h.next(0.02), true))
	}
	latest := versions[len(versions)-1]
	if len(latest.chain) != maxChain {
		t.Errorf("chain of %d deltas, want the bound %d", len(latest.chain), maxChain)
	}
	prev := versions[len(versions)-2]
	p := latest.Plan(heldAt(t, prev), 0)
	if len(p.Deltas) != 1 || p.Bytes*10 > latest.Size() {
		t.Errorf("from the previous generation: %d deltas of %d bytes for a %d-byte assignment, want one small delta", len(p.Deltas), p.Bytes, latest.Size())
	}
	follow(t, prev, latest, p)

	for back := 2; back <= maxChain; back++ {
		from := versions[len(versions)-1-back]
		p := latest.Plan(heldAt(t, from), 0)
		if len(p.Deltas) != back {
			t.Fatalf("%d generations behind: %d deltas", back, len(p.Deltas))
		}
		follow(t, from, latest, p)
	}
	// Past the chain: full.
	if p := latest.Plan(heldAt(t, versions[len(versions)-2-maxChain]), 0); p.Fallback != FallbackBaseUnknown {
		t.Errorf("past the chain: fallback %q, want %q", p.Fallback, FallbackBaseUnknown)
	}
	// Up to date: nothing.
	if p := latest.Plan(heldAt(t, latest), 0); p.Fallback != "" || len(p.Deltas) != 0 {
		t.Errorf("up to date: %+v, want an empty plan", p)
	}
}

// TestVersionFallbacks covers every reason a delta-accepting watcher is sent
// a full assignment.
func TestVersionFallbacks(t *testing.T) {
	h := newHistory(t, "job-a", 10, 20, false)
	v1 := build(cv{}, h.wire(), true)
	v2 := build(v1, h.next(0.05), true)

	if p := v2.Plan(Held{JobID: "job-a", Generation: 1}, 0); p.Fallback != FallbackNoBase {
		t.Errorf("no digest held: %q, want %q", p.Fallback, FallbackNoBase)
	}
	other := heldAt(t, v1)
	other.JobID = "job-old"
	if p := v2.Plan(other, 0); p.Fallback != FallbackNoBase {
		t.Errorf("another job held: %q, want %q", p.Fallback, FallbackNoBase)
	}
	unknown := heldAt(t, v1)
	unknown.Digest[0] ^= 1
	if p := v2.Plan(unknown, 0); p.Fallback != FallbackBaseUnknown {
		t.Errorf("unknown digest: %q, want %q", p.Fallback, FallbackBaseUnknown)
	}
	if p := v2.Plan(heldAt(t, v1), ResyncAfter); p.Fallback != FallbackResync {
		t.Errorf("after %d deltas: %q, want %q", ResyncAfter, p.Fallback, FallbackResync)
	}
	if p := v2.Plan(heldAt(t, v1), ResyncAfter-1); p.Fallback != "" {
		t.Errorf("after %d deltas: %q, want a delta", ResyncAfter-1, p.Fallback)
	}

	// A rewrite of every range: the delta is no smaller than the assignment.
	v3 := build(v2, h.replaced(), true)
	if p := v3.Plan(heldAt(t, v2), 0); p.Fallback != FallbackTooLarge {
		t.Errorf("rewrite: %q, want %q", p.Fallback, FallbackTooLarge)
	}
	if len(v3.chain) != 0 {
		t.Errorf("rewrite kept a chain of %d", len(v3.chain))
	}

	// Deltas off: no digest, no chain, every plan full.
	off := build(build(cv{}, v1.Wire(), false), v2.Wire(), false)
	if _, ok := off.Digest(); ok || len(off.chain) != 0 {
		t.Error("deltas off: version has a digest or chain")
	}
	if p := off.Plan(heldAt(t, v1), 0); p.Fallback != FallbackUnavailable {
		t.Errorf("deltas off: %q, want %q", p.Fallback, FallbackUnavailable)
	}

	// An assignment that does not decode is served whole.
	bad := build(v2, &sharedv1.Assignment{JobId: "job-a", Generation: 9}, true)
	if p := bad.Plan(heldAt(t, v2), 0); p.Fallback != FallbackUnavailable {
		t.Errorf("undecodable: %q, want %q", p.Fallback, FallbackUnavailable)
	}
}

// TestVersionRestoreAndRecreate: the chain never crosses a restored history
// (the generation goes down, or the same number names other content — a
// LEASED republish with another publish id) or a recreated job.
func TestVersionRestoreAndRecreate(t *testing.T) {
	h := newHistory(t, "job-a", 10, 20, true)
	v1 := build(cv{}, h.wire(), true)
	v2 := build(v1, h.next(0.05), true)
	v3 := build(v2, h.next(0.05), true)

	// The history is restored to generation 2, then the leader republishes
	// generation 3 with other content (and another publish id).
	restored := build(v3, v2.Wire(), true)
	if len(restored.chain) != 0 {
		t.Fatalf("a version installed downwards kept a chain of %d", len(restored.chain))
	}
	h.model = v2.m.Clone()
	h.rng = rand.New(rand.NewSource(99))
	republished := build(restored, h.next(0.05), true)
	if republished.Wire().GetGeneration() != 3 || republished.Wire().GetPublishId() == v3.Wire().GetPublishId() {
		t.Fatalf("test setup: republished generation %d publish id %q", republished.Wire().GetGeneration(), republished.Wire().GetPublishId())
	}
	// A watcher still holding the lost generation 3 is at the same number
	// but other content: never a delta.
	if p := republished.Plan(heldAt(t, v3), 0); p.Fallback != FallbackBaseUnknown {
		t.Errorf("held the lost generation 3: %q, want %q", p.Fallback, FallbackBaseUnknown)
	}
	// One at the restored generation 2 gets a delta.
	follow(t, v2, republished, republished.Plan(heldAt(t, v2), 0))

	// The job is deleted and recreated: generations restart under a new id.
	h2 := newHistory(t, "job-b", 10, 20, true)
	recreated := build(republished, h2.wire(), true)
	if len(recreated.chain) != 0 {
		t.Errorf("a recreated job's version kept a chain of %d", len(recreated.chain))
	}
	if p := recreated.Plan(heldAt(t, republished), 0); p.Fallback != FallbackNoBase {
		t.Errorf("held the old job: %q, want %q", p.Fallback, FallbackNoBase)
	}
}

// contentStore is a fake store serving real assignments.
type contentStore struct {
	*MockStore
	mu     sync.Mutex
	latest map[string]*sharedv1.Assignment
	listen chan func(string, uint64)
}

func newContentStore() *contentStore {
	f := &contentStore{MockStore: &MockStore{}, latest: map[string]*sharedv1.Assignment{}, listen: make(chan func(string, uint64), 1)}
	f.LatestAssignmentFunc = func(_ context.Context, job string) (*sharedv1.Assignment, store.AssignmentMeta, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		a := f.latest[job]
		if a == nil {
			return nil, store.AssignmentMeta{}, store.ErrNotFound
		}
		return a, store.AssignmentMeta{JobID: job, Generation: a.GetGeneration()}, nil
	}
	f.LatestGenerationsFunc = func(_ context.Context, ids []string) (map[string]uint64, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		out := map[string]uint64{}
		for _, id := range ids {
			if a := f.latest[id]; a != nil {
				out[id] = a.GetGeneration()
			}
		}
		return out, nil
	}
	f.ListenAssignmentsFunc = func(ctx context.Context, fn func(string, uint64)) error {
		f.listen <- fn
		<-ctx.Done()
		return ctx.Err()
	}
	return f
}

func (f *contentStore) set(job string, a *sharedv1.Assignment) {
	f.mu.Lock()
	f.latest[job] = a
	f.mu.Unlock()
}

// TestDistributorBuildsChainOnInstall: through the running distributor, each
// published generation is installed with the delta from the previous one,
// and with ranger.disable_watch_deltas it carries none.
func TestDistributorBuildsChainOnInstall(t *testing.T) {
	for _, on := range []bool{true, false} {
		t.Run(fmt.Sprintf("deltas=%v", on), func(t *testing.T) {
			f := newContentStore()
			h := newHistory(t, "job-a", 10, 20, false)
			f.set("job-a", h.wire())
			svc, err := New(Deps{Store: f, Config: &config.RangerConfig{DisableWatchDeltas: !on}, Logger: testkit.DiscardLogger()})
			if err != nil {
				t.Fatal(err)
			}
			s := svc.(*service)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- s.Run(ctx) }()
			t.Cleanup(func() { cancel(); testkit.Receive(t, "Run exit", done, testkit.Within(wait)) })
			notify := testkit.Receive(t, "listener registration", f.listen, testkit.Within(wait))

			sub := subscribe(t, s, "job-a")
			first := cv{sub.Version(), entryModel(s, "job-a")}
			for gen := uint64(2); gen <= 4; gen++ {
				f.set("job-a", h.next(0.05))
				notify("job-a", gen)
				waitGen(t, sub, gen)
			}
			v := sub.Version()
			if !proto.Equal(v.Wire(), h.wire()) {
				t.Fatal("cached assignment differs from the store's")
			}
			if !on {
				if _, ok := v.Digest(); ok || len(v.chain) != 0 {
					t.Error("deltas off, but the version has a digest or chain")
				}
				return
			}
			if len(v.chain) != 3 {
				t.Fatalf("chain of %d, want 3", len(v.chain))
			}
			follow(t, first, cv{Version: v}, v.Plan(heldAt(t, first), 0))
		})
	}
}

// entryModel is the decoded assignment the cache entry of job keeps.
func entryModel(s *service, job string) *keyspace.Assignment {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.jobs[job].model
}

// TestVersionChainTrimmedToHalf: the chain keeps only the newest deltas that
// together stay within half the full assignment, since a longer path is never
// sent.
func TestVersionChainTrimmedToHalf(t *testing.T) {
	h := newHistory(t, "job-a", 10, 20, false)
	cur := build(cv{}, h.wire(), true)
	total := 0
	for range maxChain {
		cur = build(cur, h.next(0.15), true)
		if cur.prevReason != "" {
			t.Fatalf("test setup: one delta fell back (%s); lower the churn", cur.prevReason)
		}
		total += cur.chain[len(cur.chain)-1].size
	}
	if total <= cur.Size()/2 {
		t.Fatalf("test setup: %d deltas total %d bytes, not over half of %d; raise the churn", maxChain, total, cur.Size())
	}
	kept := 0
	for _, l := range cur.chain {
		kept += l.size
	}
	if kept > cur.Size()/2 || len(cur.chain) >= maxChain {
		t.Errorf("chain of %d deltas, %d bytes, for a %d-byte assignment: want it trimmed to at most half", len(cur.chain), kept, cur.Size())
	}
}

// heapInUse is the live heap after a full collection.
func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

// largeHistory is a 1,000-task × 150-range job (150,000 ranges).
func largeHistory(t *testing.T) *history {
	testkit.Slow(t, "builds, decodes and diffs 150,000-range assignments")
	return newHistory(t, "job-big", 1000, 150, false)
}

// TestVersionMemory (review M1): a Version retains its encoding and its
// deltas, never the decoded assignment, which is several times larger and
// is the cache entry's alone.
func TestVersionMemory(t *testing.T) {
	h := largeHistory(t)
	prev := build(cv{}, h.wire(), true)
	wire := h.next(0.02)
	before := heapInUse()
	v, m := newVersion(prev.Version, prev.m, wire, true)
	withModel := heapInUse()
	runtime.KeepAlive(m)
	alone := heapInUse() // m is dead from here
	runtime.KeepAlive(v)
	runtime.KeepAlive(prev)
	runtime.KeepAlive(wire)
	modelBytes, versionBytes := int64(withModel)-int64(alone), int64(alone)-int64(before)
	t.Logf("wire %d bytes encoded; decoded model %d bytes (%.1fx); Version alone %d bytes", v.Size(), modelBytes, float64(modelBytes)/float64(v.Size()), versionBytes)
	if versionBytes > int64(v.Size()/4) {
		t.Errorf("a Version retains %d bytes beyond its wire assignment, want under a quarter of its %d-byte encoding", versionBytes, v.Size())
	}
}

// TestOldVersionRetainsNoModel (review M1): a stream still sending an old
// version (a slow watcher) pins that version's encoding, not a decoded
// assignment.
func TestOldVersionRetainsNoModel(t *testing.T) {
	h := largeHistory(t)
	f := newContentStore()
	f.set("job-big", h.wire())
	s, notify := startContent(t, f)
	sub := subscribe(t, s, "job-big")
	for gen := uint64(2); gen <= 3; gen++ {
		f.set("job-big", h.next(0.01))
		notify("job-big", gen)
		waitGen(t, sub, gen)
	}
	// A slow stream still holds generation 3 while two more are installed.
	old := sub.Version()
	for gen := uint64(4); gen <= 5; gen++ {
		f.set("job-big", h.next(0.01))
		notify("job-big", gen)
		waitGen(t, sub, gen)
	}
	modelBytes := func() int64 {
		before := heapInUse()
		m, err := keyspace.FromProto(old.Wire())
		if err != nil {
			t.Fatal(err)
		}
		after := heapInUse()
		runtime.KeepAlive(m)
		return int64(after) - int64(before)
	}()
	held := heapInUse()
	runtime.KeepAlive(old)
	retained := int64(held) - int64(heapInUse()) // old is dead from here
	runtime.KeepAlive(sub)
	t.Logf("an old version pins %d bytes; a decoded model is %d", retained, modelBytes)
	if retained > modelBytes*3/4 {
		t.Errorf("an old Version held by a stream pins %d bytes: it retains a decoded model (%d bytes)", retained, modelBytes)
	}
}

// startContent runs a distributor over f until the test ends.
func startContent(t *testing.T, f *contentStore) (*service, func(string, uint64)) {
	t.Helper()
	svc, err := New(Deps{Store: f, Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatal(err)
	}
	s := svc.(*service)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() { cancel(); testkit.Receive(t, "Run exit", done, testkit.Within(wait)) })
	return s, testkit.Receive(t, "listener registration", f.listen, testkit.Within(wait))
}
