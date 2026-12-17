package rangerclient_test

import (
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

// generations is a job's history as the fake publishes it: gen 1 spreads
// 16 ranges over four tasks, each later one moves one range.
func generation(gen uint64) *keyspace.Assignment {
	tasks := []string{"a", "b", "c", "d"}
	ids := make([]string, 16)
	for i := range ids {
		ids[i] = tasks[i%4]
	}
	for g := uint64(2); g <= gen; g++ {
		i := int(g*5) % len(ids)
		ids[i] = tasks[(i+int(g))%4]
		if ids[i] == tasks[i%4] {
			ids[i] = tasks[(i+1)%4]
		}
	}
	a := rangertest.Even(gen, 1, ids...)
	return a
}

// applied records every assignment the watcher applied, by digest.
type applied struct {
	mu   sync.Mutex
	seen []keyspace.Digest
}

func (r *applied) hook(_, a *keyspace.Assignment) {
	r.mu.Lock()
	r.seen = append(r.seen, a.Digest())
	r.mu.Unlock()
}

// all checks that every applied assignment is one the server published.
func (r *applied) all(t *testing.T, published ...*keyspace.Assignment) {
	t.Helper()
	ok := map[keyspace.Digest]bool{}
	for _, a := range published {
		ok[a.Digest()] = true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, d := range r.seen {
		if !ok[d] {
			t.Errorf("applied assignment %d is not one the server published", i)
		}
	}
}

func watch(t *testing.T, srv *rangertest.Server, cfg rangerclient.Config) (*rangerclient.Watcher, *applied) {
	t.Helper()
	w, err := rangerclient.NewWatcher(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rec := &applied{}
	w.OnApply(rec.hook)
	if err := w.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	return w, rec
}

// publish publishes a once exactly one watch stream is open, so a stream the
// watcher just dropped (and the server has not yet noticed) is not sent it.
func publish(t *testing.T, srv *rangertest.Server, a *keyspace.Assignment) {
	t.Helper()
	if err := srv.WaitStreams(testCtx(t), 1); err != nil {
		t.Fatal(err)
	}
	srv.Publish(a)
}

// sameAs fails unless the watcher holds exactly a.
func sameAs(t *testing.T, w *rangerclient.Watcher, a *keyspace.Assignment) {
	t.Helper()
	if cur := w.Current(); cur == nil || cur.Digest() != a.Digest() {
		t.Fatalf("watcher holds generation %d, not exactly the published %d", w.Generation(), a.Generation)
	}
}

// TestWatcherAppliesDeltas: after the first full assignment, newer
// generations arrive as deltas, and the watcher holds exactly what was
// published at each step; a redial resumes from the digest it holds.
func TestWatcherAppliesDeltas(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, rec := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	var published []*keyspace.Assignment
	published = append(published, generation(1))
	for gen := uint64(2); gen <= 4; gen++ {
		published = append(published, generation(gen))
		srv.Publish(generation(gen))
		waitGen(t, w, gen)
		sameAs(t, w, generation(gen))
	}
	if full, deltas := srv.AssignmentsSent(); full != 1 || deltas != 3 {
		t.Errorf("sent %d full, %d deltas; want 1, 3", full, deltas)
	}

	// A redial sends the held digest; the next generation is a delta.
	srv.KillStreams()
	if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	req := srv.WatchRequests()[1]
	if !req.GetAcceptDeltas() || len(req.GetKnownDigest()) == 0 {
		t.Errorf("redial: accept_deltas %v, known_digest %d bytes; want both", req.GetAcceptDeltas(), len(req.GetKnownDigest()))
	}
	published = append(published, generation(5))
	srv.Publish(generation(5))
	waitGen(t, w, 5)
	sameAs(t, w, generation(5))
	if full, deltas := srv.AssignmentsSent(); full != 1 || deltas != 4 {
		t.Errorf("after the redial: sent %d full, %d deltas; want 1, 4", full, deltas)
	}
	rec.all(t, published...)
}

// TestWatcherDeltaDigestMismatch: a delta whose result does not match the
// server's digest is discarded — the watcher keeps serving what it held, never
// a wrong assignment — and it redials without a digest for a full one.
func TestWatcherDeltaDigestMismatch(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, rec := watch(t, srv, srv.Config())
	waitGen(t, w, 1)

	srv.CorruptDeltas(1)
	publish(t, srv, generation(2))
	waitGen(t, w, 2)
	sameAs(t, w, generation(2))
	if full, deltas := srv.AssignmentsSent(); full != 2 || deltas != 1 {
		t.Errorf("sent %d full, %d deltas; want 2 (the first, the resync), 1 (the corrupt)", full, deltas)
	}
	reqs := srv.WatchRequests()
	if len(reqs) != 2 || len(reqs[1].GetKnownDigest()) != 0 || !reqs[1].GetAcceptDeltas() {
		t.Fatalf("want one redial asking for deltas with no digest, got %d requests", len(reqs))
	}
	rec.all(t, generation(1), generation(2))
	if len(rec.seen) != 2 {
		t.Errorf("applied %d assignments, want 2", len(rec.seen))
	}

	// Deltas resume after the resync.
	publish(t, srv, generation(3))
	waitGen(t, w, 3)
	sameAs(t, w, generation(3))
	if _, deltas := srv.AssignmentsSent(); deltas != 2 {
		t.Errorf("after the resync: %d deltas sent, want 2", deltas)
	}
}

// TestWatcherStopsAskingForDeltas: deltas that keep failing verification
// make the watcher fall back to full assignments for good.
func TestWatcherStopsAskingForDeltas(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, rec := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	srv.CorruptDeltas(100)
	for gen := uint64(2); gen <= 5; gen++ {
		publish(t, srv, generation(gen))
		waitGen(t, w, gen)
		sameAs(t, w, generation(gen))
	}
	reqs := srv.WatchRequests()
	if last := reqs[len(reqs)-1]; last.GetAcceptDeltas() {
		t.Error("still asking for deltas after three failures")
	}
	if _, deltas := srv.AssignmentsSent(); deltas != 3 {
		t.Errorf("%d deltas sent, want 3 (then full assignments only)", deltas)
	}
	rec.all(t, generation(1), generation(2), generation(3), generation(4), generation(5))
}

// TestWatcherWithoutDeltas: Config.DisableDeltas, or a server that predates
// deltas, means full assignments only, and the watcher works as before.
func TestWatcherWithoutDeltas(t *testing.T) {
	for name, tc := range map[string]struct {
		opts    []rangertest.Option
		disable bool
	}{
		"disabled by config": {disable: true},
		"old server":         {opts: []rangertest.Option{rangertest.WithoutDeltas()}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := rangertest.New(t, tc.opts...)
			srv.Publish(generation(1))
			cfg := srv.Config()
			cfg.DisableDeltas = tc.disable
			w, _ := watch(t, srv, cfg)
			waitGen(t, w, 1)
			srv.Publish(generation(2))
			waitGen(t, w, 2)
			sameAs(t, w, generation(2))
			srv.KillStreams()
			if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
				t.Fatal(err)
			}
			for _, req := range srv.WatchRequests() {
				if req.GetAcceptDeltas() == tc.disable || len(req.GetKnownDigest()) != 0 {
					t.Errorf("request accept_deltas %v with %d digest bytes", req.GetAcceptDeltas(), len(req.GetKnownDigest()))
				}
			}
			if full, deltas := srv.AssignmentsSent(); full != 2 || deltas != 0 {
				t.Errorf("sent %d full, %d deltas; want 2, 0", full, deltas)
			}
		})
	}
}

// TestWatcherDeltaFailStatic: with the server gone, the watcher keeps
// serving the assignment it built from deltas.
func TestWatcherDeltaFailStatic(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, _ := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	srv.Publish(generation(2))
	waitGen(t, w, 2)
	srv.Stop()
	sameAs(t, w, generation(2))
	if err := srv.Restart(); err != nil {
		t.Fatal(err)
	}
	srv.Publish(generation(3))
	waitGen(t, w, 3)
	sameAs(t, w, generation(3))
}

// TestWatcherResyncAcrossRedials (review m3): the periodic full assignment
// reaches a watcher whose stream is recycled, because the watcher reports the
// deltas it applied since its last full assignment when it redials.
func TestWatcherResyncAcrossRedials(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, rec := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	published := []*keyspace.Assignment{generation(1)}
	for gen := uint64(2); gen <= 41; gen++ {
		published = append(published, generation(gen))
		publish(t, srv, generation(gen))
		waitGen(t, w, gen)
	}
	srv.KillStreams()
	if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
		t.Fatal(err)
	}
	if got := srv.WatchRequests()[1].GetDeltasSinceFull(); got != 40 {
		t.Errorf("redial reported %d deltas since the last full assignment, want 40", got)
	}
	for gen := uint64(42); gen <= 81; gen++ {
		published = append(published, generation(gen))
		publish(t, srv, generation(gen))
		waitGen(t, w, gen)
	}
	sameAs(t, w, generation(81))
	if full, deltas := srv.AssignmentsSent(); full != 2 || deltas != 79 {
		t.Errorf("sent %d full, %d deltas; want 2 (the first and the resync after 64 deltas), 79", full, deltas)
	}
	rec.all(t, published...)
}

// TestWatcherDeltaRejectionsBackOff (review m5): a server that keeps sending
// deltas the watcher cannot use — against an assignment it does not hold,
// then ones it never asked for — is redialed with a growing backoff, and the
// watcher stops asking for deltas.
func TestWatcherDeltaRejectionsBackOff(t *testing.T) {
	srv := rangertest.New(t)
	srv.SendBaselessDeltas(1000)
	srv.Publish(generation(1))
	cfg := srv.Config()
	cfg.Backoff = rangerclient.Backoff{Initial: 40 * time.Millisecond, Max: 5 * time.Second}
	w, _ := watch(t, srv, cfg)
	ctx := testCtx(t)
	var dials []time.Time
	for n := 1; n <= 6; n++ {
		if err := srv.WaitWatchRequests(ctx, n); err != nil {
			t.Fatal(err)
		}
		dials = append(dials, time.Now())
	}
	first, last := dials[1].Sub(dials[0]), dials[5].Sub(dials[4])
	t.Logf("first redial after %v, fifth after %v", first, last)
	if last < 3*first {
		t.Errorf("redials after rejected deltas do not back off: first %v, fifth %v", first, last)
	}
	if w.AcceptsDeltas() {
		t.Error("still asking for deltas after a streak of rejected ones")
	}
	if reqs := srv.WatchRequests(); reqs[len(reqs)-1].GetAcceptDeltas() {
		t.Error("the latest dial still asks for deltas")
	}
	if w.Current() != nil {
		t.Error("installed something from base-less deltas")
	}
}

// TestWatcherBaseMismatchIsNotAVerificationFailure (review test gap a): a
// delta against an assignment the watcher does not hold has an innocent
// cause and does not count toward turning deltas off.
func TestWatcherBaseMismatchIsNotAVerificationFailure(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, _ := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	srv.CorruptDeltas(1)
	publish(t, srv, generation(2)) // verification failure; resync
	waitGen(t, w, 2)
	srv.SendBaselessDeltas(1)
	publish(t, srv, generation(3)) // base mismatch; resync
	waitGen(t, w, 3)
	srv.CorruptDeltas(1)
	publish(t, srv, generation(4)) // verification failure; resync
	waitGen(t, w, 4)
	if !w.AcceptsDeltas() {
		t.Fatal("deltas turned off after two verification failures and a base mismatch")
	}
	publish(t, srv, generation(5))
	waitGen(t, w, 5)
	if _, deltas := srv.AssignmentsSent(); deltas != 4 {
		t.Errorf("%d deltas sent, want 4 (the last one applied)", deltas)
	}
}

// TestWatcherVerificationFailuresMustBeConsecutive (review test gap b): a
// delta that applies resets the count of verification failures.
func TestWatcherVerificationFailuresMustBeConsecutive(t *testing.T) {
	srv := rangertest.New(t)
	srv.Publish(generation(1))
	w, _ := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	for gen := uint64(2); gen <= 6; gen++ {
		if gen%2 == 0 {
			srv.CorruptDeltas(1) // fail, ok, fail, ok, fail
		}
		publish(t, srv, generation(gen))
		waitGen(t, w, gen)
		sameAs(t, w, generation(gen))
	}
	if !w.AcceptsDeltas() {
		t.Error("deltas turned off by failures that were not consecutive")
	}
}

// TestWatcherRecomputesFullAssignmentDigest (review test gap d, n2): the
// watcher checks a full assignment's digest against its own; one that
// differs turns deltas off and the watcher redials at once to say so.
func TestWatcherRecomputesFullAssignmentDigest(t *testing.T) {
	srv := rangertest.New(t)
	srv.CorruptAssignmentDigests(1)
	srv.Publish(generation(1))
	w, _ := watch(t, srv, srv.Config())
	waitGen(t, w, 1)
	sameAs(t, w, generation(1))
	if err := srv.WaitWatchRequests(testCtx(t), 2); err != nil {
		t.Fatalf("no redial after a full assignment with a wrong digest: %v", err)
	}
	if req := srv.WatchRequests()[1]; req.GetAcceptDeltas() || len(req.GetKnownDigest()) != 0 {
		t.Errorf("redial asks for deltas (%v) with a %d-byte digest", req.GetAcceptDeltas(), len(req.GetKnownDigest()))
	}
	if w.AcceptsDeltas() {
		t.Error("AcceptsDeltas after a digest mismatch")
	}
	publish(t, srv, generation(2))
	waitGen(t, w, 2)
	if _, deltas := srv.AssignmentsSent(); deltas != 0 {
		t.Errorf("%d deltas sent after the watcher stopped asking", deltas)
	}
}
