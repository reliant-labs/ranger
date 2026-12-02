package store_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
)

func TestPublishAssignment(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")

	if _, _, err := h.st.LatestAssignment(h.ctx, job); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("LatestAssignment on empty = %v, want ErrNotFound", err)
	}
	if g, err := h.st.LatestGeneration(h.ctx, job); err != nil || g != 0 {
		t.Fatalf("LatestGeneration on empty = %d, %v", g, err)
	}

	lease := mustAcquire(t, h, job, "a", testLeaseTTL)

	if _, err := h.st.LatestAssignmentMeta(h.ctx, job); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("LatestAssignmentMeta on empty = %v, want ErrNotFound", err)
	}
	meta, err := h.st.PublishAssignment(h.ctx, lease, assignment(1, "t0", "t1"), 10)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Generation != 1 || meta.Leader != "a" || meta.Epoch != lease.Epoch || meta.RangeCount != 2 || meta.TaskCount != 2 ||
		meta.Imbalance != 1.25 || meta.KeyChurn != 0.5 || meta.TotalLoad != 42 || meta.Balancer != "test-balancer" || meta.Reason != "test" {
		t.Errorf("meta = %+v", meta)
	}

	for _, gen := range []uint64{1, 0} { // replay, zero
		if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(gen, "t0"), 10); err == nil ||
			!(errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrInvalid)) {
			t.Errorf("publish gen %d = %v, want ErrConflict/ErrInvalid", gen, err)
		}
	}
	if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(2, "t0"), 10); err != nil {
		t.Fatalf("publish gen 2: %v", err)
	}

	got, gm, err := h.st.LatestAssignment(h.ctx, job)
	if err != nil || got.GetGeneration() != 2 || got.GetJobId() != job || len(got.GetRanges().GetStartDeltas()) != 1 || gm.Generation != 2 {
		t.Fatalf("latest = %v %+v, %v", got, gm, err)
	}
	if lm, err := h.st.LatestAssignmentMeta(h.ctx, job); err != nil || lm.Generation != 2 || lm.RangeCount != 1 {
		t.Errorf("LatestAssignmentMeta = %+v, %v", lm, err)
	}
	if got.GetCreatedAt() == nil || time.Since(got.GetCreatedAt().AsTime()) > time.Minute {
		t.Errorf("created_at = %v", got.GetCreatedAt())
	}
	g1, _, err := h.st.GetAssignment(h.ctx, job, 1)
	if err != nil || len(g1.GetRanges().GetStartDeltas()) != 2 || g1.GetTasks()[1].GetTaskId() != "t1" {
		t.Errorf("GetAssignment(1) = %v, %v", g1, err)
	}
	if _, _, err := h.st.GetAssignment(h.ctx, job, 9); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("GetAssignment(9) = %v, want ErrNotFound", err)
	}
	if g, _ := h.st.LatestGeneration(h.ctx, job); g != 2 {
		t.Errorf("LatestGeneration = %d", g)
	}

	// Invalid assignments are rejected before touching the database.
	bad := assignment(3, "t0")
	bad.Ranges.StartDeltas[0] = 5
	if _, err := h.st.PublishAssignment(h.ctx, lease, bad, 10); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("assignment not starting at 0 = %v, want ErrInvalid", err)
	}
	wrongJob := assignment(3, "t0")
	wrongJob.JobId = "someone-else"
	if _, err := h.st.PublishAssignment(h.ctx, lease, wrongJob, 10); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("foreign job id = %v, want ErrInvalid", err)
	}
}

func TestPublishAssignmentFencing(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	old := mustAcquire(t, h, job, "a", testLeaseTTL)
	if _, err := h.st.PublishAssignment(h.ctx, old, assignment(1, "t0"), 10); err != nil {
		t.Fatal(err)
	}

	// b takes over after a's lease lapses: a is now deposed.
	h.expireLease(t, job)
	cur := mustAcquire(t, h, job, "b", testLeaseTTL)

	_, err := h.st.PublishAssignment(h.ctx, old, assignment(2, "t0"), 10)
	if !errors.Is(err, store.ErrFenced) {
		t.Fatalf("deposed leader publish = %v, want ErrFenced", err)
	}
	if g, _ := h.st.LatestGeneration(h.ctx, job); g != 1 {
		t.Fatalf("fenced publish wrote generation %d", g)
	}

	// Same holder name at a stale epoch is fenced too.
	stale := store.Lease{JobID: job, Holder: "b", Epoch: cur.Epoch - 1}
	if _, err := h.st.PublishAssignment(h.ctx, stale, assignment(2, "t0"), 10); !errors.Is(err, store.ErrFenced) {
		t.Errorf("stale epoch publish = %v, want ErrFenced", err)
	}

	// The current leader publishes fine; with its lease expired it cannot.
	if _, err := h.st.PublishAssignment(h.ctx, cur, assignment(2, "t0"), 10); err != nil {
		t.Fatalf("current leader publish: %v", err)
	}
	h.expireLease(t, job)
	if _, err := h.st.PublishAssignment(h.ctx, cur, assignment(3, "t0"), 10); !errors.Is(err, store.ErrFenced) {
		t.Errorf("expired lease publish = %v, want ErrFenced", err)
	}

	// No lease row at all.
	other := h.seedJob(t, "", "other", "")
	if _, err := h.st.PublishAssignment(h.ctx, store.Lease{JobID: other, Holder: "a", Epoch: 1}, assignment(1, "t0"), 10); !errors.Is(err, store.ErrFenced) {
		t.Errorf("no lease publish = %v, want ErrFenced", err)
	}
}

func TestPublishAssignmentPrunesHistory(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	other := h.seedJob(t, "", "other", "")
	lease := mustAcquire(t, h, job, "a", testLeaseTTL)
	otherLease := mustAcquire(t, h, other, "a", testLeaseTTL)
	if _, err := h.st.PublishAssignment(h.ctx, otherLease, assignment(1, "t0"), 2); err != nil {
		t.Fatal(err)
	}

	for g := uint64(1); g <= 6; g++ {
		if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(g, "t0"), 3); err != nil {
			t.Fatalf("publish %d: %v", g, err)
		}
	}
	gens, err := h.st.ListGenerations(h.ctx, job, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(gens) != 3 || gens[0].Generation != 6 || gens[2].Generation != 4 {
		t.Errorf("retained = %+v, want [6 5 4]", gens)
	}
	if limited, _ := h.st.ListGenerations(h.ctx, job, 2, 0); len(limited) != 2 || limited[1].Generation != 5 {
		t.Errorf("limit 2 = %+v", limited)
	}
	// Pages continue below the last generation of the previous page.
	if page, _ := h.st.ListGenerations(h.ctx, job, 2, 5); len(page) != 1 || page[0].Generation != 4 {
		t.Errorf("page before 5 = %+v, want [4]", page)
	}
	if _, _, err := h.st.GetAssignment(h.ctx, job, 3); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("pruned generation still readable: %v", err)
	}
	// Pruning never touches another job.
	if g, _ := h.st.LatestGeneration(h.ctx, other); g != 1 {
		t.Errorf("other job's history was pruned: latest %d", g)
	}
	// Generations keep counting from the real latest even after pruning.
	if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(7, "t0"), 3); err != nil {
		t.Errorf("publish after prune: %v", err)
	}
}

func TestPublishAssignmentRacersCannotBothWin(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "a", testLeaseTTL)

	const n = 8
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		wins int
	)
	for range n {
		wg.Go(func() {
			if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(1, "t0"), 5); err == nil {
				mu.Lock()
				wins++
				mu.Unlock()
			} else if !errors.Is(err, store.ErrConflict) {
				t.Errorf("loser err = %v, want ErrConflict", err)
			}
		})
	}
	wg.Wait()
	if wins != 1 {
		t.Errorf("%d publishers of generation 1 succeeded, want exactly 1", wins)
	}
}

// TestPublishAssignmentSkipsAhead: a leader resuming after a database
// restore publishes above what tasks applied, so any generation above the
// latest is accepted — and generations still never go backwards.
func TestPublishAssignmentSkipsAhead(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "a", testLeaseTTL)
	if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(5, "t0"), 10); err != nil {
		t.Fatalf("first publish at 5: %v", err)
	}
	if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(51, "t0"), 10); err != nil {
		t.Fatalf("skip ahead to 51: %v", err)
	}
	for _, gen := range []uint64{51, 50, 6} {
		if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(gen, "t0"), 10); !errors.Is(err, store.ErrConflict) {
			t.Errorf("publish %d after 51 = %v, want ErrConflict", gen, err)
		}
	}
	if g, _ := h.st.LatestGeneration(h.ctx, job); g != 51 {
		t.Errorf("latest = %d, want 51", g)
	}
}

func TestLatestGenerations(t *testing.T) {
	h := newHarness(t)
	a := h.seedJob(t, "", "a", "")
	b := h.seedJob(t, "", "b", "")
	lease := mustAcquire(t, h, a, "x", testLeaseTTL)
	for g := uint64(1); g <= 3; g++ {
		if _, err := h.st.PublishAssignment(h.ctx, lease, assignment(g, "t0"), 10); err != nil {
			t.Fatal(err)
		}
	}
	got, err := h.st.LatestGenerations(h.ctx, []string{a, b, "deleted-job"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[a] != 3 || got[b] != 0 {
		t.Errorf("LatestGenerations = %v, want {%s:3 %s:0} without the unknown job", got, a, b)
	}
	if _, ok := got["deleted-job"]; ok {
		t.Error("an unknown job id must be absent")
	}
	if empty, err := h.st.LatestGenerations(h.ctx, nil); err != nil || len(empty) != 0 {
		t.Errorf("LatestGenerations(nil) = %v, %v", empty, err)
	}
}
