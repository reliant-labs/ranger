package store_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// Lease fence tests for LEASED jobs (docs/design/leased-consistency.md,
// "Fences and release"), against real Postgres.

const testGap = 10500 * time.Millisecond

// leasedAssignment is assignment(gen, ids...) marked LEASED (explicit
// replica states, all active).
func leasedAssignment(gen uint64, ids ...string) *sharedv1.Assignment {
	a := assignment(gen, ids...)
	a.PublishId = fmt.Sprintf("pid-%d", gen)
	a.Ranges.ReplicaStates = make([]sharedv1.ReplicaState, len(a.Ranges.ReplicaTasks))
	for i := range a.Ranges.ReplicaStates {
		a.Ranges.ReplicaStates[i] = sharedv1.ReplicaState_REPLICA_STATE_LEASED_ACTIVE
	}
	return a
}

func leasedHB(task, inc string) store.HeartbeatInput {
	return store.HeartbeatInput{TaskID: task, Incarnation: inc, Address: "x:1", LeaseGap: testGap, StartedAt: time.Now()}
}

// active is a Fencing.Active naming task's current row (incarnation inc,
// its current incarnation_seq).
func (h *harness) active(t *testing.T, job, task, inc string) map[string]store.ActiveIncarnation {
	t.Helper()
	return map[string]store.ActiveIncarnation{task: {Incarnation: inc, Seq: h.task(t, job, task).IncarnationSeq}}
}

func (h *harness) task(t *testing.T, job, task string) store.Task {
	t.Helper()
	ts, err := h.st.ListTasks(h.ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range ts {
		if x.TaskID == task {
			return x
		}
	}
	t.Fatalf("task %s not found", task)
	return store.Task{}
}

// ageHeartbeat moves a task's last heartbeat d into the past.
func (h *harness) ageHeartbeat(t *testing.T, job, task string, d time.Duration) {
	t.Helper()
	h.exec(t, `UPDATE tasks SET last_heartbeat_at = now() - make_interval(secs => $3) WHERE job_id = $1 AND task_id = $2`,
		job, task, d.Seconds())
}

func TestLeasedHeartbeatFences(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	for g := uint64(1); g <= 3; g++ {
		if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(g, "other"), 10, store.Fencing{Gap: testGap}); err != nil {
			t.Fatal(err)
		}
	}

	// Registration: the fence is the latest generation, no snapshot.
	res, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Task.LeaseFence != 3 || res.Task.FenceHeartbeatAge >= 0 || res.Task.PredecessorHeartbeatAge >= 0 {
		t.Fatalf("registered task = fence %d fenceAge %v predAge %v, want fence 3 and no snapshots", res.Task.LeaseFence, res.Task.FenceHeartbeatAge, res.Task.PredecessorHeartbeatAge)
	}

	// A refresh does not raise the fence even after a new generation.
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(4, "other"), 10, store.Fencing{Gap: testGap}); err != nil {
		t.Fatal(err)
	}
	in := leasedHB("t", "a")
	in.AppliedGeneration = 3
	res, err = h.st.Heartbeat(h.ctx, job, in, nil)
	if err != nil || res.Task.LeaseFence != 3 || !res.FenceReached {
		t.Fatalf("refresh = fence %d reached %v, %v; want fence 3, reached (applied 3 >= fence 3)", res.Task.LeaseFence, res.FenceReached, err)
	}
	res, _ = h.st.Heartbeat(h.ctx, job, in, nil)
	if res.FenceReached {
		t.Error("reaching the fence is reported once, on the crossing")
	}

	// last_heartbeat_at never moves backwards.
	h.exec(t, `UPDATE tasks SET last_heartbeat_at = now() + interval '1 hour' WHERE job_id = $1 AND task_id = 't'`, job)
	future := h.task(t, job, "t").LastHeartbeatAt
	res, _ = h.st.Heartbeat(h.ctx, job, in, nil)
	if !res.Task.LastHeartbeatAt.Equal(future) {
		t.Errorf("last_heartbeat_at moved from %v to %v; it must never move backwards", future, res.Task.LastHeartbeatAt)
	}

	// Lapse: a heartbeat more than the gap after the previous one raises the
	// fence to the latest generation and snapshots the previous heartbeat.
	h.ageHeartbeat(t, job, "t", testGap+2*time.Second)
	res, err = h.st.Heartbeat(h.ctx, job, in, nil)
	if err != nil || res.Task.LeaseFence != 4 {
		t.Fatalf("after a lapse: fence %d, %v; want 4", res.Task.LeaseFence, err)
	}
	if age := res.Task.FenceHeartbeatAge; age < testGap || age > testGap+time.Minute {
		t.Errorf("fence snapshot age %v, want the previous heartbeat's (~%v)", age, testGap+2*time.Second)
	}
	// Inside the gap there is no raise.
	h.ageHeartbeat(t, job, "t", testGap-2*time.Second)
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(5, "other"), 10, store.Fencing{Gap: testGap}); err != nil {
		t.Fatal(err)
	}
	if res, _ = h.st.Heartbeat(h.ctx, job, in, nil); res.Task.LeaseFence != 4 {
		t.Errorf("a heartbeat within the gap must not raise the fence, got %d", res.Task.LeaseFence)
	}

	// Replacement of an incarnation that was ACTIVE in a published
	// assignment: fence to latest, predecessor snapshot set; an
	// acknowledgement by the replacement is not a FenceReached crossing.
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(6, "other"), 10,
		store.Fencing{Gap: testGap, ExpectLatest: 5, Active: h.active(t, job, "t", "a")}); err != nil {
		t.Fatal(err)
	}
	in2 := leasedHB("t", "b")
	in2.StartedAt = time.Now().Add(time.Second) // the newer process
	in2.AppliedGeneration = 99
	res, err = h.st.Heartbeat(h.ctx, job, in2, nil)
	if err != nil || !res.IncarnationChanged || res.Task.LeaseFence != 6 || res.Task.PredecessorHeartbeatAge < 0 || res.FenceReached {
		t.Fatalf("replacement = %+v, %v; want fence 6 with a predecessor snapshot", res, err)
	}

	// EVENTUAL heartbeats never touch the fence.
	ev := in2
	ev.LeaseGap = 0
	h.ageHeartbeat(t, job, "t", time.Hour)
	if res, _ = h.st.Heartbeat(h.ctx, job, ev, nil); res.Task.LeaseFence != 6 {
		t.Errorf("an eventual heartbeat changed the fence to %d", res.Task.LeaseFence)
	}
}

func TestPublishLeasedFencing(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	for _, id := range []string{"a", "b", "c"} {
		if _, err := h.st.Heartbeat(h.ctx, job, leasedHB(id, "1"), nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, assignment(1, "a"), 10, store.Fencing{Gap: testGap}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("an assignment without replica states is not leased: %v", err)
	}
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "a", "b", "c"), 10, store.Fencing{Gap: testGap}); err != nil {
		t.Fatal(err)
	}

	// CAS on the generation the reconcile ran against.
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(2, "a"), 10, store.Fencing{Gap: testGap, ExpectLatest: 7}); !errors.Is(err, store.ErrConflict) {
		t.Errorf("publish against a stale generation = %v, want ErrConflict", err)
	}

	// Revoke raises the fence and snapshots the last heartbeat.
	before := h.task(t, job, "a")
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(2, "b", "c"), 10,
		store.Fencing{Gap: testGap, ExpectLatest: 1, Revoke: []string{"a"}}); err != nil {
		t.Fatal(err)
	}
	after := h.task(t, job, "a")
	if after.LeaseFence != 2 || after.FenceHeartbeatAge < 0 || after.FenceHeartbeatAge < before.HeartbeatAge {
		t.Errorf("revoked task = fence %d snapshot age %v, want fence 2 and a snapshot of its last heartbeat", after.LeaseFence, after.FenceHeartbeatAge)
	}
	if b := h.task(t, job, "b"); b.LeaseFence != 0 {
		t.Errorf("a task not revoked kept its fence, got %d", b.LeaseFence)
	}

	// A dropped-dead task that is alive refuses the publish, writing nothing.
	_, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(3, "c"), 10,
		store.Fencing{Gap: testGap, ExpectLatest: 2, DroppedDead: []string{"b"}, Revoke: []string{"c"}})
	if !errors.Is(err, store.ErrStale) {
		t.Fatalf("dropping a live task as dead = %v, want ErrStale", err)
	}
	if g, _ := h.st.LatestGeneration(h.ctx, job); g != 2 {
		t.Errorf("a refused publish wrote generation %d", g)
	}
	if c := h.task(t, job, "c"); c.LeaseFence != 0 {
		t.Errorf("a refused publish raised a fence to %d", c.LeaseFence)
	}
	// Silent past the gap, or gone: the drop stands.
	h.ageHeartbeat(t, job, "b", testGap+time.Second)
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(3, "c"), 10,
		store.Fencing{Gap: testGap, ExpectLatest: 2, DroppedDead: []string{"b", "gone"}}); err != nil {
		t.Fatalf("dropping dead and missing tasks = %v", err)
	}

	// FenceAll raises everyone.
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(9, "c"), 10, store.Fencing{Gap: testGap, FenceAll: true}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if f := h.task(t, job, id).LeaseFence; f != 9 {
			t.Errorf("FenceAll: task %s fence %d, want 9", id, f)
		}
	}
}

// TestHeartbeatVersusRevokeRace runs real heartbeats against real fencing
// publishes on one task row and checks the property the revocation relies
// on: every heartbeat that returned a fence below the revoking generation
// committed no later than the fence snapshot, so its grant is covered by
// fence_heartbeat_at + gap; every later one returned the new fence.
func TestHeartbeatVersusRevokeRace(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	if _, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "1"), nil); err != nil {
		t.Fatal(err)
	}
	type grant struct {
		fence uint64
		at    time.Time
	}
	const rounds = 20
	for gen := uint64(1); gen <= rounds; gen++ {
		var (
			mu     sync.Mutex
			grants []grant
			wg     sync.WaitGroup
		)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 3; j++ {
					res, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "1"), nil)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					grants = append(grants, grant{res.Task.LeaseFence, res.Task.LastHeartbeatAt})
					mu.Unlock()
				}
			}()
		}
		if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(gen, "x"), 10,
			store.Fencing{Gap: testGap, Revoke: []string{"t"}}); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		var snapshot time.Time
		if err := h.db.QueryRowContext(h.ctx, `SELECT fence_heartbeat_at FROM tasks WHERE job_id = $1 AND task_id = 't'`, job).Scan(&snapshot); err != nil {
			t.Fatal(err)
		}
		// Snapshots taken in later rounds only move it later, so check the
		// round's grants against this round's snapshot.
		for _, g := range grants {
			if g.fence < gen && g.at.After(snapshot) {
				t.Fatalf("round %d: a grant with fence %d was recorded at %v, after the revocation's snapshot %v", gen, g.fence, g.at, snapshot)
			}
		}
	}
}

// TestHeartbeatWaitsForRevokingPublish holds a publish's row lock open (as a
// fencing publish in flight would) and checks that a heartbeat waits for it
// and then returns the raised fence.
func TestHeartbeatWaitsForRevokingPublish(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	if _, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "1"), nil); err != nil {
		t.Fatal(err)
	}
	tx, err := h.db.BeginTx(h.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(h.ctx, `UPDATE tasks SET lease_fence = 7, fence_heartbeat_at = last_heartbeat_at WHERE job_id = $1 AND task_id = 't'`, job); err != nil {
		t.Fatal(err)
	}
	done := make(chan store.HeartbeatResult, 1)
	go func() {
		res, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "1"), nil)
		if err != nil {
			t.Error(err)
		}
		done <- res
	}()
	select {
	case res := <-done:
		t.Fatalf("heartbeat returned fence %d while the revoking transaction held the row", res.Task.LeaseFence)
	case <-time.After(200 * time.Millisecond):
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if res := <-done; res.Task.LeaseFence != 7 {
		t.Errorf("heartbeat after the revocation committed returned fence %d, want 7", res.Task.LeaseFence)
	}
}

// TestDeadRecheckWaitsForRegistration holds a registration (an inserted row
// under the job's shared registration lock) open and checks that a publish
// dropping that task as dead waits for it and then refuses with ErrStale.
func TestDeadRecheckWaitsForRegistration(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "t"), 10, store.Fencing{Gap: testGap}); err != nil {
		t.Fatal(err)
	}
	tx, err := h.db.BeginTx(h.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(h.ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended('ranger.tasks:' || $1, 0))`, job); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(h.ctx, `INSERT INTO tasks (job_id, task_id, incarnation, address, lease_fence) VALUES ($1, 't', 'i', 'x:1', 1)`, job); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(2, "u"), 10,
			store.Fencing{Gap: testGap, ExpectLatest: 1, DroppedDead: []string{"t"}})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("publish finished (%v) while a registration of the dropped task was in flight", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, store.ErrStale) {
		t.Errorf("publish after the task re-registered = %v, want ErrStale", err)
	}
}

func TestLeasedDeregisterKeepsRowWithLivePredecessor(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	for i, tc := range []struct {
		predecessor bool
		age         time.Duration
		wantDeleted bool
	}{
		{false, 0, true},
		{true, time.Second, false},
		{true, testGap + time.Second, true},
	} {
		id := fmt.Sprintf("t%d", i)
		if _, err := h.st.Heartbeat(h.ctx, job, leasedHB(id, "1"), nil); err != nil {
			t.Fatal(err)
		}
		if tc.predecessor {
			h.exec(t, `UPDATE tasks SET predecessor_heartbeat_at = now() - make_interval(secs => $3) WHERE job_id = $1 AND task_id = $2`, job, id, tc.age.Seconds())
		}
		changed, err := h.st.Deregister(h.ctx, job, id, "1", testGap)
		if err != nil || !changed {
			t.Fatalf("case %d: Deregister = %v, %v", i, changed, err)
		}
		ts, _ := h.st.ListTasks(h.ctx, job)
		var row *store.Task
		for k := range ts {
			if ts[k].TaskID == id {
				row = &ts[k]
			}
		}
		switch {
		case tc.wantDeleted && row != nil:
			t.Errorf("case %d: row kept, want deleted", i)
		case !tc.wantDeleted && (row == nil || row.State != store.TaskStateDraining):
			t.Errorf("case %d: row %+v, want kept and DRAINING", i, row)
		}
	}
}

// TestLapseJudgedAtLockTime is the race the safety simulation found (seed
// 1191): a heartbeat whose transaction STARTS while the task is still inside
// the lease gap, but that only gets the row lock after the gap has passed
// (behind a publish that judged the task dead and dropped it), must count as
// a lapse and raise the fence. Judged at the transaction's start it would
// not, and the grant would cover the assignment the task was dropped from.
func TestLapseJudgedAtLockTime(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "t"), 10, store.Fencing{Gap: testGap}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "1"), nil); err != nil {
		t.Fatal(err)
	}
	// 300ms short of the gap.
	h.ageHeartbeat(t, job, "t", testGap-300*time.Millisecond)

	// The "publish": hold the row lock, then (once the heartbeat's
	// transaction has started and is waiting) let the gap pass, publish
	// generation 2 and release the lock.
	tx, err := h.db.BeginTx(h.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(h.ctx, `SELECT 1 FROM tasks WHERE job_id = $1 AND task_id = 't' FOR UPDATE`, job); err != nil {
		t.Fatal(err)
	}
	done := make(chan store.HeartbeatResult, 1)
	go func() {
		res, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "1"), nil)
		if err != nil {
			t.Error(err)
		}
		done <- res
	}()
	// forge:lint-disable-next-line forge-test-fixed-sleep: the point is that real time passes the gap while the heartbeat waits on the lock
	time.Sleep(600 * time.Millisecond)
	if _, err := tx.ExecContext(h.ctx, `INSERT INTO assignments (job_id, generation, payload, leader, epoch)
		VALUES ($1, 2, ''::bytea, 'leader', $2)`, job, int64(lease.Epoch)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	res := <-done
	if res.Task.LeaseFence != 2 {
		t.Fatalf("heartbeat that got the lock after the gap returned fence %d, want 2 (a lapse raises it to the latest generation)", res.Task.LeaseFence)
	}
}

// TestNeverActiveReplacementKeepsSnapshots (review fix 17b): replacing an
// incarnation no published assignment ever listed ACTIVE raises the fence
// but keeps both snapshots, so a crash loop of never-promoted processes
// cannot keep a task uncleared, or its revocations unreleased, forever.
func TestNeverActiveReplacementKeepsSnapshots(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "other"), 10, store.Fencing{Gap: testGap}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "a"), nil); err != nil {
		t.Fatal(err)
	}
	// a was ACTIVE once; b replaces it: b's predecessor is a.
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(2, "other"), 10,
		store.Fencing{Gap: testGap, ExpectLatest: 1, Active: h.active(t, job, "t", "a")}); err != nil {
		t.Fatal(err)
	}
	b := leasedHB("t", "b")
	b.StartedAt = time.Now().Add(time.Second)
	res, err := h.st.Heartbeat(h.ctx, job, b, nil)
	if err != nil || res.Task.PredecessorHeartbeatAge < 0 {
		t.Fatalf("replacing an active incarnation must snapshot it: %+v, %v", res.Task, err)
	}
	// Let a's snapshot age past the gap, then crash-loop: c and d replace
	// b and c, which were never ACTIVE. The snapshots must stay a's (old).
	h.exec(t, `UPDATE tasks SET predecessor_heartbeat_at = now() - interval '1 hour',
		fence_heartbeat_at = now() - interval '1 hour' WHERE job_id = $1`, job)
	for i, inc := range []string{"c", "d"} {
		in := leasedHB("t", inc)
		in.StartedAt = time.Now().Add(time.Duration(2+i) * time.Second)
		res, err = h.st.Heartbeat(h.ctx, job, in, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res.Task.PredecessorHeartbeatAge < time.Hour-time.Minute || res.Task.FenceHeartbeatAge < time.Hour-time.Minute {
			t.Fatalf("replacing never-active %s moved the snapshots: predecessor age %v, fence snapshot age %v",
				inc, res.Task.PredecessorHeartbeatAge, res.Task.FenceHeartbeatAge)
		}
		if res.Task.LeaseFence != 2 {
			t.Errorf("a replacement still raises the fence to the latest generation, got %d", res.Task.LeaseFence)
		}
	}
}

// TestPublishRefusesActiveOfRestartedTask (fix 17b): a publish listing an
// incarnation ACTIVE that the task no longer runs is ErrStale.
func TestPublishRefusesActiveOfRestartedTask(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	if _, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "a"), nil); err != nil {
		t.Fatal(err)
	}
	b := leasedHB("t", "b")
	b.StartedAt = time.Now().Add(time.Second)
	if _, err := h.st.Heartbeat(h.ctx, job, b, nil); err != nil {
		t.Fatal(err)
	}
	for _, active := range []map[string]store.ActiveIncarnation{{"t": {Incarnation: "a", Seq: h.task(t, job, "t").IncarnationSeq}}, {"gone": {Incarnation: "x"}}} {
		if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "t"), 10,
			store.Fencing{Gap: testGap, Active: active}); !errors.Is(err, store.ErrStale) {
			t.Errorf("publish with active %v = %v, want ErrStale", active, err)
		}
	}
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "t"), 10,
		store.Fencing{Gap: testGap, Active: h.active(t, job, "t", "b")}); err != nil {
		t.Fatal(err)
	}
	if got := h.task(t, job, "t").ActiveIncarnation; got != "b" {
		t.Errorf("active_incarnation = %q, want b", got)
	}
}

// TestJobTombstone (review fix 13): deleting a LEASED job leaves a
// tombstone covering its lease (by the database clock); an EVENTUAL job
// leaves none; expired ones are pruned.
func TestJobTombstone(t *testing.T) {
	h := newHarness(t)
	leased := h.seedJob(t, "ns", "kv", `{"consistency":"CONSISTENCY_MODE_LEASED","lease_duration":"10.500s","task_ttl":"15s"}`)
	h.seedJob(t, "", "ev", `{}`)
	if _, err := h.st.Heartbeat(h.ctx, leased, leasedHB("t", "a"), nil); err != nil {
		t.Fatal(err)
	}
	h.exec(t, `DELETE FROM jobs WHERE name IN ('kv', 'ev')`)
	left, err := h.st.LeaseTombstone(h.ctx, "ns", "kv")
	if err != nil {
		t.Fatal(err)
	}
	// (10.5s + 0.5s) x 1.01 = 11.11s.
	if left < 11*time.Second || left > 11200*time.Millisecond {
		t.Errorf("tombstone remaining = %v, want about 11.11s", left)
	}
	if left, _ := h.st.LeaseTombstone(h.ctx, "", "ev"); left != 0 {
		t.Errorf("an eventual job left a tombstone (%v)", left)
	}
	// A spec without a parseable lease_duration gets the largest gap.
	h.seedJob(t, "", "odd", `{"consistency":"CONSISTENCY_MODE_LEASED"}`)
	h.exec(t, `DELETE FROM jobs WHERE name = 'odd'`)
	if left, _ := h.st.LeaseTombstone(h.ctx, "default", "odd"); left < time.Hour {
		t.Errorf("unparseable lease: tombstone %v, want at least an hour", left)
	}
	// Expired tombstones are pruned at the next deletion an hour later.
	h.exec(t, `UPDATE job_tombstones SET expires_at = now() - interval '2 hours'`)
	h.seedJob(t, "", "later", `{}`)
	h.exec(t, `DELETE FROM jobs WHERE name = 'later'`)
	var n int
	if err := h.db.QueryRowContext(h.ctx, `SELECT count(*) FROM job_tombstones`).Scan(&n); err != nil || n != 0 {
		t.Errorf("tombstones left after pruning = %d, %v", n, err)
	}
}

// TestLeasedTaskDeleteGuard (review fix 18): a control plane that does not
// declare itself lease-aware (a v0.1 replica) cannot delete a LEASED job's
// task rows; v0.2's store and the job's own deletion (cascade) can.
func TestLeasedTaskDeleteGuard(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", `{"consistency":"CONSISTENCY_MODE_LEASED","lease_duration":"2s"}`)
	for _, id := range []string{"a", "b"} {
		if _, err := h.st.Heartbeat(h.ctx, job, leasedHB(id, "1"), nil); err != nil {
			t.Fatal(err)
		}
	}
	// v0.1's Deregister statement, verbatim.
	if _, err := h.db.ExecContext(h.ctx, `DELETE FROM tasks WHERE job_id = $1 AND task_id = $2 AND incarnation = $3`, job, "a", "1"); err == nil {
		t.Fatal("a v0.1-style delete of a LEASED task row succeeded")
	}
	if removed, err := h.st.Deregister(h.ctx, job, "a", "1", testGap); err != nil || !removed {
		t.Fatalf("v0.2 Deregister = %v, %v", removed, err)
	}
	h.exec(t, `DELETE FROM jobs WHERE id = $1`, job) // cascades to b
}

// TestDeleteStaleTasksFenced (review fix 15): garbage collection runs only
// under the current lease epoch.
func TestDeleteStaleTasksFenced(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	stale := lease
	stale.Epoch++
	if _, err := h.st.DeleteStaleTasks(h.ctx, stale, time.Hour); !errors.Is(err, store.ErrFenced) {
		t.Errorf("GC under another epoch = %v, want ErrFenced", err)
	}
}

// TestPublishIDStored (design fix 25): a LEASED publish needs a publish_id,
// which its metadata and AssignmentMetaAt return.
func TestPublishIDStored(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	noID := leasedAssignment(1, "t")
	noID.PublishId = ""
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, noID, 10, store.Fencing{Gap: testGap}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("leased publish without a publish_id = %v, want ErrInvalid", err)
	}
	meta, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "t"), 10, store.Fencing{Gap: testGap})
	if err != nil || meta.PublishID != "pid-1" {
		t.Fatalf("publish meta = %+v, %v", meta, err)
	}
	if m, err := h.st.AssignmentMetaAt(h.ctx, job, 1); err != nil || m.PublishID != "pid-1" {
		t.Errorf("AssignmentMetaAt(1) = %+v, %v", m, err)
	}
	if _, err := h.st.AssignmentMetaAt(h.ctx, job, 2); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("AssignmentMetaAt(2) = %v, want ErrNotFound", err)
	}
}

// TestActiveCheckComparesIncarnationSeq (design fix 28): a row that went
// A -> B -> A since the leader read it is refused although the incarnation
// string matches.
func TestActiveCheckComparesIncarnationSeq(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	if _, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "a"), nil); err != nil {
		t.Fatal(err)
	}
	read := h.active(t, job, "t", "a") // what the leader read
	b := leasedHB("t", "b")
	b.StartedAt = time.Now().Add(time.Second)
	if _, err := h.st.Heartbeat(h.ctx, job, b, nil); err != nil {
		t.Fatal(err)
	}
	// a returns and supersedes b (b silent past task_ttl).
	h.exec(t, `UPDATE tasks SET last_heartbeat_at = now() - interval '1 hour' WHERE job_id = $1`, job)
	back := leasedHB("t", "a")
	back.StaleAfter = time.Minute
	if res, err := h.st.Heartbeat(h.ctx, job, back, nil); err != nil || res.Superseded || res.Task.Incarnation != "a" {
		t.Fatalf("a's return = %+v, %v", res, err)
	}
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "t"), 10,
		store.Fencing{Gap: testGap, Active: read}); !errors.Is(err, store.ErrStale) {
		t.Errorf("publish against a row that went a -> b -> a = %v, want ErrStale", err)
	}
}

// TestLeasedInsertRecordsActiveIncarnation (design fix 27).
func TestLeasedInsertRecordsActiveIncarnation(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	res, err := h.st.Heartbeat(h.ctx, job, leasedHB("t", "a"), nil)
	if err != nil || res.Task.ActiveIncarnation != "a" {
		t.Fatalf("inserted row active_incarnation = %q, %v; want a", res.Task.ActiveIncarnation, err)
	}
	b := leasedHB("t", "b")
	b.StartedAt = time.Now().Add(time.Second)
	if res, err = h.st.Heartbeat(h.ctx, job, b, nil); err != nil || res.Task.PredecessorHeartbeatAge < 0 {
		t.Errorf("replacing a freshly inserted incarnation must wait it out: %+v, %v", res.Task, err)
	}
}

// TestPublishCASComparesPublishID (design fix 29): after a restore the
// stored latest can carry the reconciled-against number with other content.
func TestPublishCASComparesPublishID(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(1, "t"), 10, store.Fencing{Gap: testGap}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(2, "t"), 10,
		store.Fencing{Gap: testGap, ExpectLatest: 1, ExpectPublishID: "pid-of-another-history"}); !errors.Is(err, store.ErrConflict) {
		t.Errorf("CAS against generation 1 with another publish_id = %v, want ErrConflict", err)
	}
	if _, err := h.st.PublishLeasedAssignment(h.ctx, lease, leasedAssignment(2, "t"), 10,
		store.Fencing{Gap: testGap, ExpectLatest: 1, ExpectPublishID: "pid-1"}); err != nil {
		t.Errorf("CAS against the stored generation 1 = %v", err)
	}
}
