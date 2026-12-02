package store_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

func load(gen uint64, start, end uint64, v float64) *sharedv1.LoadReport {
	now := time.Now()
	return &sharedv1.LoadReport{
		Generation:  gen,
		WindowStart: timestamppb.New(now.Add(-10 * time.Second)),
		WindowEnd:   timestamppb.New(now),
		Ranges:      []*sharedv1.Range{{Start: start, End: end, Load: v}},
	}
}

func TestHeartbeatUpsertAndChange(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	in := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "a", Address: "10.0.0.1:80", Capacity: 2, Zone: "z1",
		Labels: map[string]string{"app": "kv"}, AppliedGeneration: 0}

	res, err := h.st.Heartbeat(h.ctx, job, in, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Joined || !res.Changed || res.IncarnationChanged {
		t.Errorf("first heartbeat = %+v, want Joined+Changed", res)
	}
	if res.Task.State != store.TaskStateActive || res.Task.Capacity != 2 || res.Task.Labels["app"] != "kv" {
		t.Errorf("stored task = %+v", res.Task)
	}
	registered := res.Task.RegisteredAt

	// A plain refresh (and an applied-generation / label change) is not a change.
	in.AppliedGeneration = 7
	in.Labels = map[string]string{"app": "kv", "extra": "1"}
	res, err = h.st.Heartbeat(h.ctx, job, in, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Changed || res.Joined {
		t.Errorf("refresh = %+v, want no change", res)
	}
	if res.Task.AppliedGeneration != 7 || res.Task.Labels["extra"] != "1" || !res.Task.RegisteredAt.Equal(registered) {
		t.Errorf("refresh stored = %+v (registered_at must not move)", res.Task)
	}

	for _, tt := range []struct {
		name   string
		mutate func(*store.HeartbeatInput)
	}{
		{"address", func(i *store.HeartbeatInput) { i.Address = "10.0.0.9:80" }},
		{"capacity", func(i *store.HeartbeatInput) { i.Capacity = 4 }},
		{"zone", func(i *store.HeartbeatInput) { i.Zone = "z2" }},
		{"state", func(i *store.HeartbeatInput) { i.State = store.TaskStateDraining }},
	} {
		in2 := in
		tt.mutate(&in2)
		res, err := h.st.Heartbeat(h.ctx, job, in2, nil)
		if err != nil || !res.Changed || res.Joined || res.IncarnationChanged {
			t.Errorf("%s change = %+v, %v; want Changed only", tt.name, res, err)
		}
		in = in2
	}
}

func TestHeartbeatIncarnationReplacement(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	in := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "a", Address: "x:1"}
	if _, err := h.st.Heartbeat(h.ctx, job, in, load(1, 0, 100, 5)); err != nil {
		t.Fatal(err)
	}
	// Age the row so a reset of registered_at is observable.
	h.exec(t, `UPDATE tasks SET registered_at = now() - interval '1 hour', last_heartbeat_at = now() - interval '30 seconds'`)

	in.Incarnation = "b"
	res, err := h.st.Heartbeat(h.ctx, job, in, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Changed || !res.IncarnationChanged || res.Joined {
		t.Errorf("restart = %+v", res)
	}
	if res.PreviousHeartbeatAge < 25*time.Second {
		t.Errorf("PreviousHeartbeatAge = %v, want ~30s", res.PreviousHeartbeatAge)
	}
	if res.Task.Incarnation != "b" || res.Task.RegisteredAt.Before(time.Now().Add(-time.Minute)) {
		t.Errorf("registered_at not reset: %+v", res.Task)
	}
	// The previous incarnation's report measured real load on the task's
	// keys: it stays until it ages out of the load window.
	reports, err := h.st.ListLoadReports(h.ctx, job, 0)
	if err != nil || len(reports) != 1 {
		t.Errorf("old incarnation's load report = %v, %v; want kept", reports, err)
	}

	tasks, err := h.st.ListTasks(h.ctx, job)
	if err != nil || len(tasks) != 1 || tasks[0].Incarnation != "b" {
		t.Errorf("ListTasks = %+v, %v", tasks, err)
	}
}

func TestHeartbeatLoadUpsert(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	in := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "a"}

	if _, err := h.st.Heartbeat(h.ctx, job, in, load(3, 0, 1<<62, 10)); err != nil {
		t.Fatal(err)
	}
	// A heartbeat without a report keeps the previous one.
	if _, err := h.st.Heartbeat(h.ctx, job, in, nil); err != nil {
		t.Fatal(err)
	}
	reports, err := h.st.ListLoadReports(h.ctx, job, 0)
	if err != nil || len(reports) != 1 {
		t.Fatalf("reports = %v, %v", reports, err)
	}
	r := reports[0]
	if r.TaskID != "pod-0" || r.Generation != 3 || len(r.Report.GetRanges()) != 1 || r.Report.GetRanges()[0].GetLoad() != 10 {
		t.Errorf("report = %+v", r)
	}
	if r.WindowEnd.Before(r.WindowStart) || r.Age < 0 || r.Age > time.Minute {
		t.Errorf("window/age = %v..%v age %v", r.WindowStart, r.WindowEnd, r.Age)
	}

	// A report whose window overlaps the stored one replaces it (a window
	// the rangelet re-sent folded into a later one).
	if _, err := h.st.Heartbeat(h.ctx, job, in, load(4, 0, 1<<62, 99)); err != nil {
		t.Fatal(err)
	}
	reports, _ = h.st.ListLoadReports(h.ctx, job, 0)
	if len(reports) != 1 || reports[0].Generation != 4 || reports[0].Report.GetRanges()[0].GetLoad() != 99 {
		t.Errorf("after replace = %+v", reports)
	}
}

// reportAt is a load report of the window [end-length, end].
func reportAt(gen uint64, end time.Time, length time.Duration, v float64) *sharedv1.LoadReport {
	return &sharedv1.LoadReport{
		Generation:  gen,
		WindowStart: timestamppb.New(end.Add(-length)),
		WindowEnd:   timestamppb.New(end),
		Ranges:      []*sharedv1.Range{{Start: 0, End: 1 << 62, Load: v}},
	}
}

func TestHeartbeatLoadHistory(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	in := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "a"}
	other := store.HeartbeatInput{TaskID: "pod-1", Incarnation: "a"}
	t0 := time.Now().Add(-time.Minute)

	// Consecutive windows are kept, one row each, in window order.
	for i := range 3 {
		if _, err := h.st.Heartbeat(h.ctx, job, in, reportAt(1, t0.Add(time.Duration(i+1)*5*time.Second), 5*time.Second, float64(i))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.st.Heartbeat(h.ctx, job, other, reportAt(1, t0.Add(5*time.Second), 5*time.Second, 7)); err != nil {
		t.Fatal(err)
	}
	reports, err := h.st.ListLoadReports(h.ctx, job, 0)
	if err != nil || len(reports) != 4 {
		t.Fatalf("reports = %+v, %v; want 4", reports, err)
	}
	for i, want := range []float64{0, 1, 2, 7} {
		if got := reports[i].Report.GetRanges()[0].GetLoad(); got != want {
			t.Errorf("report %d (%s) load %v, want %v", i, reports[i].TaskID, got, want)
		}
	}

	// A report overlapping earlier windows supersedes them: the rangelet
	// folds a window it believes unsent into the next one.
	if _, err := h.st.Heartbeat(h.ctx, job, in, reportAt(2, t0.Add(20*time.Second), 12*time.Second, 9)); err != nil {
		t.Fatal(err)
	}
	reports, _ = h.st.ListLoadReports(h.ctx, job, 0)
	var mine []float64
	for _, r := range reports {
		if r.TaskID == "pod-0" {
			mine = append(mine, r.Report.GetRanges()[0].GetLoad())
		}
	}
	if len(mine) != 2 || mine[0] != 0 || mine[1] != 9 {
		t.Errorf("after an overlapping report: pod-0 loads %v, want [0 9]", mine)
	}

	// within bounds the read by receipt time.
	h.exec(t, `UPDATE task_load_reports SET reported_at = now() - interval '2 minutes' WHERE task_id = 'pod-1'`)
	if reports, _ := h.st.ListLoadReports(h.ctx, job, time.Minute); len(reports) != 2 {
		t.Errorf("within 1m: %d reports, want 2 (pod-1's is older)", len(reports))
	}

	// Reports older than the retention (load_report_max_age, 5m by default)
	// are pruned by the task's next report.
	h.exec(t, `UPDATE task_load_reports SET reported_at = now() - interval '10 minutes' WHERE task_id = 'pod-0'`)
	if _, err := h.st.Heartbeat(h.ctx, job, in, reportAt(3, time.Now(), 5*time.Second, 4)); err != nil {
		t.Fatal(err)
	}
	reports, _ = h.st.ListLoadReports(h.ctx, job, 0)
	if len(reports) != 2 {
		t.Errorf("after pruning: %+v, want pod-0's newest and pod-1's", reports)
	}
}

func TestHeartbeatValidation(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	ok := store.HeartbeatInput{TaskID: "t", Incarnation: "i"}
	for name, tt := range map[string]struct {
		job string
		in  store.HeartbeatInput
		err error
	}{
		"unknown job":    {"nope", ok, store.ErrNotFound},
		"no task":        {job, store.HeartbeatInput{Incarnation: "i"}, store.ErrInvalid},
		"no incarnation": {job, store.HeartbeatInput{TaskID: "t"}, store.ErrInvalid},
		"bad state":      {job, store.HeartbeatInput{TaskID: "t", Incarnation: "i", State: "WAT"}, store.ErrInvalid},
		"neg capacity":   {job, store.HeartbeatInput{TaskID: "t", Incarnation: "i", Capacity: -1}, store.ErrInvalid},
	} {
		if _, err := h.st.Heartbeat(h.ctx, tt.job, tt.in, nil); !errors.Is(err, tt.err) {
			t.Errorf("%s: err = %v, want %v", name, err, tt.err)
		}
	}
	res, err := h.st.Heartbeat(h.ctx, job, ok, nil)
	if err != nil || res.Task.Capacity != 1 {
		t.Errorf("default capacity = %+v, %v; want 1", res.Task, err)
	}
}

func TestDeregisterIncarnationGuard(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	in := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "old"}
	if _, err := h.st.Heartbeat(h.ctx, job, in, load(1, 0, 10, 1)); err != nil {
		t.Fatal(err)
	}
	in.Incarnation = "new"
	if _, err := h.st.Heartbeat(h.ctx, job, in, load(1, 0, 10, 1)); err != nil {
		t.Fatal(err)
	}

	// The dying old process deregisters late: the replacement must survive.
	if removed, err := h.st.Deregister(h.ctx, job, "pod-0", "old", 0); err != nil || removed {
		t.Fatalf("stale deregister = %v, %v; want not removed", removed, err)
	}
	if tasks, _ := h.st.ListTasks(h.ctx, job); len(tasks) != 1 {
		t.Fatalf("replacement was evicted: %v", tasks)
	}
	if removed, err := h.st.Deregister(h.ctx, job, "pod-0", "new", 0); err != nil || !removed {
		t.Fatalf("deregister = %v, %v; want removed", removed, err)
	}
	if removed, _ := h.st.Deregister(h.ctx, job, "pod-0", "new", 0); removed {
		t.Error("second deregister reported removed")
	}
	if reports, _ := h.st.ListLoadReports(h.ctx, job, 0); len(reports) != 0 {
		t.Errorf("load report outlived its task: %v", reports)
	}
}

func TestDeleteStaleTasks(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	other := h.seedJob(t, "", "other", "")
	for _, id := range []string{"dead", "alive"} {
		if _, err := h.st.Heartbeat(h.ctx, job, store.HeartbeatInput{TaskID: id, Incarnation: "i"}, load(1, 0, 10, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.st.Heartbeat(h.ctx, other, store.HeartbeatInput{TaskID: "dead", Incarnation: "i"}, nil); err != nil {
		t.Fatal(err)
	}
	h.exec(t, `UPDATE tasks SET last_heartbeat_at = now() - interval '2 hours' WHERE task_id = 'dead'`)

	lease := mustAcquire(t, h, job, "leader", testLeaseTTL)
	// A Go clock far in the future must not matter: the age is judged by the
	// database's clock (review fix 15).
	n, err := h.st.DeleteStaleTasks(h.ctx, lease, time.Hour)
	if err != nil || n != 1 {
		t.Fatalf("DeleteStaleTasks = %d, %v; want 1", n, err)
	}
	tasks, _ := h.st.ListTasks(h.ctx, job)
	if len(tasks) != 1 || tasks[0].TaskID != "alive" {
		t.Errorf("remaining = %+v", tasks)
	}
	if reports, _ := h.st.ListLoadReports(h.ctx, job, 0); len(reports) != 1 {
		t.Errorf("dead task's report not collected: %v", reports)
	}
	if others, _ := h.st.ListTasks(h.ctx, other); len(others) != 1 {
		t.Error("another job's task was deleted")
	}
	if tasks[0].HeartbeatAge < 0 || tasks[0].HeartbeatAge > time.Minute {
		t.Errorf("HeartbeatAge = %v", tasks[0].HeartbeatAge)
	}
}

func TestHeartbeatCapsLoadRowsPerTask(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	in := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "a"}
	other := store.HeartbeatInput{TaskID: "pod-1", Incarnation: "a"}
	base := time.Now().Add(-time.Hour)

	// 1,000 non-overlapping forward windows from one task: each is a new
	// row, none supersedes another, and without a cap all would stay for
	// the whole retention.
	const sent = 1000
	for i := range sent {
		end := base.Add(time.Duration(i+1) * 2 * time.Second)
		if _, err := h.st.Heartbeat(h.ctx, job, in, reportAt(1, end, time.Second, float64(i))); err != nil {
			t.Fatalf("window %d: %v", i, err)
		}
	}
	if _, err := h.st.Heartbeat(h.ctx, job, other, reportAt(1, base, time.Second, 5)); err != nil {
		t.Fatal(err)
	}

	// load_report_max_age defaults to 5m and the floor is one report a
	// second: 300 rows.
	const keep = 300
	reports, err := h.st.ListLoadReports(h.ctx, job, 0)
	if err != nil {
		t.Fatal(err)
	}
	var mine, theirs []float64
	for _, r := range reports {
		v := r.Report.GetRanges()[0].GetLoad()
		switch r.TaskID {
		case "pod-0":
			mine = append(mine, v)
		case "pod-1":
			theirs = append(theirs, v)
		}
	}
	if len(mine) != keep {
		t.Fatalf("pod-0 rows = %d, want the cap of %d", len(mine), keep)
	}
	for i, v := range mine {
		if want := float64(sent - keep + i); v != want {
			t.Fatalf("pod-0 kept row %d has load %v, want %v (the newest %d windows)", i, v, want, keep)
		}
	}
	if len(theirs) != 1 || theirs[0] != 5 {
		t.Errorf("another task's rows were trimmed: %v", theirs)
	}
}
