package store_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
)

// TestHeartbeatSupersededIncarnation: incarnations are ordered by started_at,
// so a zombie (older) process heartbeating under its replacement's task id is
// refused instead of flipping the row (review M1).
func TestHeartbeatSupersededIncarnation(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	t0 := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
	older := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "old", Address: "10.0.0.1:80", StartedAt: t0, StaleAfter: 15 * time.Second}
	newer := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "new", Address: "10.0.0.2:80", StartedAt: t0.Add(time.Minute), StaleAfter: 15 * time.Second}

	if res, err := h.st.Heartbeat(h.ctx, job, older, nil); err != nil || !res.Joined || !res.Task.StartedAt.Equal(t0) {
		t.Fatalf("older joins = %+v, %v", res, err)
	}
	res, err := h.st.Heartbeat(h.ctx, job, newer, nil)
	if err != nil || res.Superseded || !res.IncarnationChanged || res.Task.Incarnation != "new" {
		t.Fatalf("newer replaces = %+v, %v", res, err)
	}
	// The zombie keeps heartbeating, with a load report: refused, nothing written.
	for range 5 {
		res, err = h.st.Heartbeat(h.ctx, job, older, load(1, 0, 100, 5))
		if err != nil || !res.Superseded || res.Changed || res.IncarnationChanged || res.Task.Incarnation != "new" {
			t.Fatalf("zombie heartbeat = %+v, %v; want Superseded", res, err)
		}
		if res, err := h.st.Heartbeat(h.ctx, job, newer, nil); err != nil || res.Superseded || res.Changed {
			t.Fatalf("newer refresh = %+v, %v; want a plain refresh", res, err)
		}
	}
	if reports, _ := h.st.ListLoadReports(h.ctx, job, 0); len(reports) != 0 {
		t.Errorf("a superseded heartbeat stored a load report: %+v", reports)
	}
	tasks, _ := h.st.ListTasks(h.ctx, job)
	if len(tasks) != 1 || tasks[0].Incarnation != "new" || tasks[0].Address != "10.0.0.2:80" {
		t.Errorf("tasks = %+v", tasks)
	}

	// A heartbeat without started_at (an old SDK) cannot displace one with it.
	legacy := store.HeartbeatInput{TaskID: "pod-0", Incarnation: "legacy", Address: "x:1", StaleAfter: 15 * time.Second}
	if res, err := h.st.Heartbeat(h.ctx, job, legacy, nil); err != nil || !res.Superseded {
		t.Errorf("legacy heartbeat = %+v, %v; want Superseded", res, err)
	}

	// Once the stored incarnation has been silent for StaleAfter, any other
	// incarnation takes over (a replacement whose clock is behind).
	h.exec(t, `UPDATE tasks SET last_heartbeat_at = now() - interval '1 minute'`)
	res, err = h.st.Heartbeat(h.ctx, job, older, nil)
	if err != nil || res.Superseded || res.Task.Incarnation != "old" {
		t.Errorf("heartbeat over a stale row = %+v, %v; want it applied", res, err)
	}

	// Two old SDKs (no started_at on either side): the newcomer wins.
	other := store.HeartbeatInput{TaskID: "pod-1", Incarnation: "a", Address: "x:1"}
	if _, err := h.st.Heartbeat(h.ctx, job, other, nil); err != nil {
		t.Fatal(err)
	}
	other.Incarnation = "b"
	if res, err := h.st.Heartbeat(h.ctx, job, other, nil); err != nil || res.Superseded || !res.IncarnationChanged {
		t.Errorf("unordered restart = %+v, %v", res, err)
	}
}

func TestMaxAppliedGeneration(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	if g, err := h.st.MaxAppliedGeneration(h.ctx, job); err != nil || g != 0 {
		t.Fatalf("empty = %d, %v", g, err)
	}
	for id, gen := range map[string]uint64{"a": 3, "b": 51, "c": 7} {
		if _, err := h.st.Heartbeat(h.ctx, job, store.HeartbeatInput{TaskID: id, Incarnation: "i", Address: "x:1", AppliedGeneration: gen}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if g, err := h.st.MaxAppliedGeneration(h.ctx, job); err != nil || g != 51 {
		t.Errorf("MaxAppliedGeneration = %d, %v; want 51", g, err)
	}
}

// TestLeaseCandidates: a sweep only tries jobs it could take (review M4).
func TestLeaseCandidates(t *testing.T) {
	h := newHarness(t)
	free := h.seedJob(t, "", "free", "")
	mine := h.seedJob(t, "", "mine", "")
	theirs := h.seedJob(t, "", "theirs", "")
	expired := h.seedJob(t, "", "expired", "")
	mustAcquire(t, h, mine, "me", testLeaseTTL)
	mustAcquire(t, h, theirs, "them", testLeaseTTL)
	mustAcquire(t, h, expired, "them", testLeaseTTL)
	h.expireLease(t, expired)

	got, err := h.st.LeaseCandidates(h.ctx, "me")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{expired, free, mine}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("LeaseCandidates = %v, want %v (never %s)", got, want, theirs)
	}
}

func TestRouterRole(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	routing, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "router", Role: store.RoleRouter, JobID: job})
	if err != nil {
		t.Fatal(err)
	}
	p, err := h.st.ValidateAPIKey(h.ctx, routing.Key)
	if err != nil || p.Role != store.RoleRouter || p.JobID != job {
		t.Fatalf("routing principal = %+v, %v", p, err)
	}
	if !p.CanAccessJob(job) || p.CanAccessJob("other") || p.CanActAsTask(job) || p.SeesIncarnations() {
		t.Errorf("routing permissions wrong: read=%v other=%v task=%v inc=%v",
			p.CanAccessJob(job), p.CanAccessJob("other"), p.CanActAsTask(job), p.SeesIncarnations())
	}
	dp := store.Principal{Role: store.RoleDataplane, JobID: job, KeyPrefix: "abcd1234"}
	if !dp.CanActAsTask(job) || dp.CanActAsTask("other") || dp.SeesIncarnations() || dp.Key() != "key:abcd1234" {
		t.Errorf("dataplane permissions wrong: %+v", dp)
	}
	admin := store.Principal{Role: store.RoleAdmin, Name: "alice"}
	if !admin.CanActAsTask("any") || !admin.SeesIncarnations() || admin.Key() != "user:alice" {
		t.Errorf("admin permissions wrong")
	}
}

// TestProxyRole: a proxy key reads like a routing key and may report load,
// but acts as no task; no other role but admin may report.
func TestProxyRole(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	proxy, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "envoy", Role: store.RoleProxy, JobID: job})
	if err != nil {
		t.Fatal(err)
	}
	p, err := h.st.ValidateAPIKey(h.ctx, proxy.Key)
	if err != nil || p.Role != store.RoleProxy || p.JobID != job {
		t.Fatalf("proxy principal = %+v, %v", p, err)
	}
	if !p.CanAccessJob(job) || p.CanAccessJob("other") || !p.CanReportLoad(job) || p.CanReportLoad("other") ||
		p.CanActAsTask(job) || p.SeesIncarnations() {
		t.Errorf("proxy permissions wrong: read=%v other=%v report=%v reportOther=%v task=%v inc=%v",
			p.CanAccessJob(job), p.CanAccessJob("other"), p.CanReportLoad(job), p.CanReportLoad("other"), p.CanActAsTask(job), p.SeesIncarnations())
	}
	unscoped, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "any-envoy", Role: store.RoleProxy})
	if err != nil {
		t.Fatal(err)
	}
	if up, err := h.st.ValidateAPIKey(h.ctx, unscoped.Key); err != nil || !up.CanReportLoad("anything") {
		t.Errorf("unscoped proxy = %+v, %v", up, err)
	}
	keys, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if k.Name == "envoy" && k.Role != store.RoleProxy {
			t.Errorf("listed role = %q, want proxy", k.Role)
		}
	}
	for _, other := range []store.Principal{
		{Role: store.RoleRouter, JobID: job}, {Role: store.RoleDataplane, JobID: job}, {Role: store.RoleDataplane},
	} {
		if other.CanReportLoad(job) {
			t.Errorf("%s may report load", other.Role)
		}
	}
	if !(store.Principal{Role: store.RoleAdmin}).CanReportLoad("any") {
		t.Errorf("admin may not report load")
	}
}

// TestAPIKeyOutlivesJob: deleting a job no longer cascade-revokes its keys
// (Low 13); the key stays valid and simply scopes to a job that is gone.
func TestAPIKeyOutlivesJob(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	k, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "s", Role: store.RoleDataplane, JobID: job})
	if err != nil {
		t.Fatal(err)
	}
	h.exec(t, `DELETE FROM jobs WHERE id = $1`, job)
	p, err := h.st.ValidateAPIKey(h.ctx, k.Key)
	if err != nil || p.JobID != job {
		t.Fatalf("key after job delete = %+v, %v", p, err)
	}
	keys, err := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true})
	if err != nil || len(keys) != 1 || keys[0].JobID != job || keys[0].JobName != "" {
		t.Errorf("ListAPIKeys = %+v, %v", keys, err)
	}
	// A job that never existed is still refused at creation.
	if _, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "x", Role: store.RoleRouter, JobID: job}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("scope to deleted job = %v, want ErrNotFound", err)
	}
}

func TestTouchAPIKey(t *testing.T) {
	h := newHarness(t)
	k, err := h.st.CreateAPIKey(h.ctx, store.CreateAPIKeyInput{Name: "s", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	if keys, _ := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true}); !keys[0].LastUsedAt.IsZero() {
		t.Fatalf("new key has last_used_at %v", keys[0].LastUsedAt)
	}
	if err := h.st.TouchAPIKey(h.ctx, k.APIKey.Prefix); err != nil {
		t.Fatal(err)
	}
	keys, _ := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true})
	first := keys[0].LastUsedAt
	if first.IsZero() || time.Since(first) > time.Minute {
		t.Fatalf("last_used_at = %v", first)
	}
	// Within the minute a touch writes nothing.
	if err := h.st.TouchAPIKey(h.ctx, k.APIKey.Prefix); err != nil {
		t.Fatal(err)
	}
	if keys, _ := h.st.ListAPIKeys(h.ctx, store.ListAPIKeysFilter{IncludeRevoked: true}); !keys[0].LastUsedAt.Equal(first) {
		t.Errorf("last_used_at moved within a minute: %v -> %v", first, keys[0].LastUsedAt)
	}
}
