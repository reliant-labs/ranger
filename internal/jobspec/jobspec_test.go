package jobspec_test

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadsource"
)

func mustStruct(t *testing.T, m map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(m)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestResolveDefaults(t *testing.T) {
	st, err := jobspec.Resolve(&jobsv1.JobSpec{}, config.DefaultsRangerConfig())
	if err != nil {
		t.Fatal(err)
	}
	want := jobspec.Settings{
		Balancer: "weighted-move", BalancerParams: st.BalancerParams, MinReplicas: 1, MaxReplicas: 1,
		RebalanceInterval: time.Minute, TaskTTL: 15 * time.Second, HeartbeatInterval: 5 * time.Second,
		MembershipSource: "heartbeat", LoadSource: "rangelet", LoadSourceParams: st.LoadSourceParams, HistoryLimit: 32,
	}
	if st.Balancer != want.Balancer || st.MinReplicas != 1 || st.MaxReplicas != 1 ||
		st.RebalanceInterval != want.RebalanceInterval || st.TaskTTL != want.TaskTTL ||
		st.HeartbeatInterval != want.HeartbeatInterval || st.MembershipSource != want.MembershipSource ||
		st.LoadSource != want.LoadSource || st.HistoryLimit != want.HistoryLimit {
		t.Errorf("Resolve(empty) = %+v, want %+v", st, want)
	}

	// A nil server config falls back to the same defaults.
	st2, err := jobspec.Resolve(nil, nil)
	if err != nil || st2.TaskTTL != 15*time.Second || st2.HistoryLimit != 32 {
		t.Errorf("Resolve(nil, nil) = %+v, %v", st2, err)
	}
}

func TestResolveOverrides(t *testing.T) {
	spec := &jobsv1.JobSpec{
		Balancer:          "uniform",
		MinReplicas:       2,
		RebalanceInterval: durationpb.New(10 * time.Second),
		TaskTtl:           durationpb.New(30 * time.Second),
		HistoryLimit:      5,
		LoadSource:        "none",
	}
	st, err := jobspec.Resolve(spec, config.DefaultsRangerConfig())
	if err != nil {
		t.Fatal(err)
	}
	if st.Balancer != "uniform" || st.MinReplicas != 2 || st.MaxReplicas != 2 || st.RebalanceInterval != 10*time.Second ||
		st.TaskTTL != 30*time.Second || st.HistoryLimit != 5 || st.LoadSource != "none" || st.HeartbeatInterval != 5*time.Second {
		t.Errorf("Resolve = %+v", st)
	}

	// A short TTL clamps the heartbeat interval to a third of it.
	cfg := config.DefaultsRangerConfig()
	cfg.TaskTtl = durationpb.New(3 * time.Second)
	cfg.HeartbeatInterval = durationpb.New(time.Second)
	st, err = jobspec.Resolve(&jobsv1.JobSpec{}, cfg)
	if err != nil || st.HeartbeatInterval != time.Second {
		t.Errorf("heartbeat = %v, %v", st.HeartbeatInterval, err)
	}
}

func TestValidateRejects(t *testing.T) {
	cfg := config.DefaultsRangerConfig()
	cases := []struct {
		name string
		spec *jobsv1.JobSpec
		want string
	}{
		{"unknown balancer", &jobsv1.JobSpec{Balancer: "nope"}, "unknown balancer"},
		{"bad balancer param", &jobsv1.JobSpec{BalancerParams: mustStruct(t, map[string]any{"move_chrun": 0.1})}, "move_chrun"},
		{"min > max", &jobsv1.JobSpec{MinReplicas: 3, MaxReplicas: 2}, "min_replicas"},
		{"negative interval", &jobsv1.JobSpec{RebalanceInterval: durationpb.New(-time.Second)}, "rebalance_interval"},
		{"zero ttl", &jobsv1.JobSpec{TaskTtl: durationpb.New(0)}, "task_ttl"},
		{"ttl too short for heartbeats", &jobsv1.JobSpec{TaskTtl: durationpb.New(8 * time.Second)}, "twice"},
		{"lease_duration on eventual", &jobsv1.JobSpec{LeaseDuration: durationpb.New(5 * time.Second)}, "applies only to consistency LEASED"},
		{"lease past ttl", &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, LeaseDuration: durationpb.New(14600 * time.Millisecond)}, "at most task_ttl"},
		{"lease under two heartbeats", &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, LeaseDuration: durationpb.New(9 * time.Second)}, "twice the heartbeat"},
		{"lease under a second", &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, TaskTtl: durationpb.New(1200 * time.Millisecond), LeaseDuration: durationpb.New(500 * time.Millisecond)}, "at least 1s"},
		{"min_tasks timeout past 10m", &jobsv1.JobSpec{MinTasks: 2, MinTasksTimeout: durationpb.New(10*time.Minute + time.Second)}, "at most 10m"},
		{"min_tasks zero timeout", &jobsv1.JobSpec{MinTasks: 2, MinTasksTimeout: durationpb.New(0)}, "min_tasks_timeout must be positive"},
		{"min_tasks timeout alone", &jobsv1.JobSpec{MinTasksTimeout: durationpb.New(time.Second)}, "needs min_tasks"},
		{"negative lease", &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, LeaseDuration: durationpb.New(-time.Second)}, "lease_duration"},
		{"membership source", &jobsv1.JobSpec{MembershipSource: "consul"}, "membership_source"},
		{"heartbeat params", &jobsv1.JobSpec{MembershipSourceParams: mustStruct(t, map[string]any{"namespace": "shop"})}, "takes no membership_source_params"},
		{"kubernetes without params", &jobsv1.JobSpec{MembershipSource: "kubernetes"}, `"namespace" is required`},
		{"kubernetes on a server without it", kubeSpec(t, "shop"), "no Kubernetes membership configured"},
		{"load source", &jobsv1.JobSpec{LoadSource: "carrier-pigeon"}, "unknown load source"},
		{"router source param", &jobsv1.JobSpec{LoadSource: "router", LoadSourceParams: mustStruct(t, map[string]any{"reporter_ttl": "1ms"})}, "reporter_ttl"},
		{"load source param", &jobsv1.JobSpec{LoadSource: "none", LoadSourceParams: mustStruct(t, map[string]any{"x": 1.0})}, "unknown parameter"},
		{"prometheus without url", &jobsv1.JobSpec{LoadSource: "prometheus", LoadSourceParams: mustStruct(t, map[string]any{"query": "up"})}, "url"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := jobspec.Validate(tc.spec, cfg, loadsource.Env{})
			if err == nil {
				t.Fatal("want an error")
			}
			if !svcerr.IsInvalidArgument(err) {
				t.Errorf("error %v is not InvalidArgument", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestValidateAccepts(t *testing.T) {
	cfg := config.DefaultsRangerConfig()
	env := loadsource.Env{PrometheusURL: "http://prom:9090"}
	for _, spec := range []*jobsv1.JobSpec{
		{},
		{Balancer: "weighted-move", BalancerParams: mustStruct(t, map[string]any{"move_churn": 0.2})},
		{Balancer: "uniform", MinReplicas: 1, MaxReplicas: 3, Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL},
		{LoadSource: "prometheus", LoadSourceParams: mustStruct(t, map[string]any{"url": "http://prom:9090", "query": "rate(x[1m])"})},
		{LoadSource: "router"},
		{LoadSource: "router", LoadSourceParams: mustStruct(t, map[string]any{"window": "30s", "reporter_ttl": "20s"})},
		{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, LoadSource: "router"},
		{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED, Balancer: "weighted-move", LoadSource: "router", LoadSourceParams: mustStruct(t, map[string]any{"window": "30s", "reporter_ttl": "20s"})},
	} {
		if _, err := jobspec.Validate(spec, cfg, env); err != nil {
			t.Errorf("Validate(%v) = %v", spec, err)
		}
	}
}

func TestCheckServer(t *testing.T) {
	if err := jobspec.CheckServer(config.DefaultsRangerConfig()); err != nil {
		t.Errorf("defaults: %v", err)
	}
	if err := jobspec.CheckServer(nil); err != nil {
		t.Errorf("nil: %v", err)
	}
	bad := config.DefaultsRangerConfig()
	bad.HeartbeatInterval = durationpb.New(10 * time.Second)
	if err := jobspec.CheckServer(bad); err == nil {
		t.Error("heartbeat 10s with ttl 15s accepted")
	}
	bad = config.DefaultsRangerConfig()
	bad.LeaseTtl = durationpb.New(-time.Second)
	if err := jobspec.CheckServer(bad); err == nil {
		t.Error("negative lease ttl accepted")
	}
}

// TestValidateBalancerParamBounds is the review's C1 table: a parameter that
// would make the balancer allocate without bound must be refused when the
// spec is written, not when the assigner first runs it.
func TestValidateBalancerParamBounds(t *testing.T) {
	cfg := config.DefaultsRangerConfig()
	cases := []struct {
		name   string
		params map[string]any
		ok     bool
	}{
		{"defaults", map[string]any{}, true},
		{"split at the ceiling", map[string]any{"split_ranges_per_task": 10000.0}, true},
		{"split 1e15", map[string]any{"split_ranges_per_task": 1e15}, false},
		{"split 100000", map[string]any{"split_ranges_per_task": 100000.0}, false},
		{"split just over the ceiling", map[string]any{"split_ranges_per_task": 10001.0}, false},
		{"merge 1e300", map[string]any{"merge_ranges_per_task": 1e300}, false},
		{"merge 1e15", map[string]any{"merge_ranges_per_task": 1e15}, false},
		{"merge 100000 with split 1e15", map[string]any{"merge_ranges_per_task": 100000.0, "split_ranges_per_task": 1e15}, false},
		{"bootstrap above split", map[string]any{"bootstrap_ranges_per_task": 200.0}, false},
		{"bootstrap 1e15", map[string]any{"bootstrap_ranges_per_task": 1e15, "split_ranges_per_task": 1e15}, false},
		{"negative merge", map[string]any{"merge_ranges_per_task": -5.0}, false},
		{"negative split", map[string]any{"split_ranges_per_task": -1.0}, false},
		{"negative bootstrap", map[string]any{"bootstrap_ranges_per_task": -1.0}, false},
		{"zero merge", map[string]any{"merge_ranges_per_task": 0.0}, false},
		{"huge int beyond int64", map[string]any{"split_ranges_per_task": 9.3e18}, false},
		{"max float", map[string]any{"split_ranges_per_task": 1.7976931348623157e308}, false},
		{"fractional", map[string]any{"split_ranges_per_task": 150.5}, false},
		{"merge churn above 1", map[string]any{"merge_churn": 1e300}, false},
		{"split hot factor below 1", map[string]any{"split_hot_factor": 0.0}, false},
		{"wrong type", map[string]any{"split_ranges_per_task": "many"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := &jobsv1.JobSpec{BalancerParams: mustStruct(t, tc.params)}
			_, err := jobspec.Validate(spec, cfg, loadsource.Env{})
			if tc.ok {
				if err != nil {
					t.Fatalf("Validate = %v, want ok", err)
				}
				return
			}
			if err == nil {
				t.Fatal("Validate accepted the parameters")
			}
			if !svcerr.IsInvalidArgument(err) {
				t.Errorf("error %v is not InvalidArgument", err)
			}
		})
	}
}

func TestResolveBounds(t *testing.T) {
	d := func(v time.Duration) *durationpb.Duration { return durationpb.New(v) }
	cases := []struct {
		name string
		spec *jobsv1.JobSpec
		want string // "" = accepted
	}{
		{"rebalance at the floor", &jobsv1.JobSpec{RebalanceInterval: d(jobspec.MinRebalanceInterval)}, ""},
		{"rebalance 1ns", &jobsv1.JobSpec{RebalanceInterval: d(time.Nanosecond)}, "rebalance_interval"},
		{"rebalance 999ms", &jobsv1.JobSpec{RebalanceInterval: d(999 * time.Millisecond)}, "rebalance_interval"},
		{"rebalance at the ceiling", &jobsv1.JobSpec{RebalanceInterval: d(jobspec.MaxRebalanceInterval)}, ""},
		{"rebalance past the ceiling", &jobsv1.JobSpec{RebalanceInterval: d(jobspec.MaxRebalanceInterval + time.Second)}, "rebalance_interval"},
		{"task ttl at the ceiling", &jobsv1.JobSpec{TaskTtl: d(jobspec.MaxTaskTTL)}, ""},
		{"task ttl 1000h", &jobsv1.JobSpec{TaskTtl: d(1000 * time.Hour)}, "task_ttl"},
		{"history at the ceiling", &jobsv1.JobSpec{HistoryLimit: jobspec.MaxHistoryLimit}, ""},
		{"history 4e9-ish", &jobsv1.JobSpec{HistoryLimit: 2_000_000_000}, "history_limit"},
		{"max replicas at the ceiling", &jobsv1.JobSpec{MinReplicas: 1, MaxReplicas: jobspec.MaxReplicasLimit}, ""},
		{"max replicas past the ceiling", &jobsv1.JobSpec{MaxReplicas: jobspec.MaxReplicasLimit + 1}, "replicas"},
		{"min replicas past the ceiling", &jobsv1.JobSpec{MinReplicas: 2_000_000_000, MaxReplicas: 2_000_000_000}, "replicas"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := jobspec.Resolve(tc.spec, config.DefaultsRangerConfig())
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("Resolve = %v, want ok", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want) || !svcerr.IsInvalidArgument(err)):
				t.Fatalf("Resolve = %v, want InvalidArgument mentioning %q", err, tc.want)
			}
		})
	}
}

func TestValidateLoadSourceTimeoutVsLease(t *testing.T) {
	env := loadsource.Env{PrometheusURL: "http://prom:9090"}
	prom := func(timeout string) *jobsv1.JobSpec {
		p := map[string]any{"query": "up"}
		if timeout != "" {
			p["timeout"] = timeout
		}
		return &jobsv1.JobSpec{LoadSource: "prometheus", LoadSourceParams: mustStruct(t, p)}
	}
	cfg := config.DefaultsRangerConfig() // lease_ttl 10s
	for _, tc := range []struct {
		name    string
		timeout string
		lease   time.Duration
		ok      bool
	}{
		{"default timeout, default lease", "", 0, true},
		{"4s under a 10s lease", "4s", 0, true},
		{"5s is half the lease", "5s", 0, false},
		{"the old 10s default", "10s", 0, false},
		{"default timeout, tiny lease", "", 4 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := cfg
			if tc.lease > 0 {
				c = config.DefaultsRangerConfig()
				c.LeaseTtl = durationpb.New(tc.lease)
			}
			_, err := jobspec.Validate(prom(tc.timeout), c, env)
			if (err == nil) != tc.ok {
				t.Fatalf("Validate = %v, ok=%v", err, tc.ok)
			}
			if err != nil && !svcerr.IsInvalidArgument(err) {
				t.Errorf("error %v is not InvalidArgument", err)
			}
		})
	}
}

func TestCheckServerBounds(t *testing.T) {
	d := func(v time.Duration) *durationpb.Duration { return durationpb.New(v) }
	cases := []struct {
		name string
		edit func(*config.RangerConfig)
		ok   bool
	}{
		{"defaults", func(*config.RangerConfig) {}, true},
		{"rebalance 1ns default", func(c *config.RangerConfig) { c.RebalanceInterval = d(time.Nanosecond) }, false},
		{"rebalance 2 days default", func(c *config.RangerConfig) { c.RebalanceInterval = d(48 * time.Hour) }, false},
		{"task ttl 2h default", func(c *config.RangerConfig) { c.TaskTtl = d(2 * time.Hour) }, false},
		{"history 1e6 default", func(c *config.RangerConfig) { c.HistoryLimit = 1_000_000 }, false},
		{"budget equals send cap", func(c *config.RangerConfig) { c.MaxAssignmentBytes, c.AssignmentsSendMaxBytes = 1<<20, 1<<20 }, false},
		{"budget above send cap", func(c *config.RangerConfig) { c.MaxAssignmentBytes, c.AssignmentsSendMaxBytes = 2<<20, 1<<20 }, false},
		{"budget below send cap", func(c *config.RangerConfig) { c.MaxAssignmentBytes, c.AssignmentsSendMaxBytes = 1<<20, 2<<20 }, true},
		{"budget above the default send cap", func(c *config.RangerConfig) { c.MaxAssignmentBytes = 64 << 20 }, false},
		{"send cap below the default budget", func(c *config.RangerConfig) { c.AssignmentsSendMaxBytes = 16 << 20 }, false},
		{"negative budget", func(c *config.RangerConfig) { c.MaxAssignmentBytes = -1 }, false},
		{"zero keepalive means default", func(c *config.RangerConfig) { c.WatchKeepaliveInterval = nil }, true},
		{"negative keepalive", func(c *config.RangerConfig) { c.WatchKeepaliveInterval = d(-time.Second) }, false},
		{"zero keepalive set", func(c *config.RangerConfig) { c.WatchKeepaliveInterval = d(0) }, false},
		{"negative watch cap", func(c *config.RangerConfig) { c.MaxWatchesPerPrincipal = -1 }, false},
		{"zero watch cap means default", func(c *config.RangerConfig) { c.MaxWatchesPerPrincipal = 0 }, true},
		{"negative min publish interval", func(c *config.RangerConfig) { c.MinMembershipPublishInterval = d(-time.Second) }, false},
		{"prometheus url with a tiny lease", func(c *config.RangerConfig) {
			c.PrometheusUrl = "http://prom:9090"
			c.LeaseTtl = d(5 * time.Second)
		}, false},
		{"prometheus url with the default lease", func(c *config.RangerConfig) { c.PrometheusUrl = "http://prom:9090" }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := config.DefaultsRangerConfig()
			tc.edit(c)
			if err := jobspec.CheckServer(c); (err == nil) != tc.ok {
				t.Fatalf("CheckServer = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestResolveLeased(t *testing.T) {
	leased := sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	st, err := jobspec.Resolve(&jobsv1.JobSpec{Consistency: leased}, config.DefaultsRangerConfig())
	if err != nil {
		t.Fatal(err)
	}
	if !st.Leased || st.LeaseDuration != 10*time.Second || st.LeaseGap != 10500*time.Millisecond {
		t.Errorf("default lease = leased %v duration %v gap %v, want 10s (2/3 of the 15s ttl) + 500ms", st.Leased, st.LeaseDuration, st.LeaseGap)
	}
	// A short TTL scales the default lease and the heartbeat with it.
	st, err = jobspec.Resolve(&jobsv1.JobSpec{Consistency: leased, TaskTtl: durationpb.New(3 * time.Second)}, &config.RangerConfig{HeartbeatInterval: durationpb.New(time.Second)})
	if err != nil || st.LeaseDuration != 2*time.Second || st.HeartbeatInterval != time.Second {
		t.Errorf("3s ttl: %+v, %v", st, err)
	}
	ev, err := jobspec.Resolve(&jobsv1.JobSpec{}, config.DefaultsRangerConfig())
	if err != nil || ev.Leased || ev.LeaseGap != 0 {
		t.Errorf("an eventual job has no lease: %+v, %v", ev, err)
	}
}

// TestLeasedSpecSurvivesServerDefaultChanges (review fix 16): a LEASED spec
// as CreateJob stores it (lease_duration and task_ttl materialized) keeps
// resolving when the server's heartbeat_interval or task_ttl default
// changes; the heartbeat interval tasks are told is clamped instead.
func TestLeasedSpecSurvivesServerDefaultChanges(t *testing.T) {
	spec := &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED,
		LeaseDuration: durationpb.New(10 * time.Second), TaskTtl: durationpb.New(15 * time.Second)}
	if _, err := jobspec.Validate(spec, config.DefaultsRangerConfig(), loadsource.Env{}); err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []*config.RangerConfig{
		{HeartbeatInterval: durationpb.New(12 * time.Second)},
		{HeartbeatInterval: durationpb.New(7 * time.Second), TaskTtl: durationpb.New(5 * time.Second)},
	} {
		st, err := jobspec.Resolve(spec, cfg)
		if err != nil {
			t.Fatalf("server defaults %v made a stored LEASED spec unresolvable: %v", cfg, err)
		}
		if st.HeartbeatInterval > st.LeaseDuration/2 || st.LeaseDuration != 10*time.Second || st.TaskTTL != 15*time.Second {
			t.Errorf("resolved %+v: want lease 10s, ttl 15s, heartbeat at most half the lease", st)
		}
	}
	// Written today against a slow server heartbeat, a lease shorter than two
	// heartbeats is refused.
	long := &jobsv1.JobSpec{Consistency: sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED,
		LeaseDuration: durationpb.New(10 * time.Second), TaskTtl: durationpb.New(30 * time.Second)}
	if _, err := jobspec.Validate(long, &config.RangerConfig{HeartbeatInterval: durationpb.New(6 * time.Second)}, loadsource.Env{}); err == nil {
		t.Error("write-time: a lease shorter than two heartbeats must be refused")
	}
}

func TestValidateLeasedRouterSource(t *testing.T) {
	cfg := config.DefaultsRangerConfig()
	leased := sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	st, err := jobspec.Validate(&jobsv1.JobSpec{Consistency: leased, LoadSource: "router"}, cfg, loadsource.Env{})
	if err != nil {
		t.Fatalf("LEASED with the router load source: %v", err)
	}
	if !st.Leased || st.LoadSource != "router" {
		t.Errorf("settings = leased %v source %q, want LEASED over the router source", st.Leased, st.LoadSource)
	}
	// The router source's own parameter checks still apply under LEASED.
	_, err = jobspec.Validate(&jobsv1.JobSpec{Consistency: leased, LoadSource: "router", LoadSourceParams: mustStruct(t, map[string]any{"reporter_ttl": "1ms"})}, cfg, loadsource.Env{})
	if err == nil || !strings.Contains(err.Error(), "reporter_ttl") {
		t.Errorf("LEASED with reporter_ttl 1ms = %v, want a reporter_ttl error", err)
	}
}

func kubeSpec(t *testing.T, namespace string) *jobsv1.JobSpec {
	t.Helper()
	return &jobsv1.JobSpec{
		MembershipSource:       "kubernetes",
		MembershipSourceParams: mustStruct(t, map[string]any{"namespace": namespace, "service": "cart", "port": "http"}),
		LoadSource:             "router",
	}
}

func TestKubernetesMembershipSpec(t *testing.T) {
	cfg := config.DefaultsRangerConfig()
	cfg.KubernetesNamespaces = "shop, basket"
	st, err := jobspec.Validate(kubeSpec(t, "shop"), cfg, loadsource.Env{})
	if err != nil {
		t.Fatal(err)
	}
	if st.MembershipSource != jobspec.MembershipKubernetes || st.Kubernetes.Namespace != "shop" ||
		st.Kubernetes.Service != "cart" || st.Kubernetes.Port != "http" || st.Kubernetes.AddressType != "IPv4" {
		t.Fatalf("settings = %+v", st)
	}

	for name, tc := range map[string]struct {
		spec *jobsv1.JobSpec
		want string
	}{
		"namespace not allowed": {kubeSpec(t, "kube-system"), `namespace "kube-system" is not one this server may watch`},
		"leased":                {withLeased(kubeSpec(t, "shop")), "cannot be used with consistency LEASED"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := jobspec.Validate(tc.spec, cfg, loadsource.Env{})
			if err == nil || !svcerr.IsInvalidArgument(err) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want InvalidArgument mentioning %q", err, tc.want)
			}
		})
	}

	// The allowlist is a write-time check: a stored spec keeps resolving
	// on a server that no longer allows its namespace (the assigner refuses
	// the watch instead), but LEASED is refused by Resolve too.
	if _, err := jobspec.Resolve(kubeSpec(t, "kube-system"), config.DefaultsRangerConfig()); err != nil {
		t.Fatalf("Resolve of a stored kubernetes spec: %v", err)
	}
	if _, err := jobspec.Resolve(withLeased(kubeSpec(t, "shop")), cfg); err == nil {
		t.Fatal("Resolve accepted kubernetes + LEASED")
	}
	// Wildcard allowlist.
	cfg.KubernetesNamespaces = "*"
	if _, err := jobspec.Validate(kubeSpec(t, "anything"), cfg, loadsource.Env{}); err != nil {
		t.Fatalf("wildcard: %v", err)
	}
}

func withLeased(spec *jobsv1.JobSpec) *jobsv1.JobSpec {
	spec.Consistency = sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	return spec
}

// min_tasks is off unless asked for, and then waits 30s unless told otherwise.
func TestResolveMinTasks(t *testing.T) {
	cfg := config.DefaultsRangerConfig()
	for _, tc := range []struct {
		spec    *jobsv1.JobSpec
		tasks   int
		timeout time.Duration
	}{
		{&jobsv1.JobSpec{}, 0, 0},
		{&jobsv1.JobSpec{MinTasks: 3}, 3, 30 * time.Second},
		{&jobsv1.JobSpec{MinTasks: 3, MinTasksTimeout: durationpb.New(10 * time.Minute)}, 3, 10 * time.Minute},
	} {
		st, err := jobspec.Resolve(tc.spec, cfg)
		if err != nil || st.MinTasks != tc.tasks || st.MinTasksTimeout != tc.timeout {
			t.Errorf("Resolve(%v) = %d, %s, %v; want %d, %s", tc.spec, st.MinTasks, st.MinTasksTimeout, err, tc.tasks, tc.timeout)
		}
	}
}
