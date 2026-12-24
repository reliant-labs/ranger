// Package jobspec resolves a job's effective settings: its JobSpec layered
// over the server-wide defaults in config.RangerConfig, validated. The jobs
// handler validates specs with it at write time, and the assigner and the
// tasks handler read every per-job knob through it, so the three can never
// disagree about a default.
package jobspec

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/lease"

	// The built-in balancers, so every spec check (and every package that
	// resolves specs: the jobs handler, the assigner) knows their names.
	_ "github.com/reliant-labs/ranger/pkg/balancer/uniform"
	_ "github.com/reliant-labs/ranger/pkg/balancer/weightedmove"
)

// The membership sources (internal/membership).
const (
	MembershipHeartbeat  = membership.Heartbeat
	MembershipKubernetes = membership.Kubernetes
)

// Fallbacks for a server config whose field is unset (zero), e.g. a config
// built in a test rather than loaded. Loaded configs carry the proto
// defaults, which match these.
const (
	fallbackRebalanceInterval = 60 * time.Second
	fallbackTaskTTL           = 15 * time.Second
	fallbackHeartbeat         = 5 * time.Second
	fallbackLeaseTTL          = 10 * time.Second

	// Fallbacks for the byte budgets, matching the proto defaults.
	fallbackMaxAssignmentBytes      = 32 << 20
	fallbackAssignmentsSendMaxBytes = 64 << 20
)

// Bounds on a job's knobs (and on the server defaults they override). They
// exist so a typo or a leaked admin key cannot turn a job into a hot loop,
// unbounded history or a week-long failover. A spec outside them is
// InvalidArgument.
const (
	// MinRebalanceInterval and MaxRebalanceInterval bound rebalance_interval.
	MinRebalanceInterval = time.Second
	MaxRebalanceInterval = 24 * time.Hour
	// MaxTaskTTL bounds task_ttl: a dead task keeps its ranges that long.
	MaxTaskTTL = time.Hour
	// DefaultMinTasksTimeout and MaxMinTasksTimeout bound how long a job's
	// first assignment waits for min_tasks.
	DefaultMinTasksTimeout = 30 * time.Second
	MaxMinTasksTimeout     = 10 * time.Minute
	// MaxHistoryLimit bounds history_limit (generations kept per job).
	MaxHistoryLimit = 10_000
	// MaxReplicasLimit bounds min_replicas and max_replicas.
	MaxReplicasLimit = 16
)

// Settings are one job's effective, validated settings.
type Settings struct {
	Balancer       string
	BalancerParams balancer.Params
	MinReplicas    int
	MaxReplicas    int
	// RebalanceInterval is how often load-driven rebalancing runs.
	RebalanceInterval time.Duration
	// TaskTTL is how long a task may be silent and stay in the job.
	TaskTTL time.Duration
	// HeartbeatInterval is what tasks are told: the server's interval,
	// clamped to a third of TaskTTL so a task always gets two tries in.
	HeartbeatInterval time.Duration
	MembershipSource  string
	// Kubernetes is a kubernetes job's membership parameters (zero for a
	// heartbeat job).
	Kubernetes       membership.KubernetesParams
	LoadSource       string
	LoadSourceParams loadsource.Params
	// HistoryLimit is how many generations to keep.
	HistoryLimit int
	// Leased is true for a CONSISTENCY_MODE_LEASED job.
	Leased bool
	// LeaseDuration is how long one heartbeat lets a task of a Leased job
	// serve (0 for an EVENTUAL job): the spec's lease_duration, by default
	// DefaultLeaseNum/DefaultLeaseDen of TaskTTL.
	LeaseDuration time.Duration
	// LeaseGap is LeaseDuration + lease.Slack: how long after a task's last
	// heartbeat every grant it holds has certainly ended. 0 for an EVENTUAL
	// job.
	LeaseGap time.Duration
	// MinTasks is how many eligible tasks the first assignment waits for (0:
	// none), for at most MinTasksTimeout.
	MinTasks        int
	MinTasksTimeout time.Duration
}

// Resolve layers spec over the server defaults in cfg. It checks what can be
// checked without building anything (bounds, durations, modes); Validate
// also builds the balancer and load source. Every error is InvalidArgument.
func Resolve(spec *jobsv1.JobSpec, cfg *config.RangerConfig) (Settings, error) {
	s := Settings{
		Balancer:          spec.GetBalancer(),
		BalancerParams:    balancer.Params(spec.GetBalancerParams().AsMap()),
		MembershipSource:  spec.GetMembershipSource(),
		LoadSource:        spec.GetLoadSource(),
		LoadSourceParams:  loadsource.Params(spec.GetLoadSourceParams().AsMap()),
		RebalanceInterval: orDefault(cfg.GetRebalanceInterval(), fallbackRebalanceInterval),
		TaskTTL:           orDefault(cfg.GetTaskTtl(), fallbackTaskTTL),
		HistoryLimit:      int(cfg.GetHistoryLimit()),
	}
	if s.Balancer == "" {
		s.Balancer = balancer.Default
	}
	if s.LoadSource == "" {
		s.LoadSource = loadsource.Default
	}
	if s.MembershipSource == "" {
		s.MembershipSource = MembershipHeartbeat
	}
	if s.HistoryLimit <= 0 {
		s.HistoryLimit = store.DefaultHistoryLimit
	}
	if spec.GetHistoryLimit() > 0 {
		s.HistoryLimit = int(spec.GetHistoryLimit())
	}

	var errs []error
	if d, set, err := duration(spec.GetRebalanceInterval(), "rebalance_interval"); err != nil {
		errs = append(errs, err)
	} else if set {
		s.RebalanceInterval = d
	}
	ttlSet := false
	if d, set, err := duration(spec.GetTaskTtl(), "task_ttl"); err != nil {
		errs = append(errs, err)
	} else if set {
		s.TaskTTL, ttlSet = d, true
	}

	// Only what the spec itself sets is bounded here; the server defaults
	// are CheckServer's.
	if d := spec.GetRebalanceInterval(); d != nil && (s.RebalanceInterval < MinRebalanceInterval || s.RebalanceInterval > MaxRebalanceInterval) {
		errs = append(errs, fmt.Errorf("rebalance_interval %s must be in [%s, %s]", s.RebalanceInterval, MinRebalanceInterval, MaxRebalanceInterval))
	}
	if ttlSet && s.TaskTTL > MaxTaskTTL {
		errs = append(errs, fmt.Errorf("task_ttl %s must be at most %s", s.TaskTTL, MaxTaskTTL))
	}
	if spec.GetHistoryLimit() > MaxHistoryLimit {
		errs = append(errs, fmt.Errorf("history_limit %d must be at most %d", spec.GetHistoryLimit(), MaxHistoryLimit))
	}

	hb := orDefault(cfg.GetHeartbeatInterval(), fallbackHeartbeat)
	// A LEASED spec must keep resolving whatever the server's defaults later
	// become (a failed Resolve fails every heartbeat of the job), so for it
	// this server-dependent check is a write-time one (Validate), and the
	// interval is clamped instead (resolveLease).
	if ttlSet && s.TaskTTL <= 2*hb && !leasedSpec(spec) {
		errs = append(errs, fmt.Errorf("task_ttl %s must exceed twice the server's heartbeat interval (%s)", s.TaskTTL, hb))
	}
	s.HeartbeatInterval = min(hb, s.TaskTTL/3)

	s.MinTasks = int(spec.GetMinTasks())
	if d, set, err := duration(spec.GetMinTasksTimeout(), "min_tasks_timeout"); err != nil {
		errs = append(errs, err)
	} else if set {
		s.MinTasksTimeout = d
		if s.MinTasks == 0 {
			errs = append(errs, errors.New("min_tasks_timeout needs min_tasks"))
		}
		if d > MaxMinTasksTimeout {
			errs = append(errs, fmt.Errorf("min_tasks_timeout %s must be at most %s", d, MaxMinTasksTimeout))
		}
	} else if s.MinTasks > 0 {
		s.MinTasksTimeout = DefaultMinTasksTimeout
	}

	s.MinReplicas, s.MaxReplicas = int(spec.GetMinReplicas()), int(spec.GetMaxReplicas())
	if s.MinReplicas == 0 {
		s.MinReplicas = 1
	}
	if s.MaxReplicas == 0 {
		s.MaxReplicas = s.MinReplicas
	}
	if s.MinReplicas > MaxReplicasLimit || s.MaxReplicas > MaxReplicasLimit {
		errs = append(errs, fmt.Errorf("min_replicas %d and max_replicas %d must be in [1, %d]", s.MinReplicas, s.MaxReplicas, MaxReplicasLimit))
	}
	if s.MinReplicas > s.MaxReplicas {
		errs = append(errs, fmt.Errorf("min_replicas %d exceeds max_replicas %d", s.MinReplicas, s.MaxReplicas))
	}

	errs = append(errs, s.resolveMembership(spec)...)
	switch spec.GetConsistency() {
	case sharedv1.ConsistencyMode_CONSISTENCY_MODE_UNSPECIFIED, sharedv1.ConsistencyMode_CONSISTENCY_MODE_EVENTUAL:
		if spec.GetLeaseDuration() != nil {
			errs = append(errs, errors.New("lease_duration applies only to consistency LEASED"))
		}
	case sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED:
		s.Leased = true
		errs = append(errs, s.resolveLease(spec)...)
	default:
		errs = append(errs, fmt.Errorf("unknown consistency mode %d", spec.GetConsistency()))
	}
	switch spec.GetHash() {
	case sharedv1.HashFunction_HASH_FUNCTION_UNSPECIFIED, sharedv1.HashFunction_HASH_FUNCTION_XXH64_63, sharedv1.HashFunction_HASH_FUNCTION_PREHASHED:
	default:
		errs = append(errs, fmt.Errorf("unknown hash function %d", spec.GetHash()))
	}

	if err := errors.Join(errs...); err != nil {
		return Settings{}, invalid(err)
	}
	return s, nil
}

// resolveMembership checks the membership source and what its parameters
// say on their own. Whether this server may watch a kubernetes job's
// namespace depends on its configuration, so that is Validate's (write-time)
// check: a stored spec keeps resolving whatever the allowlist later becomes,
// and the assigner refuses the watch instead (fail static).
func (s *Settings) resolveMembership(spec *jobsv1.JobSpec) []error {
	switch s.MembershipSource {
	case MembershipHeartbeat:
		// Parameters are refused at write time (Validate); v0.3 ignored
		// them, so a stored spec carrying some must keep resolving.
	case MembershipKubernetes:
		var errs []error
		p, err := membership.ParseKubernetes(spec.GetMembershipSourceParams().AsMap())
		if err != nil {
			errs = append(errs, err)
		}
		s.Kubernetes = p
		// Design Decision 4: a LEASED task's leases are granted and
		// renewed by its own heartbeats, and the safety argument rests on
		// them; Kubernetes membership says nothing about what a process may
		// still serve.
		if leasedSpec(spec) {
			errs = append(errs, errors.New(`membership_source "kubernetes" cannot be used with consistency LEASED: a LEASED task's leases are granted and renewed by its own heartbeats (docs/design/kubernetes-membership.md)`))
		}
		return errs
	default:
		return []error{fmt.Errorf("membership_source %q is not supported (known: %q)", s.MembershipSource, membership.Known)}
	}
	return nil
}

// DefaultLeaseNum / DefaultLeaseDen is the default lease_duration as a
// fraction of task_ttl (2/3: 10s of the default 15s TTL).
const (
	DefaultLeaseNum = 2
	DefaultLeaseDen = 3
)

// MinLeaseDuration bounds lease_duration from below: with heartbeats every
// half lease, shorter would hammer the database.
const MinLeaseDuration = time.Second

func leasedSpec(spec *jobsv1.JobSpec) bool {
	return spec.GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
}

// resolveLease sets s.LeaseDuration for a LEASED spec and checks what
// depends on the spec alone: at least MinLeaseDuration, and at most task_ttl
// - lease.Slack, so a task that missed its TTL has already lost its lease.
// The heartbeat interval tasks are told is clamped to half the lease, so a
// later change of the server's heartbeat_interval can never make a stored
// LEASED spec stop resolving (design fix 16); "two renewals per lease"
// against the server defaults of the day is Validate's write-time check.
// Call it after TaskTTL and HeartbeatInterval are resolved.
func (s *Settings) resolveLease(spec *jobsv1.JobSpec) []error {
	d, set, err := duration(spec.GetLeaseDuration(), "lease_duration")
	if err != nil {
		return []error{err}
	}
	if !set {
		d = s.TaskTTL * DefaultLeaseNum / DefaultLeaseDen
	}
	s.LeaseDuration, s.LeaseGap = d, lease.Gap(d)
	s.HeartbeatInterval = min(s.HeartbeatInterval, d/2)
	var errs []error
	if d < MinLeaseDuration {
		errs = append(errs, fmt.Errorf("lease_duration %s must be at least %s", d, MinLeaseDuration))
	}
	if d+lease.Slack > s.TaskTTL {
		errs = append(errs, fmt.Errorf("lease_duration %s must be at most task_ttl %s minus %s, so a task past its TTL has lost its lease", d, s.TaskTTL, lease.Slack))
	}
	return errs
}

// Validate is Resolve plus building the job's balancer and load source with
// their parameters, so an unknown name or a typo'd parameter is refused when
// the spec is written rather than when the assigner first runs it. env is
// the server's load-source environment.
func Validate(spec *jobsv1.JobSpec, cfg *config.RangerConfig, env loadsource.Env) (Settings, error) {
	s, err := Resolve(spec, cfg)
	if err != nil {
		return Settings{}, err
	}
	if s.Leased {
		// Write-time only (see resolveLease): two renewals per lease at the
		// heartbeat interval the server would tell tasks today.
		hb := min(orDefault(cfg.GetHeartbeatInterval(), fallbackHeartbeat), s.TaskTTL/3)
		if s.LeaseDuration < 2*hb {
			return Settings{}, invalid(fmt.Errorf("lease_duration %s must be at least twice the heartbeat interval tasks are told (%s), so every lease gets two renewals", s.LeaseDuration, hb))
		}
		if s.TaskTTL <= 2*orDefault(cfg.GetHeartbeatInterval(), fallbackHeartbeat) && spec.GetTaskTtl() != nil {
			return Settings{}, invalid(fmt.Errorf("task_ttl %s must exceed twice the server's heartbeat interval (%s)", s.TaskTTL, orDefault(cfg.GetHeartbeatInterval(), fallbackHeartbeat)))
		}
	}
	if s.MembershipSource == MembershipHeartbeat && len(spec.GetMembershipSourceParams().GetFields()) > 0 {
		return Settings{}, invalid(fmt.Errorf("membership_source %q takes no membership_source_params", MembershipHeartbeat))
	}
	if s.MembershipSource == MembershipKubernetes {
		allow, err := membership.ParseAllowlist(cfg.GetKubernetesNamespaces())
		switch {
		case err != nil:
			return Settings{}, invalid(err)
		case !allow.Enabled():
			return Settings{}, invalid(errors.New(`membership_source "kubernetes": this server has no Kubernetes membership configured (ranger.kubernetes_namespaces is empty)`))
		case !allow.Allows(s.Kubernetes.Namespace):
			return Settings{}, invalid(fmt.Errorf(`membership_source "kubernetes": namespace %q is not one this server may watch (ranger.kubernetes_namespaces)`, s.Kubernetes.Namespace))
		}
	}
	if _, err := balancer.New(s.Balancer, s.BalancerParams); err != nil {
		return Settings{}, invalid(err)
	}
	src, err := loadsource.New(s.LoadSource, s.LoadSourceParams, env)
	if err != nil {
		return Settings{}, invalid(err)
	}
	// A load source that may block as long as half the lease can starve the
	// leader's renewal; the assigner also bounds it, but a spec that asks for
	// it is a mistake worth refusing when written.
	lease := orDefault(cfg.GetLeaseTtl(), fallbackLeaseTTL)
	if to, ok := src.(loadsource.Timeouter); ok && to.Timeout() >= lease/2 {
		return Settings{}, invalid(fmt.Errorf("load source %q timeout %s must be less than half the server's lease_ttl (%s): a slow source would starve lease renewal", s.LoadSource, to.Timeout(), lease))
	}
	return s, nil
}

// CheckServer validates the server-wide defaults themselves: every duration
// knob positive and the default task TTL more than twice the heartbeat
// interval. The assigner refuses to start on a config that fails it.
func CheckServer(cfg *config.RangerConfig) error {
	var errs []error
	for _, d := range []struct {
		name string
		v    *durationpb.Duration
	}{
		{"rebalance_interval", cfg.GetRebalanceInterval()},
		{"task_ttl", cfg.GetTaskTtl()},
		{"heartbeat_interval", cfg.GetHeartbeatInterval()},
		{"lease_ttl", cfg.GetLeaseTtl()},
		{"sweep_interval", cfg.GetSweepInterval()},
		{"load_report_max_age", cfg.GetLoadReportMaxAge()},
		{"membership_poll_interval", cfg.GetMembershipPollInterval()},
		{"task_gc_after", cfg.GetTaskGcAfter()},
		{"distributor_poll_interval", cfg.GetDistributorPollInterval()},
		{"distributor_evict_after", cfg.GetDistributorEvictAfter()},
		{"watch_keepalive_interval", cfg.GetWatchKeepaliveInterval()},
		{"min_membership_publish_interval", cfg.GetMinMembershipPublishInterval()},
	} {
		if d.v != nil && d.v.AsDuration() <= 0 {
			errs = append(errs, fmt.Errorf("ranger.%s must be positive, got %s", d.name, d.v.AsDuration()))
		}
	}
	ttl := orDefault(cfg.GetTaskTtl(), fallbackTaskTTL)
	hb := orDefault(cfg.GetHeartbeatInterval(), fallbackHeartbeat)
	if ttl <= 2*hb {
		errs = append(errs, fmt.Errorf("ranger.task_ttl %s must exceed twice ranger.heartbeat_interval %s", ttl, hb))
	}
	errs = append(errs, checkServerBounds(cfg)...)
	return errors.Join(errs...)
}

// checkServerBounds holds CheckServer's range and consistency checks: the
// same ceilings jobs are held to, and the byte budgets' ordering.
func checkServerBounds(cfg *config.RangerConfig) []error {
	var errs []error
	if d := cfg.GetRebalanceInterval(); d != nil && d.AsDuration() > 0 && (d.AsDuration() < MinRebalanceInterval || d.AsDuration() > MaxRebalanceInterval) {
		errs = append(errs, fmt.Errorf("ranger.rebalance_interval %s must be in [%s, %s]", d.AsDuration(), MinRebalanceInterval, MaxRebalanceInterval))
	}
	if ttl := orDefault(cfg.GetTaskTtl(), fallbackTaskTTL); ttl > MaxTaskTTL {
		errs = append(errs, fmt.Errorf("ranger.task_ttl %s must be at most %s", ttl, MaxTaskTTL))
	}
	if n := cfg.GetHistoryLimit(); n > MaxHistoryLimit {
		errs = append(errs, fmt.Errorf("ranger.history_limit %d must be at most %d", n, MaxHistoryLimit))
	}
	if cfg.GetMaxWatchesPerPrincipal() < 0 {
		errs = append(errs, fmt.Errorf("ranger.max_watches_per_principal must be >= 0 (0 = default), got %d", cfg.GetMaxWatchesPerPrincipal()))
	}
	if cfg.GetMaxAssignmentBytes() < 0 || cfg.GetAssignmentsSendMaxBytes() < 0 {
		errs = append(errs, errors.New("ranger.max_assignment_bytes and ranger.assignments_send_max_bytes must be >= 0 (0 = default)"))
	} else {
		budget, send := int64(cfg.GetMaxAssignmentBytes()), int64(cfg.GetAssignmentsSendMaxBytes())
		if budget == 0 {
			budget = fallbackMaxAssignmentBytes
		}
		if send == 0 {
			send = fallbackAssignmentsSendMaxBytes
		}
		if budget >= send {
			errs = append(errs, fmt.Errorf("ranger.max_assignment_bytes (%d) must be less than ranger.assignments_send_max_bytes (%d): a published assignment must fit the send cap", budget, send))
		}
	}
	// A prometheus job that sets no timeout uses the source's default; the
	// lease must be long enough for jobspec.Validate to accept it.
	if cfg.GetPrometheusUrl() != "" {
		if lease := orDefault(cfg.GetLeaseTtl(), fallbackLeaseTTL); lease <= 2*loadsource.DefaultPrometheusTimeout {
			errs = append(errs, fmt.Errorf("ranger.lease_ttl %s must exceed twice the prometheus load source's default timeout (%s) when ranger.prometheus_url is set", lease, loadsource.DefaultPrometheusTimeout))
		}
	}
	return errs
}

// duration reads an optional positive spec duration.
func duration(d *durationpb.Duration, name string) (time.Duration, bool, error) {
	if d == nil {
		return 0, false, nil
	}
	if err := d.CheckValid(); err != nil {
		return 0, false, fmt.Errorf("%s: %w", name, err)
	}
	v := d.AsDuration()
	if v <= 0 {
		return 0, false, fmt.Errorf("%s must be positive, got %s", name, v)
	}
	return v, true, nil
}

func orDefault(d *durationpb.Duration, def time.Duration) time.Duration {
	if d == nil || d.AsDuration() <= 0 {
		return def
	}
	return d.AsDuration()
}

func invalid(err error) error {
	return svcerr.WithCause(svcerr.InvalidArgument("invalid job spec: "+err.Error()), err)
}
