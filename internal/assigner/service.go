// Package assigner is Ranger's Assigner (Slicer §4.1): it decides every
// job's assignment and publishes it, one generation at a time.
//
// Every control-plane replica runs one. Leadership is per job: each sweep
// interval a replica lists the jobs and tries to take the lease of each job
// nobody holds (store.AcquireLease); for every job it leads it runs one
// goroutine (a runner) that renews the lease every third of its TTL and
// drives the job until the lease is lost, the job is deleted or the process
// stops. On shutdown each runner releases its lease, so another replica takes
// the job over at its next sweep instead of after the TTL. Writes are fenced
// on the lease epoch, so a deposed leader can never publish.
//
// A runner reacts to three triggers (see runner):
//
//   - membership: a task joined, restarted, changed, drained, deregistered
//     or went silent past task_ttl — the ranges of departed tasks move at
//     once (balancer MembershipOnly), and a joiner triggers a full balance;
//   - every rebalance_interval: a full, load-driven balance;
//   - RequestRebalance: a full balance now.
//
// A kubernetes job (membership_source "kubernetes") is the same loop with
// one more step in front: the leader reads the members of the job's Service
// from a shared EndpointSlice informer and mirrors them into the job's task
// rows (kubernetes.go), so everything after reads rows as for heartbeats.
// Informer events wake the runner like a heartbeat NOTIFY does.
//
// Membership changes are DETECTED by notification, not by polling: the tasks
// handler (on whichever replica the heartbeat landed) calls store.NotifyJob
// when a heartbeat changed membership or a task deregistered, and every
// replica LISTENs (store.ListenJobEvents). A task falling silent produces no
// event, so after each check the runner arms a timer for the moment the
// first live task would cross task_ttl. A slow backstop poll
// (membership_poll_interval) bounds the damage of a lost notification. That
// gives millisecond reaction at a cost of one query per event, where polling
// ListTasks every second would cost one query per led job per second
// forever, and still be up to a second late.
package assigner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
)

// Defaults for a RangerConfig whose field is unset.
const (
	defaultLeaseTTL        = 10 * time.Second
	defaultSweepInterval   = 2 * time.Second
	defaultMembershipPoll  = 5 * time.Second
	defaultTaskGCAfter     = time.Hour
	defaultLoadReportAge   = 5 * time.Minute
	releaseTimeout         = 5 * time.Second
	membershipDebounce     = 200 * time.Millisecond
	taskGCMinTTLMultiplier = 10
)

// Deps holds dependencies for the assigner package.
type Deps struct {
	Logger *slog.Logger
	// Config is the server-wide control-plane config (nil: defaults).
	Config *config.RangerConfig
	// Store is the control plane's state.
	Store Store
	// HTTPClient carries the prometheus load source's queries.
	//
	// forge:optional-dep
	HTTPClient *http.Client
	// Kubernetes is the kubernetes membership source; nil when this
	// replica has none configured (ranger.kubernetes_namespaces empty), in
	// which case kubernetes jobs it leads keep their assignment and say why.
	//
	// forge:optional-dep
	Kubernetes KubernetesMembership
}

//forge:contract
type service struct {
	deps   Deps
	holder string
	knobs  knobs
	env    loadsource.Env
	now    func() time.Time
	// forgetJob drops a job's per-job gauges when this replica stops leading
	// it (metrics.ForgetJob; a field so tests can observe the call).
	forgetJob func(job string)

	mu      sync.Mutex
	runners map[string]*runner
	// leasedElsewhere holds the jobs the last sweep saw under a live lease
	// that is not ours: events for them need no sweep. A job absent from it
	// (new, or a candidate) does.
	leasedElsewhere map[string]bool
	wg              sync.WaitGroup
	poke            chan struct{} // asks the sweep loop for an early sweep
	// incapable holds the jobs this replica cannot lead (cannotLead), with
	// the reason last logged, so each is logged once per change.
	incapable map[string]string
	// losses holds, per job, when this replica recently lost its lease
	// (noteLeaseLoss), to tell flapping leadership; bounded per job and
	// pruned by sweep.
	lossMu sync.Mutex
	losses map[string][]time.Time
	// flapWarned is when each job's flapping was last logged.
	flapWarned map[string]time.Time
	// resumable holds, per job, the quarantine of this replica's last runner
	// of it that lost its lease (guarded by mu); see resumeQuarantine.
	resumable map[string]resumeState
}

// resumeState is what a runner that lost its lease leaves for the next
// runner of its job on this replica.
type resumeState struct {
	epoch           uint64
	quarantineFrom  time.Time
	quarantineCause string
	// highWater is the highest generation the runner knew exists, and
	// prevGeneration/prevPublishID the latest it held (checkResume).
	highWater      uint64
	prevGeneration uint64
	prevPublishID  string
	// awaitSince is when its wait for min_tasks began (zero: it had not).
	awaitSince time.Time
}

// knobs are the resolved server-wide timings.
type knobs struct {
	leaseTTL       time.Duration
	renewEvery     time.Duration
	sweepEvery     time.Duration
	membershipPoll time.Duration
	taskGCAfter    time.Duration
}

// New creates the assigner. It does nothing until Run. A server config that
// fails jobspec.CheckServer is refused.
//
// forge:constructor
func New(deps Deps) (Service, error) {
	if deps.Store == nil {
		return nil, errors.New("assigner: Deps.Store is required")
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if err := jobspec.CheckServer(deps.Config); err != nil {
		return nil, fmt.Errorf("assigner: %w", err)
	}
	cfg := deps.Config
	k := knobs{
		leaseTTL:       positive(cfg.GetLeaseTtl().AsDuration(), defaultLeaseTTL),
		sweepEvery:     positive(cfg.GetSweepInterval().AsDuration(), defaultSweepInterval),
		membershipPoll: positive(cfg.GetMembershipPollInterval().AsDuration(), defaultMembershipPoll),
		taskGCAfter:    positive(cfg.GetTaskGcAfter().AsDuration(), defaultTaskGCAfter),
	}
	k.renewEvery = k.leaseTTL / 3
	holder, err := holderID(cfg.GetReplicaId())
	if err != nil {
		return nil, err
	}
	return &service{
		deps:   deps,
		holder: holder,
		knobs:  k,
		env: loadsource.Env{
			Store:         deps.Store,
			HTTPClient:    deps.HTTPClient,
			PrometheusURL: cfg.GetPrometheusUrl(),
			MaxReportAge:  positive(cfg.GetLoadReportMaxAge().AsDuration(), defaultLoadReportAge),

			PrometheusAllowedHosts: cfg.GetPrometheusAllowedHosts(),
		},
		now:             time.Now,
		forgetJob:       metrics.ForgetJob,
		runners:         map[string]*runner{},
		leasedElsewhere: map[string]bool{},
		poke:            make(chan struct{}, 1),
		incapable:       map[string]string{},
		losses:          map[string][]time.Time{},
		flapWarned:      map[string]time.Time{},
		resumable:       map[string]resumeState{},
	}, nil
}

// Run drives every job this replica can lead until ctx is done, then stops
// every runner and releases their leases so other replicas take the jobs
// over at once. It returns nil on shutdown.
//
// forge:no-observe
func (s *service) Run(ctx context.Context) error {
	s.deps.Logger.InfoContext(ctx, "assigner started", "holder", s.holder, "lease_ttl", s.knobs.leaseTTL, "sweep_interval", s.knobs.sweepEvery)

	listenDone := make(chan struct{})
	go func() {
		defer close(listenDone)
		err := s.deps.Store.ListenJobEvents(ctx, s.dispatch)
		if err != nil && ctx.Err() == nil {
			s.deps.Logger.ErrorContext(ctx, "assigner: job event listener stopped", "error", err)
		}
	}()

	ticker := time.NewTicker(s.knobs.sweepEvery)
	defer ticker.Stop()
	s.sweep(ctx)
	for {
		select {
		case <-ctx.Done():
			<-listenDone
			s.wg.Wait() // runners release their leases as they exit
			s.deps.Logger.InfoContext(context.WithoutCancel(ctx), "assigner stopped", "holder", s.holder)
			return nil
		case <-ticker.C:
			s.sweep(ctx)
		case <-s.poke:
			s.sweep(ctx)
		}
	}
}

// Holder is the identity this replica takes leases under.
func (s *service) Holder() string { return s.holder }

// LedJobs returns the ids of the jobs this replica currently leads.
func (s *service) LedJobs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.runners))
	for id := range s.runners {
		out = append(out, id)
	}
	return out
}

// dispatch routes a job event to the job's runner. It runs on the listener
// goroutine and never blocks.
func (s *service) dispatch(jobID string, ev store.JobEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if jobID == "" {
		// The listener (re)connected: events may have been lost meanwhile.
		for _, r := range s.runners {
			r.signal(store.JobEventMembership)
		}
		return
	}
	if r, ok := s.runners[jobID]; ok {
		r.signal(ev)
		return
	}
	// A job nobody here leads: maybe new or unled. Sweep early so a fresh
	// job's first heartbeat does not wait out the sweep interval. A job the
	// last sweep saw under another replica's live lease needs nothing: its
	// leader handles the event, and an expiry shows up on the next sweep.
	if s.leasedElsewhere[jobID] {
		return
	}
	select {
	case s.poke <- struct{}{}:
	default:
	}
}

// sweep starts a runner for every job whose lease this replica can take and
// stops runners of jobs that no longer exist. Which jobs are takeable is one
// read (LeaseCandidates); AcquireLease, which locks the lease row even when
// it loses, is attempted only for those, so jobs led elsewhere cost nothing.
func (s *service) sweep(ctx context.Context) {
	jobs, err := s.deps.Store.ListJobs(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.WarnContext(ctx, "assigner: list jobs failed", "error", err)
		}
		return
	}
	// When the candidate read fails, every job is attempted, as before the
	// read existed: worse for the database, never worse for failover.
	candidates, cerr := s.deps.Store.LeaseCandidates(ctx, s.holder)
	if cerr != nil && ctx.Err() == nil {
		s.deps.Logger.WarnContext(ctx, "assigner: list lease candidates failed; trying every job", "error", cerr)
	}
	canTake := make(map[string]bool, len(candidates))
	for _, id := range candidates {
		canTake[id] = true
	}
	seen := make(map[string]bool, len(jobs))
	elsewhere := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		seen[job.ID] = true
		s.mu.Lock()
		r, led := s.runners[job.ID]
		s.mu.Unlock()
		why := s.cannotLead(job)
		s.noteCapability(ctx, job, why, led)
		if led {
			r.setJob(job)
			if why != "" {
				r.cancel() // the runner releases the lease as it stops
			}
			continue
		}
		if why != "" {
			elsewhere[job.ID] = true // its events need no sweep here
			continue
		}
		if cerr == nil && !canTake[job.ID] {
			elsewhere[job.ID] = true
			continue
		}
		acquiredAt := s.now()
		lease, acquired, err := s.deps.Store.AcquireLease(ctx, job.ID, s.holder, s.knobs.leaseTTL)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, store.ErrNotFound) {
				s.deps.Logger.WarnContext(ctx, "assigner: acquire lease failed", "job_id", job.ID, "error", err)
			}
			continue
		}
		if acquired {
			s.start(ctx, job, lease, acquiredAt)
		} else {
			elsewhere[job.ID] = true // lost the race: someone holds it now
		}
	}
	s.mu.Lock()
	for id := range s.incapable {
		if !seen[id] {
			delete(s.incapable, id)
		}
	}
	s.leasedElsewhere = elsewhere
	for id := range s.resumable {
		if !seen[id] {
			delete(s.resumable, id)
		}
	}
	var gone []*runner
	for id, r := range s.runners {
		if !seen[id] {
			gone = append(gone, r)
		}
	}
	s.mu.Unlock()
	s.forgetLosses(seen)
	for _, r := range gone {
		s.deps.Logger.InfoContext(ctx, "assigner: job deleted; stopping", "job_id", r.jobID)
		r.cancel()
	}
}

// cannotLead says why this replica cannot drive job ("" when it can): a
// kubernetes job whose Service it may not watch — no Kubernetes source
// configured, or a namespace outside its ranger.kubernetes_namespaces
// (replicas can disagree during a config rollout). Such a replica neither
// takes nor keeps the job's lease, so a capable replica leads instead of an
// incapable one freezing the job (design Decision 2).
func (s *service) cannotLead(job store.Job) string {
	st, err := jobspec.Resolve(job.Spec, s.deps.Config)
	if err != nil || st.MembershipSource != jobspec.MembershipKubernetes {
		return ""
	}
	switch {
	case s.deps.Kubernetes == nil:
		return "this replica has no Kubernetes membership configured (ranger.kubernetes_namespaces is empty)"
	case !s.deps.Kubernetes.Allows(st.Kubernetes.Namespace):
		return fmt.Sprintf("namespace %q is not in this replica's ranger.kubernetes_namespaces", st.Kubernetes.Namespace)
	}
	return ""
}

// noteCapability logs a change in whether this replica can lead job.
func (s *service) noteCapability(ctx context.Context, job store.Job, why string, led bool) {
	s.mu.Lock()
	prev, known := s.incapable[job.ID]
	if why == "" {
		delete(s.incapable, job.ID)
	} else {
		s.incapable[job.ID] = why
	}
	s.mu.Unlock()
	switch {
	case why != "" && prev != why:
		msg := "assigner: not leading a kubernetes job this replica cannot watch; another replica may"
		if led {
			msg = "assigner: stepping down from a kubernetes job this replica cannot watch; another replica may lead it"
		}
		s.deps.Logger.WarnContext(ctx, msg, "job_id", job.ID, "job", job.Namespace+"/"+job.Name, "reason", why)
	case why == "" && known:
		s.deps.Logger.InfoContext(ctx, "assigner: this replica can lead the kubernetes job again", "job_id", job.ID)
	}
}

// start runs a runner for a job whose lease was just acquired, by a call
// that started at acquiredAt.
func (s *service) start(ctx context.Context, job store.Job, lease store.Lease, acquiredAt time.Time) {
	rctx, cancel := context.WithCancel(ctx)
	r := newRunner(s, job, lease, acquiredAt, cancel)
	s.mu.Lock()
	s.runners[job.ID] = r
	prior, resumed := s.resumable[job.ID]
	delete(s.resumable, job.ID)
	s.mu.Unlock()
	if resumed {
		r.resumeQuarantine(prior, lease)
	}
	metrics.AddJobsLed(ctx, 1)
	metrics.RecordLeading(ctx, r.label, r.leadSince)
	s.deps.Logger.InfoContext(ctx, "assigner: leading job", "job_id", job.ID, "job", r.label, "holder", s.holder, "epoch", lease.Epoch)

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		reason := r.run(rctx)
		cancel()
		if reason != stopLeaseLost {
			// Graceful handoff: expire the lease now so another replica
			// takes the job at its next sweep rather than after the TTL.
			relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
			if _, err := s.deps.Store.ReleaseLease(relCtx, r.currentLease()); err != nil {
				s.deps.Logger.WarnContext(relCtx, "assigner: release lease failed", "job_id", job.ID, "error", err)
			}
			relCancel()
		}
		s.mu.Lock()
		delete(s.runners, job.ID)
		if reason == stopLeaseLost {
			s.resumable[job.ID] = resumeStateOf(r)
		}
		s.mu.Unlock()
		s.forgetJob(r.label)
		metrics.AddJobsLed(context.WithoutCancel(ctx), -1)
		s.deps.Logger.InfoContext(context.WithoutCancel(ctx), "assigner: stopped leading job", "job_id", job.ID, "job", r.label, "reason", string(reason))
	}()
}

// holderID is this process's lease identity: the replica name (hostname when
// unset) plus a random suffix, so two processes never share one.
func holderID(replica string) (string, error) {
	if replica == "" {
		h, err := os.Hostname()
		if err != nil || h == "" {
			h = "ranger"
		}
		replica = h
	}
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("assigner: random holder suffix: %w", err)
	}
	return replica + "-" + hex.EncodeToString(b[:]), nil
}

func positive(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}
