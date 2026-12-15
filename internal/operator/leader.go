package operator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/utils/clock"

	"github.com/reliant-labs/ranger/internal/metrics"
)

// Leader-election timings: client-go's defaults (design Decision 7). A
// follower takes over at most LeaseDuration after the leader's last renewal
// (RetryPeriod later at worst); a leader that cannot renew within
// RenewDeadline stops, which is shorter than LeaseDuration so it has stopped
// before anyone else can have taken over.
const (
	DefaultLeaseDuration = 15 * time.Second
	DefaultRenewDeadline = 10 * time.Second
	DefaultRetryPeriod   = 2 * time.Second

	// releaseTimeout bounds the Lease write that hands leadership over on
	// shutdown: a slow API server must not hold the process past Kubernetes'
	// termination grace period.
	releaseTimeout = 5 * time.Second
)

var leaseGVR = schema.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}

// ErrLeadershipLost is returned by Elector.Run when the Lease could not be
// renewed in time or another replica holds it. The process should exit:
// Kubernetes restarts it, as a follower.
var ErrLeadershipLost = errors.New("operator: lost the leader-election lease")

// errHeldByOther reports a Lease held by another replica and fresh as observed
// locally.
type errHeldByOther struct{ holder string }

func (e errHeldByOther) Error() string { return "lease held by " + e.holder }

// ElectorConfig configures an Elector. Zero timings take the defaults.
type ElectorConfig struct {
	Client    dynamic.Interface
	Namespace string
	Name      string
	// Identity names this replica in the Lease; it must be unique per
	// replica (the pod name).
	Identity string

	LeaseDuration time.Duration
	RenewDeadline time.Duration
	RetryPeriod   time.Duration

	Clock  clock.Clock
	Logger *slog.Logger
}

// Elector holds a coordination.k8s.io/v1 Lease over the dynamic client.
//
// It is client-go's tools/leaderelection algorithm without that package,
// whose lock types import the typed Clientset and with it every built-in API
// group (design Decision 8): read the Lease; take it when it is absent, held
// by us, released, or has not changed for its leaseDurationSeconds as
// observed on the local clock; renew with an Update conditional on the
// resourceVersion we read. Expiry is measured by when this process last saw
// the record change, never by the renewTime the holder wrote, so clock skew
// between nodes cannot make two replicas both believe the Lease is theirs.
//
// Correctness of the operator never depends on the Lease (every Ranger and
// Secret write is idempotent or conditional); it exists to avoid duplicate
// work.
type Elector struct {
	cfg ElectorConfig
	log *slog.Logger

	// The record last seen on the Lease and when this process first saw it
	// in that state. Touched only by the goroutine running acquire or renew,
	// which are never concurrent.
	observed   leaseRecord
	observedAt time.Time
	seen       bool
}

// leaseRecord is the part of a Lease whose change shows the holder is alive.
type leaseRecord struct {
	holder      string
	renewTime   string
	acquireTime string
	transitions int64
}

// NewElector validates cfg and builds an Elector.
func NewElector(cfg ElectorConfig) (*Elector, error) {
	if cfg.Client == nil {
		return nil, errors.New("operator: leader election needs a Kubernetes client")
	}
	if cfg.Namespace == "" || cfg.Name == "" || cfg.Identity == "" {
		return nil, errors.New("operator: leader election needs a lease namespace, name and identity")
	}
	if cfg.LeaseDuration == 0 {
		cfg.LeaseDuration = DefaultLeaseDuration
	}
	if cfg.RenewDeadline == 0 {
		cfg.RenewDeadline = DefaultRenewDeadline
	}
	if cfg.RetryPeriod == 0 {
		cfg.RetryPeriod = DefaultRetryPeriod
	}
	if cfg.RetryPeriod <= 0 || cfg.RenewDeadline <= cfg.RetryPeriod || cfg.LeaseDuration <= cfg.RenewDeadline {
		return nil, fmt.Errorf("operator: leader election needs lease duration (%s) > renew deadline (%s) > retry period (%s) > 0",
			cfg.LeaseDuration, cfg.RenewDeadline, cfg.RetryPeriod)
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Elector{
		cfg: cfg,
		log: log.With("lease", cfg.Namespace+"/"+cfg.Name, "identity", cfg.Identity),
	}, nil
}

// Run blocks until the Lease is acquired, then calls lead with a context that
// is cancelled when leadership ends, and keeps renewing the Lease meanwhile.
//
// Run returns nil when ctx is cancelled or lead returns nil, lead's error when
// it fails, and ErrLeadershipLost when the Lease was lost. In every case lead
// has returned before Run does, so no work outlives the leadership; and on a
// graceful end the Lease is released (holderIdentity cleared), so a follower
// takes over after one retry period instead of a full lease duration.
func (e *Elector) Run(ctx context.Context, lead func(ctx context.Context) error) error {
	if !e.acquire(ctx) {
		return nil
	}
	e.log.InfoContext(ctx, "acquired the leader-election lease")
	metrics.AddOperatorLeader(ctx, 1)
	defer metrics.AddOperatorLeader(context.WithoutCancel(ctx), -1)

	leadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	leadDone := make(chan error, 1)
	go func() { leadDone <- lead(leadCtx) }()
	renewDone := make(chan error, 1)
	go func() { renewDone <- e.renew(leadCtx) }()

	var result error
	lost := false
	select {
	case result = <-leadDone:
		cancel()
		<-renewDone
	case err := <-renewDone:
		cancel()
		leadErr := <-leadDone
		if errors.Is(err, ErrLeadershipLost) {
			lost = true
			result = err
			e.log.WarnContext(ctx, "lost the leader-election lease; stopping", "lead_error", leadErr)
		} else {
			result = leadErr
		}
	}
	if ctx.Err() != nil && errors.Is(result, context.Canceled) {
		result = nil
	}
	if !lost {
		e.release(ctx)
	}
	return result
}

// acquire polls until the Lease is ours or ctx ends, reporting which.
func (e *Elector) acquire(ctx context.Context) bool {
	for {
		actx, cancel := context.WithTimeout(ctx, e.cfg.RenewDeadline)
		err := e.tryAcquireOrRenew(actx)
		cancel()
		if err == nil {
			return true
		}
		var held errHeldByOther
		if errors.As(err, &held) {
			e.log.DebugContext(ctx, "standing by", "holder", held.holder)
		} else if ctx.Err() == nil {
			e.log.WarnContext(ctx, "could not take the leader-election lease", "error", err)
		}
		if !e.sleep(ctx, e.cfg.RetryPeriod) {
			return false
		}
	}
}

// renew keeps the Lease until ctx ends (nil) or it cannot: another replica
// holds it, or no renewal succeeded within RenewDeadline of the last one
// (ErrLeadershipLost).
//
// The deadline is anchored to the last SUCCESSFUL renewal, and every attempt,
// a hung request included, is cut off at it. A deadline restarted after each
// retry sleep, or a fresh timeout per attempt, would let a leader whose API
// server stopped answering keep reconciling for up to retry period + renew
// deadline after its last renewal; a follower that observed the Lease
// unchanged for the lease duration may take over by then, so two replicas
// would reconcile at once. With the anchor, the old leader has stopped
// RenewDeadline after its last renewal, LeaseDuration-RenewDeadline before a
// follower may act (design M2c).
func (e *Elector) renew(ctx context.Context) error {
	lastRenew := e.cfg.Clock.Now()
	for {
		wait := e.cfg.RetryPeriod
		if remaining := lastRenew.Add(e.cfg.RenewDeadline).Sub(e.cfg.Clock.Now()); remaining < wait {
			wait = remaining
		}
		if wait > 0 && !e.sleep(ctx, wait) {
			return nil
		}
		attemptStart := e.cfg.Clock.Now()
		deadline := lastRenew.Add(e.cfg.RenewDeadline)
		if !attemptStart.Before(deadline) {
			e.log.WarnContext(ctx, "could not renew the leader-election lease within the renew deadline", "renew_deadline", e.cfg.RenewDeadline)
			return ErrLeadershipLost
		}
		actx, cancel := context.WithTimeout(ctx, deadline.Sub(attemptStart))
		err := e.tryAcquireOrRenew(actx)
		cancel()
		if err == nil {
			lastRenew = attemptStart
			continue
		}
		if ctx.Err() != nil {
			return nil
		}
		var held errHeldByOther
		if errors.As(err, &held) {
			e.log.WarnContext(ctx, "another replica took the leader-election lease", "holder", held.holder)
			return ErrLeadershipLost
		}
		e.log.WarnContext(ctx, "could not renew the leader-election lease", "error", err)
	}
}

// sleep waits d on the elector's clock and reports false when ctx ended first.
func (e *Elector) sleep(ctx context.Context, d time.Duration) bool {
	t := e.cfg.Clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C():
		return true
	}
}

func (e *Elector) leases() dynamic.ResourceInterface {
	return e.cfg.Client.Resource(leaseGVR).Namespace(e.cfg.Namespace)
}

func formatMicro(t time.Time) string { return t.UTC().Format(metav1.RFC3339Micro) }

// nestedInt reads an integer field however the object was decoded.
func nestedInt(u *unstructured.Unstructured, fields ...string) int64 {
	v, _, _ := unstructured.NestedFieldNoCopy(u.Object, fields...)
	switch n := v.(type) {
	case int64:
		return n
	case int32:
		return int64(n)
	case int:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

func recordOf(u *unstructured.Unstructured) leaseRecord {
	holder, _, _ := unstructured.NestedString(u.Object, "spec", "holderIdentity")
	renew, _, _ := unstructured.NestedString(u.Object, "spec", "renewTime")
	acquire, _, _ := unstructured.NestedString(u.Object, "spec", "acquireTime")
	return leaseRecord{holder: holder, renewTime: renew, acquireTime: acquire, transitions: nestedInt(u, "spec", "leaseTransitions")}
}

// tryAcquireOrRenew makes one attempt to hold the Lease: nil when it is ours
// afterwards, errHeldByOther when another replica holds it and it has changed
// within its duration (as observed locally), another error when the API
// failed or our conditional write lost a race. The caller bounds ctx: acquire
// by one renew deadline, renew by the deadline of the last renewal.
func (e *Elector) tryAcquireOrRenew(ctx context.Context) error {
	now := e.cfg.Clock.Now()
	durationSeconds := int64((e.cfg.LeaseDuration + time.Second - 1) / time.Second)

	u, err := e.leases().Get(ctx, e.cfg.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		lease := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "coordination.k8s.io/v1",
			"kind":       "Lease",
			"metadata":   map[string]any{"name": e.cfg.Name, "namespace": e.cfg.Namespace},
			"spec": map[string]any{
				"holderIdentity":       e.cfg.Identity,
				"leaseDurationSeconds": durationSeconds,
				"acquireTime":          formatMicro(now),
				"renewTime":            formatMicro(now),
				"leaseTransitions":     int64(0),
			},
		}}
		if _, err := e.leases().Create(ctx, lease, metav1.CreateOptions{}); err != nil {
			return err
		}
		e.observe(recordOf(lease), now)
		return nil
	}
	if err != nil {
		return err
	}

	rec := recordOf(u)
	if !e.seen || rec != e.observed {
		e.observe(rec, now)
	}
	mine := rec.holder == e.cfg.Identity
	if rec.holder != "" && !mine {
		duration := time.Duration(nestedInt(u, "spec", "leaseDurationSeconds")) * time.Second
		if duration <= 0 {
			duration = e.cfg.LeaseDuration
		}
		if e.observedAt.Add(duration).After(now) {
			return errHeldByOther{holder: rec.holder}
		}
	}

	_ = unstructured.SetNestedField(u.Object, e.cfg.Identity, "spec", "holderIdentity")
	_ = unstructured.SetNestedField(u.Object, durationSeconds, "spec", "leaseDurationSeconds")
	_ = unstructured.SetNestedField(u.Object, formatMicro(now), "spec", "renewTime")
	if !mine {
		_ = unstructured.SetNestedField(u.Object, formatMicro(now), "spec", "acquireTime")
		_ = unstructured.SetNestedField(u.Object, rec.transitions+1, "spec", "leaseTransitions")
	}
	// The object carries the resourceVersion we read, so the API server
	// rejects this Update with a Conflict if anyone wrote the Lease since.
	if _, err := e.leases().Update(ctx, u, metav1.UpdateOptions{}); err != nil {
		return err
	}
	e.observe(recordOf(u), now)
	return nil
}

func (e *Elector) observe(rec leaseRecord, now time.Time) {
	e.observed, e.observedAt, e.seen = rec, now, true
}

// release clears the holder so a follower need not wait out the lease. It is
// best effort: a failure only costs the followers a lease duration, and it
// never replaces a Lease another replica already took.
func (e *Elector) release(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	u, err := e.leases().Get(ctx, e.cfg.Name, metav1.GetOptions{})
	if err != nil {
		e.log.WarnContext(ctx, "could not read the leader-election lease to release it", "error", err)
		return
	}
	if holder, _, _ := unstructured.NestedString(u.Object, "spec", "holderIdentity"); holder != e.cfg.Identity {
		return
	}
	now := e.cfg.Clock.Now()
	_ = unstructured.SetNestedField(u.Object, "", "spec", "holderIdentity")
	_ = unstructured.SetNestedField(u.Object, int64(1), "spec", "leaseDurationSeconds")
	_ = unstructured.SetNestedField(u.Object, formatMicro(now), "spec", "renewTime")
	if _, err := e.leases().Update(ctx, u, metav1.UpdateOptions{}); err != nil {
		e.log.WarnContext(ctx, "could not release the leader-election lease", "error", err)
		return
	}
	e.log.InfoContext(ctx, "released the leader-election lease")
}
