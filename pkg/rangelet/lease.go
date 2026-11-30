package rangelet

import (
	"context"
	"errors"
	"time"

	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/lease"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// LEASED consistency (docs/design/leased-consistency.md). In a job created
// with CONSISTENCY_MODE_LEASED every assignment is marked Leased, and this
// task serves a key only while all of these hold:
//
//   - the assignment names this process's own incarnation for its task ID
//     (a restarted process never serves from an assignment that lists its
//     predecessor);
//   - its replica of the key's range is ACTIVE (not PENDING or REVOKING);
//   - it holds a lease, granted by its last successful heartbeat, that has
//     not run out and covers the assignment (same job, generation at or
//     above the lease's fence).
//
// The lease is measured on this process's monotonic clock from the moment
// the heartbeat was SENT, shortened by lease.Drift: wall-clock skew between
// task and control plane cannot extend it. A task that cannot renew its
// lease stops serving when it runs out. This is the price of exclusivity;
// routers stay fail static.

// ErrNotOwner is returned by WaitOwns when this task does not serve the key
// and is not about to (its replica is neither active nor pending).
var ErrNotOwner = errors.New("rangelet: this task does not serve the key")

// mono is the time on this process's monotonic clock, as a duration since
// the Rangelet was created. Grants (lease.Grant) are expressed in it.
func (s *Rangelet) mono() time.Duration { return time.Since(s.monoBase) }

// leaseCovers reports whether the held grant covers v now.
func (s *Rangelet) leaseCovers(v *view) bool {
	g := s.grant.Load()
	return g != nil && g.Covers(s.mono(), v.job, v.gen)
}

// serving reports whether this task serves a range of v on which it is a
// replica with standing m (m.slot >= 0): always outside LEASED; in a LEASED
// job only for its own incarnation, an ACTIVE replica and a covering lease.
func (s *Rangelet) serving(v *view, m mine) bool {
	if !v.leased {
		return true
	}
	return m.active && v.self && s.leaseCovers(v)
}

// setGrant installs g (nil: none) as the held lease. A grant that follows
// one that had already run out (or none) starts a new lease epoch, which
// ends every Handle taken under the old one: the task stopped serving in
// between. After Close no grant is installed. Callers must not be inside a
// load Tracker swap (install, dropOwnership).
func (s *Rangelet) setGrant(g *lease.Grant) {
	s.grantMu.Lock()
	if g != nil && s.stopped.Load() {
		s.grantMu.Unlock()
		return
	}
	old := s.grant.Load()
	if old == nil || g == nil || !old.Valid(s.mono()) || old.JobID != g.JobID {
		s.leaseEpoch.Add(1)
	}
	s.grant.Store(g)
	if s.expiry != nil {
		s.expiry.Stop()
		s.expiry = nil
	}
	if g != nil {
		// When the lease runs out unrenewed, ownership changes with no
		// assignment or heartbeat to announce it: tell OnChange then.
		s.expiry = time.AfterFunc(g.Expiry-s.mono()+time.Millisecond, s.publishOwnership)
	}
	s.grantMu.Unlock()
	s.publishOwnership()
}

// publishOwnership tells OnChange subscribers and WaitOwns callers about the
// keys this task serves now: the current view as seen through the lease.
// Every caller recomputes from current state, so the last push is always
// the truth whatever the interleaving.
func (s *Rangelet) publishOwnership() {
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	if v := s.view.Load(); v != nil {
		s.pushSub(s.effective(v))
	}
	close(s.ownChanged)
	s.ownChanged = make(chan struct{})
}

// ownChangedCh is the channel closed at the next publishOwnership.
func (s *Rangelet) ownChangedCh() <-chan struct{} {
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	return s.ownChanged
}

// effective is v's assignment reduced to what this task serves now: in a
// LEASED job its replicas that are not serving (not active, not its
// incarnation, no covering lease) are removed. Outside LEASED it is v's
// assignment itself. The result is only for computing ownership deltas; it
// may hold ranges with no replicas.
func (s *Rangelet) effective(v *view) *keyspace.Assignment {
	if !v.leased {
		return v.assign
	}
	covers := v.self && s.leaseCovers(v)
	if covers && v.allActive {
		return v.assign
	}
	a := v.assign.Clone()
	for _, si := range v.ownedRangeIndexes {
		reps := a.Ranges[si].Replicas[:0]
		for _, r := range a.Ranges[si].Replicas {
			if r.Task != s.id || (covers && r.State == keyspace.StateActive) {
				reps = append(reps, r)
			}
		}
		a.Ranges[si].Replicas = reps
	}
	return a
}

// kickHeartbeat asks the heartbeat loop for a heartbeat now (non-blocking):
// a LEASED task acknowledges an assignment that changed its own replicas at
// once, so a handoff waiting on it completes in one round trip.
func (s *Rangelet) kickHeartbeat() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// LeaseExpiry returns when this task's lease runs out (on the local clock;
// the value carries a monotonic reading), or the zero time when it holds
// none — always in a job that is not LEASED.
func (s *Rangelet) LeaseExpiry() time.Time {
	g := s.grant.Load()
	if g == nil {
		return time.Time{}
	}
	return s.monoBase.Add(g.Expiry)
}

// LeaseRenewalFailures returns how many heartbeats failed while this task
// held a lease (LEASED jobs). Export it as a metric: a task that keeps
// failing to renew stops serving when its lease runs out.
func (s *Rangelet) LeaseRenewalFailures() uint64 { return s.leaseFailures.Load() }

// Leased reports whether the assignment this task holds is of a LEASED job.
func (s *Rangelet) Leased() bool {
	v := s.view.Load()
	return v != nil && v.leased
}

// WaitOwns returns a Handle for key as soon as this task serves it. It waits
// (bounded by ctx) while the key's range is about to become this task's: the
// range is PENDING for it (a handoff in progress), its lease is being
// renewed, or no assignment has arrived yet. A router sends requests to a
// PENDING replica when the range has no ACTIVE one, so the incoming owner can
// wait out a handoff instead of bouncing the request. It returns
// ErrNotOwner (with a non-owning Handle) when the task neither serves the
// key nor is about to, ctx.Err() when ctx ends first and
// rangerclient.ErrClosed once the Rangelet stops. Outside LEASED it never
// waits on a lease. On a Prehashed job use WaitOwnsKey.
func (s *Rangelet) WaitOwns(ctx context.Context, key []byte) (Handle, error) {
	return s.WaitOwnsKey(ctx, rangerconn.Hash(s.conn.Prehashed, key))
}

// WaitOwnsString is WaitOwns for a string key, without copying it.
func (s *Rangelet) WaitOwnsString(ctx context.Context, key string) (Handle, error) {
	return s.WaitOwnsKey(ctx, rangerconn.HashString(s.conn.Prehashed, key))
}

// WaitOwnsKey is WaitOwns for a ready-made range key.
func (s *Rangelet) WaitOwnsKey(ctx context.Context, key keyspace.Key) (Handle, error) {
	for {
		ch := s.ownChangedCh()
		h := s.HandleKey(key)
		if h.ok {
			return h, nil
		}
		if !s.aboutToOwn(key) {
			return h, ErrNotOwner
		}
		// Re-check on every ownership change, and when the next lease or
		// assignment might have arrived.
		select {
		case <-ch:
		case <-ctx.Done():
			return h, ctx.Err()
		case <-s.done:
			return h, rangerclient.ErrClosed
		}
	}
}

// aboutToOwn reports whether this task may soon serve key without anything
// else changing hands (LEASED): no assignment yet, or a PENDING or ACTIVE
// replica of its task id — under its own incarnation (waiting for promotion
// or a covering lease) or another one (design fix 20). The assignment cannot
// say whether another incarnation is older or newer: a restarted process
// will be PENDING in a coming generation, so it waits; a superseded zombie
// learns so at its next heartbeat, which closes Done and ends the wait with
// ErrClosed. A REVOKING replica is never about to serve.
func (s *Rangelet) aboutToOwn(key keyspace.Key) bool {
	if s.superseded.Load() || s.stopped.Load() {
		return false
	}
	v := s.view.Load()
	if v == nil {
		return true
	}
	m := v.mine[v.find(uint64(key))]
	if m.slot < 0 || !v.leased {
		return false
	}
	return m.pending || m.active
}

// Token is a fencing token for the key a Handle was taken for: the job and
// the generation from which this task has continuously held the key's range
// (as an ACTIVE replica, in a LEASED job). Within one job, a later holder of
// a key always has a larger Generation than every earlier holder had. Pass
// it with every write to storage shared between tasks and have the storage
// refuse a write carrying a lower token than one it has accepted for the
// key: that closes the gap no lease can, a process paused between checking
// Continuous and writing. With max_replicas > 1 concurrent replicas may
// share a token. Compare tokens only within one JobID.
type Token struct {
	JobID      string
	Generation uint64
}

// Token returns the Handle's fencing token; the zero Token for a Handle that
// did not own its key.
func (h Handle) Token() Token {
	if !h.ok {
		return Token{}
	}
	return Token{JobID: h.job, Generation: h.since}
}
