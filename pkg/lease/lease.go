// Package lease holds the rules of Ranger's LEASED consistency mode that
// both sides of the wire must agree on, as pure functions with the clock
// passed in: how a task turns a heartbeat's grant into a lease and decides
// whether it may serve a key (Grant, Serves), and how the control plane
// turns a task's row into the facts the two-phase reconcile needs (Facts).
//
// The Rangelet, the assigner and the deterministic safety simulation all
// use this package, so the simulation exercises the rules production runs.
// The design and its safety argument are docs/design/leased-consistency.md.
package lease

import (
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const (
	// Drift (ρ) bounds how much faster or slower than real time any clock
	// involved (a task's monotonic clock, the database's) may run over one
	// lease. A task shortens every grant by this fraction.
	Drift = 0.01
	// Slack (δ) is added to a lease by the control plane before it treats
	// the lease as expired, absorbing scheduling noise and commit latency on
	// the database side.
	Slack = 500 * time.Millisecond
)

// Gap is how long after a task's heartbeat (by the database's clock) the
// control plane is certain every grant that heartbeat produced has expired:
// lease_duration + Slack.
func Gap(leaseDuration time.Duration) time.Duration { return leaseDuration + Slack }

// Quarantine is how long a leader that has just taken a LEASED job, or just
// detected a history regression, trusts no time-based fact, measured on its
// own clock: Gap stretched by Drift. See "Leader quarantine" in the design.
func Quarantine(leaseDuration time.Duration) time.Duration {
	g := Gap(leaseDuration)
	return g + time.Duration(float64(g)*Drift) + 1
}

// Grant is a task's lease as it holds it: the result of one successful
// heartbeat. Times are on the task's own monotonic clock (any origin), never
// wall-clock timestamps, so clock offsets between task and server do not
// matter; only rates, bounded by Drift.
type Grant struct {
	// JobID is the job the grant is for; it covers only that job's
	// assignments.
	JobID string
	// MinGeneration is the fence: the grant covers only assignments of at
	// least this generation.
	MinGeneration uint64
	// Expiry is when the grant ends on the holder's monotonic clock.
	Expiry time.Duration
}

// NewGrant is the grant a heartbeat sent at sentAt (holder's monotonic
// clock, read immediately BEFORE sending) returned: valid for validFor less
// Drift, from the send. Anchoring at the send, not the receipt, is what makes
// the lease end before the control plane's view of it in real time: the
// server records the heartbeat after the task sent it.
func NewGrant(sentAt, validFor time.Duration, minGeneration uint64, jobID string) Grant {
	if validFor < 0 {
		validFor = 0
	}
	return Grant{
		JobID:         jobID,
		MinGeneration: minGeneration,
		Expiry:        sentAt + validFor - time.Duration(float64(validFor)*Drift),
	}
}

// Valid reports whether the grant is still running at now.
func (g Grant) Valid(now time.Duration) bool { return now < g.Expiry }

// Covers reports whether the grant lets its holder serve, at now, from an
// assignment of job jobID at generation gen.
func (g Grant) Covers(now time.Duration, jobID string, gen uint64) bool {
	return g.JobID != "" && g.JobID == jobID && gen >= g.MinGeneration && now < g.Expiry
}

// Serves is the task-side ownership rule for a LEASED assignment, the
// reference the Rangelet's precomputed views implement: task self, whose
// incarnation the assignment would carry as incarnation (production
// assignments carry keyspace.IncarnationDigest, so pass that), may serve key
// k at now iff the assignment carries that incarnation for self, its replica of k's range is active, and grant (nil:
// none yet) covers the assignment. For an assignment that is not Leased the
// rule is v0.1's: being a replica of the range is enough.
func Serves(a *keyspace.Assignment, self keyspace.TaskID, incarnation string, grant *Grant, now time.Duration, k keyspace.Key) bool {
	if a == nil || len(a.Ranges) == 0 {
		return false
	}
	r, ok := findReplica(a.Ranges[a.Find(k)].Replicas, self)
	if !ok {
		return false
	}
	if !a.Leased {
		return true
	}
	t, ok := a.Tasks[self]
	return ok && t.Incarnation == incarnation && r.State == keyspace.StateActive &&
		grant != nil && grant.Covers(now, a.JobID, a.Generation)
}

func findReplica(reps []keyspace.Replica, id keyspace.TaskID) (keyspace.Replica, bool) {
	for _, r := range reps {
		if r.Task == id {
			return r, true
		}
	}
	return keyspace.Replica{}, false
}

// Record is what the control plane knows about one task row of a LEASED
// job. Ages are durations before "now" by the DATABASE's clock, as the
// reading query computed them; a negative age means the column is NULL.
type Record struct {
	Incarnation string
	// Applied is the generation the task last reported having installed.
	Applied uint64
	// Fence is the row's lease_fence.
	Fence uint64
	// SinceHeartbeat is the age of last_heartbeat_at.
	SinceHeartbeat time.Duration
	// SinceFence is the age of fence_heartbeat_at; negative when NULL (no
	// grant could ever cover a generation below the fence).
	SinceFence time.Duration
	// SincePredecessor is the age of predecessor_heartbeat_at; negative
	// when NULL (no earlier incarnation).
	SincePredecessor time.Duration
}

// Facts answers keyspace.Facts from task rows. A task with no record has no
// row: it is dead (and so released and, trivially, cleared). While
// Quarantined every answer is false: nothing is dead, released or cleared,
// so reconcile neither drops nor promotes anything.
type Facts struct {
	Records map[keyspace.TaskID]Record
	// Gap is lease_duration + Slack for the job.
	Gap         time.Duration
	Quarantined bool
}

var _ keyspace.Facts = Facts{}

// Dead reports whether no grant of any process under id can be valid: the
// row is gone or its last heartbeat is more than Gap old.
func (f Facts) Dead(id keyspace.TaskID) bool {
	if f.Quarantined {
		return false
	}
	r, ok := f.Records[id]
	return !ok || r.SinceHeartbeat > f.Gap
}

// Cleared reports whether no earlier incarnation under id can still hold a
// grant: there was none, or its last heartbeat is more than Gap old.
func (f Facts) Cleared(id keyspace.TaskID) bool {
	if f.Quarantined {
		return false
	}
	r, ok := f.Records[id]
	return !ok || expired(r.SincePredecessor, f.Gap)
}

// Released reports whether every grant that could cover a generation below
// id's fence has ended: dead, the fence snapshot is more than Gap old (or
// NULL), or the task acknowledged the fence (Applied >= Fence) and is
// cleared.
func (f Facts) Released(id keyspace.TaskID) bool {
	if f.Quarantined {
		return false
	}
	if f.Dead(id) {
		return true
	}
	r := f.Records[id]
	return expired(r.SinceFence, f.Gap) || (r.Applied >= r.Fence && f.Cleared(id))
}

// Acknowledged reports whether id's release, if it comes, is by
// acknowledgement rather than expiry (for metrics). False for no record.
func (f Facts) Acknowledged(id keyspace.TaskID) bool {
	r, ok := f.Records[id]
	return ok && r.Applied >= r.Fence
}

// expired reports whether a nullable age (negative = NULL) is past gap.
func expired(age, gap time.Duration) bool { return age < 0 || age > gap }

// UntilChange is how long until the earliest moment one of the facts about
// the given records may turn true by the passage of time alone (a heartbeat,
// fence or predecessor snapshot crossing Gap), 0 when none will. The assigner
// arms a timer for it so an unresponsive owner is released without any
// event. ids limits the search to the tasks a handoff waits on.
func (f Facts) UntilChange(ids []keyspace.TaskID) time.Duration {
	var best time.Duration
	consider := func(age time.Duration) {
		if age < 0 || age > f.Gap {
			return
		}
		if d := f.Gap - age + time.Millisecond; best == 0 || d < best {
			best = d
		}
	}
	for _, id := range ids {
		r, ok := f.Records[id]
		if !ok {
			continue
		}
		consider(r.SinceHeartbeat)
		consider(r.SinceFence)
		consider(r.SincePredecessor)
	}
	return best
}
