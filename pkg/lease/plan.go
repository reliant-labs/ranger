package lease

import (
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// PlanInput is one LEASED step of a job's leader, after it has chosen a
// target. See Plan.
type PlanInput struct {
	// Prev is the latest published assignment (nil before the first).
	Prev *keyspace.Assignment
	// Target is what the balancer wants: every replica active, a task table
	// describing the current incarnations. The leader passes
	// keyspace.Target(Prev) (with a refreshed task table) when it does not
	// run the balancer, e.g. while a handoff is in flight.
	Target *keyspace.Assignment
	// Generation is the generation the result would be published as.
	Generation uint64
	// Records are the job's task rows, by task, with database-clock ages.
	Records map[keyspace.TaskID]Record
	// Gap is the job's lease_duration + Slack.
	Gap time.Duration
	// Quarantined: the leader trusts no fact yet (see Quarantine).
	Quarantined bool
	// Regressed: the store's history fell behind what the leader or its
	// tasks hold (a database restore). Restored rows have forgotten fences,
	// so nothing in Prev can be trusted to stay ACTIVE: the result is
	// reconciled against no previous assignment (every replica PENDING, as
	// Quarantined facts promote nothing), published without a
	// compare-and-set, and raises every task's fence. The leader must
	// restart its quarantine when that publish commits.
	Regressed bool
}

// PlanFencing is what the publishing transaction must do with task rows;
// it mirrors store.Fencing.
type PlanFencing struct {
	// ExpectLatest is the generation the result was reconciled against (0:
	// no check).
	ExpectLatest uint64
	// ExpectPublishID is that generation's publish_id (design fix 29).
	ExpectPublishID string
	Revoke          []keyspace.TaskID
	DroppedDead     []keyspace.TaskID
	FenceAll        bool
}

// PlanOutput is Plan's decision.
type PlanOutput struct {
	keyspace.ReconcileResult
	// Publish reports whether Next must be published: it differs from Prev
	// (keyspace.Equivalent), or the history regressed.
	Publish bool
	Fencing PlanFencing
	// RecheckIn is how long until a fact the in-flight handoff waits on may
	// turn true by time alone (0: none); the leader arms a timer for it, and
	// for the end of its quarantine.
	RecheckIn time.Duration
	// ReleasedBy says how the last handoff completed when Next has none in
	// flight but Prev had: "ack", "expiry" or "dead" (for metrics); "" when
	// none completed.
	ReleasedBy string
}

// Plan reconciles a LEASED job's previous assignment with its target and
// says what to publish and how to fence it. It is pure: the leader and the
// safety simulation both call it, so the simulation exercises the decision
// production makes.
func Plan(in PlanInput) PlanOutput {
	facts := Facts{Records: in.Records, Gap: in.Gap, Quarantined: in.Quarantined}
	prev := in.Prev
	if in.Regressed {
		// Design fix 14: reconcile from scratch, trusting no fact.
		prev, facts.Quarantined = nil, true
	}
	res := keyspace.Reconcile(prev, in.Target, in.Generation, facts)
	out := PlanOutput{ReconcileResult: res}
	out.Publish = in.Regressed || in.Prev == nil || !keyspace.Equivalent(in.Prev, res.Next)
	out.Fencing = PlanFencing{Revoke: res.Revoked, DroppedDead: res.DroppedDead, FenceAll: in.Regressed}
	if in.Prev != nil && !in.Regressed {
		out.Fencing.ExpectLatest, out.Fencing.ExpectPublishID = in.Prev.Generation, in.Prev.PublishID
	}
	if res.InFlight && !facts.Quarantined {
		out.RecheckIn = facts.UntilChange(waitingOn(res.Next))
	}
	if !res.InFlight && keyspace.InFlight(in.Prev) {
		switch {
		case len(res.DroppedDead) > 0:
			out.ReleasedBy = "dead"
		default:
			out.ReleasedBy = "expiry"
			for _, id := range res.Released {
				if facts.Acknowledged(id) && !facts.Dead(id) {
					out.ReleasedBy = "ack"
					break
				}
			}
		}
	}
	return out
}

// waitingOn lists the tasks whose facts an in-flight handoff in next waits
// on: every task with a replica that is not active — a revoking one's
// release (or death), a pending one's clearing.
func waitingOn(next *keyspace.Assignment) []keyspace.TaskID {
	seen := map[keyspace.TaskID]bool{}
	var out []keyspace.TaskID
	add := func(id keyspace.TaskID) {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, r := range next.Ranges {
		for _, rep := range r.Replicas {
			if rep.State != keyspace.StateActive {
				add(rep.Task)
			}
		}
	}
	return out
}
