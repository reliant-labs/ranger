package assigner

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/reliant-labs/ranger/internal/jobspec"
	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// minMemberRefresh bounds how often a kubernetes job's rows are refreshed
// when nothing changed.
const minMemberRefresh = 100 * time.Millisecond

// kubeState is a runner's subscription to its job's Service.
type kubeState struct {
	params membership.KubernetesParams
	sub    membership.Subscription
	guard  memberGuard
	// seeded: the guard's baseline has been set (from the rows the
	// previous leader wrote, on the first sync after taking the job).
	seeded bool
}

// closeKube ends the runner's Service subscription, if any.
func (r *runner) closeKube() {
	if r.kube != nil {
		r.kube.sub.Close()
		r.kube = nil
	}
}

// syncKubernetes reads the members of a kubernetes job's Service and mirrors
// them into the job's task rows under this runner's lease
// (docs/design/kubernetes-membership.md, Decision 2). It reports whether the
// step may go on to balance: not when the source cannot be read or has never
// synced, nor when the sync failed — the rows and the assignment then stand
// (fail static). errFenced means the lease moved on.
func (r *runner) syncKubernetes(ctx context.Context, log *slog.Logger, st jobspec.Settings) (bool, error) {
	r.refreshIn = max(st.HeartbeatInterval, minMemberRefresh)
	src := r.s.deps.Kubernetes
	if src == nil {
		r.kubeTrouble(ctx, log, "this replica has no Kubernetes membership configured (ranger.kubernetes_namespaces is empty); the job's assignment stands", nil)
		return false, nil
	}
	if r.kube != nil && r.kube.params != st.Kubernetes {
		r.closeKube() // the spec now names another Service
	}
	if r.kube == nil {
		sub, err := src.Subscribe(st.Kubernetes, func() { r.signal(store.JobEventMembership) })
		if err != nil {
			r.kubeTrouble(ctx, log, "cannot watch the job's Service; the job's assignment stands", err)
			return false, nil
		}
		r.kube = &kubeState{params: st.Kubernetes, sub: sub}
	}
	members, status, err := r.kube.sub.Members()
	if !status.LastHeard.IsZero() {
		metrics.RecordMembershipSyncAge(ctx, r.label, max(r.s.now().Sub(status.LastHeard), 0).Seconds())
	}
	switch {
	case err != nil:
		r.kubeTrouble(ctx, log, "reading the job's Service failed; the job's assignment stands", err)
		return false, nil
	case !status.Synced:
		r.kubeTrouble(ctx, log, "the job's Service has not been listed yet; the job's assignment stands", status.Err)
		return false, nil
	}

	if !r.kube.seeded {
		if err := r.seedGuard(ctx); err != nil {
			if ctx.Err() == nil {
				log.WarnContext(ctx, "assigner: list tasks failed", "error", err)
			}
			return false, nil
		}
	}
	members, held := r.kube.guard.apply(members, r.s.now(), st.TaskTTL)
	if held.newly > 0 {
		metrics.RecordMembershipGuardHolds(ctx, held.newly)
		log.WarnContext(ctx, "assigner: more than half of the job's members vanished from its Service at once without draining; keeping them for one task_ttl",
			"held", held.newly, "task_ttl", st.TaskTTL, "service", st.Kubernetes.Key(), "remaining", len(members)-held.total)
	}
	if held.released > 0 {
		log.WarnContext(ctx, "assigner: members held by the mass-eviction guard are still gone after task_ttl; removing them", "released", held.released)
	}

	res, err := r.s.deps.Store.SyncMembers(ctx, r.currentLease(), members)
	switch {
	case errors.Is(err, store.ErrFenced):
		metrics.RecordFenced(ctx)
		log.WarnContext(ctx, "assigner: member sync fenced; another replica leads the job now")
		return false, errFenced
	case err != nil:
		if ctx.Err() == nil {
			r.kubeTrouble(ctx, log, "writing the job's members failed; the job's assignment stands", err)
		}
		return false, nil
	}
	if r.kubeProblem != "" {
		log.InfoContext(ctx, "assigner: kubernetes membership recovered", "service", st.Kubernetes.Key(), "members", len(members))
		r.kubeProblem = ""
	}
	if res.Changed {
		log.InfoContext(ctx, "assigner: kubernetes membership changed", "service", st.Kubernetes.Key(),
			"members", len(members), "joined", res.Joined, "left", res.Left, "updated", res.Updated,
			"skipped_no_port", status.Skipped.NoPort, "skipped_no_pod", status.Skipped.NoPod,
			"not_serving", status.Skipped.NotServing)
	}
	return true, nil
}

// kubeTrouble logs a kubernetes job's membership problem once per change of
// problem and counts it.
func (r *runner) kubeTrouble(ctx context.Context, log *slog.Logger, problem string, err error) {
	metrics.RecordMembershipSourceError(ctx, membership.Kubernetes)
	key := problem
	if err != nil {
		key += ": " + err.Error()
	}
	if key == r.kubeProblem {
		return
	}
	r.kubeProblem = key
	log.WarnContext(ctx, "assigner: kubernetes membership: "+problem, "error", err)
}

// seedGuard sets the guard's baseline from the rows the previous leader (or
// this runner's previous subscription) wrote: the ACTIVE tasks of the
// previous assignment. A takeover therefore does not blind the guard.
func (r *runner) seedGuard(ctx context.Context) error {
	tasks, err := r.s.deps.Store.ListTasks(ctx, r.jobID)
	if err != nil {
		return err
	}
	var base []store.Member
	for _, t := range tasks {
		if t.State != store.TaskStateActive {
			continue
		}
		if r.prev != nil {
			if _, held := r.prev.Tasks[keyspace.TaskID(t.TaskID)]; !held {
				continue
			}
		}
		base = append(base, store.Member{TaskID: t.TaskID, Incarnation: t.Incarnation, Address: t.Address, Zone: t.Zone, State: t.State})
	}
	r.kube.guard.seed(base)
	r.kube.seeded = true
	return nil
}

// memberGuard is the mass-eviction guard (design Decision 5): when more than
// half of the previously ACTIVE members, and at least two, vanish in one
// sync without having been DRAINING, the vanished are kept as they were for
// one task_ttl. Normal removals (scale-down, rollouts, pod deletion) pass
// through terminating, i.e. DRAINING, first and never trip it; a selector
// typo or a fleet-wide readiness failure does.
type memberGuard struct {
	last map[string]store.Member
	held map[string]heldMember
}

type heldMember struct {
	m     store.Member
	since time.Time
}

// guardResult counts what one apply did.
type guardResult struct {
	newly    int // vanished members newly held
	released int // held members dropped after task_ttl
	total    int // members held after this apply
}

func (g *memberGuard) seed(base []store.Member) {
	g.last = make(map[string]store.Member, len(base))
	for _, m := range base {
		g.last[m.TaskID] = m
	}
}

// apply returns the members to write: next plus whatever the guard holds,
// sorted by task id.
func (g *memberGuard) apply(next []store.Member, now time.Time, ttl time.Duration) ([]store.Member, guardResult) {
	var res guardResult
	present := make(map[string]bool, len(next))
	for _, m := range next {
		present[m.TaskID] = true
	}
	released := map[string]bool{}
	for id, h := range g.held {
		switch {
		case present[id]:
			delete(g.held, id) // back: the source speaks for it again
		case now.Sub(h.since) >= ttl:
			delete(g.held, id)
			released[id] = true
			res.released++
		}
	}
	active := 0
	var vanished []store.Member
	for id, m := range g.last {
		if m.State != store.TaskStateActive {
			continue
		}
		active++
		if _, isHeld := g.held[id]; !present[id] && !isHeld && !released[id] {
			vanished = append(vanished, m)
		}
	}
	if len(vanished) >= 2 && 2*len(vanished) > active {
		if g.held == nil {
			g.held = map[string]heldMember{}
		}
		for _, m := range vanished {
			g.held[m.TaskID] = heldMember{m: m, since: now}
		}
		res.newly = len(vanished)
	}
	out := append(make([]store.Member, 0, len(next)+len(g.held)), next...)
	for _, h := range g.held {
		out = append(out, h.m)
	}
	res.total = len(g.held)
	sort.Slice(out, func(i, j int) bool { return out[i].TaskID < out[j].TaskID })
	g.last = make(map[string]store.Member, len(out))
	for _, m := range out {
		g.last[m.TaskID] = m
	}
	return out, res
}
