package assigner

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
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
	// written is what the last successful SyncMembers wrote (memberPrint)
	// and writtenAt when it started, by the runner's clock; "" forces the
	// next write.
	written   string
	writtenAt time.Time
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
// synced, nor when the sync failed, nor when the watch has been failing and
// silent for longer than task_ttl — the rows and the assignment then stand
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
	members, held := r.kube.guard.apply(members, status.Terminating, r.s.now(), st.TaskTTL)
	if held.newly > 0 {
		metrics.RecordMembershipGuardHolds(ctx, held.newly)
		log.WarnContext(ctx, "assigner: more than half of the job's members left its Service within task_ttl without draining; keeping them for one task_ttl",
			"held", held.newly, "task_ttl", st.TaskTTL, "service", st.Kubernetes.Key(), "remaining", len(members)-held.total)
	}
	if held.released > 0 {
		log.WarnContext(ctx, "assigner: members held by the mass-eviction guard are still gone after task_ttl; removing them", "released", held.released)
	}

	// Every timer runs a step, and each would rewrite all N rows. Members
	// identical to the last write, less than a heartbeat interval after it,
	// are not written again: rows that young stay live for at least two more
	// intervals (task_ttl exceeds twice the interval), so the skip never
	// ages a member out.
	var res store.SyncResult
	print, now := memberPrint(members), r.s.now()
	if print != r.kube.written || now.Sub(r.kube.writtenAt) >= st.HeartbeatInterval {
		var err error
		res, err = r.s.deps.Store.SyncMembers(ctx, r.currentLease(), members)
		switch {
		case errors.Is(err, store.ErrFenced):
			r.kube.written = ""
			metrics.RecordFenced(ctx)
			log.WarnContext(ctx, "assigner: member sync fenced; another replica leads the job now")
			return false, errFenced
		case err != nil:
			r.kube.written = ""
			if ctx.Err() == nil {
				r.kubeTrouble(ctx, log, "writing the job's members failed; the job's assignment stands", err)
			}
			return false, nil
		}
		r.kube.written, r.kube.writtenAt = print, now
	}
	if status.Err != nil && !status.LastHeard.IsZero() && r.s.now().Sub(status.LastHeard) >= st.TaskTTL {
		// The cache has been frozen for longer than a heartbeat job's
		// silent task would be tolerated: keep its rows (refreshed above,
		// so nothing ages out) but do not balance on members that may be
		// long gone, as before the first sync (design Decision 5).
		r.kubeTrouble(ctx, log, "the job's Service watch has been failing and silent for longer than task_ttl; keeping the last known members and not balancing", status.Err)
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

// memberPrint identifies a member list as SyncMembers writes it.
func memberPrint(ms []store.Member) string {
	var b strings.Builder
	for _, m := range ms {
		for _, f := range []string{m.TaskID, m.Incarnation, m.Address, m.Zone, string(m.State)} {
			b.WriteString(f)
			b.WriteByte(0)
		}
		b.WriteByte(1)
	}
	return b.String()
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
	r.kube.guard.seed(base, r.s.now())
	r.kube.seeded = true
	return nil
}

// memberGuard is the mass-eviction guard (design Decision 5). It judges
// departures over a window of one task_ttl, because syncs run every 200ms
// while a fleet-wide failure (readiness probes on independent timers failing
// together) spreads its departures over tens of seconds: compared sync by
// sync, every departure is a minority and the survivors absorb every range.
//
// A departure is a member that was ACTIVE and is gone without having
// drained. Each is remembered, as it last was, for one task_ttl, beside the
// peak number of ACTIVE members (held ones included) seen in that window.
// When held plus remembered departures exceed half the peak, and are at
// least two, every remembered departure is restored and all are held: kept
// as members for one task_ttl, or until the Service lists them again.
// Normal removals (scale-down, rollouts, pod deletion) pass through
// terminating first and are never counted; a selector typo or a readiness
// probe failing fleet-wide is.
type memberGuard struct {
	// last is what the previous apply returned (held members included).
	last map[string]store.Member
	// departed are recent departures not held; held are the held members.
	departed map[string]heldMember
	held     map[string]heldMember
	// peaks are the ACTIVE counts seen, each with the last moment it was
	// current, pruned to the window.
	peaks []peakSample
}

type heldMember struct {
	m     store.Member
	since time.Time
}

type peakSample struct {
	at time.Time
	n  int
}

// maxPeakSamples bounds peaks: one sample per distinct count, so it only
// grows under heavy churn within one task_ttl.
const maxPeakSamples = 4096

// guardResult counts what one apply did.
type guardResult struct {
	newly    int // departures restored and held by this apply
	released int // held members dropped after task_ttl
	total    int // members held after this apply
}

// seed sets the baseline the first apply compares with: the members a
// predecessor (or a previous subscription) left, as of now.
func (g *memberGuard) seed(base []store.Member, now time.Time) {
	g.last = make(map[string]store.Member, len(base))
	for _, m := range base {
		g.last[m.TaskID] = m
	}
	g.departed, g.held, g.peaks = nil, nil, nil
	g.sample(activeCount(base), now, 0)
}

// apply returns the members to write: next plus whatever the guard holds,
// sorted by task id. drained names pods known to have left through
// Kubernetes' shutdown path; their departure is never counted.
func (g *memberGuard) apply(next []store.Member, drained map[string]bool, now time.Time, ttl time.Duration) ([]store.Member, guardResult) {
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
	for id, d := range g.departed {
		if present[id] || drained[id] || now.Sub(d.since) >= ttl {
			delete(g.departed, id)
		}
	}
	for id, m := range g.last {
		_, isHeld := g.held[id]
		if m.State != store.TaskStateActive || present[id] || isHeld || released[id] || drained[id] {
			continue
		}
		if g.departed == nil {
			g.departed = map[string]heldMember{}
		}
		g.departed[id] = heldMember{m: m, since: now}
	}

	peak := g.peak(now, ttl)
	lost := len(g.held) + len(g.departed)
	if len(g.departed) > 0 && lost >= 2 && 2*lost > peak {
		if g.held == nil {
			g.held = map[string]heldMember{}
		}
		for id, d := range g.departed {
			g.held[id] = heldMember{m: d.m, since: now}
		}
		res.newly = len(g.departed)
		g.departed = nil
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
	g.sample(activeCount(out), now, ttl)
	return out, res
}

// peak is the largest ACTIVE count seen within ttl of now.
func (g *memberGuard) peak(now time.Time, ttl time.Duration) int {
	p := 0
	for _, s := range g.peaks {
		if now.Sub(s.at) < ttl {
			p = max(p, s.n)
		}
	}
	return p
}

// sample records that n members were ACTIVE at now, and forgets samples
// older than ttl (ttl 0: keep everything, for the seed).
func (g *memberGuard) sample(n int, now time.Time, ttl time.Duration) {
	kept := g.peaks[:0]
	for _, s := range g.peaks {
		if ttl == 0 || now.Sub(s.at) < ttl {
			kept = append(kept, s)
		}
	}
	g.peaks = kept
	if k := len(g.peaks); k > 0 {
		// The previous count was current until now.
		g.peaks[k-1].at = now
		if g.peaks[k-1].n == n {
			return
		}
	}
	if len(g.peaks) >= maxPeakSamples {
		g.peaks = append(g.peaks[:0], g.peaks[1:]...)
	}
	g.peaks = append(g.peaks, peakSample{at: now, n: n})
}

func activeCount(ms []store.Member) int {
	n := 0
	for _, m := range ms {
		if m.State == store.TaskStateActive {
			n++
		}
	}
	return n
}
