package lease

import (
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func TestGrant(t *testing.T) {
	g := NewGrant(10*time.Second, 10*time.Second, 7, "job")
	if want := 10*time.Second + 9900*time.Millisecond; g.Expiry != want {
		t.Fatalf("expiry = %v, want %v (send time + valid_for less 1%% drift)", g.Expiry, want)
	}
	for _, tt := range []struct {
		name string
		now  time.Duration
		job  string
		gen  uint64
		want bool
	}{
		{"covers at the fence", 15 * time.Second, "job", 7, true},
		{"covers above the fence", 15 * time.Second, "job", 9, true},
		{"not below the fence", 15 * time.Second, "job", 6, false},
		{"not another job", 15 * time.Second, "other", 9, false},
		{"not at expiry", g.Expiry, "job", 9, false},
	} {
		if got := g.Covers(tt.now, tt.job, tt.gen); got != tt.want {
			t.Errorf("%s: Covers = %v", tt.name, got)
		}
	}
	if (Grant{}).Covers(0, "", 0) {
		t.Error("the zero grant covers nothing")
	}
}

func TestServes(t *testing.T) {
	a := &keyspace.Assignment{JobID: "job", Generation: 5, Leased: true,
		Tasks: map[keyspace.TaskID]keyspace.Task{"a": {ID: "a", Incarnation: "i1"}, "b": {ID: "b", Incarnation: "i1"}},
		Ranges: []keyspace.RangeAssignment{
			{Start: 0, Replicas: []keyspace.Replica{{Task: "a", Since: 5}}},
			{Start: keyspace.Size / 2, Replicas: []keyspace.Replica{{Task: "b", State: keyspace.StatePending}, {Task: "a", State: keyspace.StateRevoking}}},
		}}
	g := NewGrant(0, 10*time.Second, 5, "job")
	lo, hi := keyspace.Key(1), keyspace.Key(keyspace.Size/2+1)
	if !Serves(a, "a", "i1", &g, time.Second, lo) {
		t.Error("an active replica with a covering grant serves")
	}
	if Serves(a, "a", "i2", &g, time.Second, lo) {
		t.Error("another incarnation serves nothing")
	}
	if Serves(a, "a", "i1", nil, time.Second, lo) {
		t.Error("no grant, no service")
	}
	if Serves(a, "a", "i1", &g, 11*time.Second, lo) {
		t.Error("an expired grant serves nothing")
	}
	if Serves(a, "a", "i1", &g, time.Second, hi) || Serves(a, "b", "i1", &g, time.Second, hi) {
		t.Error("revoking and pending replicas do not serve")
	}
	ev := a.Clone()
	ev.Leased = false
	ev.Ranges[1].Replicas = []keyspace.Replica{{Task: "b"}}
	if !Serves(ev, "a", "anything", nil, 0, lo) {
		t.Error("an eventual assignment needs no lease")
	}
}

func TestFacts(t *testing.T) {
	gap := Gap(10 * time.Second)
	f := Facts{Gap: gap, Records: map[keyspace.TaskID]Record{
		"live":     {Applied: 3, Fence: 5, SinceHeartbeat: time.Second, SinceFence: time.Second, SincePredecessor: -1},
		"silent":   {Applied: 3, Fence: 5, SinceHeartbeat: gap + 1, SinceFence: gap + 1, SincePredecessor: -1},
		"acked":    {Applied: 5, Fence: 5, SinceHeartbeat: time.Second, SinceFence: time.Second, SincePredecessor: -1},
		"expired":  {Applied: 3, Fence: 5, SinceHeartbeat: time.Second, SinceFence: gap + 1, SincePredecessor: -1},
		"fresh":    {Applied: 0, Fence: 5, SinceHeartbeat: time.Second, SinceFence: -1, SincePredecessor: -1},
		"replaced": {Applied: 9, Fence: 5, SinceHeartbeat: time.Second, SinceFence: 2 * time.Second, SincePredecessor: 2 * time.Second},
	}}
	for _, tt := range []struct {
		id                      keyspace.TaskID
		dead, released, cleared bool
	}{
		{"live", false, false, true},
		{"silent", true, true, true},
		{"acked", false, true, true},
		{"expired", false, true, true},
		{"fresh", false, true, true},
		// An acknowledgement by a replacement says nothing of its
		// predecessor, whose grant may still run.
		{"replaced", false, false, false},
		{"gone", true, true, true},
	} {
		if d, r, c := f.Dead(tt.id), f.Released(tt.id), f.Cleared(tt.id); d != tt.dead || r != tt.released || c != tt.cleared {
			t.Errorf("%s: dead/released/cleared = %v/%v/%v, want %v/%v/%v", tt.id, d, r, c, tt.dead, tt.released, tt.cleared)
		}
	}
	f.Quarantined = true
	if f.Dead("gone") || f.Released("acked") || f.Cleared("fresh") {
		t.Error("a quarantined leader trusts no fact")
	}
	f.Quarantined = false
	if got, want := f.UntilChange([]keyspace.TaskID{"live", "replaced"}), gap-2*time.Second+time.Millisecond; got != want {
		t.Errorf("UntilChange = %v, want %v (the replaced predecessor's snapshot crossing the gap)", got, want)
	}
	if got := f.UntilChange([]keyspace.TaskID{"silent"}); got != 0 {
		t.Errorf("nothing left to change for a dead task, got %v", got)
	}
}

func TestFlaps(t *testing.T) {
	var f Flaps
	gap := time.Second
	at := func(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
	f.Observe(at(0), "a", "1", gap)
	for i, inc := range []string{"2", "3"} {
		f.Observe(at(float64(i+1)), "a", inc, gap)
	}
	if f.Flapping(at(2.5), "a", gap) {
		t.Error("two restarts are not a flap")
	}
	f.Observe(at(3), "a", "4", gap)
	if !f.Flapping(at(3.5), "a", gap) {
		t.Error("three restarts within 5 gaps flap")
	}
	if !f.Flapping(at(7.9), "a", gap) || f.Flapping(at(8), "a", gap) {
		t.Error("a flapping task is stable again one window after its last restart")
	}
	f.Observe(at(9), "a", "4", gap) // same incarnation: no change
	if f.Flapping(at(9), "a", gap) {
		t.Error("an unchanged incarnation is not a restart")
	}
	f.Forget(map[keyspace.TaskID]bool{})
	if f.Flapping(at(3.5), "a", gap) {
		t.Error("forgotten")
	}
}

func TestPlanRegressedStartsOver(t *testing.T) {
	prev := &keyspace.Assignment{JobID: "j", Generation: 10, Leased: true,
		Tasks:  map[keyspace.TaskID]keyspace.Task{"x": {ID: "x", Incarnation: "i"}},
		Ranges: []keyspace.RangeAssignment{{Start: 0, Replicas: []keyspace.Replica{{Task: "x", Since: 3}}}}}
	target := keyspace.Target(prev)
	recs := map[keyspace.TaskID]Record{"x": {Incarnation: "i", Applied: 10, Fence: 1, SinceHeartbeat: time.Second, SinceFence: -1, SincePredecessor: -1}}
	out := Plan(PlanInput{Prev: prev, Target: target, Generation: 16, Records: recs, Gap: 10 * time.Second, Regressed: true})
	if !out.Publish || !out.Fencing.FenceAll || out.Fencing.ExpectLatest != 0 {
		t.Fatalf("regressed plan = publish %v fencing %+v; want a publish with FenceAll and no CAS", out.Publish, out.Fencing)
	}
	if st := out.Next.Ranges[0].Replicas[0].State; st != keyspace.StatePending {
		t.Errorf("after a regression a restored-ACTIVE replica must start over PENDING, got %v", st)
	}
}

// TestFlapsPruneKeepsAbsentHistory (design fix 26): a graceful close deletes
// the task's row, so its restart history must survive the row's absence.
func TestFlapsPruneKeepsAbsentHistory(t *testing.T) {
	var f Flaps
	gap := time.Second
	at := func(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
	f.Observe(at(0), "a", "1", gap)
	f.Observe(at(1), "a", "2", gap)
	f.Observe(at(2), "a", "3", gap)
	f.Prune(at(2.5), map[keyspace.TaskID]bool{}, gap) // row deleted by a close
	f.Observe(at(3), "a", "4", gap)                   // re-registered
	if !f.Flapping(at(3.5), "a", gap) {
		t.Error("restarts across a deleted row must still count")
	}
	f.Prune(at(14), map[keyspace.TaskID]bool{}, gap)
	if f.inc != nil && f.inc["a"] != "" {
		t.Error("history of an absent task is pruned after two windows")
	}
}
