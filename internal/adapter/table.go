package adapter

import (
	"slices"
	"sync/atomic"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// RoutingTable reduces an assignment to what routing needs, column-wise:
// range starts, each range's routable replicas (routing.RoutableReplicas: the
// Router's own filter) as indexes into a task table, and the replicas' state.
// The task table lists only tasks some range routes to, sorted by id so that
// equal assignments encode equally. min_replicas carries the assignment's:
// a client finds a range load-replicated (routing.LoadReplicated) when it
// lists more replicas than that.
func RoutingTable(a *keyspace.Assignment) *adapterv1.RoutingTable {
	n := len(a.Ranges)
	reps := make([][]routing.Replica, n)
	ids := make([]keyspace.TaskID, 0, len(a.Tasks))
	seen := make(map[keyspace.TaskID]bool, len(a.Tasks))
	total := 0
	for i := range a.Ranges {
		reps[i] = routing.RoutableReplicas(a, i)
		total += len(reps[i])
		for _, r := range reps[i] {
			if !seen[r.TaskID] {
				seen[r.TaskID] = true
				ids = append(ids, r.TaskID)
			}
		}
	}
	slices.Sort(ids)
	index := make(map[keyspace.TaskID]uint32, len(ids))
	t := &adapterv1.RoutingTable{
		Starts:         make([]uint64, n),
		ReplicaOffsets: make([]uint32, n+1),
		ReplicaTasks:   make([]uint32, 0, total),
		ReplicaSince:   make([]uint64, 0, total),
		RangeStates:    make([]adapterv1.ReplicaState, n),
		Tasks:          make([]*adapterv1.Task, len(ids)),
	}
	for i, id := range ids {
		index[id] = uint32(i)
		task := a.Tasks[id]
		t.Tasks[i] = &adapterv1.Task{TaskId: string(id), Address: task.Address, Zone: task.Zone}
	}
	t.MinReplicas = uint32(max(a.MinReplicas, 0))
	for i := range a.Ranges {
		t.Starts[i] = a.Ranges[i].Start
		for _, r := range reps[i] {
			t.ReplicaTasks = append(t.ReplicaTasks, index[r.TaskID])
			t.ReplicaSince = append(t.ReplicaSince, r.Since)
		}
		t.ReplicaOffsets[i+1] = uint32(len(t.ReplicaTasks))
		if len(reps[i]) > 0 {
			t.RangeStates[i] = replicaState(reps[i][0].State)
		}
	}
	return t
}

func replicaState(s keyspace.ReplicaState) adapterv1.ReplicaState {
	switch s {
	case keyspace.StateActive:
		return adapterv1.ReplicaState_REPLICA_STATE_ACTIVE
	case keyspace.StatePending:
		return adapterv1.ReplicaState_REPLICA_STATE_PENDING
	case keyspace.StateRevoking:
		return adapterv1.ReplicaState_REPLICA_STATE_REVOKING
	}
	return adapterv1.ReplicaState_REPLICA_STATE_UNSPECIFIED
}

// tableCache keeps the routing table of the newest assignment, so that every
// WatchAssignment stream sends one shared encoding instead of building its
// own. Assignments are immutable, so the pointer is the cache key.
type tableCache struct {
	cur atomic.Pointer[cachedTable]
}

type cachedTable struct {
	a *keyspace.Assignment
	t *adapterv1.RoutingTable
}

func (c *tableCache) get(a *keyspace.Assignment) *adapterv1.RoutingTable {
	if ct := c.cur.Load(); ct != nil && ct.a == a {
		return ct.t
	}
	t := RoutingTable(a)
	c.cur.Store(&cachedTable{a: a, t: t})
	return t
}

// routeProto converts a Route; the replica list is converted per call (a few
// replicas, at most max_replicas).
func routeProto(r routing.Route) *adapterv1.Route {
	out := &adapterv1.Route{
		SliceKey:   uint64(r.Key),
		TaskId:     string(r.TaskID),
		Address:    r.Address,
		Generation: r.Generation,
		Replicas:   make([]*adapterv1.Replica, len(r.Replicas)),
	}
	for i, rep := range r.Replicas {
		out.Replicas[i] = &adapterv1.Replica{
			TaskId: string(rep.TaskID), Address: rep.Address, Zone: rep.Zone, Since: rep.Since, State: replicaState(rep.State),
		}
	}
	return out
}

// rangesProto converts key ranges.
func rangesProto(rs []keyspace.Range) []*adapterv1.KeyRange {
	out := make([]*adapterv1.KeyRange, len(rs))
	for i, r := range rs {
		out[i] = &adapterv1.KeyRange{Start: r.Start, End: r.End}
	}
	return out
}
