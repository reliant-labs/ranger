package keyspace

import (
	"fmt"
	"math"
	"sort"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// ToProto encodes a as the wire Assignment. Tasks are emitted sorted by ID
// so the encoding of an assignment is deterministic. a must be valid: ToProto
// returns the Validate error otherwise, as it does for a replica whose Since
// is above a.Generation (not representable as an age).
func (a *Assignment) ToProto() (*sharedv1.Assignment, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	ids := make([]TaskID, 0, len(a.Tasks))
	for id := range a.Tasks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	index := make(map[TaskID]uint32, len(ids))
	tasks := make([]*sharedv1.AssignedTask, len(ids))
	for i, id := range ids {
		t := a.Tasks[id]
		index[id] = uint32(i)
		tasks[i] = &sharedv1.AssignedTask{TaskId: string(id), Incarnation: t.Incarnation, Address: t.Address, Zone: t.Zone}
	}
	nrep := 0
	for _, s := range a.Ranges {
		nrep += len(s.Replicas)
	}
	tbl := &sharedv1.RangeTable{
		StartDeltas:   make([]uint64, len(a.Ranges)),
		ReplicaCounts: make([]uint32, len(a.Ranges)),
		ReplicaTasks:  make([]uint32, 0, nrep),
		ReplicaSince:  make([]uint64, 0, nrep),
	}
	if a.Leased {
		// A LEASED assignment always carries states, even all-active ones:
		// their presence is how readers know leases apply.
		tbl.ReplicaStates = make([]sharedv1.ReplicaState, 0, nrep)
	}
	var prev uint64
	for i, s := range a.Ranges {
		tbl.StartDeltas[i] = s.Start - prev
		prev = s.Start
		tbl.ReplicaCounts[i] = uint32(len(s.Replicas))
		for _, r := range s.Replicas {
			ti, ok := index[r.Task]
			if !ok {
				return nil, fmt.Errorf("%w: range %d names unknown task %q", ErrInvalid, i, r.Task)
			}
			if r.Since > a.Generation {
				return nil, fmt.Errorf("%w: range %d task %q since generation %d is after the assignment's %d", ErrInvalid, i, r.Task, r.Since, a.Generation)
			}
			tbl.ReplicaTasks = append(tbl.ReplicaTasks, ti)
			tbl.ReplicaSince = append(tbl.ReplicaSince, a.Generation-r.Since)
			if a.Leased {
				tbl.ReplicaStates = append(tbl.ReplicaStates, stateToProto[r.State])
			}
		}
	}
	return &sharedv1.Assignment{
		JobId:       a.JobID,
		Job:         &sharedv1.JobRef{Namespace: a.Namespace, Name: a.JobName},
		Generation:  a.Generation,
		PublishId:   a.PublishID,
		MinReplicas: uint32(a.MinReplicas),
		Tasks:       tasks,
		Ranges:      tbl,
		Stats: &sharedv1.AssignmentStats{
			Imbalance:         a.Stats.Imbalance,
			MeasuredImbalance: a.Stats.MeasuredImbalance,
			KeyChurn:          a.Stats.KeyChurn,
			TotalLoad:         a.Stats.TotalLoad,
			RangeCount:        uint32(a.Stats.RangeCount),
			TaskCount:         uint32(a.Stats.TaskCount),
			Balancer:          a.Stats.Balancer,
			Reason:            a.Stats.Reason,
		},
	}, nil
}

// stateToProto is how a LEASED assignment encodes each state. An active
// replica is LEASED_ACTIVE, never ACTIVE: v0.1 readers accept only
// UNSPECIFIED and ACTIVE, so a LEASED assignment, made only of states 2-4,
// is refused by every reader that does not honor leases.
var stateToProto = [...]sharedv1.ReplicaState{
	StateActive:   sharedv1.ReplicaState_REPLICA_STATE_LEASED_ACTIVE,
	StatePending:  sharedv1.ReplicaState_REPLICA_STATE_PENDING,
	StateRevoking: sharedv1.ReplicaState_REPLICA_STATE_REVOKING,
}

// wireState is one accepted wire state: its meaning and whether it belongs
// to a LEASED assignment.
type wireState struct {
	state  ReplicaState
	leased bool
}

// stateFromProto maps every wire state a reader accepts. UNSPECIFIED and
// ACTIVE are an EVENTUAL assignment's (v0.1); the rest a LEASED one's.
var stateFromProto = map[sharedv1.ReplicaState]wireState{
	sharedv1.ReplicaState_REPLICA_STATE_UNSPECIFIED:   {StateActive, false},
	sharedv1.ReplicaState_REPLICA_STATE_ACTIVE:        {StateActive, false},
	sharedv1.ReplicaState_REPLICA_STATE_LEASED_ACTIVE: {StateActive, true},
	sharedv1.ReplicaState_REPLICA_STATE_PENDING:       {StatePending, true},
	sharedv1.ReplicaState_REPLICA_STATE_REVOKING:      {StateRevoking, true},
}

// MaxWireRanges bounds how many ranges FromProto accepts, so a corrupt or
// hostile message cannot make a decoder allocate without limit. Balancers cap
// an assignment well below it (weighted-move's max_total_ranges defaults to
// 1,000,000), and a million-range assignment already encodes to several MiB.
const MaxWireRanges = 4 << 20

// FromProto decodes and validates a wire Assignment. Capacity is not on the
// wire (it is a control-plane input), so decoded tasks carry Capacity 0.
func FromProto(p *sharedv1.Assignment) (*Assignment, error) {
	if p == nil {
		return nil, fmt.Errorf("%w: nil", ErrInvalid)
	}
	tbl := p.GetRanges()
	n := len(tbl.GetStartDeltas())
	if n > MaxWireRanges {
		return nil, fmt.Errorf("%w: %d ranges exceeds the limit of %d", ErrInvalid, n, MaxWireRanges)
	}
	if len(tbl.GetReplicaCounts()) != n {
		return nil, fmt.Errorf("%w: %d start deltas but %d replica counts", ErrInvalid, n, len(tbl.GetReplicaCounts()))
	}
	nrep := len(tbl.GetReplicaTasks())
	if len(tbl.GetReplicaSince()) != nrep {
		return nil, fmt.Errorf("%w: %d replica tasks but %d replica since values", ErrInvalid, nrep, len(tbl.GetReplicaSince()))
	}
	states := tbl.GetReplicaStates()
	leased := false
	if len(states) != 0 {
		if len(states) != nrep {
			return nil, fmt.Errorf("%w: %d replica tasks but %d replica states", ErrInvalid, nrep, len(states))
		}
		// Ignoring a state that means "stop serving" would be worse than
		// refusing the assignment, so a reader that sees a state it does not
		// know fails static instead. A table is LEASED or not as a whole.
		eventual := false
		for i, v := range states {
			ws, ok := stateFromProto[v]
			if !ok {
				return nil, fmt.Errorf("%w: replica %d has unsupported state %v", ErrInvalid, i, v)
			}
			leased, eventual = leased || ws.leased, eventual || !ws.leased
		}
		if leased && eventual {
			return nil, fmt.Errorf("%w: replica states mix LEASED states with ACTIVE/UNSPECIFIED", ErrInvalid)
		}
	}
	a := &Assignment{
		JobID:       p.GetJobId(),
		Namespace:   p.GetJob().GetNamespace(),
		JobName:     p.GetJob().GetName(),
		Generation:  p.GetGeneration(),
		Leased:      leased,
		PublishID:   p.GetPublishId(),
		MinReplicas: int(p.GetMinReplicas()),
		Tasks:       make(map[TaskID]Task, len(p.GetTasks())),
		Ranges:      make([]RangeAssignment, n),
	}
	ids := make([]TaskID, len(p.GetTasks()))
	for i, t := range p.GetTasks() {
		id := TaskID(t.GetTaskId())
		if id == "" {
			return nil, fmt.Errorf("%w: task %d has an empty id", ErrInvalid, i)
		}
		if _, dup := a.Tasks[id]; dup {
			return nil, fmt.Errorf("%w: task %q listed twice", ErrInvalid, id)
		}
		ids[i] = id
		a.Tasks[id] = Task{ID: id, Incarnation: t.GetIncarnation(), Address: t.GetAddress(), Zone: t.GetZone()}
	}
	var start uint64
	k := 0
	for i := 0; i < n; i++ {
		d := tbl.GetStartDeltas()[i]
		if (i == 0 && d != 0) || (i > 0 && (d == 0 || d >= Size-start)) {
			return nil, fmt.Errorf("%w: range %d start delta %d out of range", ErrInvalid, i, d)
		}
		start += d
		cnt := tbl.GetReplicaCounts()[i]
		if uint64(cnt) > uint64(nrep-k) {
			return nil, fmt.Errorf("%w: range %d claims %d replicas, only %d remain", ErrInvalid, i, cnt, nrep-k)
		}
		reps := make([]Replica, cnt)
		for j := range reps {
			ti := tbl.GetReplicaTasks()[k]
			if int(ti) >= len(ids) {
				return nil, fmt.Errorf("%w: range %d replica %d task index %d out of range", ErrInvalid, i, j, ti)
			}
			age := tbl.GetReplicaSince()[k]
			if age > a.Generation {
				return nil, fmt.Errorf("%w: range %d replica %d since age %d exceeds generation %d", ErrInvalid, i, j, age, a.Generation)
			}
			reps[j] = Replica{Task: ids[ti], Since: a.Generation - age}
			if len(states) != 0 {
				reps[j].State = stateFromProto[states[k]].state
			}
			k++
		}
		a.Ranges[i] = RangeAssignment{Start: start, Replicas: reps}
	}
	if k != nrep {
		return nil, fmt.Errorf("%w: %d replica entries but ranges claim %d", ErrInvalid, nrep, k)
	}
	if st := p.GetStats(); st != nil {
		a.Stats = Stats{
			Imbalance:         st.GetImbalance(),
			MeasuredImbalance: st.GetMeasuredImbalance(),
			KeyChurn:          st.GetKeyChurn(),
			TotalLoad:         st.GetTotalLoad(),
			RangeCount:        int(st.GetRangeCount()),
			TaskCount:         int(st.GetTaskCount()),
			Balancer:          st.GetBalancer(),
			Reason:            st.GetReason(),
		}
	}
	if err := a.Validate(); err != nil {
		return nil, err
	}
	return a, nil
}

// RangeLoad is measured load over a key range.
type RangeLoad struct {
	Range Range
	Load  float64
	// Task is the task that reported serving Load, when the load source
	// knows (rangelet, prometheus); empty when it does not (router). Load
	// over one range from several tasks (its replicas) comes as several
	// entries. Balancers ignore it; the control plane uses it to measure
	// how evenly the tasks were actually loaded (Stats.MeasuredImbalance).
	Task TaskID
	// Samples is how many measurements (RecordLoad calls) Load sums: what
	// tells a balancer how much of Load is sampling noise. 0 means unknown
	// (an older SDK, or a load source that does not count), never "none".
	// It is fractional once a report is clipped to a window or split
	// across ranges.
	Samples float64
}

// LoadFromProto decodes a wire LoadReport's per-range loads, dropping
// malformed ranges and non-finite or negative loads. Samples is carried as
// reported; 0 means the reporter did not count.
func LoadFromProto(p *sharedv1.LoadReport) []RangeLoad {
	out := make([]RangeLoad, 0, len(p.GetRanges()))
	for _, s := range p.GetRanges() {
		r := Range{Start: s.GetStart(), End: s.GetEnd()}
		if l := s.GetLoad(); r.Valid() && l >= 0 && !math.IsInf(l, 0) {
			out = append(out, RangeLoad{Range: r, Load: l, Samples: float64(s.GetSamples())})
		}
	}
	return out
}
