// Package routing is Ranger's client-side router (the Slicer paper's Clerk): given an
// application key it says which server task, and which replicas, currently
// serve it.
//
//	ck, err := routing.New(routing.Config{Config: rangerclient.Config{
//		Target: "https://ranger.example.com",
//		APIKey: key,
//		Job:    rangerclient.Job{Namespace: "prod", Name: "kvcache"},
//	}})
//	if err != nil { ... }
//	if err := ck.Start(ctx); err != nil { ... }
//	defer ck.Close()
//	if err := ck.Ready(ctx); err != nil { ... } // first assignment received
//	route, ok := ck.RouteString("user:42")
//	// send the request to route.Address
//
// The lifecycle is New (validate, no network), Start (follow the assignment in
// the background), Close; the Rangelet has the same shape.
//
// A Router follows the job's assignment in the background and routes from a
// local copy, so Route never touches the network. It fails static: if Ranger
// is unreachable, routing continues on the last assignment received, for as
// long as the process lives. Routing is advisory — a stale route at worst
// reaches a task that no longer owns the key, which the task (via
// rangelet.Owns) can bounce. A Router is safe for concurrent use.
package routing

import (
	"context"
	"math/rand/v2"
	"sync/atomic"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// Replica is one task serving a range.
type Replica struct {
	TaskID  keyspace.TaskID
	Address string
	Zone    string
	// Since is the generation from which the task has continuously held the
	// range.
	Since uint64
	// State is always keyspace.StateActive outside LEASED jobs. In a LEASED
	// job a route lists the range's ACTIVE replicas or, when it has none
	// (a handoff in progress), its PENDING ones: the incoming owner, which
	// can wait out the handoff (rangelet.WaitOwns). REVOKING replicas are
	// never routed to.
	State keyspace.ReplicaState
}

// Route is where a key should be sent.
type Route struct {
	// Key is the range key the route is for.
	Key keyspace.Key
	// TaskID and Address identify the replica chosen by the Picker.
	TaskID  keyspace.TaskID
	Address string
	// Replicas lists every replica serving the key's range, in assignment
	// order, including the chosen one, so callers can fail over. In a
	// LEASED job that is the range's ACTIVE replicas, or its PENDING ones
	// when none is ACTIVE; never a REVOKING one. The slice is shared and
	// must not be modified.
	Replicas []Replica
	// Generation is the assignment generation the route was computed from.
	Generation uint64
}

// Picker chooses which of a range's replicas serves key. It returns an index
// into replicas (never empty; a one-replica range does not call the Picker).
// It must be safe for concurrent use and fast, as it runs on every Route.
// An out-of-range result falls back to a random replica. replicas is shared
// and must not be modified or retained.
//
// A power-of-two-choices picker, for example, samples two replicas and
// returns the one with fewer outstanding requests from counters the
// application keeps.
type Picker func(key keyspace.Key, replicas []Replica) int

// UniformRandom is the default Picker: every replica is equally likely.
func UniformRandom(_ keyspace.Key, replicas []Replica) int { return rand.IntN(len(replicas)) }

// Config configures a Router. The embedded rangerclient.Config supplies the
// connection settings; set Prehashed there if the job uses PREHASHED keys.
type Config struct {
	rangerclient.Config
	// Picker chooses among a range's replicas. Nil means UniformRandom.
	Picker Picker
}

// Router routes keys to tasks. Create one with New, Start it and share it.
type Router struct {
	watcher *rangerclient.Watcher
	picker  Picker
	table   atomic.Pointer[table]
}

// table is the routing view of one assignment, built once when it arrives so
// that Route allocates nothing.
type table struct {
	gen      uint64
	assign   *keyspace.Assignment
	starts   []uint64
	replicas [][]Replica
}

func buildTable(a *keyspace.Assignment) *table {
	t := &table{
		gen:      a.Generation,
		assign:   a,
		starts:   make([]uint64, len(a.Ranges)),
		replicas: make([][]Replica, len(a.Ranges)),
	}
	for i, s := range a.Ranges {
		t.starts[i] = s.Start
		t.replicas[i] = routable(a, s.Replicas)
	}
	return t
}

// routable is the replicas a route offers for one range: every replica
// outside LEASED; in a LEASED assignment the ACTIVE ones, or the PENDING
// ones when none is ACTIVE. Validate guarantees a range has a replica that is
// not REVOKING, so the result is never empty.
func routable(a *keyspace.Assignment, reps []keyspace.Replica) []Replica {
	want := keyspace.StateActive
	if a.Leased {
		want = keyspace.StatePending
		for _, r := range reps {
			if r.State == keyspace.StateActive {
				want = keyspace.StateActive
				break
			}
		}
	}
	out := make([]Replica, 0, len(reps))
	for _, r := range reps {
		if r.State != want {
			continue
		}
		task := a.Tasks[r.Task]
		out = append(out, Replica{TaskID: r.Task, Address: task.Address, Zone: task.Zone, Since: r.Since, State: r.State})
	}
	return out
}

// find returns the index of the range containing k.
func (t *table) find(k uint64) int {
	lo, hi := 0, len(t.starts) // first start > k
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if t.starts[m] > k {
			hi = m
		} else {
			lo = m + 1
		}
	}
	return lo - 1
}

// New validates cfg and returns a Router. It does not touch the network; call
// Start. Until the first assignment arrives (see Ready) Route reports
// ok == false.
func New(cfg Config) (*Router, error) {
	w, err := rangerclient.NewWatcher(cfg.Config)
	if err != nil {
		return nil, err
	}
	c := &Router{watcher: w, picker: cfg.Picker}
	if c.picker == nil {
		c.picker = UniformRandom
	}
	w.OnApply(func(_, cur *keyspace.Assignment) { c.table.Store(buildTable(cur)) })
	return c, nil
}

// Start begins following the job's assignment in the background and returns
// at once; it does not wait for the first assignment (see Ready) and does not
// fail if the server is unreachable. The Router stops when ctx is done or
// Close is called. Start may be called once.
//
// ctx MUST outlive the Router. It is the lifetime of the background watch, not
// a timeout for Start: do not pass a request-scoped or short-lived context.
// Cancelling it before Close does not break routing (the last assignment keeps
// being served) but the assignment silently stops updating, so a warning is
// logged once when it happens.
func (c *Router) Start(ctx context.Context) error { return c.watcher.Start(ctx) }

// WaitGeneration blocks until the Router's assignment is at least generation
// gen, without polling; use it to wait for a route change you know is coming.
// It returns nil at once if the Router is already there, ctx.Err() if ctx ends
// first, and rangerclient.ErrClosed if the Router stops updating (Close, or a
// cancelled Start context) before reaching gen.
func (c *Router) WaitGeneration(ctx context.Context, gen uint64) error {
	return c.watcher.WaitGeneration(ctx, gen)
}

// Close stops following the assignment and waits for the background watch to
// end. Routing keeps working on the last assignment received. Close is
// idempotent, and valid without Start.
func (c *Router) Close() { c.watcher.Close() }

// Ready blocks until the first assignment has been received, ctx is done, or
// the Router is closed first (rangerclient.ErrClosed). Until then Route
// reports ok == false.
func (c *Router) Ready(ctx context.Context) error { return c.watcher.Ready(ctx) }

// Route returns where to send the application key key. The key is hashed
// with the job's hash function; it panics on a Prehashed Router, where only
// RouteKey is valid. ok is false until the first assignment arrives.
func (c *Router) Route(key []byte) (Route, bool) { return c.route(c.watcher.Hash(key)) }

// RouteString is Route for a string key, without copying it.
func (c *Router) RouteString(key string) (Route, bool) { return c.route(c.watcher.HashString(key)) }

// RouteKey is Route for a ready-made range key: the result of keyspace.Hash,
// or an application-computed hash on a Prehashed job.
func (c *Router) RouteKey(key keyspace.Key) (Route, bool) { return c.route(key) }

func (c *Router) route(k keyspace.Key) (Route, bool) {
	t := c.table.Load()
	if t == nil {
		return Route{}, false
	}
	reps := t.replicas[t.find(uint64(k))]
	i := 0
	if len(reps) > 1 {
		if i = c.picker(k, reps); i < 0 || i >= len(reps) {
			i = rand.IntN(len(reps))
		}
	}
	return Route{Key: k, TaskID: reps[i].TaskID, Address: reps[i].Address, Replicas: reps, Generation: t.gen}, true
}

// Assignment returns the assignment routes are computed from, or nil before
// the first. It is immutable.
func (c *Router) Assignment() *keyspace.Assignment {
	if t := c.table.Load(); t != nil {
		return t.assign
	}
	return nil
}

// Generation returns the generation of Assignment, 0 before the first.
func (c *Router) Generation() uint64 {
	if t := c.table.Load(); t != nil {
		return t.gen
	}
	return 0
}

// OnChange calls fn whenever the assignment changes, as (old, new); old is
// nil for the first assignment, and fn is called at once if one is already
// held. Calls are ordered and never concurrent with each other. If fn is
// slower than assignments arrive, intermediate generations are skipped but
// each call's old is the previous call's new. fn does not delay routing.
// The returned function unsubscribes.
func (c *Router) OnChange(fn func(old, new *keyspace.Assignment)) (cancel func()) {
	return c.watcher.Subscribe(fn)
}
