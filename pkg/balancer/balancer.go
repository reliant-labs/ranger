// Package balancer is the pluggable rebalancing seam. A Balancer is a pure,
// deterministic function from the previous assignment, the job's eligible
// tasks and measured load to the next assignment. It does no I/O, so every
// balancer can be exercised in a simulator without a database or network.
//
// Built-in balancers register themselves by name from their own packages
// (weightedmove: "weighted-move", uniform: "uniform"); a job selects one with
// JobSpec.balancer. A third-party balancer is a package that calls Register
// from init and is blank-imported into the server binary.
package balancer

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Input is everything a balancer may base its decision on.
type Input struct {
	// Previous is the job's latest published assignment; nil when the job
	// has none yet (bootstrap).
	Previous *keyspace.Assignment
	// Tasks are the tasks eligible to hold slices: live and not draining.
	// Never empty — the caller does not invoke a balancer with no tasks.
	// Any task in Previous that is not here must lose all its slices.
	Tasks []keyspace.Task
	// Load is measured load per key range, as reported by tasks (possibly
	// against an older generation's slice boundaries). Ranges may overlap
	// when replicas both report; loads over the same keys add. Empty means
	// no measurements: treat load as proportional to key-space width.
	Load []keyspace.RangeLoad
	// MinReplicas and MaxReplicas bound tasks per slice; both >= 1 and
	// MinReplicas <= MaxReplicas. A balancer must not exceed the number of
	// tasks available: effective min is min(MinReplicas, len(Tasks)).
	MinReplicas int
	MaxReplicas int
	// MembershipOnly asks for the minimal change: repair slices whose
	// replicas left and the replica-count bounds, and nothing load-driven.
	// The control plane sets it when reacting to a task joining or leaving
	// between scheduled rebalances.
	MembershipOnly bool
}

// Result is a balancer's decision.
type Result struct {
	// Assignment is the proposed next assignment. Its Generation, JobID and
	// job name are set by the caller; a balancer leaves them as it found them
	// (or zero). Its Tasks map must contain exactly the tasks referenced by
	// its slices, taken from Input.Tasks. Stats.Imbalance, Stats.TotalLoad,
	// Stats.Balancer and Stats.Reason should be filled; KeyChurn, SliceCount
	// and TaskCount are recomputed by the caller.
	Assignment *keyspace.Assignment
	// Changed is false when the balancer decided the previous assignment
	// should stand; the caller then publishes nothing.
	Changed bool
}

// Balancer computes assignments. Implementations must be safe for
// concurrent use and deterministic: equal Inputs give equal Results.
type Balancer interface {
	Name() string
	Balance(in Input) (Result, error)
}

// Params are a balancer's free-form parameters, decoded from
// JobSpec.balancer_params (a google.protobuf.Struct): numbers arrive as
// float64, booleans as bool, strings as string.
type Params map[string]any

// Float returns p[key] as a float64, or def when absent. A present value of
// the wrong type, or a NaN or infinite one, is an error, so a typo'd config
// fails loudly.
func (p Params) Float(key string, def float64) (float64, error) {
	v, ok := p[key]
	if !ok {
		return def, nil
	}
	f, ok := v.(float64)
	if !ok {
		return 0, fmt.Errorf("balancer param %q: want a number, got %T", key, v)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("balancer param %q: want a finite number, got %v", key, f)
	}
	return f, nil
}

// maxParamInt is the largest integer parameter Int accepts: 2^53, the range
// in which a float64 (what JSON numbers arrive as) represents every integer.
const maxParamInt = 1 << 53

// Int returns p[key] as an int, or def when absent. A value that is not an
// integer, or whose magnitude exceeds 2^53, is an error.
func (p Params) Int(key string, def int) (int, error) {
	f, err := p.Float(key, float64(def))
	if err != nil {
		return 0, err
	}
	if f != math.Trunc(f) || math.Abs(f) > maxParamInt {
		return 0, fmt.Errorf("balancer param %q: want an integer in [-2^53, 2^53], got %v", key, f)
	}
	return int(f), nil
}

// Bool returns p[key] as a bool, or def when absent. A present value of
// another type is an error.
func (p Params) Bool(key string, def bool) (bool, error) {
	v, ok := p[key]
	if !ok {
		return def, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("balancer param %q: want a boolean, got %T", key, v)
	}
	return b, nil
}

// Factory builds a balancer from its parameters. It must reject unknown
// parameter names so misconfiguration is visible at UpdateJob time.
type Factory func(Params) (Balancer, error)

// Default is the balancer a job gets when JobSpec.balancer is empty.
const Default = "weighted-move"

var (
	mu        sync.RWMutex
	factories = map[string]Factory{}
)

// ErrUnknown is returned by New for a name nothing registered.
var ErrUnknown = errors.New("balancer: unknown balancer")

// Register makes a balancer available by name. It panics on a duplicate
// name: two packages claiming one name is a build mistake.
func Register(name string, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	if _, dup := factories[name]; dup {
		panic("balancer: Register called twice for " + name)
	}
	factories[name] = f
}

// New builds the named balancer ("" means Default).
func New(name string, p Params) (Balancer, error) {
	if name == "" {
		name = Default
	}
	mu.RLock()
	f, ok := factories[name]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w %q (registered: %v)", ErrUnknown, name, Names())
	}
	return f(p)
}

// Names lists the registered balancers, sorted.
func Names() []string {
	mu.RLock()
	defer mu.RUnlock()
	out := make([]string, 0, len(factories))
	for n := range factories {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
