// Package weightedmove is the "weighted-move" balancer, Ranger's default: the
// load-balancing algorithm of Slicer (Adya et al., OSDI 2016, section 4.4.1)
// in five phases:
//
//  1. Reassign slices away from tasks that are no longer eligible.
//  2. Raise or lower replica counts into [MinReplicas, MaxReplicas].
//  3. Merge adjacent cold slices while there are more than
//     merge_slices_per_task slices per task, spending at most merge_churn of
//     the key space.
//  4. Weighted moves: greedily apply the move (reassign, add replica, remove
//     replica) off the hottest task with the best ratio of imbalance
//     reduction to key churn, until move_churn of the key space is spent.
//  5. Split slices at least split_hot_factor times as hot as the mean slice,
//     without changing their owners, while there are fewer than
//     split_slices_per_task slices per task.
//
// Where the paper is silent the choices are:
//
//   - Phases 1-2 place a slice on the coldest eligible task (by projected
//     utilization), hottest slice first, and shed excess replicas from the
//     hottest replica. They do not count against any churn budget.
//   - Load is projected onto slices by balancer.LoadProfile (uniform density
//     within a reported range; unreported keys take the mean density) and
//     split equally among a slice's replicas. Utilization is load divided by
//     task capacity.
//   - Churn is measured in fractions of the key space. A change of a slice's
//     replica set costs width x (replicas gained); a pure replica removal
//     costs width x lost / (replicas before), the affected share of its
//     routing. Phase 1-2 repairs are free.
//   - Merging: pairs are taken in ascending order of combined load. If the
//     two slices' replica sets differ, the narrower slice is moved onto the
//     wider one's tasks (free if they are already equal). "Maximum task load"
//     is the maximum utilization when phase 3 starts.
//   - Phase 4 benefit is the drop in the largest utilization among the tasks
//     the move touches, divided by the mean utilization (the paper's
//     "reduction in load imbalance for the affected tasks"); weight is
//     benefit / churn, recomputed every iteration. The destination is the
//     coldest task not already serving the slice. A move that does not fit
//     the remaining budget is skipped and scanning continues.
//   - Phase 5 splits at the midpoint, hottest first, and may split the halves
//     again in the same round while they still qualify; the mean slice load
//     is recomputed after every split.
//
// With no measured load (a fresh job, an idle job, or a failed load source)
// the load model is key-space width, as balancer.Input.Load documents, and
// the phases balance widths. Stats.Imbalance of such an assignment is 1, not
// the width imbalance: there is no load to be imbalanced about (see
// balancer.SetStats).
//
// max_total_slices caps the slices of the whole assignment: bootstrap and
// phase 5 never produce more, and phase 3 merges toward it (as a ceiling on
// the per-task merge floor) when a previous assignment is already above it.
//
// Every parameter has a documented range (Config.Validate): the balancer runs
// inside a process that serves every job, so no value inside the ranges may
// allocate or loop without bound.
//
// Extensions beyond the paper:
//
//   - bootstrap_slices_per_task sets how many slices per task a brand-new
//     job starts with.
//   - Hysteresis. The load-driven phases 3-5 run only when the imbalance
//     after phases 1-2 reaches the trigger, max(min_imbalance, the noise
//     threshold). With sample counts, phase 4 works down to the middle of
//     the band, 1 + (trigger - 1) / 2: stopping at the trigger would leave
//     the job one sampling wobble away from rebalancing again. Without
//     counts, phase 4 stops at min_imbalance as before.
//   - Noise awareness (noise_aware, on by default). When the load reports
//     carry sample counts (keyspace.RangeLoad.Samples: how many RecordLoad
//     calls a load sums), measured load is a sample with Poisson noise, and
//     even a perfectly even job of N tasks measures an imbalance of about
//     1 + sqrt(2 ln N) x sigma, sigma being the relative noise of one task's
//     load at the mean utilization. The noise threshold is 1 + noise_margin
//     times that excess, so the balancer does not act on imbalance it cannot
//     tell from noise; and phase 4 skips a move whose benefit is not
//     noise_margin times the noise of the load it moves (a slice measured
//     from a handful of requests). Without sample counts (older SDKs, the
//     prometheus and none load sources) none of this applies.
//   - Material improvement (min_improvement). The churn-costing phases 3-4
//     are kept only when they bring the projected imbalance below the
//     trigger or improve it by at least min_improvement (relative). When
//     moves reduce aggregate utilization spread without raising the peak,
//     that also counts as progress (several tasks may tie for hottest).
//     Otherwise the paid changes are undone, keeping only free merges and
//     splits. This avoids spending merge_churn at a hot-key plateau.
//
// The balancer is deterministic: ties are broken by task ID and key order,
// never by map iteration order.
package weightedmove

import (
	"fmt"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Name is the registered balancer name.
const Name = "weighted-move"

// Parameter names, as accepted in JobSpec.balancer_params.
const (
	ParamMergeSlicesPerTask     = "merge_slices_per_task"
	ParamSplitSlicesPerTask     = "split_slices_per_task"
	ParamMergeChurn             = "merge_churn"
	ParamMoveChurn              = "move_churn"
	ParamSplitHotFactor         = "split_hot_factor"
	ParamBootstrapSlicesPerTask = "bootstrap_slices_per_task"
	ParamMinImbalance           = "min_imbalance"
	ParamMaxTotalSlices         = "max_total_slices"
	ParamNoiseAware             = "noise_aware"
	ParamNoiseMargin            = "noise_margin"
	ParamMinImprovement         = "min_improvement"
)

// Bounds on the parameters. They exist because balancer_params come from a
// job's spec, so they are untrusted input to a process that serves every
// job: no value inside them may make a balancing step allocate or loop
// without bound.
const (
	// MaxSlicesPerTaskLimit bounds merge_slices_per_task,
	// split_slices_per_task and bootstrap_slices_per_task.
	MaxSlicesPerTaskLimit = balancer.MaxSlicesPerTask
	// MaxSplitHotFactor bounds split_hot_factor.
	MaxSplitHotFactor = 1e6
	// MaxMinImbalance bounds min_imbalance; a job that wants no
	// load-driven balancing at all should say so with churn budgets of 0.
	MaxMinImbalance = 1e3
	// MaxNoiseMargin bounds noise_margin.
	MaxNoiseMargin = 100.0
	// DefaultMaxTotalSlices is max_total_slices when unset (see
	// balancer.DefaultMaxTotalSlices for the sizing).
	DefaultMaxTotalSlices = balancer.DefaultMaxTotalSlices
)

// Config is the algorithm's constants. DefaultConfig holds the paper's.
type Config struct {
	// MergeSlicesPerTask: phase 3 runs while slices/tasks exceeds this.
	MergeSlicesPerTask int
	// SplitSlicesPerTask: phase 5 runs while slices/tasks is below this.
	SplitSlicesPerTask int
	// MergeChurn and MoveChurn are the phase 3 and phase 4 budgets, as
	// fractions of the key space.
	MergeChurn float64
	MoveChurn  float64
	// SplitHotFactor: a slice is split when its load is at least this many
	// times the mean slice load.
	SplitHotFactor float64
	// BootstrapSlicesPerTask is the slices per task a job with no previous
	// assignment starts with.
	BootstrapSlicesPerTask int
	// MinImbalance: load-driven phases are skipped below this imbalance
	// (the trigger, unless the noise threshold is higher).
	MinImbalance float64
	// NoiseAware makes the trigger and phase 4 account for sampling noise
	// when load reports carry sample counts.
	NoiseAware bool
	// NoiseMargin scales the expected noise: the noise threshold is
	// 1 + NoiseMargin x the noise excess, and a move must beat NoiseMargin x
	// the noise of the load it moves. 0 turns both off.
	NoiseMargin float64
	// MinImprovement is the relative improvement of projected imbalance a
	// round's churn-costing phases (3-4) must achieve to be kept, unless
	// they reach below the trigger.
	MinImprovement float64
	// MaxTotalSlices caps the number of slices in the whole assignment,
	// whatever the per-task limits say: bootstrap, and phase 5, never
	// produce more, and phase 3 merges toward it when an assignment is
	// already above it. It keeps the encoded assignment deliverable.
	MaxTotalSlices int
}

// DefaultConfig is the paper's constants (50, 150, 1%, 9%, 2x) plus
// bootstrap_slices_per_task 50 (the merge floor, so a fresh job neither
// merges nor splits at once), min_imbalance 1.05 (the digest's suggested
// hysteresis), max_total_slices DefaultMaxTotalSlices, noise awareness with
// a margin of 1.5 and a material improvement of 1%.
//
// A margin of 1.5 puts the noise threshold 1.5x the expected noise excess
// above 1: pure noise crosses it in well under 1% of rounds for N >= 10
// tasks. 1% improvement is well inside what any real move round achieves
// (see docs/simulation.md).
func DefaultConfig() Config {
	return Config{
		MergeSlicesPerTask:     50,
		SplitSlicesPerTask:     150,
		MergeChurn:             0.01,
		MoveChurn:              0.09,
		SplitHotFactor:         2.0,
		BootstrapSlicesPerTask: 50,
		MinImbalance:           1.05,
		MaxTotalSlices:         DefaultMaxTotalSlices,
		NoiseAware:             true,
		NoiseMargin:            1.5,
		MinImprovement:         0.01,
	}
}

// Validate checks c's internal consistency and bounds (see the Max*
// constants). Every field must be finite and inside its range; a Config that
// passes can be balanced with, whatever the job's size, without unbounded
// memory or time.
func (c Config) Validate() error {
	switch {
	case c.MergeSlicesPerTask < 1 || c.MergeSlicesPerTask > MaxSlicesPerTaskLimit:
		return fmt.Errorf("%s must be in [1, %d], got %d", ParamMergeSlicesPerTask, MaxSlicesPerTaskLimit, c.MergeSlicesPerTask)
	case c.SplitSlicesPerTask < c.MergeSlicesPerTask:
		return fmt.Errorf("%s (%d) must be >= %s (%d)", ParamSplitSlicesPerTask, c.SplitSlicesPerTask, ParamMergeSlicesPerTask, c.MergeSlicesPerTask)
	case c.SplitSlicesPerTask > MaxSlicesPerTaskLimit:
		return fmt.Errorf("%s must be <= %d, got %d", ParamSplitSlicesPerTask, MaxSlicesPerTaskLimit, c.SplitSlicesPerTask)
	case !(c.MergeChurn >= 0 && c.MergeChurn <= 1):
		return fmt.Errorf("%s must be in [0, 1] (0 disables the phase), got %v", ParamMergeChurn, c.MergeChurn)
	case !(c.MoveChurn >= 0 && c.MoveChurn <= 1):
		return fmt.Errorf("%s must be in [0, 1] (0 disables the phase), got %v", ParamMoveChurn, c.MoveChurn)
	case !(c.SplitHotFactor >= 1 && c.SplitHotFactor <= MaxSplitHotFactor):
		return fmt.Errorf("%s must be in [1, %g], got %v", ParamSplitHotFactor, MaxSplitHotFactor, c.SplitHotFactor)
	case c.BootstrapSlicesPerTask < 1 || c.BootstrapSlicesPerTask > c.SplitSlicesPerTask:
		return fmt.Errorf("%s must be in [1, %s=%d], got %d", ParamBootstrapSlicesPerTask, ParamSplitSlicesPerTask, c.SplitSlicesPerTask, c.BootstrapSlicesPerTask)
	case !(c.MinImbalance >= 1 && c.MinImbalance <= MaxMinImbalance):
		return fmt.Errorf("%s must be in [1, %g], got %v", ParamMinImbalance, MaxMinImbalance, c.MinImbalance)
	case c.MaxTotalSlices < 1 || c.MaxTotalSlices > keyspace.MaxWireSlices:
		return fmt.Errorf("%s must be in [1, %d], got %d", ParamMaxTotalSlices, keyspace.MaxWireSlices, c.MaxTotalSlices)
	case !(c.NoiseMargin >= 0 && c.NoiseMargin <= MaxNoiseMargin):
		return fmt.Errorf("%s must be in [0, %g], got %v", ParamNoiseMargin, MaxNoiseMargin, c.NoiseMargin)
	case !(c.MinImprovement >= 0 && c.MinImprovement <= 1):
		return fmt.Errorf("%s must be in [0, 1], got %v", ParamMinImprovement, c.MinImprovement)
	}
	return nil
}

func (c Config) sliceLimit(perTask, n int) int {
	return balancer.SliceLimit(perTask, n, c.MaxTotalSlices)
}

func init() { balancer.Register(Name, New) }

// Balancer implements balancer.Balancer.
type Balancer struct{ cfg Config }

// New is the balancer.Factory; it rejects unknown parameters.
func New(p balancer.Params) (balancer.Balancer, error) {
	cfg, err := ConfigFromParams(p)
	if err != nil {
		return nil, err
	}
	return NewWithConfig(cfg)
}

// ConfigFromParams overlays p on DefaultConfig and validates the result.
func ConfigFromParams(p balancer.Params) (Config, error) {
	if err := balancer.CheckParams(Name, p,
		ParamMergeSlicesPerTask, ParamSplitSlicesPerTask, ParamMergeChurn, ParamMoveChurn,
		ParamSplitHotFactor, ParamBootstrapSlicesPerTask, ParamMinImbalance, ParamMaxTotalSlices,
		ParamNoiseAware, ParamNoiseMargin, ParamMinImprovement); err != nil {
		return Config{}, err
	}
	c := DefaultConfig()
	var err error
	if c.MergeSlicesPerTask, err = p.Int(ParamMergeSlicesPerTask, c.MergeSlicesPerTask); err != nil {
		return Config{}, err
	}
	if c.SplitSlicesPerTask, err = p.Int(ParamSplitSlicesPerTask, c.SplitSlicesPerTask); err != nil {
		return Config{}, err
	}
	if c.MergeChurn, err = p.Float(ParamMergeChurn, c.MergeChurn); err != nil {
		return Config{}, err
	}
	if c.MoveChurn, err = p.Float(ParamMoveChurn, c.MoveChurn); err != nil {
		return Config{}, err
	}
	if c.SplitHotFactor, err = p.Float(ParamSplitHotFactor, c.SplitHotFactor); err != nil {
		return Config{}, err
	}
	if c.BootstrapSlicesPerTask, err = p.Int(ParamBootstrapSlicesPerTask, c.BootstrapSlicesPerTask); err != nil {
		return Config{}, err
	}
	if c.MinImbalance, err = p.Float(ParamMinImbalance, c.MinImbalance); err != nil {
		return Config{}, err
	}
	if c.MaxTotalSlices, err = p.Int(ParamMaxTotalSlices, c.MaxTotalSlices); err != nil {
		return Config{}, err
	}
	if c.NoiseAware, err = p.Bool(ParamNoiseAware, c.NoiseAware); err != nil {
		return Config{}, err
	}
	if c.NoiseMargin, err = p.Float(ParamNoiseMargin, c.NoiseMargin); err != nil {
		return Config{}, err
	}
	if c.MinImprovement, err = p.Float(ParamMinImprovement, c.MinImprovement); err != nil {
		return Config{}, err
	}
	if err := c.Validate(); err != nil {
		return Config{}, fmt.Errorf("balancer %q: %w", Name, err)
	}
	return c, nil
}

// NewWithConfig builds a balancer from an explicit Config.
func NewWithConfig(c Config) (*Balancer, error) {
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("balancer %q: %w", Name, err)
	}
	return &Balancer{cfg: c}, nil
}

// Name implements balancer.Balancer.
func (*Balancer) Name() string { return Name }

// Balance implements balancer.Balancer.
func (b *Balancer) Balance(in balancer.Input) (balancer.Result, error) {
	if err := balancer.CheckInput(in); err != nil {
		return balancer.Result{}, err
	}
	tasks := balancer.SortedTasks(in.Tasks)
	minReps, maxReps := balancer.ReplicaBounds(in)
	prof := balancer.NewLoadProfile(in.Load)
	st := newState(tasks, prof, minReps, maxReps)
	if b.cfg.NoiseAware && b.cfg.NoiseMargin > 0 && prof.Measured() {
		st.samples = balancer.NewSampleProfile(in.Load)
	}

	var rep report
	if in.Previous == nil || len(in.Previous.Slices) == 0 {
		st.bootstrap(max(b.cfg.sliceLimit(b.cfg.BootstrapSlicesPerTask, len(tasks)), 1))
		rep.bootstrap = true
	} else {
		rep.orphaned = st.fromPrevious(in.Previous)
		rep.repaired = st.repair() // phases 1 and 2
	}
	rep.before = st.imbalance()
	rep.noise = st.noiseExcess()
	trigger := max(b.cfg.MinImbalance, 1+b.cfg.NoiseMargin*rep.noise)
	stopAt := trigger
	if rep.noise > 0 {
		stopAt = 1 + (trigger-1)/2
	}
	rep.trigger = trigger

	// Phase 3 is also how an assignment above max_total_slices (the operator
	// lowered the cap, or it was published under a looser one) heals: it is
	// merged down to the cap whatever the imbalance, within merge_churn.
	mergeBudget := b.cfg.MergeChurn
	if !in.MembershipOnly && len(st.slices) > b.cfg.MaxTotalSlices {
		rep.merged, rep.mergeChurn = st.shrink(mergeBudget, b.cfg.MaxTotalSlices)
		mergeBudget -= rep.mergeChurn
	}
	if !in.MembershipOnly && rep.before >= trigger {
		mergeLimit := b.cfg.sliceLimit(b.cfg.MergeSlicesPerTask, len(tasks))
		snap := st.snapshot()
		before := st.imbalance()                                                         // the mandatory cap shrink is not part of the tentative pass
		m, c := st.merge(mergeBudget, mergeLimit)                                        // phase 3
		moves, moveChurn := st.weightedMoves(b.cfg.MoveChurn, stopAt, b.cfg.NoiseMargin) // phase 4
		st.recompute()
		// Several tasks can tie for hottest. Keep locally useful moves even
		// when a tight budget leaves the global max unchanged, e.g. loading
		// an idle joiner. A merge-only pass must not spend churn that way.
		if after := st.imbalance(); c+moveChurn > 0 && after >= trigger && !st.materialProgress(snap, before, after, b.cfg.MinImprovement, moves) {
			// Not worth its churn: keep only what is free.
			st.restore(snap)
			m, c = st.merge(0, mergeLimit)
			moves, moveChurn = 0, 0
			rep.held = true
		}
		rep.merged, rep.mergeChurn = rep.merged+m, rep.mergeChurn+c
		rep.moves, rep.moveChurn = moves, moveChurn
		rep.splits = st.split(b.cfg.SplitHotFactor, b.cfg.sliceLimit(b.cfg.SplitSlicesPerTask, len(tasks))) // phase 5
		rep.loadDriven = true
	}

	st.recompute()
	rep.after = st.imbalance()
	reason := rep.String(in.MembershipOnly)

	next := balancer.AssignmentOf(in.Previous, st.usedTasks(), st.toSlices())
	if in.Previous != nil && len(in.Previous.Slices) > 0 && balancer.SameAssignment(in.Previous, next) {
		return balancer.UnchangedWithImbalance(in.Previous, tasks, rep.after, prof, Name, "unchanged: "+reason)
	}
	balancer.SetStats(next, rep.after, prof, Name, reason)
	return balancer.Result{Assignment: next, Changed: true}, nil
}

type report struct {
	bootstrap, loadDriven bool
	held                  bool    // phases 3-4 undone as immaterial
	noise, trigger        float64 // noise excess (0: unknown) and the trigger used
	orphaned, repaired    int
	merged, moves, splits int
	mergeChurn, moveChurn float64
	before, after         float64
}

func (r report) String(membershipOnly bool) string {
	switch {
	case r.bootstrap && !r.loadDriven:
		return fmt.Sprintf("bootstrap; imbalance %.3f", r.after)
	case membershipOnly:
		return fmt.Sprintf("membership: %d slices lost replicas, %d repaired; imbalance %.3f", r.orphaned, r.repaired, r.after)
	case !r.loadDriven:
		return fmt.Sprintf("repaired %d slices (%d lost replicas), merged %d; imbalance %.3f below threshold%s", r.repaired, r.orphaned, r.merged, r.after, r.noiseNote())
	}
	held := ""
	if r.held {
		held = "; moves held: improvement below min_improvement"
	}
	return fmt.Sprintf("repaired %d, merged %d (churn %.4f), moved %d (churn %.4f), split %d; imbalance %.3f -> %.3f%s%s",
		r.repaired, r.merged, r.mergeChurn, r.moves, r.moveChurn, r.splits, r.before, r.after, held, r.noiseNote())
}

// noiseNote describes the noise threshold when one was in force.
func (r report) noiseNote() string {
	if r.noise <= 0 {
		return ""
	}
	return fmt.Sprintf(" (noise excess %.3f, trigger %.3f)", r.noise, r.trigger)
}
