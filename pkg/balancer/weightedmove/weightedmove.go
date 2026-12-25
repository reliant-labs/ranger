// Package weightedmove is the "weighted-move" balancer, Ranger's default: the
// load-balancing algorithm of Slicer (Adya et al., OSDI 2016, section 4.4.1)
// in five phases:
//
//  1. Reassign ranges away from tasks that are no longer eligible.
//  2. Raise or lower replica counts into [MinReplicas, MaxReplicas].
//  3. Merge adjacent cold ranges while there are more than
//     merge_ranges_per_task ranges per task, spending at most merge_churn of
//     the key space.
//  4. Weighted moves: greedily apply the move (reassign, add replica, remove
//     replica) off the hottest task with the best ratio of imbalance
//     reduction to key churn, until move_churn of the key space is spent.
//  5. Split ranges at least split_hot_factor times as hot as the mean range,
//     without changing their owners, while there are fewer than
//     split_ranges_per_task ranges per task.
//
// Where the paper is silent the choices are:
//
//   - Phases 1-2 place a range on the coldest eligible task (by projected
//     utilization), hottest range first, and shed excess replicas from the
//     hottest replica. They do not count against any churn budget.
//   - Load is projected onto ranges by balancer.LoadProfile (uniform density
//     within a reported range; unreported keys take the mean density) and
//     split equally among a range's replicas. Utilization is load divided by
//     task capacity. Load reported on ranges that have since been split is
//     first divided the way narrower, newer reports measured it (alignLoad).
//   - Churn is measured in fractions of the key space. A change of a range's
//     replica set costs width x (replicas gained); a pure replica removal
//     costs width x lost / (replicas before), the affected share of its
//     routing. Phase 1-2 repairs are free.
//   - Merging: pairs are taken in ascending order of combined load. If the
//     two ranges' replica sets differ, the narrower range is moved onto the
//     wider one's tasks (free if they are already equal). "Maximum task load"
//     is the maximum utilization when phase 3 starts.
//   - Phase 4 benefit is the drop in the largest utilization among the tasks
//     the move touches, divided by the mean utilization (the paper's
//     "reduction in load imbalance for the affected tasks"); weight is
//     benefit / churn, recomputed every iteration. The destination is the
//     coldest task not already serving the range. A move that does not fit
//     the remaining budget is skipped and scanning continues.
//   - Phase 5 splits at the midpoint, hottest first, and may split the halves
//     again in the same round while they still qualify; the mean range load
//     is recomputed after every split.
//
// With no measured load (a fresh job, an idle job, or a failed load source)
// the load model is key-space width, as balancer.Input.Load documents, and
// the phases balance widths. Stats.Imbalance of such an assignment is 1, not
// the width imbalance: there is no load to be imbalanced about (see
// balancer.SetStats).
//
// max_total_ranges caps the ranges of the whole assignment: bootstrap and
// phase 5 never produce more, and phase 3 merges toward it (as a ceiling on
// the per-task merge floor) when a previous assignment is already above it.
//
// Every parameter has a documented range (Config.Validate): the balancer runs
// inside a process that serves every job, so no value inside the ranges may
// allocate or loop without bound.
//
// Extensions beyond the paper:
//
//   - bootstrap_ranges_per_task sets how many ranges per task a brand-new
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
//     noise_margin times the noise of the load it moves (a range measured
//     from a handful of requests). Without sample counts (older SDKs, the
//     prometheus and none load sources) none of this applies.
//   - Material improvement (min_improvement). The churn-costing phases 3-4
//     are kept only when they bring the projected imbalance below the
//     trigger or improve it by at least min_improvement (relative). When
//     moves reduce aggregate utilization spread without raising the peak,
//     that also counts as progress (several tasks may tie for hottest).
//     Otherwise the paid changes are undone, keeping only free merges and
//     splits. This avoids spending merge_churn at a hot-key plateau.
//   - Hot-range replication (docs/design/hot-range-replication.md), when
//     max_replicas exceeds min_replicas. A range is hot when its load per
//     replica exceeds replicate_above times the fair load of the largest
//     task (total load x its share of capacity): no task could hold it
//     alone. A cooling step, before the trigger is evaluated, removes
//     replicas above min_replicas from every range whose load per replica
//     after the removal is at most unreplicate_below times that fair load.
//     On load-driven rounds a replicate step then raises every hot range to
//     the replica count that makes it not hot (capped at max_replicas),
//     committed whatever phase 4 achieves, so a hot range never waits for an
//     add-replica move to pay off. Phase 4 adds a replica only to a hot range
//     and removes one only where cooling would. The band between the two
//     thresholds keeps a replica count from flapping; with sample counts a
//     replica is added on the lower confidence bound of the range's load and
//     removed on the upper one. Both steps spend move_churn (cooling first),
//     and neither runs on membership-only rounds or without measured load
//     (fail static: a lost load source keeps a hot key replicated).
//     replicate_above 0 is the paper's phase 4, with neither step.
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
	ParamMergeRangesPerTask     = "merge_ranges_per_task"
	ParamSplitRangesPerTask     = "split_ranges_per_task"
	ParamMergeChurn             = "merge_churn"
	ParamMoveChurn              = "move_churn"
	ParamSplitHotFactor         = "split_hot_factor"
	ParamBootstrapRangesPerTask = "bootstrap_ranges_per_task"
	ParamMinImbalance           = "min_imbalance"
	ParamMaxTotalRanges         = "max_total_ranges"
	ParamNoiseAware             = "noise_aware"
	ParamNoiseMargin            = "noise_margin"
	ParamMinImprovement         = "min_improvement"
	ParamReplicateAbove         = "replicate_above"
	ParamUnreplicateBelow       = "unreplicate_below"
)

// Bounds on the parameters. They exist because balancer_params come from a
// job's spec, so they are untrusted input to a process that serves every
// job: no value inside them may make a balancing step allocate or loop
// without bound.
const (
	// MaxRangesPerTaskLimit bounds merge_ranges_per_task,
	// split_ranges_per_task and bootstrap_ranges_per_task.
	MaxRangesPerTaskLimit = balancer.MaxRangesPerTask
	// MaxSplitHotFactor bounds split_hot_factor.
	MaxSplitHotFactor = 1e6
	// MaxMinImbalance bounds min_imbalance; a job that wants no
	// load-driven balancing at all should say so with churn budgets of 0.
	MaxMinImbalance = 1e3
	// MaxNoiseMargin bounds noise_margin.
	MaxNoiseMargin = 100.0
	// MaxReplicateAbove bounds replicate_above.
	MaxReplicateAbove = 1e6
	// DefaultMaxTotalRanges is max_total_ranges when unset (see
	// balancer.DefaultMaxTotalRanges for the sizing).
	DefaultMaxTotalRanges = balancer.DefaultMaxTotalRanges
)

// Config is the algorithm's constants. DefaultConfig holds the paper's.
type Config struct {
	// MergeRangesPerTask: phase 3 runs while ranges/tasks exceeds this.
	MergeRangesPerTask int
	// SplitRangesPerTask: phase 5 runs while ranges/tasks is below this.
	SplitRangesPerTask int
	// MergeChurn and MoveChurn are the phase 3 and phase 4 budgets, as
	// fractions of the key space.
	MergeChurn float64
	MoveChurn  float64
	// SplitHotFactor: a range is split when its load is at least this many
	// times the mean range load.
	SplitHotFactor float64
	// BootstrapRangesPerTask is the ranges per task a job with no previous
	// assignment starts with.
	BootstrapRangesPerTask int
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
	// MaxTotalRanges caps the number of ranges in the whole assignment,
	// whatever the per-task limits say: bootstrap, and phase 5, never
	// produce more, and phase 3 merges toward it when an assignment is
	// already above it. It keeps the encoded assignment deliverable.
	MaxTotalRanges int
	// ReplicateAbove: a range gains replicas (the replicate step, phase 4)
	// while its load per replica exceeds this many times the largest
	// task's fair load. 0 is the paper's phase 4: no replicate or cooling
	// step, and add/remove-replica moves compete on weight alone.
	ReplicateAbove float64
	// UnreplicateBelow: a range above min_replicas loses replicas (the
	// cooling step) while its load per replica after a removal is at most
	// this many times the largest task's fair load. 0 disables cooling;
	// otherwise it must be below ReplicateAbove, the band between them
	// being the hysteresis.
	UnreplicateBelow float64
}

// DefaultConfig is the paper's constants (50, 150, 1%, 9%, 2x) plus
// bootstrap_ranges_per_task 50 (the merge floor, so a fresh job neither
// merges nor splits at once), min_imbalance 1.05 (the digest's suggested
// hysteresis), max_total_ranges DefaultMaxTotalRanges, noise awareness with
// a margin of 1.5, a material improvement of 1%, and replication of ranges
// above 1x the fair load of a task down to below 0.5x (a 2x band).
//
// A margin of 1.5 puts the noise threshold 1.5x the expected noise excess
// above 1: pure noise crosses it in well under 1% of rounds for N >= 10
// tasks. 1% improvement is well inside what any real move round achieves
// (see docs/simulation.md).
func DefaultConfig() Config {
	return Config{
		MergeRangesPerTask:     50,
		SplitRangesPerTask:     150,
		MergeChurn:             0.01,
		MoveChurn:              0.09,
		SplitHotFactor:         2.0,
		BootstrapRangesPerTask: 50,
		MinImbalance:           1.05,
		MaxTotalRanges:         DefaultMaxTotalRanges,
		NoiseAware:             true,
		NoiseMargin:            1.5,
		MinImprovement:         0.01,
		ReplicateAbove:         1.0,
		UnreplicateBelow:       0.5,
	}
}

// Validate checks c's internal consistency and bounds (see the Max*
// constants). Every field must be finite and inside its range; a Config that
// passes can be balanced with, whatever the job's size, without unbounded
// memory or time.
func (c Config) Validate() error {
	switch {
	case c.MergeRangesPerTask < 1 || c.MergeRangesPerTask > MaxRangesPerTaskLimit:
		return fmt.Errorf("%s must be in [1, %d], got %d", ParamMergeRangesPerTask, MaxRangesPerTaskLimit, c.MergeRangesPerTask)
	case c.SplitRangesPerTask < c.MergeRangesPerTask:
		return fmt.Errorf("%s (%d) must be >= %s (%d)", ParamSplitRangesPerTask, c.SplitRangesPerTask, ParamMergeRangesPerTask, c.MergeRangesPerTask)
	case c.SplitRangesPerTask > MaxRangesPerTaskLimit:
		return fmt.Errorf("%s must be <= %d, got %d", ParamSplitRangesPerTask, MaxRangesPerTaskLimit, c.SplitRangesPerTask)
	case !(c.MergeChurn >= 0 && c.MergeChurn <= 1):
		return fmt.Errorf("%s must be in [0, 1] (0 disables the phase), got %v", ParamMergeChurn, c.MergeChurn)
	case !(c.MoveChurn >= 0 && c.MoveChurn <= 1):
		return fmt.Errorf("%s must be in [0, 1] (0 disables the phase), got %v", ParamMoveChurn, c.MoveChurn)
	case !(c.SplitHotFactor >= 1 && c.SplitHotFactor <= MaxSplitHotFactor):
		return fmt.Errorf("%s must be in [1, %g], got %v", ParamSplitHotFactor, MaxSplitHotFactor, c.SplitHotFactor)
	case c.BootstrapRangesPerTask < 1 || c.BootstrapRangesPerTask > c.SplitRangesPerTask:
		return fmt.Errorf("%s must be in [1, %s=%d], got %d", ParamBootstrapRangesPerTask, ParamSplitRangesPerTask, c.SplitRangesPerTask, c.BootstrapRangesPerTask)
	case !(c.MinImbalance >= 1 && c.MinImbalance <= MaxMinImbalance):
		return fmt.Errorf("%s must be in [1, %g], got %v", ParamMinImbalance, MaxMinImbalance, c.MinImbalance)
	case c.MaxTotalRanges < 1 || c.MaxTotalRanges > keyspace.MaxWireRanges:
		return fmt.Errorf("%s must be in [1, %d], got %d", ParamMaxTotalRanges, keyspace.MaxWireRanges, c.MaxTotalRanges)
	case !(c.NoiseMargin >= 0 && c.NoiseMargin <= MaxNoiseMargin):
		return fmt.Errorf("%s must be in [0, %g], got %v", ParamNoiseMargin, MaxNoiseMargin, c.NoiseMargin)
	case !(c.MinImprovement >= 0 && c.MinImprovement <= 1):
		return fmt.Errorf("%s must be in [0, 1], got %v", ParamMinImprovement, c.MinImprovement)
	case !(c.ReplicateAbove >= 0 && c.ReplicateAbove <= MaxReplicateAbove):
		return fmt.Errorf("%s must be in [0, %g], got %v", ParamReplicateAbove, MaxReplicateAbove, c.ReplicateAbove)
	case !(c.UnreplicateBelow == 0 || (c.UnreplicateBelow > 0 && c.UnreplicateBelow < c.ReplicateAbove)):
		return fmt.Errorf("%s must be 0 (no cooling) or in (0, %s=%v), got %v", ParamUnreplicateBelow, ParamReplicateAbove, c.ReplicateAbove, c.UnreplicateBelow)
	}
	return nil
}

func (c Config) rangeLimit(perTask, n int) int {
	return balancer.RangeLimit(perTask, n, c.MaxTotalRanges)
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
		ParamMergeRangesPerTask, ParamSplitRangesPerTask, ParamMergeChurn, ParamMoveChurn,
		ParamSplitHotFactor, ParamBootstrapRangesPerTask, ParamMinImbalance, ParamMaxTotalRanges,
		ParamNoiseAware, ParamNoiseMargin, ParamMinImprovement, ParamReplicateAbove, ParamUnreplicateBelow); err != nil {
		return Config{}, err
	}
	c := DefaultConfig()
	var err error
	if c.MergeRangesPerTask, err = p.Int(ParamMergeRangesPerTask, c.MergeRangesPerTask); err != nil {
		return Config{}, err
	}
	if c.SplitRangesPerTask, err = p.Int(ParamSplitRangesPerTask, c.SplitRangesPerTask); err != nil {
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
	if c.BootstrapRangesPerTask, err = p.Int(ParamBootstrapRangesPerTask, c.BootstrapRangesPerTask); err != nil {
		return Config{}, err
	}
	if c.MinImbalance, err = p.Float(ParamMinImbalance, c.MinImbalance); err != nil {
		return Config{}, err
	}
	if c.MaxTotalRanges, err = p.Int(ParamMaxTotalRanges, c.MaxTotalRanges); err != nil {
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
	if c.ReplicateAbove, err = p.Float(ParamReplicateAbove, c.ReplicateAbove); err != nil {
		return Config{}, err
	}
	if c.UnreplicateBelow, err = p.Float(ParamUnreplicateBelow, c.UnreplicateBelow); err != nil {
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
	load := in.Load
	if in.Previous != nil {
		// The window may still hold reports made before ranges were split.
		load = alignLoad(in.Previous.Ranges, load)
	}
	prof := balancer.NewLoadProfile(load)
	st := newState(tasks, prof, minReps, maxReps)
	st.replicateAbove, st.unreplicateBelow = b.cfg.ReplicateAbove, b.cfg.UnreplicateBelow
	if b.cfg.NoiseAware && b.cfg.NoiseMargin > 0 && prof.Measured() {
		st.samples = balancer.NewSampleProfile(load)
	}

	var rep report
	if in.Previous == nil || len(in.Previous.Ranges) == 0 {
		st.bootstrap(max(b.cfg.rangeLimit(b.cfg.BootstrapRangesPerTask, len(tasks)), 1))
		rep.bootstrap = true
	} else {
		rep.orphaned = st.fromPrevious(in.Previous)
		rep.repaired = st.repair() // phases 1 and 2
	}
	st.fair = st.fairLoad()
	st.noiseMargin = b.cfg.NoiseMargin
	st.perSample = st.loadPerSample()
	rep.noise = st.noiseExcess()
	trigger := max(b.cfg.MinImbalance, 1+b.cfg.NoiseMargin*rep.noise)
	stopAt := trigger
	if rep.noise > 0 {
		stopAt = 1 + (trigger-1)/2
	}
	rep.trigger = trigger

	// The cooling step runs whatever the imbalance (a hot spot that went
	// away leaves a balanced job with replicas it no longer needs), but
	// never on a membership-only round or without measured load: with the
	// load source down, a hot key keeps its replicas (fail static). It
	// spends move_churn first; phase 4 gets the rest.
	moveBudget := b.cfg.MoveChurn
	if !in.MembershipOnly && prof.Measured() {
		rep.unreplicated, rep.coolChurn = st.cool(moveBudget)
		moveBudget -= rep.coolChurn
	}
	rep.before = st.imbalance()

	// Phase 3 is also how an assignment above max_total_ranges (the operator
	// lowered the cap, or it was published under a looser one) heals: it is
	// merged down to the cap whatever the imbalance, within merge_churn.
	mergeBudget := b.cfg.MergeChurn
	if !in.MembershipOnly && len(st.ranges) > b.cfg.MaxTotalRanges {
		rep.merged, rep.mergeChurn = st.shrink(mergeBudget, b.cfg.MaxTotalRanges)
		mergeBudget -= rep.mergeChurn
	}
	if !in.MembershipOnly && rep.before >= trigger {
		// The replicate step is committed like cooling, outside the
		// tentative phases 3-4: a new replica usually lands on a task
		// still holding its share of background, so the round's imbalance
		// may get worse before phase 4 (this round and the next) sheds that
		// task's other ranges. Undoing it as immaterial would leave the hot
		// range short of replicas for good.
		if prof.Measured() {
			rep.replicated, rep.replicateChurn = st.replicate(moveBudget)
			moveBudget -= rep.replicateChurn
		}
		mergeLimit := b.cfg.rangeLimit(b.cfg.MergeRangesPerTask, len(tasks))
		snap := st.snapshot()
		before := st.imbalance()                                      // the mandatory cap shrink is not part of the tentative pass
		m, c := st.merge(mergeBudget, mergeLimit)                     // phase 3
		mv := st.weightedMoves(moveBudget, stopAt, b.cfg.NoiseMargin) // phase 4
		st.recompute()
		// Several tasks can tie for hottest. Keep locally useful moves even
		// when a tight budget leaves the global max unchanged, e.g. loading
		// an idle joiner. A merge-only pass must not spend churn that way.
		if after := st.imbalance(); c+mv.churn > 0 && after >= trigger && !st.materialProgress(snap, before, after, b.cfg.MinImprovement, mv.moves) {
			// Not worth its churn: keep only what is free.
			st.restore(snap)
			m, c = st.merge(0, mergeLimit)
			mv = moveStats{}
			rep.held = true
		}
		rep.merged, rep.mergeChurn = rep.merged+m, rep.mergeChurn+c
		rep.moves, rep.moveChurn = mv.moves, mv.churn
		rep.replicated, rep.unreplicated = rep.replicated+mv.added, rep.unreplicated+mv.removed
		rep.splits = st.split(b.cfg.SplitHotFactor, b.cfg.rangeLimit(b.cfg.SplitRangesPerTask, len(tasks))) // phase 5
		rep.loadDriven = true
	}

	st.recompute()
	rep.after = st.imbalance()
	reason := rep.String(in.MembershipOnly)

	next := balancer.AssignmentOf(in.Previous, st.usedTasks(), st.toRanges())
	if in.Previous != nil && len(in.Previous.Ranges) > 0 && balancer.SameAssignment(in.Previous, next) {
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
	// replicated and unreplicated count replicas added by the replicate
	// step and phase 4, and removed by the cooling step and phase 4;
	// replicateChurn and coolChurn are the two steps' spend.
	replicated, unreplicated  int
	replicateChurn, coolChurn float64
}

func (r report) String(membershipOnly bool) string {
	switch {
	case r.bootstrap && !r.loadDriven:
		return fmt.Sprintf("bootstrap; imbalance %.3f", r.after)
	case membershipOnly:
		return fmt.Sprintf("membership: %d ranges lost replicas, %d repaired; imbalance %.3f", r.orphaned, r.repaired, r.after)
	case !r.loadDriven:
		return fmt.Sprintf("repaired %d ranges (%d lost replicas), merged %d%s; imbalance %.3f below threshold%s", r.repaired, r.orphaned, r.merged, r.replicaNote(), r.after, r.noiseNote())
	}
	held := ""
	if r.held {
		held = "; moves held: improvement below min_improvement"
	}
	return fmt.Sprintf("repaired %d, merged %d (churn %.4f), moved %d (churn %.4f)%s, split %d; imbalance %.3f -> %.3f%s%s",
		r.repaired, r.merged, r.mergeChurn, r.moves, r.moveChurn, r.replicaNote(), r.splits, r.before, r.after, held, r.noiseNote())
}

// replicaNote describes the round's hot-range replica changes, if any.
func (r report) replicaNote() string {
	if r.replicated == 0 && r.unreplicated == 0 {
		return ""
	}
	return fmt.Sprintf(", replicated %d (churn %.4f), unreplicated %d (cooling churn %.4f)", r.replicated, r.replicateChurn, r.unreplicated, r.coolChurn)
}

// noiseNote describes the noise threshold when one was in force.
func (r report) noiseNote() string {
	if r.noise <= 0 {
		return ""
	}
	return fmt.Sprintf(" (noise excess %.3f, trigger %.3f)", r.noise, r.trigger)
}
