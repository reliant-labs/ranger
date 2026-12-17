package cmd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/reliant-labs/ranger/pkg/balancer"
	"github.com/reliant-labs/ranger/pkg/balancer/sim"
)

// newSimCmd builds `ranger sim`: the equilibrium simulator. It runs balancers
// against synthetic skews entirely in process (pkg/balancer/sim) — no
// database, no config, no network — and reports how many rounds each takes to
// reach equilibrium. See docs/simulation.md.
func newSimCmd(_ Deps) *cobra.Command {
	var (
		list, asJSON, asCSV, asMarkdown bool
		patterns, balancers, params     []string
		tracePath                       string
		parallel                        int
		crit                            = sim.DefaultCriteria()
		custom                          customScenario
	)
	c := &cobra.Command{
		Use:   "sim",
		Short: "Simulate rebalancing rounds and report rounds to equilibrium",
		Long: `Run balancers through rebalancing rounds against synthetic load skews, in
process, and report how many rounds each scenario takes to reach equilibrium.

With no --workload, runs the built-in scenario catalog (all of it, or the
scenarios matching --scenario). With --workload, runs one custom scenario
built from the flags. Rounds count rebalances: "never" means the condition did
not hold before the run ended. Definitions are in docs/simulation.md.`,
		Example: `  ranger sim                                  # the whole catalog
  ranger sim --scenario 'zipf-*' --scenario 'hotkey-30/*'
  ranger sim --workload zipf --zipf-s 1.1 --tasks 200 --replicas 2 --rounds 80
  ranger sim --workload hotkey --hot-fraction 0.2 --balancer weighted-move,uniform
  ranger sim --workload hotkey --hot-fraction 0.3 --replicas 8 --cool-at 30   # replicas come and go
  ranger sim --scenario 'zipf-1.0/t100/*' --param move_churn=0.2 --trace /tmp/trace.csv
  ranger sim --workload uniform --noise-rate 100 --param min_imbalance=1.3 --json`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			out := cmd.OutOrStdout()
			scenarios, err := selectScenarios(custom, patterns, cmd.Flags().Changed("window-rounds"), cmd.Flags().Changed("seed"))
			if err != nil {
				return err
			}
			if list {
				return listScenarios(out, scenarios)
			}
			p, err := parseParams(params)
			if err != nil {
				return err
			}
			var contenders []sim.Contender
			for _, name := range balancers {
				for _, n := range strings.Split(name, ",") {
					if n = strings.TrimSpace(n); n != "" {
						contenders = append(contenders, sim.Contender{Name: n, Params: paramsFor(n, p)})
					}
				}
			}
			if len(contenders) == 0 {
				return errors.New("--balancer: name at least one balancer")
			}
			if err := checkParamsUsed(contenders, p); err != nil {
				return err
			}
			results, traces, err := sim.RunMatrix(scenarios, contenders, crit, parallel)
			if err != nil {
				return err
			}
			if tracePath != "" {
				if err := writeFile(tracePath, func(w io.Writer) error { return sim.WriteTraceCSV(w, results, traces) }); err != nil {
					return fmt.Errorf("--trace: %w", err)
				}
			}
			switch {
			case asJSON:
				return sim.WriteJSON(out, results)
			case asCSV:
				return sim.WriteCSV(out, results)
			case asMarkdown:
				return sim.WriteMarkdown(out, results)
			}
			return sim.WriteTable(out, results)
		},
	}
	f := c.Flags()
	f.BoolVar(&list, "list", false, "list the selected scenarios instead of running them")
	f.StringArrayVar(&patterns, "scenario", nil, "catalog scenarios to run, as path.Match patterns over '<name>/t<tasks>/r<replicas>' or just '<name>' (repeatable; default: all)")
	f.StringSliceVar(&balancers, "balancer", []string{balancer.Default}, "balancers to compare, comma-separated: "+strings.Join(balancer.Names(), ", "))
	f.StringArrayVar(&params, "param", nil, "balancer parameter as key=value, e.g. move_churn=0.2 (repeatable; applied to every balancer that accepts it)")
	f.BoolVar(&asJSON, "json", false, "print results as JSON (full detail, recoveries included)")
	f.BoolVar(&asCSV, "csv", false, "print results as CSV")
	f.BoolVar(&asMarkdown, "markdown", false, "print results as a markdown table")
	f.StringVar(&tracePath, "trace", "", "also write every run's per-round trace as CSV to this file ('-' for stdout)")
	f.IntVar(&parallel, "parallel", 0, "scenarios to run at once (default: GOMAXPROCS)")
	f.Float64Var(&crit.Target, "target", crit.Target, "equilibrium target imbalance")
	f.IntVar(&crit.Window, "window", crit.Window, "K: consecutive rounds a condition must hold")
	f.Float64Var(&crit.ChurnEpsilon, "epsilon", crit.ChurnEpsilon, "per-round key churn at or below which the assignment counts as unchanged")

	f.StringVar(&custom.workload, "workload", "", "run one custom scenario with this workload: uniform, zipf, hotkey, hotrange or hotspot")
	f.StringVar(&custom.name, "name", "", "custom scenario name (default: derived from the flags)")
	f.Float64Var(&custom.zipfS, "zipf-s", 1.0, "zipf: exponent s")
	f.IntVar(&custom.keys, "keys", 100_000, "zipf: number of keys modelled")
	f.Float64Var(&custom.background, "background", 0.05, "zipf: fraction of load spread uniformly as a long tail")
	f.Float64Var(&custom.hotFraction, "hot-fraction", 0.3, "hotkey/hotrange/hotspot: fraction of load on the hot key or range")
	f.Float64Var(&custom.hotWidth, "hot-width", 0.001, "hotrange/hotspot: width of the hot range, as a fraction of the key space")
	f.IntVar(&custom.shiftEvery, "shift-every", 10, "hotspot: rounds between hot-range moves")
	f.IntVar(&custom.coolAt, "cool-at", 0, "hotkey: the round from which the hot key is no hotter than any other (0: never)")
	f.IntVar(&custom.tasks, "tasks", 100, "custom: initial task count")
	f.IntVar(&custom.replicas, "replicas", 1, "custom: max replicas per range")
	f.IntVar(&custom.rounds, "rounds", 60, "custom: rebalancing rounds after the bootstrap")
	f.Int64Var(&custom.seed, "seed", 1, "seed for noise and for hot-range placement")
	f.StringVar(&custom.capacities, "capacities", "", "custom: comma-separated task capacities, cycled over tasks (e.g. 1,2,4)")
	f.IntVar(&custom.joinAt, "join-at", 0, "custom: round at which tasks join")
	f.Float64Var(&custom.joinFrac, "join-frac", 0.5, "custom: tasks joining at --join-at, as a fraction of --tasks")
	f.IntVar(&custom.leaveAt, "leave-at", 0, "custom: round at which tasks leave")
	f.Float64Var(&custom.leaveFrac, "leave-frac", 0.2, "custom: tasks leaving at --leave-at, as a fraction of --tasks")
	f.IntVar(&custom.windowRounds, "window-rounds", 1, "load window in rounds: the balancer sees the last N rounds of measurements averaged (the rangelet load source's `window` over rebalance_interval); applies to catalog scenarios too")
	f.Float64Var(&custom.noiseRate, "noise-rate", 0, "custom: sample measurements as Poisson request counts at this many requests per task per round (0: exact)")
	return c
}

// selectScenarios is the custom scenario when --workload is set, otherwise the
// catalog scenarios matching patterns, with --window-rounds and --seed (when
// given) applied to them.
func selectScenarios(custom customScenario, patterns []string, setWindow, setSeed bool) ([]sim.Scenario, error) {
	if custom.workload != "" {
		s, err := custom.build()
		if err != nil {
			return nil, err
		}
		return []sim.Scenario{s}, nil
	}
	scenarios, err := sim.Select(sim.Catalog(), patterns...)
	if err != nil {
		return nil, err
	}
	if len(scenarios) == 0 {
		return nil, fmt.Errorf("no catalog scenario matches %q (see ranger sim --list)", patterns)
	}
	for i := range scenarios {
		if setWindow {
			scenarios[i].WindowRounds = custom.windowRounds
		}
		if setSeed && scenarios[i].Noise != nil {
			n := *scenarios[i].Noise
			n.Seed = custom.seed
			scenarios[i].Noise = &n
		}
	}
	return scenarios, nil
}

// customScenario is the flag-built scenario of `ranger sim --workload`.
type customScenario struct {
	workload, name, capacities            string
	zipfS, background, hotFraction        float64
	hotWidth, joinFrac, leaveFrac         float64
	noiseRate                             float64
	keys, shiftEvery, tasks, replicas     int
	coolAt                                int
	rounds, joinAt, leaveAt, windowRounds int
	seed                                  int64
}

const customLoad = 1e6

func (c customScenario) build() (sim.Scenario, error) {
	if c.tasks < 1 || c.rounds < 1 || c.replicas < 1 || c.windowRounds < 1 {
		return sim.Scenario{}, errors.New("--tasks, --rounds, --replicas and --window-rounds must be at least 1")
	}
	unit := func(name string, v float64) error {
		if !(v >= 0 && v <= 1) {
			return fmt.Errorf("%s must be in [0, 1], got %v", name, v)
		}
		return nil
	}
	for _, chk := range []struct {
		name string
		v    float64
	}{{"--background", c.background}, {"--hot-fraction", c.hotFraction}, {"--hot-width", c.hotWidth}, {"--join-frac", c.joinFrac}, {"--leave-frac", c.leaveFrac}} {
		if err := unit(chk.name, chk.v); err != nil {
			return sim.Scenario{}, err
		}
	}
	var w sim.Workload
	switch c.workload {
	case "uniform":
		w = sim.Uniform(customLoad)
	case "zipf":
		if c.keys < 1 || !(c.zipfS >= 0) {
			return sim.Scenario{}, errors.New("--keys must be at least 1 and --zipf-s non-negative")
		}
		w = sim.Zipf(c.keys, c.zipfS, c.background, customLoad)
	case "hotkey":
		if c.coolAt < 0 {
			return sim.Scenario{}, errors.New("--cool-at must not be negative")
		}
		w = sim.CoolingHotKey(c.hotFraction, customLoad, c.coolAt)
	case "hotrange", "hotspot":
		if !(c.hotWidth > 0 && c.hotWidth < 1) {
			return sim.Scenario{}, fmt.Errorf("--hot-width must be in (0, 1), got %v", c.hotWidth)
		}
		if c.workload == "hotrange" {
			w = sim.HotRange(c.seed, c.hotWidth, c.hotFraction, customLoad)
		} else {
			if c.shiftEvery < 1 {
				return sim.Scenario{}, errors.New("--shift-every must be at least 1")
			}
			w = sim.ShiftingHotspot(c.seed, c.shiftEvery, c.hotWidth, c.hotFraction, customLoad)
		}
	default:
		return sim.Scenario{}, fmt.Errorf("--workload %q: want uniform, zipf, hotkey, hotrange or hotspot", c.workload)
	}
	s := sim.Scenario{
		Name: c.name, Description: "custom", Tasks: c.tasks, MaxReplicas: c.replicas, Rounds: c.rounds, Workload: w,
		JoinAt: c.joinAt, JoinFraction: c.joinFrac, LeaveAt: c.leaveAt, LeaveFraction: c.leaveFrac,
		WindowRounds: c.windowRounds,
	}
	if c.joinAt <= 0 {
		s.JoinFraction = 0
	}
	if c.leaveAt <= 0 {
		s.LeaveFraction = 0
	}
	if c.capacities != "" {
		for _, part := range strings.Split(c.capacities, ",") {
			v, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
			if err != nil || !(v > 0) {
				return sim.Scenario{}, fmt.Errorf("--capacities: %q is not a positive number", part)
			}
			s.Capacities = append(s.Capacities, v)
		}
	}
	if c.noiseRate < 0 {
		return sim.Scenario{}, errors.New("--noise-rate must not be negative")
	}
	if c.noiseRate > 0 {
		s.Noise = &sim.Noise{RequestsPerRound: c.noiseRate * float64(c.tasks), Seed: c.seed}
	}
	if s.Name == "" {
		s.Name = fmt.Sprintf("%s/t%d/r%d", w.Name(), c.tasks, c.replicas)
		if s.Noise != nil {
			s.Name += fmt.Sprintf("/noise%g", c.noiseRate)
		}
		if c.windowRounds > 1 {
			s.Name += fmt.Sprintf("/window%d", c.windowRounds)
		}
	}
	return s, nil
}

// parseParams turns key=value flags into balancer params: numbers become
// float64, true/false become bool, and all other values stay strings.
func parseParams(kvs []string) (balancer.Params, error) {
	p := balancer.Params{}
	for _, kv := range kvs {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("--param %q: want key=value", kv)
		}
		switch v {
		case "true", "false":
			p[k] = v == "true"
		default:
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				p[k] = f
			} else {
				p[k] = v
			}
		}
	}
	return p, nil
}

// paramsFor is the subset of p balancer name accepts, so one --param list
// can compare balancers with different parameter sets (uniform takes none).
func paramsFor(name string, p balancer.Params) balancer.Params {
	if len(p) == 0 {
		return nil
	}
	if _, err := balancer.New(name, p); err == nil {
		return p
	}
	out := balancer.Params{}
	for k, v := range p {
		if _, err := balancer.New(name, balancer.Params{k: v}); err == nil {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// checkParamsUsed fails for a --param no selected balancer accepted — a
// typo'd name or an out-of-range value — rather than silently running
// without it.
func checkParamsUsed(contenders []sim.Contender, p balancer.Params) error {
	for k, v := range p {
		used := false
		var why error
		for _, c := range contenders {
			if _, ok := c.Params[k]; ok {
				used = true
				break
			}
			if _, err := balancer.New(c.Name, balancer.Params{k: v}); err != nil && why == nil {
				why = err
			}
		}
		if !used {
			return fmt.Errorf("--param %s=%v: no selected balancer accepts it: %w", k, v, why)
		}
	}
	return nil
}

func listScenarios(out io.Writer, scenarios []sim.Scenario) error {
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "SCENARIO\tTASKS\tREPLICAS\tROUNDS\tWORKLOAD\tDESCRIPTION")
	for _, s := range scenarios {
		_, _ = fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%s\t%s\n", s.Name, s.Tasks, s.MaxReplicas, s.Rounds, s.Workload.Name(), s.Description)
	}
	return tw.Flush()
}

// writeFile writes through fn to path, or to stdout for "-".
func writeFile(path string, fn func(io.Writer) error) error {
	if path == "-" {
		return fn(os.Stdout)
	}
	f, err := os.Create(path) //nolint:gosec // a path the operator chose on the command line
	if err != nil {
		return err
	}
	if err := fn(f); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
