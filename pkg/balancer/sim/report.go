package sim

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"

	"github.com/reliant-labs/ranger/pkg/balancer"
)

// Contender is a balancer configuration to run scenarios with: a registered
// balancer name and its parameters.
type Contender struct {
	Name   string
	Params balancer.Params
}

// Label is the contender as a report shows it: the name, then its
// parameters as sorted key=value pairs.
func (c Contender) Label() string {
	if len(c.Params) == 0 {
		return c.Name
	}
	keys := make([]string, 0, len(c.Params))
	for k := range c.Params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%v", k, c.Params[k])
	}
	return c.Name + "(" + strings.Join(parts, ",") + ")"
}

// RunMatrix runs every scenario with every contender, up to parallel runs
// at once (GOMAXPROCS when not positive). Results and traces come back in
// scenario-major, contender-minor order whatever the parallelism, and each
// run is deterministic, so the output is reproducible.
func RunMatrix(scenarios []Scenario, contenders []Contender, c Criteria, parallel int) ([]Result, []*Trace, error) {
	for _, ct := range contenders {
		if _, err := balancer.New(ct.Name, ct.Params); err != nil {
			return nil, nil, fmt.Errorf("balancer %s: %w", ct.Label(), err)
		}
	}
	if parallel <= 0 {
		parallel = runtime.GOMAXPROCS(0)
	}
	n := len(scenarios) * len(contenders)
	results, traces, errs := make([]Result, n), make([]*Trace, n), make([]error, n)
	sem := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	for i, s := range scenarios {
		for j, ct := range contenders {
			k := i*len(contenders) + j
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer func() { <-sem; wg.Done() }()
				b, err := balancer.New(ct.Name, ct.Params)
				if err != nil {
					errs[k] = err
					return
				}
				res, tr, err := RunScenario(s, b, c)
				res.Balancer = ct.Label()
				results[k], traces[k], errs[k] = res, tr, err
			}()
		}
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, nil, err
		}
	}
	return results, traces, nil
}

// rounds formats a round count; -1 is "never".
func rounds(n int) string {
	if n < 0 {
		return "never"
	}
	return strconv.Itoa(n)
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// recoveryCell summarizes the recoveries: the worst rounds to re-reach
// target and to re-settle, over every disturbance; "-" with none.
func recoveryCell(rs []Recovery) string {
	if len(rs) == 0 {
		return "-"
	}
	worstT, worstS := 0, 0
	for _, r := range rs {
		if r.RoundsToTarget < 0 || worstT < 0 {
			worstT = -1
		} else {
			worstT = max(worstT, r.RoundsToTarget)
		}
		if r.RoundsToSteady < 0 || worstS < 0 {
			worstS = -1
		} else {
			worstS = max(worstS, r.RoundsToSteady)
		}
	}
	return fmt.Sprintf("%dx: %s/%s", len(rs), rounds(worstT), rounds(worstS))
}

// tableHeader and tableRow are the columns of WriteTable and WriteCSV.
var tableHeader = []string{
	"scenario", "balancer", "tasks", "replicas", "initial", "rounds_to_target", "rounds_to_achievable", "rounds_to_steady",
	"final", "lower_bound", "final_over_bound", "cumulative_churn", "max_round_churn", "oscillation", "recoveries",
	"replicated", "peak_replicas",
}

func tableRow(r Result) []string {
	return []string{
		r.Scenario, r.Balancer, tasksCell(r), strconv.Itoa(r.MaxReplicas),
		fmt.Sprintf("%.2f", r.InitialImbalance), rounds(r.RoundsToTarget), rounds(r.RoundsToAchievable), rounds(r.RoundsToSteady),
		fmt.Sprintf("%.3f", r.FinalImbalance), fmt.Sprintf("%.3f", r.LowerBound), fmt.Sprintf("%.3f", r.BoundRatio),
		fmt.Sprintf("%.4f", r.CumulativeChurn), fmt.Sprintf("%.4f", r.MaxRoundChurn), yesNo(r.Oscillating),
		recoveryCell(r.Recoveries), strconv.Itoa(r.FinalReplicas.Ranges), strconv.Itoa(r.PeakReplicas),
	}
}

func tasksCell(r Result) string {
	if r.FinalTasks != r.Tasks {
		return fmt.Sprintf("%d->%d", r.Tasks, r.FinalTasks)
	}
	return strconv.Itoa(r.Tasks)
}

// WriteTable writes results as an aligned text table. Rounds count
// rebalances; "never" means the condition did not hold before the run ended.
// rounds_to_achievable is rounds to target against Result.AchievableTarget.
// The recoveries column is "<disturbances>x: <worst rounds to re-reach
// target>/<worst rounds to re-settle>". replicated is the number of ranges
// the final assignment holds on more than min_replicas replicas (replicated
// for load), peak_replicas the most replicas any range had during the run.
func WriteTable(w io.Writer, results []Result) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, strings.ToUpper(strings.Join(tableHeader, "\t")))
	for _, r := range results {
		_, _ = fmt.Fprintln(tw, strings.Join(tableRow(r), "\t"))
	}
	return tw.Flush()
}

// WriteMarkdown writes results as a GitHub-flavored markdown table.
func WriteMarkdown(w io.Writer, results []Result) error {
	head := []string{"scenario", "balancer", "tasks", "repl", "initial", "→target", "→achievable", "→steady", "final", "bound", "final/bound", "cum churn", "max churn", "osc", "recoveries", "replicated", "peak R"}
	if _, err := fmt.Fprintf(w, "| %s |\n|%s\n", strings.Join(head, " | "), strings.Repeat("---|", len(head))); err != nil {
		return err
	}
	for _, r := range results {
		if _, err := fmt.Fprintf(w, "| %s |\n", strings.Join(tableRow(r), " | ")); err != nil {
			return err
		}
	}
	return nil
}

// WriteCSV writes results as CSV with a header row.
func WriteCSV(w io.Writer, results []Result) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(tableHeader); err != nil {
		return err
	}
	for _, r := range results {
		if err := cw.Write(tableRow(r)); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// WriteJSON writes results as an indented JSON array, with the full
// Equilibrium of each (recoveries included).
func WriteJSON(w io.Writer, results []Result) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(results)
}

// WriteTraceCSV writes the per-round trace of every run as one CSV: a row
// for the bootstrap (round -1) and one per round, keyed by scenario and
// balancer. results and traces are parallel, as RunMatrix returns them.
func WriteTraceCSV(w io.Writer, results []Result, traces []*Trace) error {
	cw := csv.NewWriter(w)
	if err := cw.Write([]string{
		"scenario", "balancer", "round", "tasks", "ranges", "generation", "changed", "membership_only",
		"disturbance", "imbalance", "model_imbalance", "churn", "repair_churn",
		"replicated_ranges", "extra_replicas", "max_range_replicas",
	}); err != nil {
		return err
	}
	f := func(v float64) string { return strconv.FormatFloat(v, 'g', 6, 64) }
	for i, tr := range traces {
		if tr == nil {
			continue
		}
		r := results[i]
		dist := map[int]bool{}
		for _, d := range tr.Disturbances {
			dist[d] = true
		}
		b := tr.Bootstrap
		br := CountReplicas(b, tr.MinReplicas)
		if err := cw.Write([]string{
			r.Scenario, r.Balancer, "-1", strconv.Itoa(r.Tasks), strconv.Itoa(len(b.Ranges)), strconv.FormatUint(b.Generation, 10),
			"true", "false", "false", f(tr.BootstrapImbalance), f(b.Stats.Imbalance), "1", "0",
			strconv.Itoa(br.Ranges), strconv.Itoa(br.Extra), strconv.Itoa(br.Max),
		}); err != nil {
			return err
		}
		for _, rd := range tr.Rounds {
			if err := cw.Write([]string{
				r.Scenario, r.Balancer, strconv.Itoa(rd.Round), strconv.Itoa(rd.Tasks), strconv.Itoa(rd.Ranges),
				strconv.FormatUint(rd.Generation, 10), strconv.FormatBool(rd.Changed), strconv.FormatBool(rd.MembershipOnly),
				strconv.FormatBool(dist[rd.Round]), f(rd.Imbalance), f(rd.ModelImbalance), f(rd.Churn), f(rd.RepairChurn),
				strconv.Itoa(rd.Replicas.Ranges), strconv.Itoa(rd.Replicas.Extra), strconv.Itoa(rd.Replicas.Max),
			}); err != nil {
				return err
			}
		}
	}
	cw.Flush()
	return cw.Error()
}
