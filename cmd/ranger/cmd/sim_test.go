package cmd

import (
	"bytes"
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/reliant-labs/ranger/pkg/balancer"
	_ "github.com/reliant-labs/ranger/pkg/balancer/uniform"
	_ "github.com/reliant-labs/ranger/pkg/balancer/weightedmove"
)

func runSim(t *testing.T, args ...string) (string, error) {
	t.Helper()
	c := newSimCmd(Deps{})
	var out bytes.Buffer
	c.SetOut(&out)
	c.SetErr(&out)
	c.SetArgs(args)
	err := c.Execute()
	return out.String(), err
}

func TestSimCustomScenario(t *testing.T) {
	trace := filepath.Join(t.TempDir(), "trace.csv")
	out, err := runSim(t, "--workload", "zipf", "--zipf-s", "0.9", "--keys", "5000", "--tasks", "10", "--rounds", "8",
		"--replicas", "2", "--balancer", "weighted-move,uniform", "--param", "move_churn=0.2", "--csv", "--trace", trace)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	rows, err := csv.NewReader(strings.NewReader(out)).ReadAll()
	if err != nil || len(rows) != 3 {
		t.Fatalf("rows %v, %v", rows, err)
	}
	if rows[1][0] != "zipf(s=0.90)/t10/r2" || rows[1][1] != "weighted-move(move_churn=0.2)" || rows[2][1] != "uniform" {
		t.Errorf("rows %v", rows[1:])
	}
	b, err := os.ReadFile(trace) //nolint:gosec // the test's own temp file
	if err != nil || strings.Count(string(b), "\n") != 1+2*9 {
		t.Errorf("trace: %v\n%s", err, b)
	}
}

func TestSimCatalogAndList(t *testing.T) {
	out, err := runSim(t, "--list", "--scenario", "hotkey-30")
	if err != nil || strings.Count(out, "hotkey-30/") != 3 { // r1, r3, r8
		t.Errorf("list: %v\n%s", err, out)
	}
	// A custom hot key that cools: replicas come and go, and the report
	// says so (the replicated and peak_replicas columns).
	out, err = runSim(t, "--workload", "hotkey", "--hot-fraction", "0.5", "--tasks", "10", "--replicas", "4", "--rounds", "20", "--cool-at", "10", "--csv")
	if rows, cerr := csv.NewReader(strings.NewReader(out)).ReadAll(); err != nil || cerr != nil || len(rows) != 2 ||
		rows[0][len(rows[0])-2] != "replicated" || rows[1][len(rows[1])-2] != "0" || rows[1][len(rows[1])-1] != "4" {
		t.Errorf("cooling hot key: %v %v\n%s", err, cerr, out)
	}
	if _, err := runSim(t, "--workload", "hotkey", "--cool-at", "-1"); err == nil {
		t.Error("negative --cool-at accepted")
	}
	out, err = runSim(t, "--scenario", "zipf-0.8/t10/r1", "--json", "--window-rounds", "2")
	if err != nil || !strings.Contains(out, `"scenario": "zipf-0.8/t10/r1"`) {
		t.Errorf("catalog run: %v\n%s", err, out)
	}
}

func TestSimRejectsBadInput(t *testing.T) {
	for _, args := range [][]string{
		{"--scenario", "no-such-scenario"},
		{"--workload", "sawtooth"},
		{"--workload", "hotkey", "--hot-fraction", "2"},
		{"--workload", "uniform", "--capacities", "1,zero"},
		{"--workload", "uniform", "--param", "nokey"},
		{"--workload", "uniform", "--param", "move_churn=-1"},
		{"--workload", "uniform", "--balancer", "nope"},
		{"--workload", "uniform", "--window-rounds", "0"},
	} {
		if out, err := runSim(t, args...); err == nil {
			t.Errorf("%q accepted:\n%s", args, out)
		}
	}
}

func TestParamsFor(t *testing.T) {
	p := balancer.Params{"move_churn": 0.2}
	if got := paramsFor("weighted-move", p); got["move_churn"] != 0.2 {
		t.Errorf("weighted-move params %v", got)
	}
	if got := paramsFor("uniform", p); got != nil {
		t.Errorf("uniform got params %v; it takes none", got)
	}
}
