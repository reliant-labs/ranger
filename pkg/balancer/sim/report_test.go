package sim_test

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"strings"
	"testing"

	"github.com/reliant-labs/ranger/pkg/balancer/sim"
)

func smallMatrix(t *testing.T, parallel int) ([]sim.Result, []*sim.Trace) {
	t.Helper()
	ss := []sim.Scenario{
		{Name: "zipf", Tasks: 8, MaxReplicas: 1, Rounds: 12, Workload: sim.Zipf(2000, 0.8, 0.05, 1e4)},
		{Name: "hot", Tasks: 8, MaxReplicas: 2, Rounds: 12, Workload: sim.HotKey(0.3, 1e4), LeaveAt: 6, LeaveFraction: 0.25},
	}
	cs := []sim.Contender{{Name: "weighted-move", Params: map[string]any{"move_churn": 0.2}}, {Name: "uniform"}}
	res, trs, err := sim.RunMatrix(ss, cs, sim.DefaultCriteria(), parallel)
	if err != nil {
		t.Fatal(err)
	}
	return res, trs
}

func TestRunMatrixOrderAndDeterminism(t *testing.T) {
	a, _ := smallMatrix(t, 1)
	b, _ := smallMatrix(t, 4)
	want := []string{"zipf/weighted-move(move_churn=0.2)", "zipf/uniform", "hot/weighted-move(move_churn=0.2)", "hot/uniform"}
	for i, r := range a {
		if got := r.Scenario + "/" + r.Balancer; got != want[i] {
			t.Errorf("result %d is %s, want %s", i, got, want[i])
		}
		ja, _ := json.Marshal(r)
		jb, _ := json.Marshal(b[i])
		if !bytes.Equal(ja, jb) {
			t.Errorf("result %d differs with parallelism:\n%s\n%s", i, ja, jb)
		}
	}
	if a[2].FinalTasks != 6 || a[2].Tasks != 8 || len(a[2].Recoveries) != 1 {
		t.Errorf("leave scenario: %+v", a[2])
	}
	if _, _, err := sim.RunMatrix(nil, []sim.Contender{{Name: "no-such-balancer"}}, sim.DefaultCriteria(), 0); err == nil {
		t.Error("unknown balancer accepted")
	}
}

func TestReportWriters(t *testing.T) {
	res, trs := smallMatrix(t, 0)

	var table bytes.Buffer
	if err := sim.WriteTable(&table, res); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(table.String()), "\n")
	if len(lines) != 1+len(res) || !strings.HasPrefix(lines[0], "SCENARIO") || !strings.Contains(lines[3], "8->6") {
		t.Errorf("table:\n%s", table.String())
	}

	var md bytes.Buffer
	if err := sim.WriteMarkdown(&md, res); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(md.String(), "\n"); n != 2+len(res) {
		t.Errorf("markdown has %d lines:\n%s", n, md.String())
	}

	var c bytes.Buffer
	if err := sim.WriteCSV(&c, res); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&c).ReadAll()
	if err != nil || len(rows) != 1+len(res) {
		t.Fatalf("csv rows %d, %v", len(rows), err)
	}
	for _, r := range rows {
		if len(r) != len(rows[0]) {
			t.Fatalf("ragged csv row %v", r)
		}
	}

	var j bytes.Buffer
	if err := sim.WriteJSON(&j, res); err != nil {
		t.Fatal(err)
	}
	var back []sim.Result
	if err := json.Unmarshal(j.Bytes(), &back); err != nil || len(back) != len(res) || back[2].Recoveries[0].Round != 6 {
		t.Fatalf("json round trip: %v %+v", err, back)
	}

	var tr bytes.Buffer
	if err := sim.WriteTraceCSV(&tr, res, trs); err != nil {
		t.Fatal(err)
	}
	trows, err := csv.NewReader(&tr).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if want := 1 + len(res)*(12+1); len(trows) != want {
		t.Errorf("trace has %d rows, want %d", len(trows), want)
	}
	disturbed := 0
	for _, r := range trows[1:] {
		if r[8] == "true" {
			disturbed++
		}
	}
	if disturbed != 2 { // round 6 of the two "hot" runs
		t.Errorf("%d disturbance rows, want 2", disturbed)
	}
}

func TestSelect(t *testing.T) {
	cat := sim.Catalog()
	for _, tc := range []struct {
		patterns []string
		want     int
	}{
		{nil, len(cat)},
		{[]string{"hotkey-*"}, 11}, // hotkey-{10,30,50,cooling} x r1,r3, hotkey-{30,cooling}/r8 and hotkey-30-noisy
		{[]string{"zipf-0.8/*/r1"}, 3},
		{[]string{"uniform"}, 2},
		{[]string{"hotkey-10/t100/r3", "failure"}, 3},
		{[]string{"nothing"}, 0},
	} {
		got, err := sim.Select(cat, tc.patterns...)
		if err != nil || len(got) != tc.want {
			t.Errorf("Select(%q) = %d scenarios, %v; want %d", tc.patterns, len(got), err, tc.want)
		}
	}
	if _, err := sim.Select(cat, "[bad"); err == nil {
		t.Error("malformed pattern accepted")
	}
	names := map[string]bool{}
	for _, s := range cat {
		if names[s.Name] {
			t.Errorf("duplicate catalog name %s", s.Name)
		}
		names[s.Name] = true
	}
}
