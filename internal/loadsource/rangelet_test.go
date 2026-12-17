package loadsource_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// report is a report received age ago, ending then on the task's clock
// (epoch standing for "now"): a task whose clock agrees with the database's
// and whose heartbeats arrive at once.
func report(task string, window time.Duration, age time.Duration, ranges ...*sharedv1.Range) store.LoadReport {
	return store.LoadReport{
		TaskID:      task,
		WindowStart: epoch.Add(-age - window),
		WindowEnd:   epoch.Add(-age),
		Age:         age,
		Report:      &sharedv1.LoadReport{Ranges: ranges},
	}
}

func rangeLoad(start, end uint64, load float64) *sharedv1.Range {
	return &sharedv1.Range{Start: start, End: end, Load: load}
}

func rangeLoadN(start, end uint64, load float64, samples uint64) *sharedv1.Range {
	return &sharedv1.Range{Start: start, End: end, Load: load, Samples: samples}
}

func liveTasks(ids ...string) []store.Task {
	out := make([]store.Task, len(ids))
	for i, id := range ids {
		out[i] = store.Task{TaskID: id}
	}
	return out
}

func sameLoads(t *testing.T, got, want []keyspace.RangeLoad) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d loads %v, want %d %v", len(got), got, len(want), want)
	}
	for i := range got {
		if got[i].Range != want[i].Range || got[i].Task != want[i].Task || math.Abs(got[i].Load-want[i].Load) > 1e-9*math.Max(1, want[i].Load) {
			t.Errorf("load[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestRangeletLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     loadsource.Env
		reports []store.LoadReport
		tasks   []store.Task
		want    []keyspace.RangeLoad
	}{
		{
			name:  "normalizes to a rate",
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", 30*time.Second, 2*time.Second, rangeLoad(0, 100, 300)),
				report("b", 30*time.Second, 2*time.Second, rangeLoad(100, 200, 60)),
			},
			want: []keyspace.RangeLoad{
				{Range: keyspace.Range{Start: 0, End: 100}, Load: 10, Task: "a"},
				{Range: keyspace.Range{Start: 100, End: 200}, Load: 2, Task: "b"},
			},
		},
		{
			// One divisor for every task, the longest history: a task with
			// less history (a joiner, whose keys others reported before)
			// is not inflated.
			name:  "common divisor",
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", 10*time.Second, time.Second, rangeLoad(0, 100, 100)),
				report("b", 30*time.Second, time.Second, rangeLoad(100, 200, 60)),
			},
			want: []keyspace.RangeLoad{
				{Range: keyspace.Range{Start: 0, End: 100}, Load: 100.0 / 30, Task: "a"},
				{Range: keyspace.Range{Start: 100, End: 200}, Load: 2, Task: "b"},
			},
		},
		{
			name:  "dead tasks are dropped",
			tasks: liveTasks("a"),
			reports: []store.LoadReport{
				report("a", time.Second, 0, rangeLoad(0, 10, 1)),
				report("gone", time.Second, 0, rangeLoad(10, 20, 5)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 1, Task: "a"}},
		},
		{
			name:  "stale reports are dropped, default max age is five minutes",
			env:   loadsource.Env{LoadWindow: 5 * time.Minute},
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", time.Second, 4*time.Minute, rangeLoad(0, 10, 1)),
				report("b", time.Second, 5*time.Minute, rangeLoad(10, 20, 5)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 1, Task: "a"}},
		},
		{
			name:  "configured max age",
			env:   loadsource.Env{MaxReportAge: 10 * time.Second},
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", time.Second, 9*time.Second, rangeLoad(0, 10, 1)),
				report("b", time.Second, 11*time.Second, rangeLoad(10, 20, 5)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 1, Task: "a"}},
		},
		{
			name:  "bad windows and nil reports are skipped",
			tasks: liveTasks("a", "b", "c", "d"),
			reports: []store.LoadReport{
				report("a", 0, 0, rangeLoad(0, 10, 1)),
				report("b", -time.Second, 0, rangeLoad(0, 10, 1)),
				{TaskID: "c", WindowStart: epoch, WindowEnd: epoch.Add(time.Second)},
				report("d", time.Second, 0, rangeLoad(0, 10, 4)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 4, Task: "d"}},
		},
		{
			name:  "overlapping ranges are kept and malformed ranges dropped",
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", 2*time.Second, 0, rangeLoad(0, 10, 4), rangeLoad(20, 10, 9), rangeLoad(0, 5, -1)),
				report("b", 2*time.Second, 0, rangeLoad(0, 10, 2)),
			},
			want: []keyspace.RangeLoad{
				{Range: keyspace.Range{Start: 0, End: 10}, Load: 2, Task: "a"},
				{Range: keyspace.Range{Start: 0, End: 10}, Load: 1, Task: "b"},
			},
		},
		{name: "no reports", tasks: liveTasks("a")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := &store.MockService{ListLoadReportsFunc: func(_ context.Context, jobID string, _ time.Duration) ([]store.LoadReport, error) {
				if jobID != "job-1" {
					t.Errorf("ListLoadReports(%q), want job-1", jobID)
				}
				return tc.reports, nil
			}}
			env := tc.env
			env.Store = mock
			src, err := loadsource.New("rangelet", nil, env)
			if err != nil {
				t.Fatal(err)
			}
			got, err := src.Load(context.Background(), store.Job{ID: "job-1"}, tc.tasks, nil)
			if err != nil {
				t.Fatal(err)
			}
			sameLoads(t, got, tc.want)
		})
	}
}

func TestRangeletErrors(t *testing.T) {
	t.Run("store error is wrapped", func(t *testing.T) {
		boom := errors.New("boom")
		src, err := loadsource.New("rangelet", nil, loadsource.Env{Store: &store.MockService{
			ListLoadReportsFunc: func(context.Context, string, time.Duration) ([]store.LoadReport, error) { return nil, boom },
		}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := src.Load(context.Background(), store.Job{ID: "j"}, nil, nil); !errors.Is(err, boom) {
			t.Fatalf("err = %v, want it to wrap boom", err)
		}
	})
	t.Run("nil store fails at load, not at construction", func(t *testing.T) {
		src, err := loadsource.New("rangelet", nil, loadsource.Env{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := src.Load(context.Background(), store.Job{ID: "j"}, nil, nil); err == nil {
			t.Fatal("Load without a store succeeded")
		}
	})
}

func TestNoneLoad(t *testing.T) {
	src, err := loadsource.New("none", nil, loadsource.Env{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := src.Load(context.Background(), store.Job{}, liveTasks("a"), &keyspace.Assignment{})
	if err != nil || got != nil {
		t.Fatalf("Load = %v, %v; want nil, nil", got, err)
	}
}

// at is a report of task covering [end+length, end] seconds before now by the
// database's clock (Age end).
func at(task string, endAgo, length time.Duration, ranges ...*sharedv1.Range) store.LoadReport {
	return report(task, length, endAgo, ranges...)
}

// TestRangeletPlacementIgnoresDeliveryJitter: reports are placed by the
// task's own clock, mapped onto the database's by its fastest delivery, so
// heartbeats that arrived late (or a task whose clock is off) still cover
// the window exactly.
func TestRangeletPlacementIgnoresDeliveryJitter(t *testing.T) {
	r := keyspace.Range{Start: 0, End: 100}
	env := loadsource.Env{LoadWindow: 2 * time.Second}
	// Ten 200ms reports at 100/s (20 each). Task "a" is on time; task "b"
	// has a clock 7s ahead and delivery latencies of 0-150ms.
	var rs []store.LoadReport
	for i := range 10 {
		end := time.Duration(i) * 200 * time.Millisecond
		rs = append(rs, at("a", end, 200*time.Millisecond, rangeLoad(0, 100, 20)))
		late := time.Duration(i%4) * 50 * time.Millisecond
		b := at("b", end, 200*time.Millisecond, rangeLoad(100, 200, 20))
		b.Age -= late
		b.WindowStart, b.WindowEnd = b.WindowStart.Add(7*time.Second), b.WindowEnd.Add(7*time.Second)
		rs = append(rs, b)
	}
	got := loadWith(t, nil, env, liveTasks("a", "b"), rs...)
	if a, b := total(got, r), total(got, keyspace.Range{Start: 100, End: 200}); math.Abs(a-100) > 1e-6 || math.Abs(b-100) > 1e-6 {
		t.Errorf("rates %v and %v, want 100 and 100", a, b)
	}
}

func loadWith(t *testing.T, p loadsource.Params, env loadsource.Env, tasks []store.Task, reports ...store.LoadReport) []keyspace.RangeLoad {
	t.Helper()
	env.Store = &store.MockService{ListLoadReportsFunc: func(context.Context, string, time.Duration) ([]store.LoadReport, error) {
		return reports, nil
	}}
	src, err := loadsource.New("rangelet", p, env)
	if err != nil {
		t.Fatal(err)
	}
	got, err := src.Load(context.Background(), store.Job{ID: "j"}, tasks, nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func total(loads []keyspace.RangeLoad, r keyspace.Range) float64 {
	var s float64
	for _, l := range loads {
		if l.Range == r {
			s += l.Load
		}
	}
	return s
}

func totalSamples(loads []keyspace.RangeLoad, r keyspace.Range) float64 {
	var s float64
	for _, l := range loads {
		if l.Range == r {
			s += l.Samples
		}
	}
	return s
}

func TestRangeletWindow(t *testing.T) {
	r1 := keyspace.Range{Start: 0, End: 100}
	r2 := keyspace.Range{Start: 100, End: 200}
	env := loadsource.Env{LoadWindow: 20 * time.Second}

	t.Run("sums a task's reports over the window", func(t *testing.T) {
		// Four 5s reports at 10 req/s, newest ending now: 10/s.
		var rs []store.LoadReport
		for i := range 4 {
			rs = append(rs, at("a", time.Duration(i)*5*time.Second, 5*time.Second, rangeLoad(0, 100, 50)))
		}
		if got := total(loadWith(t, nil, env, liveTasks("a"), rs...), r1); math.Abs(got-10) > 1e-9 {
			t.Errorf("rate %v, want 10", got)
		}
	})
	t.Run("clips reports to the window", func(t *testing.T) {
		// 50s of history; the 20s window takes all of the newest report and
		// half of the one straddling its start (a report counts as uniform
		// over its own duration), and none of the oldest.
		rs := []store.LoadReport{
			at("a", 0, 10*time.Second, rangeLoad(0, 100, 30)),
			at("a", 10*time.Second, 20*time.Second, rangeLoad(0, 100, 50)),
			at("a", 30*time.Second, 20*time.Second, rangeLoad(0, 100, 20)),
		}
		// Window [0, 20s]: all of the first (30), half of the second (25).
		if got := total(loadWith(t, nil, env, liveTasks("a"), rs...), r1); math.Abs(got-55.0/20) > 1e-9 {
			t.Errorf("rate %v, want %v", got, 55.0/20)
		}
	})
	t.Run("all tasks share one anchor", func(t *testing.T) {
		// Two tasks at the same true rate, which steps from 5/s to 10/s ten
		// seconds ago; their heartbeats are 3s out of phase. a's newest
		// report ends now, b's 3s ago, so the common window is [3s, 23s]
		// ago for both. Per-task anchoring would read a as 7.5/s (it would
		// include the latest 3s of the higher rate) against b's 6.75/s.
		rs := []store.LoadReport{
			at("a", 0, 5*time.Second, rangeLoad(0, 100, 50)),
			at("a", 5*time.Second, 5*time.Second, rangeLoad(0, 100, 50)),
			at("a", 10*time.Second, 5*time.Second, rangeLoad(0, 100, 25)),
			at("a", 15*time.Second, 5*time.Second, rangeLoad(0, 100, 25)),
			at("a", 20*time.Second, 5*time.Second, rangeLoad(0, 100, 25)),
			at("b", 3*time.Second, 5*time.Second, rangeLoad(100, 200, 50)),
			at("b", 8*time.Second, 5*time.Second, rangeLoad(100, 200, 35)),
			at("b", 13*time.Second, 5*time.Second, rangeLoad(100, 200, 25)),
			at("b", 18*time.Second, 5*time.Second, rangeLoad(100, 200, 25)),
		}
		got := loadWith(t, nil, env, liveTasks("a", "b"), rs...)
		if a, b := total(got, r1), total(got, r2); math.Abs(a-6.75) > 1e-9 || math.Abs(b-6.75) > 1e-9 {
			t.Errorf("rates %v and %v, want 6.75 and 6.75", a, b)
		}
	})
	t.Run("a long-silent task does not drag the anchor past the window", func(t *testing.T) {
		// b last reported 3 minutes ago. The anchor stops at the 20s
		// window, so a's fresh data is not discarded wholesale; b, whose
		// reports lie outside [20s, 40s] ago, contributes nothing.
		rs := []store.LoadReport{
			at("a", 20*time.Second, 20*time.Second, rangeLoad(0, 100, 100)),
			at("b", 3*time.Minute, 20*time.Second, rangeLoad(100, 200, 100)),
		}
		got := loadWith(t, nil, env, liveTasks("a", "b"), rs...)
		if a, b := total(got, r1), total(got, r2); math.Abs(a-5) > 1e-9 || b != 0 {
			t.Errorf("rates %v and %v, want 5 and 0", a, b)
		}
	})
	t.Run("keys that moved mid-window add up", func(t *testing.T) {
		// r1 at 6/s: on a for the older 12s, on b for the newest 8s.
		rs := []store.LoadReport{
			at("a", 8*time.Second, 12*time.Second, rangeLoad(0, 100, 72)),
			at("a", 0, 8*time.Second, rangeLoad(100, 200, 8)),
			at("b", 0, 8*time.Second, rangeLoad(0, 100, 48)),
			at("b", 8*time.Second, 12*time.Second, rangeLoad(100, 200, 12)),
		}
		if got := total(loadWith(t, nil, env, liveTasks("a", "b"), rs...), r1); math.Abs(got-6) > 1e-9 {
			t.Errorf("moved range rate %v, want 6", got)
		}
	})
	t.Run("samples are clipped like load but stay a count", func(t *testing.T) {
		// The window [0, 20s] takes all of the first report (30 load, 6
		// samples) and half of the second (50 load, 10 samples): 5 samples,
		// not divided by the 20s duration like the rate.
		rs := []store.LoadReport{
			at("a", 0, 10*time.Second, rangeLoadN(0, 100, 30, 6)),
			at("a", 10*time.Second, 20*time.Second, rangeLoadN(0, 100, 50, 10)),
			at("a", 30*time.Second, 20*time.Second, rangeLoadN(0, 100, 20, 4)),
		}
		got := loadWith(t, nil, env, liveTasks("a"), rs...)
		if s := totalSamples(got, r1); math.Abs(s-11) > 1e-9 {
			t.Errorf("samples %v, want 11", s)
		}
		if l := total(got, r1); math.Abs(l-55.0/20) > 1e-9 {
			t.Errorf("rate %v, want %v", l, 55.0/20)
		}
	})
	t.Run("reports without samples stay unknown", func(t *testing.T) {
		got := loadWith(t, nil, env, liveTasks("a"), at("a", 0, 10*time.Second, rangeLoad(0, 100, 30)))
		if s := totalSamples(got, r1); s != 0 {
			t.Errorf("samples %v, want 0", s)
		}
	})
	t.Run("window parameter overrides the default", func(t *testing.T) {
		rs := []store.LoadReport{
			at("a", 0, 5*time.Second, rangeLoad(0, 100, 50)),
			at("a", 5*time.Second, 5*time.Second, rangeLoad(0, 100, 0)),
		}
		got := total(loadWith(t, loadsource.Params{"window": "5s"}, env, liveTasks("a"), rs...), r1)
		if math.Abs(got-10) > 1e-9 {
			t.Errorf("5s window rate %v, want 10", got)
		}
		if got := total(loadWith(t, nil, env, liveTasks("a"), rs...), r1); math.Abs(got-5) > 1e-9 {
			t.Errorf("default (10s of history) rate %v, want 5", got)
		}
	})
}

func TestLoadWindow(t *testing.T) {
	const maxAge = 5 * time.Minute
	for _, tc := range []struct {
		name    string
		p       loadsource.Params
		def     time.Duration
		want    time.Duration
		wantErr bool
	}{
		{"default follows the rebalance interval", nil, 30 * time.Second, 30 * time.Second, false},
		{"no default", nil, 0, loadsource.DefaultLoadWindow, false},
		{"default capped at max age", nil, time.Hour, maxAge, false},
		{"default floored", nil, time.Millisecond, loadsource.MinLoadWindow, false},
		{"parameter", loadsource.Params{"window": "2m"}, 30 * time.Second, 2 * time.Minute, false},
		{"parameter too long", loadsource.Params{"window": "10m"}, 0, 0, true},
		{"parameter too short", loadsource.Params{"window": "10ms"}, 0, 0, true},
		{"parameter not a duration", loadsource.Params{"window": "soon"}, 0, 0, true},
		{"parameter not a string", loadsource.Params{"window": 30.0}, 0, 0, true},
	} {
		got, err := loadsource.LoadWindow(tc.p, tc.def, maxAge)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("%s: LoadWindow = %v, %v; want %v (error %v)", tc.name, got, err, tc.want, tc.wantErr)
		}
	}
	if _, err := loadsource.New("rangelet", loadsource.Params{"windw": "1m"}, loadsource.Env{}); err == nil {
		t.Error("a misspelled parameter was accepted")
	}
}
