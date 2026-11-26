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

func report(task string, window time.Duration, age time.Duration, slices ...*sharedv1.SliceLoad) store.LoadReport {
	return store.LoadReport{
		TaskID:      task,
		WindowStart: epoch,
		WindowEnd:   epoch.Add(window),
		Age:         age,
		Report:      &sharedv1.LoadReport{Slices: slices},
	}
}

func sliceLoad(start, end uint64, load float64) *sharedv1.SliceLoad {
	return &sharedv1.SliceLoad{Start: start, End: end, Load: load}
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
		if got[i].Range != want[i].Range || math.Abs(got[i].Load-want[i].Load) > 1e-9*math.Max(1, want[i].Load) {
			t.Errorf("load[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestSliceletLoad(t *testing.T) {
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
				report("a", 30*time.Second, time.Second, sliceLoad(0, 100, 300)),
				report("b", 30*time.Second, 2*time.Second, sliceLoad(100, 200, 60)),
			},
			want: []keyspace.RangeLoad{
				{Range: keyspace.Range{Start: 0, End: 100}, Load: 10},
				{Range: keyspace.Range{Start: 100, End: 200}, Load: 2},
			},
		},
		{
			// One divisor for every task, the longest history: a task with
			// less history (a joiner, whose keys others reported before)
			// is not inflated.
			name:  "common divisor",
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", 10*time.Second, time.Second, sliceLoad(0, 100, 100)),
				report("b", 30*time.Second, time.Second, sliceLoad(100, 200, 60)),
			},
			want: []keyspace.RangeLoad{
				{Range: keyspace.Range{Start: 0, End: 100}, Load: 100.0 / 30},
				{Range: keyspace.Range{Start: 100, End: 200}, Load: 2},
			},
		},
		{
			name:  "dead tasks are dropped",
			tasks: liveTasks("a"),
			reports: []store.LoadReport{
				report("a", time.Second, 0, sliceLoad(0, 10, 1)),
				report("gone", time.Second, 0, sliceLoad(10, 20, 5)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 1}},
		},
		{
			name:  "stale reports are dropped, default max age is five minutes",
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", time.Second, 4*time.Minute, sliceLoad(0, 10, 1)),
				report("b", time.Second, 5*time.Minute, sliceLoad(10, 20, 5)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 1}},
		},
		{
			name:  "configured max age",
			env:   loadsource.Env{MaxReportAge: 10 * time.Second},
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", time.Second, 9*time.Second, sliceLoad(0, 10, 1)),
				report("b", time.Second, 11*time.Second, sliceLoad(10, 20, 5)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 1}},
		},
		{
			name:  "bad windows and nil reports are skipped",
			tasks: liveTasks("a", "b", "c", "d"),
			reports: []store.LoadReport{
				report("a", 0, 0, sliceLoad(0, 10, 1)),
				report("b", -time.Second, 0, sliceLoad(0, 10, 1)),
				{TaskID: "c", WindowStart: epoch, WindowEnd: epoch.Add(time.Second)},
				report("d", time.Second, 0, sliceLoad(0, 10, 4)),
			},
			want: []keyspace.RangeLoad{{Range: keyspace.Range{Start: 0, End: 10}, Load: 4}},
		},
		{
			name:  "overlapping ranges are kept and malformed ranges dropped",
			tasks: liveTasks("a", "b"),
			reports: []store.LoadReport{
				report("a", 2*time.Second, 0, sliceLoad(0, 10, 4), sliceLoad(20, 10, 9), sliceLoad(0, 5, -1)),
				report("b", 2*time.Second, 0, sliceLoad(0, 10, 2)),
			},
			want: []keyspace.RangeLoad{
				{Range: keyspace.Range{Start: 0, End: 10}, Load: 2},
				{Range: keyspace.Range{Start: 0, End: 10}, Load: 1},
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
			src, err := loadsource.New("slicelet", nil, env)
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

func TestSliceletErrors(t *testing.T) {
	t.Run("store error is wrapped", func(t *testing.T) {
		boom := errors.New("boom")
		src, err := loadsource.New("slicelet", nil, loadsource.Env{Store: &store.MockService{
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
		src, err := loadsource.New("slicelet", nil, loadsource.Env{})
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
func at(task string, endAgo, length time.Duration, slices ...*sharedv1.SliceLoad) store.LoadReport {
	return report(task, length, endAgo, slices...)
}

func loadWith(t *testing.T, p loadsource.Params, env loadsource.Env, tasks []store.Task, reports ...store.LoadReport) []keyspace.RangeLoad {
	t.Helper()
	env.Store = &store.MockService{ListLoadReportsFunc: func(context.Context, string, time.Duration) ([]store.LoadReport, error) {
		return reports, nil
	}}
	src, err := loadsource.New("slicelet", p, env)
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

func TestSliceletWindow(t *testing.T) {
	r1 := keyspace.Range{Start: 0, End: 100}
	r2 := keyspace.Range{Start: 100, End: 200}
	env := loadsource.Env{LoadWindow: 20 * time.Second}

	t.Run("sums a task's reports over the window", func(t *testing.T) {
		// Four 5s reports at 10 req/s, newest ending now: 10/s.
		var rs []store.LoadReport
		for i := range 4 {
			rs = append(rs, at("a", time.Duration(i)*5*time.Second, 5*time.Second, sliceLoad(0, 100, 50)))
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
			at("a", 0, 10*time.Second, sliceLoad(0, 100, 30)),
			at("a", 10*time.Second, 20*time.Second, sliceLoad(0, 100, 50)),
			at("a", 30*time.Second, 20*time.Second, sliceLoad(0, 100, 20)),
		}
		// Window [0, 20s]: all of the first (30), half of the second (25).
		if got := total(loadWith(t, nil, env, liveTasks("a"), rs...), r1); math.Abs(got-55.0/20) > 1e-9 {
			t.Errorf("rate %v, want %v", got, 55.0/20)
		}
	})
	t.Run("anchors each task at its newest report", func(t *testing.T) {
		// Two tasks at 10/s whose heartbeats are out of phase by 3s: both
		// read 10/s, not one of them short by 3s of data.
		var rs []store.LoadReport
		for i := range 6 {
			rs = append(rs, at("a", time.Duration(i)*5*time.Second, 5*time.Second, sliceLoad(0, 100, 50)))
			rs = append(rs, at("b", 3*time.Second+time.Duration(i)*5*time.Second, 5*time.Second, sliceLoad(100, 200, 50)))
		}
		got := loadWith(t, nil, env, liveTasks("a", "b"), rs...)
		if a, b := total(got, r1), total(got, r2); math.Abs(a-10) > 1e-9 || math.Abs(b-10) > 1e-9 {
			t.Errorf("rates %v and %v, want 10 and 10", a, b)
		}
	})
	t.Run("keys that moved mid-window add up", func(t *testing.T) {
		// r1 at 6/s: on a for the older 12s, on b for the newest 8s.
		rs := []store.LoadReport{
			at("a", 8*time.Second, 12*time.Second, sliceLoad(0, 100, 72)),
			at("a", 0, 8*time.Second, sliceLoad(100, 200, 8)),
			at("b", 0, 8*time.Second, sliceLoad(0, 100, 48)),
			at("b", 8*time.Second, 12*time.Second, sliceLoad(100, 200, 12)),
		}
		if got := total(loadWith(t, nil, env, liveTasks("a", "b"), rs...), r1); math.Abs(got-6) > 1e-9 {
			t.Errorf("moved range rate %v, want 6", got)
		}
	})
	t.Run("window parameter overrides the default", func(t *testing.T) {
		rs := []store.LoadReport{
			at("a", 0, 5*time.Second, sliceLoad(0, 100, 50)),
			at("a", 5*time.Second, 5*time.Second, sliceLoad(0, 100, 0)),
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
	if _, err := loadsource.New("slicelet", loadsource.Params{"windw": "1m"}, loadsource.Env{}); err == nil {
		t.Error("a misspelled parameter was accepted")
	}
}
