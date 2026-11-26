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
				report("a", 10*time.Second, time.Second, sliceLoad(0, 100, 100)),
				report("b", 30*time.Second, time.Second, sliceLoad(100, 200, 60)),
			},
			want: []keyspace.RangeLoad{
				{Range: keyspace.Range{Start: 0, End: 100}, Load: 10},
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
			mock := &store.MockService{ListLoadReportsFunc: func(_ context.Context, jobID string) ([]store.LoadReport, error) {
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
			ListLoadReportsFunc: func(context.Context, string) ([]store.LoadReport, error) { return nil, boom },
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
