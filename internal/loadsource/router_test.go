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

// routerAt is a router report of the window [end-window, end] on the
// reporter's clock (epoch standing for "now"), received when it ended.
// end is relative to epoch and not positive: -5s is a window that ended 5s ago.
func routerAt(reporter, inc string, end, window time.Duration, ranges ...*sharedv1.Range) store.RouterLoadReport {
	return store.RouterLoadReport{
		ReporterID:  reporter,
		Incarnation: inc,
		WindowStart: epoch.Add(end - window),
		WindowEnd:   epoch.Add(end),
		Age:         -end,
		Report:      &sharedv1.LoadReport{Ranges: ranges},
	}
}

func routerLoadWith(t *testing.T, p loadsource.Params, env loadsource.Env, reports ...store.RouterLoadReport) []keyspace.RangeLoad {
	t.Helper()
	env.Store = &store.MockService{ListRouterLoadReportsFunc: func(_ context.Context, jobID string, _ time.Duration) ([]store.RouterLoadReport, error) {
		if jobID != "j" {
			t.Errorf("ListRouterLoadReports(%q), want j", jobID)
		}
		return reports, nil
	}}
	src, err := loadsource.New("router", p, env)
	if err != nil {
		t.Fatal(err)
	}
	// A router job has no Rangelet tasks to consult: none are passed.
	got, err := src.Load(context.Background(), store.Job{ID: "j"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestRouterLoadSumsReporters(t *testing.T) {
	r1 := keyspace.Range{Start: 0, End: 100}
	r2 := keyspace.Range{Start: 100, End: 200}
	env := loadsource.Env{LoadWindow: 10 * time.Second}

	// Two Envoys each route 5 req/s to r1 over two 5s reports, and one also
	// routes 2 req/s to r2. Every router sees a share; the job's load is the sum.
	var rs []store.RouterLoadReport
	for i := range 2 {
		age := time.Duration(1-i) * 5 * time.Second // i=0 is the older window
		rs = append(rs,
			routerAt("e0", "a", -age, 5*time.Second, rangeLoad(0, 100, 25), rangeLoad(100, 200, 10)),
			routerAt("e1", "a", -age, 5*time.Second, rangeLoad(0, 100, 25)),
		)
	}
	got := routerLoadWith(t, nil, env, rs...)
	if a, b := total(got, r1), total(got, r2); math.Abs(a-10) > 1e-9 || math.Abs(b-2) > 1e-9 {
		t.Errorf("rates %v and %v, want 10 (5+5) and 2", a, b)
	}
}

func TestRouterLoadReporterLiveness(t *testing.T) {
	r := keyspace.Range{Start: 0, End: 100}
	env := loadsource.Env{LoadWindow: 10 * time.Second}
	live := func() []store.RouterLoadReport {
		return []store.RouterLoadReport{
			routerAt("e0", "new", -5*time.Second, 5*time.Second, rangeLoad(0, 100, 50)),
			routerAt("e0", "new", 0, 5*time.Second, rangeLoad(0, 100, 50)),
		}
	}

	t.Run("a dead incarnation is excluded", func(t *testing.T) {
		// The old incarnation of e0 last reported 40s ago, well past the 15s
		// reporter_ttl: it neither adds load nor holds the window anchor back.
		dead := routerAt("e0", "old", -40*time.Second, 5*time.Second, rangeLoad(0, 100, 5000))
		got := routerLoadWith(t, nil, env, append([]store.RouterLoadReport{dead}, live()...)...)
		if g := total(got, r); math.Abs(g-10) > 1e-9 {
			t.Errorf("rate %v, want 10 (the new incarnation alone)", g)
		}
	})
	t.Run("a quiet reporter inside the ttl still counts", func(t *testing.T) {
		quiet := routerAt("e1", "a", -10*time.Second, 5*time.Second, rangeLoad(0, 100, 50))
		got := routerLoadWith(t, nil, env, append([]store.RouterLoadReport{quiet}, live()...)...)
		// The common anchor is the quiet reporter's newest end (10s ago), so
		// the window is measured back from there, where both have data.
		if g := total(got, r); !(g > 0) {
			t.Errorf("rate %v, want load from both reporters", g)
		}
	})
	t.Run("an incarnation counts by its NEWEST report", func(t *testing.T) {
		// Old windows of a live incarnation are not dropped for being old.
		got := routerLoadWith(t, nil, env, live()...)
		if g := total(got, r); math.Abs(g-10) > 1e-9 {
			t.Errorf("rate %v, want 10", g)
		}
	})
	t.Run("reporter_ttl is a parameter", func(t *testing.T) {
		old := routerAt("e1", "a", -8*time.Second, 5*time.Second, rangeLoad(0, 100, 50))
		withTTL := func(ttl string) float64 {
			p := loadsource.Params{"reporter_ttl": ttl}
			return total(routerLoadWith(t, p, env, append([]store.RouterLoadReport{old}, live()...)...), r)
		}
		// 8s old: dead under a 5s ttl, alive under 15s.
		if short, long := withTTL("5s"), withTTL("15s"); !(long > short) {
			t.Errorf("rate with ttl 15s %v, with 5s %v; want the longer ttl to count the reporter", long, short)
		}
	})
	t.Run("a non-positive window or nil report is skipped", func(t *testing.T) {
		bad := routerAt("e2", "a", 0, 0, rangeLoad(0, 100, 50))
		nilRep := routerAt("e3", "a", 0, 5*time.Second)
		nilRep.Report = nil
		got := routerLoadWith(t, nil, env, append([]store.RouterLoadReport{bad, nilRep}, live()...)...)
		if g := total(got, r); math.Abs(g-10) > 1e-9 {
			t.Errorf("rate %v, want 10", g)
		}
	})
}

func TestRouterLoadClockOffsetAlignment(t *testing.T) {
	r1 := keyspace.Range{Start: 0, End: 100}
	r2 := keyspace.Range{Start: 100, End: 200}
	env := loadsource.Env{LoadWindow: 2 * time.Second}
	// Ten 200ms reports at 100/s. Router "a" is on time; router "b" has a
	// clock 7s ahead and delivery latencies of 0-150ms. Placement by the
	// fastest delivery makes both exact (the rangelet source's guarantee).
	var rs []store.RouterLoadReport
	for i := range 10 {
		end := -time.Duration(9-i) * 200 * time.Millisecond
		a := routerAt("a", "x", end, 200*time.Millisecond, rangeLoad(0, 100, 20))
		b := routerAt("b", "x", end, 200*time.Millisecond, rangeLoad(100, 200, 20))
		b.Age -= time.Duration(i%4) * 50 * time.Millisecond
		b.WindowStart, b.WindowEnd = b.WindowStart.Add(7*time.Second), b.WindowEnd.Add(7*time.Second)
		rs = append(rs, a, b)
	}
	got := routerLoadWith(t, nil, env, rs...)
	if a, b := total(got, r1), total(got, r2); math.Abs(a-100) > 1e-6 || math.Abs(b-100) > 1e-6 {
		t.Errorf("rates %v and %v, want 100 and 100", a, b)
	}
}

func TestRouterLoadWindowAnchoring(t *testing.T) {
	r := keyspace.Range{Start: 0, End: 100}
	env := loadsource.Env{LoadWindow: 20 * time.Second}

	t.Run("reporters share the oldest newest-end as anchor", func(t *testing.T) {
		// Router a's newest report ended 2s ago, b's just now; both ran at a
		// steady rate (a: 10/s, b: 20/s) for 20s. The window is anchored 2s
		// back for both, so each contributes its steady rate in full.
		var rs []store.RouterLoadReport
		for i := range 5 {
			rs = append(rs,
				routerAt("a", "x", -2*time.Second-time.Duration(i)*5*time.Second, 5*time.Second, rangeLoad(0, 100, 50)),
				routerAt("b", "x", -time.Duration(i)*5*time.Second, 5*time.Second, rangeLoad(0, 100, 100)),
			)
		}
		if got := total(routerLoadWith(t, nil, env, rs...), r); math.Abs(got-30) > 1e-9 {
			t.Errorf("rate %v, want 30 (10 + 20)", got)
		}
	})
	t.Run("a young job divides by its history, not the window", func(t *testing.T) {
		rs := []store.RouterLoadReport{routerAt("a", "x", 0, 5*time.Second, rangeLoad(0, 100, 50))}
		if got := total(routerLoadWith(t, nil, env, rs...), r); math.Abs(got-10) > 1e-9 {
			t.Errorf("rate %v, want 10", got)
		}
	})
	t.Run("sums consecutive reports over the window", func(t *testing.T) {
		rs := []store.RouterLoadReport{
			routerAt("a", "x", -10*time.Second, 10*time.Second, rangeLoad(0, 100, 30)),
			routerAt("a", "x", 0, 10*time.Second, rangeLoad(0, 100, 50)),
		}
		// The window is [0, 20s] ago: the two 10s reports (50 and 30) both lie
		// inside it.
		if got := total(routerLoadWith(t, nil, env, rs...), r); math.Abs(got-80.0/20) > 1e-9 {
			t.Errorf("rate %v, want %v", got, 80.0/20)
		}
	})
	t.Run("samples are summed across reporters", func(t *testing.T) {
		rs := []store.RouterLoadReport{
			routerAt("a", "x", 0, 10*time.Second, rangeLoadN(0, 100, 50, 40)),
			routerAt("b", "x", 0, 10*time.Second, rangeLoadN(0, 100, 50, 60)),
		}
		if got := totalSamples(routerLoadWith(t, nil, env, rs...), r); math.Abs(got-100) > 1e-9 {
			t.Errorf("samples %v, want 100", got)
		}
	})
	t.Run("nothing reported", func(t *testing.T) {
		if got := routerLoadWith(t, nil, env); len(got) != 0 {
			t.Errorf("got %v, want none", got)
		}
	})
	t.Run("reports past the retention are ignored", func(t *testing.T) {
		e := env
		e.MaxReportAge = time.Minute
		rs := []store.RouterLoadReport{routerAt("a", "x", -2*time.Minute, 5*time.Second, rangeLoad(0, 100, 50))}
		if got := routerLoadWith(t, nil, e, rs...); len(got) != 0 {
			t.Errorf("got %v, want none", got)
		}
	})
}

func TestRouterLoadErrorsAndParams(t *testing.T) {
	boom := errors.New("db down")
	src, err := loadsource.New("router", nil, loadsource.Env{Store: &store.MockService{
		ListRouterLoadReportsFunc: func(context.Context, string, time.Duration) ([]store.RouterLoadReport, error) { return nil, boom },
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Load(context.Background(), store.Job{ID: "j"}, nil, nil); !errors.Is(err, boom) {
		t.Errorf("err = %v, want the store's", err)
	}
	src, err = loadsource.New("router", nil, loadsource.Env{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Load(context.Background(), store.Job{ID: "j"}, nil, nil); err == nil {
		t.Error("a source without a store loaded")
	}

	for _, tc := range []struct {
		name string
		p    loadsource.Params
		ok   bool
	}{
		{"none", nil, true},
		{"window", loadsource.Params{"window": "30s"}, true},
		{"reporter_ttl", loadsource.Params{"reporter_ttl": "30s"}, true},
		{"both", loadsource.Params{"window": "30s", "reporter_ttl": "10s"}, true},
		{"ttl too short", loadsource.Params{"reporter_ttl": "100ms"}, false},
		{"ttl beyond retention", loadsource.Params{"reporter_ttl": "10m"}, false},
		{"ttl not a duration", loadsource.Params{"reporter_ttl": "soon"}, false},
		{"ttl not a string", loadsource.Params{"reporter_ttl": 15.0}, false},
		{"window too long", loadsource.Params{"window": "10m"}, false},
		{"unknown parameter", loadsource.Params{"reporter_tll": "15s"}, false},
		{"the prometheus parameters are not accepted", loadsource.Params{"query": "up"}, false},
	} {
		err := loadsource.Validate("router", tc.p, loadsource.Env{})
		if (err == nil) != tc.ok {
			t.Errorf("%s: Validate = %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
	found := false
	for _, n := range loadsource.Names() {
		found = found || n == "router"
	}
	if !found {
		t.Errorf("router is not registered: %v", loadsource.Names())
	}
}
