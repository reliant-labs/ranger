package store_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/forge/pkg/orm"
	"github.com/reliant-labs/forge/pkg/testkit"

	forgedb "github.com/reliant-labs/ranger/db"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

func routerIn(reporter, inc string) store.RouterLoadInput {
	return store.RouterLoadInput{ReporterID: reporter, Incarnation: inc}
}

func routerLoads(t *testing.T, h *harness, job string) map[string][]float64 {
	t.Helper()
	reports, err := h.st.ListRouterLoadReports(h.ctx, job, 0)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]float64{}
	for _, r := range reports {
		k := r.ReporterID + "/" + r.Incarnation
		out[k] = append(out[k], r.Report.GetRanges()[0].GetLoad())
	}
	return out
}

func TestReportRouterLoadRoundTrip(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("envoy-0", "a"), load(3, 0, 1<<62, 10)); err != nil {
		t.Fatal(err)
	}
	reports, err := h.st.ListRouterLoadReports(h.ctx, job, 0)
	if err != nil || len(reports) != 1 {
		t.Fatalf("reports = %v, %v", reports, err)
	}
	r := reports[0]
	if r.ReporterID != "envoy-0" || r.Incarnation != "a" || r.Generation != 3 || r.Report.GetRanges()[0].GetLoad() != 10 {
		t.Errorf("report = %+v", r)
	}
	if r.WindowEnd.Before(r.WindowStart) || r.Age < 0 || r.Age > time.Minute {
		t.Errorf("window/age = %v..%v age %v", r.WindowStart, r.WindowEnd, r.Age)
	}
	// Task load and router load are separate series.
	if tr, _ := h.st.ListLoadReports(h.ctx, job, 0); len(tr) != 0 {
		t.Errorf("router report leaked into task_load_reports: %v", tr)
	}
}

func TestReportRouterLoadHistoryAndOverlap(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	t0 := time.Now().Add(-time.Minute)

	// Consecutive windows are kept, one row each; two reporters and two
	// incarnations of one reporter are separate series.
	for i := range 3 {
		end := t0.Add(time.Duration(i+1) * 5 * time.Second)
		if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e0", "a"), reportAt(1, end, 5*time.Second, float64(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e1", "a"), reportAt(1, t0.Add(5*time.Second), 5*time.Second, 7)); err != nil {
		t.Fatal(err)
	}
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e0", "b"), reportAt(1, t0.Add(5*time.Second), 5*time.Second, 8)); err != nil {
		t.Fatal(err)
	}
	got := routerLoads(t, h, job)
	if len(got) != 3 || len(got["e0/a"]) != 3 || len(got["e1/a"]) != 1 || len(got["e0/b"]) != 1 {
		t.Fatalf("series = %v", got)
	}
	reports, _ := h.st.ListRouterLoadReports(h.ctx, job, 0)
	if reports[0].ReporterID != "e0" || reports[0].Incarnation != "a" || reports[len(reports)-1].ReporterID != "e1" {
		t.Errorf("order = %v ... %v, want by reporter, incarnation, window", reports[0], reports[len(reports)-1])
	}

	// A report overlapping earlier windows of the same incarnation supersedes
	// them, and only theirs.
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e0", "a"), reportAt(2, t0.Add(20*time.Second), 12*time.Second, 9)); err != nil {
		t.Fatal(err)
	}
	got = routerLoads(t, h, job)
	if l := got["e0/a"]; len(l) != 2 || l[0] != 0 || l[1] != 9 {
		t.Errorf("e0/a after an overlapping report = %v, want [0 9]", l)
	}
	if len(got["e1/a"]) != 1 || len(got["e0/b"]) != 1 {
		t.Errorf("other series changed: %v", got)
	}

	// The same window re-sent replaces itself.
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e1", "a"), reportAt(5, t0.Add(5*time.Second), 5*time.Second, 70)); err != nil {
		t.Fatal(err)
	}
	if l := routerLoads(t, h, job)["e1/a"]; len(l) != 1 || l[0] != 70 {
		t.Errorf("e1/a after a re-send = %v", l)
	}

	// within bounds the read by receipt time.
	h.exec(t, `UPDATE router_load_reports SET reported_at = now() - interval '2 minutes' WHERE reporter_id = 'e1'`)
	reports, _ = h.st.ListRouterLoadReports(h.ctx, job, time.Minute)
	for _, r := range reports {
		if r.ReporterID == "e1" {
			t.Errorf("within 1m returned e1's 2m-old report")
		}
	}
}

func TestReportRouterLoadPrunesTheJob(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	other := h.seedJob(t, "", "other", "")
	for _, in := range []store.RouterLoadInput{routerIn("dead", "a"), routerIn("live", "a")} {
		if err := h.st.ReportRouterLoad(h.ctx, job, in, reportAt(1, time.Now(), 5*time.Second, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.st.ReportRouterLoad(h.ctx, other, routerIn("dead", "a"), reportAt(1, time.Now(), 5*time.Second, 1)); err != nil {
		t.Fatal(err)
	}
	// A reporter that crashed never writes again: another's report must
	// still age its rows out (load_report_max_age defaults to 5m).
	h.exec(t, `UPDATE router_load_reports SET reported_at = now() - interval '10 minutes' WHERE reporter_id = 'dead'`)
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("live", "a"), reportAt(2, time.Now().Add(10*time.Second), 5*time.Second, 2)); err != nil {
		t.Fatal(err)
	}
	if got := routerLoads(t, h, job); len(got) != 1 || len(got["live/a"]) != 2 {
		t.Errorf("after pruning = %v, want only live/a with two windows", got)
	}
	// Another job's rows are its own to prune.
	if got := routerLoads(t, h, other); len(got["dead/a"]) != 1 {
		t.Errorf("another job's report was pruned: %v", got)
	}
}

func TestReportRouterLoadReporterCap(t *testing.T) {
	client := testkit.NewMigratedPostgresDB(t, forgedb.MigrationsFS).(*orm.Client)
	st, err := store.New(store.Deps{
		DB: client, Logger: testkit.DiscardLogger(),
		Config: &config.Config{Ranger: &config.RangerConfig{MaxLoadReporters: 3, LoadReportMaxAge: durationpb.New(5 * time.Minute)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{st: st, db: client.DB(), ctx: t.Context()}
	job := h.seedJob(t, "", "kv", "")
	other := h.seedJob(t, "", "other", "")
	now := time.Now()

	for i := range 3 {
		if err := st.ReportRouterLoad(h.ctx, job, routerIn(fmt.Sprintf("e%d", i), "a"), reportAt(1, now, 5*time.Second, 1)); err != nil {
			t.Fatalf("reporter %d: %v", i, err)
		}
	}
	// A fourth incarnation is refused, whether a new reporter or a restart of
	// a known one (reporter_id + incarnation is what counts), and writes nothing.
	for _, in := range []store.RouterLoadInput{routerIn("e3", "a"), routerIn("e0", "b")} {
		err := st.ReportRouterLoad(h.ctx, job, in, reportAt(1, now, 5*time.Second, 1))
		if !errors.Is(err, store.ErrResourceExhausted) {
			t.Errorf("%+v: err = %v, want ErrResourceExhausted", in, err)
		}
	}
	if got := routerLoads(t, h, job); len(got) != 3 {
		t.Errorf("reporters after refusals = %v, want 3", got)
	}
	// Known incarnations keep reporting, and the cap is per job.
	if err := st.ReportRouterLoad(h.ctx, job, routerIn("e1", "a"), reportAt(2, now.Add(5*time.Second), 5*time.Second, 2)); err != nil {
		t.Errorf("a known reporter was refused: %v", err)
	}
	if err := st.ReportRouterLoad(h.ctx, other, routerIn("e3", "a"), reportAt(1, now, 5*time.Second, 1)); err != nil {
		t.Errorf("another job's reporter was refused: %v", err)
	}
	// A silent incarnation frees its slot once its reports age out.
	h.exec(t, `UPDATE router_load_reports SET reported_at = now() - interval '10 minutes' WHERE reporter_id = 'e2'`)
	if err := st.ReportRouterLoad(h.ctx, job, routerIn("e3", "a"), reportAt(1, now, 5*time.Second, 1)); err != nil {
		t.Errorf("a new reporter after e2 aged out: %v", err)
	}
}

func TestReportRouterLoadCascadeAndUnknownJob(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e0", "a"), reportAt(1, time.Now(), 5*time.Second, 1)); err != nil {
		t.Fatal(err)
	}
	h.exec(t, `DELETE FROM jobs WHERE id = $1`, job)
	if reports, err := h.st.ListRouterLoadReports(h.ctx, job, 0); err != nil || len(reports) != 0 {
		t.Errorf("reports after job delete = %v, %v; want none", reports, err)
	}

	if err := h.st.ReportRouterLoad(h.ctx, "nope", routerIn("e0", "a"), reportAt(1, time.Now(), 5*time.Second, 1)); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown job: err = %v, want ErrNotFound", err)
	}
}

func TestReportRouterLoadValidation(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	ok := reportAt(1, time.Now(), 5*time.Second, 1)
	for name, tt := range map[string]struct {
		job  string
		in   store.RouterLoadInput
		load bool
	}{
		"no job":         {"", routerIn("e", "a"), true},
		"no reporter":    {job, routerIn("", "a"), true},
		"no incarnation": {job, routerIn("e", ""), true},
		"no load":        {job, routerIn("e", "a"), false},
	} {
		l := ok
		if !tt.load {
			l = nil
		}
		if err := h.st.ReportRouterLoad(h.ctx, tt.job, tt.in, l); !errors.Is(err, store.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestReportRouterLoadCapsRowsPerIncarnation(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	base := time.Now().Add(-time.Hour)

	// 1,000 non-overlapping forward windows from one incarnation: each is a
	// new row, none supersedes another, and without a cap all would stay for
	// the whole retention.
	const sent = 1000
	for i := range sent {
		end := base.Add(time.Duration(i+1) * 2 * time.Second)
		if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e0", "a"), reportAt(1, end, time.Second, float64(i))); err != nil {
			t.Fatalf("window %d: %v", i, err)
		}
	}
	// A second incarnation is capped on its own.
	if err := h.st.ReportRouterLoad(h.ctx, job, routerIn("e1", "a"), reportAt(1, base, time.Second, 5)); err != nil {
		t.Fatal(err)
	}

	// load_report_max_age defaults to 5m and the floor is one report a
	// second: 300 rows.
	const keep = 300
	got := routerLoads(t, h, job)
	loads := got["e0/a"]
	if len(loads) != keep {
		t.Fatalf("e0/a rows = %d, want the cap of %d", len(loads), keep)
	}
	// The newest are the ones kept, in window order.
	for i, v := range loads {
		if want := float64(sent - keep + i); v != want {
			t.Fatalf("e0/a kept row %d has load %v, want %v (the newest %d windows)", i, v, want, keep)
		}
	}
	if len(got["e1/a"]) != 1 {
		t.Errorf("another incarnation's rows were trimmed: %v", got["e1/a"])
	}
}

func TestListRouterLoadReportsIsBounded(t *testing.T) {
	client := testkit.NewMigratedPostgresDB(t, forgedb.MigrationsFS).(*orm.Client)
	st, err := store.New(store.Deps{
		DB: client, Logger: testkit.DiscardLogger(),
		Config: &config.Config{Ranger: &config.RangerConfig{MaxLoadReporters: 2, LoadReportMaxAge: durationpb.New(10 * time.Second)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{st: st, db: client.DB(), ctx: t.Context()}
	job := h.seedJob(t, "", "kv", "")
	// 10s of retention at one row a second is 10 rows a reporter, 2 reporters.
	// Rows written behind the store's back must not widen what a read returns.
	for i := range 50 {
		h.exec(t, `INSERT INTO router_load_reports (job_id, reporter_id, incarnation, generation, window_start, window_end, payload)
			VALUES ($1, 'e0', 'a', 1, now() + $2 * interval '1 second', now() + $2 * interval '1 second' + interval '1 second', ''::bytea)`, job, i)
	}
	reports, err := st.ListRouterLoadReports(h.ctx, job, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(reports) != 20 {
		t.Errorf("list returned %d reports, want the bound reporters x rows = 20", len(reports))
	}
}
