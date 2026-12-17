package metrics

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// The global meter provider is installed once for the package's tests: the
// declared instruments delegate to it.
var reader = func() *sdkmetric.ManualReader {
	r := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(r)))
	return r
}()

// series reads every data point of the named metric for job, keyed by its
// reason attribute ("" when it has none), as float64.
func series(t *testing.T, name, job string) map[string]float64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range d.DataPoints {
					if j, _ := dp.Attributes.Value("job"); j.AsString() == job {
						r, _ := dp.Attributes.Value("reason")
						out[r.AsString()] += float64(dp.Value)
					}
				}
			case metricdata.Gauge[int64]:
				for _, dp := range d.DataPoints {
					if j, _ := dp.Attributes.Value("job"); j.AsString() == job {
						out[""] = float64(dp.Value)
					}
				}
			case metricdata.Gauge[float64]:
				for _, dp := range d.DataPoints {
					if j, _ := dp.Attributes.Value("job"); j.AsString() == job {
						out[""] = dp.Value
					}
				}
			}
		}
	}
	return out
}

// gauge is one job's value of a gauge, and whether it has a series.
func gauge(t *testing.T, name, job string) (float64, bool) {
	t.Helper()
	v, ok := series(t, name, job)[""]
	return v, ok
}

// TestLoopGauges walks one job through leading, deciding, a stuck loop, a
// quarantine and its end, and being forgotten, on a fake clock.
func TestLoopGauges(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	clock = func() time.Time { return now }
	t.Cleanup(func() { clock = time.Now })
	ctx := t.Context()
	const job = "test/loop"

	if _, ok := gauge(t, "ranger_assigner_progress_age", job); ok {
		t.Fatal("a job nobody leads has a progress age")
	}
	RecordLeading(ctx, job, now)
	now = now.Add(3 * time.Second)
	if v, ok := gauge(t, "ranger_assigner_progress_age", job); !ok || v != 3 {
		t.Errorf("progress age before the first decision = %v, %v; want 3 (from the takeover)", v, ok)
	}
	if _, ok := gauge(t, "ranger_assigner_quarantined", job); ok {
		t.Error("a job not known to be LEASED has a quarantine gauge")
	}

	// A decision resets the age; a skipped step does not, and is counted.
	RecordStep(ctx, job, StepUnchanged, now)
	now = now.Add(time.Second)
	RecordStep(ctx, job, StepLoadSource, now)
	RecordStep(ctx, job, StepLoadSource, now)
	now = now.Add(time.Minute)
	if v, _ := gauge(t, "ranger_assigner_progress_age", job); v != 61 {
		t.Errorf("progress age = %v, want 61 (it grows while the loop decides nothing)", v)
	}
	if got := series(t, "ranger_assigner_steps_skipped", job); got[StepLoadSource] != 2 || got[StepUnchanged] != 0 {
		t.Errorf("steps skipped = %v, want 2 load_source_error and no unchanged", got)
	}
	// No eligible task is progress (nothing to do), but still a step that
	// decided nothing.
	RecordStep(ctx, job, StepNoEligible, now)
	if v, _ := gauge(t, "ranger_assigner_progress_age", job); v != 0 {
		t.Errorf("progress age after no_eligible_tasks = %v, want 0", v)
	}

	// Quarantined: the gauge is 1 and its age grows; a restart keeps its
	// start; its end clears both.
	start := now
	RecordQuarantine(ctx, job, QuarantineTakeover, start, start.Add(10*time.Second))
	now = now.Add(4 * time.Second)
	if v, _ := gauge(t, "ranger_assigner_quarantined", job); v != 1 {
		t.Errorf("quarantined = %v, want 1", v)
	}
	if v, _ := gauge(t, "ranger_assigner_quarantine_age", job); v != 4 {
		t.Errorf("quarantine age = %v, want 4", v)
	}
	RecordQuarantine(ctx, job, QuarantineRegression, start, now.Add(10*time.Second))
	now = now.Add(8 * time.Second) // past the first end, before the restarted one
	if v, _ := gauge(t, "ranger_assigner_quarantine_age", job); v != 12 {
		t.Errorf("quarantine age after a restart = %v, want 12 (unbroken since the first entry)", v)
	}
	if got := series(t, "ranger_assigner_quarantine_entries", job); got[QuarantineTakeover] != 1 || got[QuarantineRegression] != 1 {
		t.Errorf("quarantine entries = %v", got)
	}
	now = now.Add(3 * time.Second) // past the end, before the leader observed it
	if v, _ := gauge(t, "ranger_assigner_quarantined", job); v != 0 {
		t.Errorf("quarantined past its end = %v, want 0", v)
	}
	RecordQuarantineUntil(ctx, job, time.Time{})
	if v, ok := gauge(t, "ranger_assigner_quarantine_age", job); !ok || v != 0 {
		t.Errorf("quarantine age after the end = %v, %v; want 0", v, ok)
	}

	// Lease losses are counted by reason.
	RecordLeaseLoss(ctx, job, LeaseLossRenewalTimeout)
	RecordLeaseLoss(ctx, job, LeaseLossFenced)
	if got := series(t, "ranger_assigner_lease_losses", job); got[LeaseLossRenewalTimeout] != 1 || got[LeaseLossFenced] != 1 {
		t.Errorf("lease losses = %v", got)
	}

	// The leader's stall verdict.
	if v, ok := gauge(t, "ranger_assigner_stalled", job); !ok || v != 0 {
		t.Errorf("stalled = %v, %v; want 0 while leading", v, ok)
	}
	RecordStalled(ctx, job, true)
	if v, _ := gauge(t, "ranger_assigner_stalled", job); v != 1 {
		t.Errorf("stalled = %v, want 1", v)
	}

	// Not leading any more: the gauges go, and nothing recorded late (a
	// step or a lease goroutine finishing after the runner stopped) brings
	// them back.
	ForgetJob(job)
	RecordStep(ctx, job, StepPublished, now)
	RecordQuarantine(ctx, job, QuarantineTakeover, now, now.Add(time.Minute))
	RecordQuarantineUntil(ctx, job, now.Add(time.Minute))
	RecordStalled(ctx, job, true)
	for _, name := range []string{"ranger_assigner_progress_age", "ranger_assigner_quarantined", "ranger_assigner_quarantine_age", "ranger_assigner_stalled"} {
		if _, ok := gauge(t, name, job); ok {
			t.Errorf("%s still reported for a forgotten job", name)
		}
	}
}

// TestRecentLeaseLossesGauge: the gauge counts the losses within the window
// at collection time, outlives the leader (ForgetJob), reads 0 once they aged
// out, and goes away later.
func TestRecentLeaseLossesGauge(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	clock = func() time.Time { return now }
	t.Cleanup(func() { clock = time.Now })
	const job = "test/flap"
	window := 10 * time.Second
	RecordRecentLeaseLosses(t.Context(), job, []time.Time{now.Add(-8 * time.Second), now.Add(-time.Second)}, window)
	ForgetJob(job)
	if v, ok := gauge(t, "ranger_assigner_recent_lease_losses", job); !ok || v != 2 {
		t.Errorf("recent losses = %v, %v; want 2", v, ok)
	}
	now = now.Add(5 * time.Second) // the older loss aged out
	if v, _ := gauge(t, "ranger_assigner_recent_lease_losses", job); v != 1 {
		t.Errorf("recent losses = %v, want 1", v)
	}
	now = now.Add(5 * time.Second)
	if v, ok := gauge(t, "ranger_assigner_recent_lease_losses", job); !ok || v != 0 {
		t.Errorf("recent losses = %v, %v; want 0 once aged out", v, ok)
	}
	now = now.Add(2 * window)
	if _, ok := gauge(t, "ranger_assigner_recent_lease_losses", job); ok {
		t.Error("recent losses still reported long after the last loss")
	}

	// Entries are pruned when another job's losses are recorded too, so
	// they do not pile up where nothing collects.
	RecordRecentLeaseLosses(t.Context(), "test/old", []time.Time{now}, window)
	now = now.Add(3 * window)
	RecordRecentLeaseLosses(t.Context(), "test/new", []time.Time{now}, window)
	recentLossesMu.Lock()
	_, kept := recentLosses["test/old"]
	recentLossesMu.Unlock()
	if kept {
		t.Error("an expired entry survived a later write")
	}
}
