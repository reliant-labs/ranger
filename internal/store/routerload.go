package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/forge/pkg/orm"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// DefaultMaxLoadReporters is how many router incarnations may report load for
// one job at a time when the configuration does not say
// (ranger.max_load_reporters).
const DefaultMaxLoadReporters = 256

// maxLoadReportersLimit is the configured cap, or the default.
func (s *service) maxLoadReporters() int {
	if n := int(s.deps.Config.GetRanger().GetMaxLoadReporters()); n > 0 {
		return n
	}
	return DefaultMaxLoadReporters
}

// ReportRouterLoad records one window of load that a router (an Envoy
// ext_proc, an SDK client) sent to the job's key ranges.
//
// The lifecycle is task_load_reports': reports are a short history, one row
// per window, a new report replaces the same reporter incarnation's reports
// whose window it overlaps (a window the router re-sent folded into a later
// one after a lost reply), and reports older than load_report_max_age are
// pruned. Unlike a task, a router has no row to hang its reports on and a
// dead incarnation never writes again, so a write prunes every aged report of
// the JOB, not only the reporter's own — otherwise the reports of crashed
// proxies would stay forever.
//
// The number of distinct (reporter_id, incarnation) pairs with a report inside
// the retention is bounded by ranger.max_load_reporters: a report from a new
// one past that is refused with ErrResourceExhausted and nothing is written,
// so a deployment that leaks incarnations (a proxy that picks a fresh
// reporter id per request) cannot grow the table without bound. The check and
// the insert run under one per-job advisory lock, so concurrent new reporters
// cannot overshoot the cap together.
//
// An unknown job is ErrNotFound; malformed input is ErrInvalid.
func (s *service) ReportRouterLoad(ctx context.Context, jobID string, in RouterLoadInput, load *sharedv1.LoadReport) error {
	if jobID == "" || in.ReporterID == "" || in.Incarnation == "" {
		return invalidf("router load needs a job id, reporter id and incarnation")
	}
	if load == nil {
		return invalidf("router load needs a load report")
	}
	if load.GetGeneration() > math.MaxInt64 {
		return invalidf("load report generation %d out of range", load.GetGeneration())
	}
	payload, err := proto.Marshal(load)
	if err != nil {
		return invalidf("encode load report: %v", err)
	}
	var ws, we any
	if load.GetWindowStart() != nil {
		ws = load.GetWindowStart().AsTime()
	}
	if load.GetWindowEnd() != nil {
		we = load.GetWindowEnd().AsTime()
	}
	retention := s.loadReportRetention().Seconds()
	limit := s.maxLoadReporters()

	err = s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		// READ COMMITTED: correctness comes from the advisory lock.
		if _, err := s.deps.DB.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('router_load_reports:' || $1::text, 0))`, jobID); err != nil {
			return err
		}
		if _, err := s.deps.DB.Exec(ctx, `DELETE FROM router_load_reports WHERE job_id = $1
			AND (reported_at < now() - make_interval(secs => $2)
				OR (reporter_id = $3 AND incarnation = $4 AND window_end > COALESCE($5::timestamptz, now())))`,
			jobID, retention, in.ReporterID, in.Incarnation, ws); err != nil {
			return err
		}
		var known bool
		var reporters int
		if err := s.deps.DB.QueryRow(ctx, `SELECT
				COALESCE(bool_or(reporter_id = $2 AND incarnation = $3), false),
				count(DISTINCT (reporter_id, incarnation))
			FROM router_load_reports WHERE job_id = $1`, jobID, in.ReporterID, in.Incarnation).Scan(&known, &reporters); err != nil {
			return err
		}
		if !known && reporters >= limit {
			return fmt.Errorf("%w: job %s already has %d router incarnations reporting load (ranger.max_load_reporters)",
				ErrResourceExhausted, jobID, reporters)
		}
		_, err := s.deps.DB.Exec(ctx, `INSERT INTO router_load_reports (job_id, reporter_id, incarnation, generation, window_start, window_end, payload, reported_at)
			VALUES ($1, $2, $3, $4, COALESCE($5::timestamptz, now()), COALESCE($6::timestamptz, now()), $7, now())
			ON CONFLICT (job_id, reporter_id, incarnation, window_end) DO UPDATE SET generation = EXCLUDED.generation,
				window_start = EXCLUDED.window_start, payload = EXCLUDED.payload, reported_at = now()`,
			jobID, in.ReporterID, in.Incarnation, int64(load.GetGeneration()), ws, we, payload)
		return err
	})
	if err != nil {
		if errors.Is(err, ErrResourceExhausted) {
			return err
		}
		if pgCode(err) == pgForeignKeyViolation {
			return fmt.Errorf("%w: job %s", ErrNotFound, jobID)
		}
		return fmt.Errorf("store: report router load %s/%s: %w", jobID, in.ReporterID, err)
	}
	return nil
}

// ListRouterLoadReports returns the router load reports of the job received
// within the last within (by the database's clock; within <= 0 means every
// stored report), ordered by reporter, incarnation and window. A report whose
// payload cannot be decoded is skipped with a warning: load is advisory, and
// one bad row must not stall the rebalance sweep.
func (s *service) ListRouterLoadReports(ctx context.Context, jobID string, within time.Duration) ([]RouterLoadReport, error) {
	rows, err := s.deps.DB.Query(ctx, `SELECT reporter_id, incarnation, generation, window_start, window_end, payload, reported_at,
			EXTRACT(EPOCH FROM (now() - reported_at))::float8
		FROM router_load_reports WHERE job_id = $1 AND ($2 <= 0 OR reported_at > now() - make_interval(secs => $2))
		ORDER BY reporter_id, incarnation, window_end`, jobID, within.Seconds())
	if err != nil {
		return nil, fmt.Errorf("store: list router load reports %s: %w", jobID, err)
	}
	defer func() { _ = rows.Close() }()
	var out []RouterLoadReport
	for rows.Next() {
		var (
			r       RouterLoadReport
			gen     int64
			payload []byte
			ageSec  float64
		)
		if err := rows.Scan(&r.ReporterID, &r.Incarnation, &gen, &r.WindowStart, &r.WindowEnd, &payload, &r.ReportedAt, &ageSec); err != nil {
			return nil, fmt.Errorf("store: read router load report: %w", err)
		}
		r.Generation = uint64(gen)
		r.Age = secondsToDuration(ageSec)
		r.Report = &sharedv1.LoadReport{}
		if err := proto.Unmarshal(payload, r.Report); err != nil {
			s.log().Warn("skipping undecodable router load report", "job_id", jobID, "reporter_id", r.ReporterID, "error", err)
			continue
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list router load reports %s: %w", jobID, err)
	}
	return out, nil
}
