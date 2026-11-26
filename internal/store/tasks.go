package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/forge/pkg/orm"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

const taskColumns = `job_id, task_id, incarnation, address, capacity, zone, labels, state, applied_generation,
	registered_at, started_at, last_heartbeat_at, EXTRACT(EPOCH FROM (now() - last_heartbeat_at))::float8`

// Heartbeat registers or refreshes a task of a job and, in the same
// transaction, stores its latest load report when load is non-nil.
//
// A heartbeat under a new incarnation replaces the task's row, resets
// registered_at and drops the previous incarnation's load report — but only
// when the new incarnation is the newer process. Incarnations are ordered by
// HeartbeatInput.StartedAt: the heartbeat replaces the stored incarnation
// when its StartedAt is later than the stored one (a stored row without one
// counts as oldest; a heartbeat without one counts as older than any stored
// one, so an old SDK cannot displace a new one), or when the stored
// incarnation has been silent for StaleAfter. Otherwise it is refused:
// HeartbeatResult.Superseded is set and nothing is written, so a zombie
// process still heartbeating under its replacement's task id can neither
// flip the row back and forth nor overwrite its load report. When neither
// side carries a StartedAt (two old SDKs) the newcomer wins, as before.
//
// The returned HeartbeatResult.Changed tells the assigner whether membership
// changed in a way it must react to. An unknown job is ErrNotFound; malformed
// input is ErrInvalid.
func (s *service) Heartbeat(ctx context.Context, jobID string, in HeartbeatInput, load *sharedv1.LoadReport) (HeartbeatResult, error) {
	if jobID == "" || in.TaskID == "" || in.Incarnation == "" {
		return HeartbeatResult{}, invalidf("heartbeat needs a job id, task id and incarnation")
	}
	if in.Capacity == 0 {
		in.Capacity = 1
	}
	if in.Capacity < 0 || math.IsNaN(in.Capacity) || math.IsInf(in.Capacity, 0) {
		return HeartbeatResult{}, invalidf("capacity %v must be positive", in.Capacity)
	}
	if in.State == "" {
		in.State = TaskStateActive
	}
	if in.State != TaskStateActive && in.State != TaskStateDraining {
		return HeartbeatResult{}, invalidf("task state %q must be ACTIVE or DRAINING", in.State)
	}
	if in.AppliedGeneration > math.MaxInt64 {
		return HeartbeatResult{}, invalidf("applied generation %d out of range", in.AppliedGeneration)
	}
	labels := in.Labels
	if labels == nil {
		labels = map[string]string{}
	}
	labelsJSON, err := json.Marshal(labels)
	if err != nil {
		return HeartbeatResult{}, fmt.Errorf("store: encode labels: %w", err)
	}
	var payload []byte
	if load != nil {
		if load.GetGeneration() > math.MaxInt64 {
			return HeartbeatResult{}, invalidf("load report generation %d out of range", load.GetGeneration())
		}
		if payload, err = proto.Marshal(load); err != nil {
			return HeartbeatResult{}, invalidf("encode load report: %v", err)
		}
	}
	var startedAt any
	if !in.StartedAt.IsZero() {
		startedAt = in.StartedAt
	}

	var res HeartbeatResult
	// READ COMMITTED: correctness comes from FOR UPDATE on the task row.
	err = s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		res = HeartbeatResult{}
		old, err := scanTask(s.deps.DB.QueryRow(ctx, `SELECT `+taskColumns+`
			FROM tasks WHERE job_id = $1 AND task_id = $2 FOR UPDATE`, jobID, in.TaskID))
		exists := err == nil
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var row *sql.Row
		if !exists {
			row = s.deps.DB.QueryRow(ctx, `INSERT INTO tasks AS t (job_id, task_id, incarnation, address, capacity, zone,
					labels, state, applied_generation, registered_at, started_at, last_heartbeat_at)
				VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, now(), $10::timestamptz, now())
				ON CONFLICT (job_id, task_id) DO UPDATE SET incarnation = EXCLUDED.incarnation,
					address = EXCLUDED.address, capacity = EXCLUDED.capacity, zone = EXCLUDED.zone,
					labels = EXCLUDED.labels, state = EXCLUDED.state,
					applied_generation = EXCLUDED.applied_generation,
					registered_at = now(), started_at = EXCLUDED.started_at, last_heartbeat_at = now()
				RETURNING `+taskColumns,
				jobID, in.TaskID, in.Incarnation, in.Address, in.Capacity, in.Zone, string(labelsJSON), string(in.State),
				int64(in.AppliedGeneration), startedAt)
			res.Joined, res.Changed = true, true
		} else {
			if old.Incarnation != in.Incarnation && !supersedes(in, old) {
				res.Superseded, res.Task = true, old
				res.PreviousHeartbeatAge = old.HeartbeatAge
				return nil
			}
			res.PreviousHeartbeatAge = old.HeartbeatAge
			res.IncarnationChanged = old.Incarnation != in.Incarnation
			res.Changed = res.IncarnationChanged || old.Address != in.Address || old.Zone != in.Zone ||
				old.Capacity != in.Capacity || old.State != in.State
			if res.IncarnationChanged {
				if _, err := s.deps.DB.Exec(ctx, `DELETE FROM task_load_reports WHERE job_id = $1 AND task_id = $2`, jobID, in.TaskID); err != nil {
					return err
				}
			}
			row = s.deps.DB.QueryRow(ctx, `UPDATE tasks SET incarnation = $3, address = $4, capacity = $5, zone = $6,
					labels = $7::jsonb, state = $8, applied_generation = $9,
					registered_at = CASE WHEN incarnation = $3 THEN registered_at ELSE now() END,
					started_at = CASE WHEN incarnation = $3 THEN COALESCE($10::timestamptz, started_at) ELSE $10::timestamptz END,
					last_heartbeat_at = now()
				WHERE job_id = $1 AND task_id = $2
				RETURNING `+taskColumns,
				jobID, in.TaskID, in.Incarnation, in.Address, in.Capacity, in.Zone, string(labelsJSON), string(in.State),
				int64(in.AppliedGeneration), startedAt)
		}
		if res.Task, err = scanTask(row); err != nil {
			return err
		}

		if load != nil {
			var ws, we any
			if load.GetWindowStart() != nil {
				ws = load.GetWindowStart().AsTime()
			}
			if load.GetWindowEnd() != nil {
				we = load.GetWindowEnd().AsTime()
			}
			_, err = s.deps.DB.Exec(ctx, `INSERT INTO task_load_reports (job_id, task_id, generation, window_start, window_end, payload, reported_at)
				VALUES ($1, $2, $3, COALESCE($4::timestamptz, now()), COALESCE($5::timestamptz, now()), $6, now())
				ON CONFLICT (job_id, task_id) DO UPDATE SET generation = EXCLUDED.generation,
					window_start = EXCLUDED.window_start, window_end = EXCLUDED.window_end,
					payload = EXCLUDED.payload, reported_at = now()`,
				jobID, in.TaskID, int64(load.GetGeneration()), ws, we, payload)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if pgCode(err) == pgForeignKeyViolation {
			return HeartbeatResult{}, fmt.Errorf("%w: job %s", ErrNotFound, jobID)
		}
		return HeartbeatResult{}, fmt.Errorf("store: heartbeat %s/%s: %w", jobID, in.TaskID, err)
	}
	return res, nil
}

// supersedes reports whether a heartbeat from incarnation in may replace the
// stored row old of the same task id under another incarnation (see
// Heartbeat).
func supersedes(in HeartbeatInput, old Task) bool {
	switch {
	case in.StaleAfter > 0 && old.HeartbeatAge >= in.StaleAfter:
		return true // the stored incarnation is dead; whoever is here now wins
	case in.StartedAt.IsZero():
		return old.StartedAt.IsZero() // two unordered (old SDK) incarnations: newcomer wins
	case old.StartedAt.IsZero():
		return true
	default:
		return in.StartedAt.After(old.StartedAt)
	}
}

// MaxAppliedGeneration returns the highest assignment generation any task of
// the job reports having applied (0 when none). A leader taking a job over
// publishes above it as well as above the latest stored generation, so after
// the database is restored to an older state clients still see generations
// move forward.
func (s *service) MaxAppliedGeneration(ctx context.Context, jobID string) (uint64, error) {
	var gen int64
	if err := s.deps.DB.QueryRow(ctx, `SELECT COALESCE(max(applied_generation), 0) FROM tasks WHERE job_id = $1`, jobID).Scan(&gen); err != nil {
		return 0, fmt.Errorf("store: max applied generation %s: %w", jobID, err)
	}
	return uint64(gen), nil
}

// Deregister removes a task (and its load report) when it still runs under
// incarnation, reporting whether a row was removed. A task that has since
// restarted under a newer incarnation is left alone, so a late deregister of
// a dying process cannot evict its replacement.
func (s *service) Deregister(ctx context.Context, jobID, taskID, incarnation string) (bool, error) {
	res, err := s.deps.DB.Exec(ctx, `DELETE FROM tasks WHERE job_id = $1 AND task_id = $2 AND incarnation = $3`,
		jobID, taskID, incarnation)
	if err != nil {
		return false, fmt.Errorf("store: deregister %s/%s: %w", jobID, taskID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: deregister %s/%s: %w", jobID, taskID, err)
	}
	return n > 0, nil
}

// ListTasks returns every task row of a job ordered by task id, live or not:
// liveness is Task.HeartbeatAge against the job's task_ttl.
func (s *service) ListTasks(ctx context.Context, jobID string) ([]Task, error) {
	rows, err := s.deps.DB.Query(ctx, `SELECT `+taskColumns+` FROM tasks WHERE job_id = $1 ORDER BY task_id`, jobID)
	if err != nil {
		return nil, fmt.Errorf("store: list tasks %s: %w", jobID, err)
	}
	defer func() { _ = rows.Close() }()
	var out []Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list tasks %s: %w", jobID, err)
	}
	return out, nil
}

// DeleteStaleTasks deletes tasks of the job whose last heartbeat is before
// the given time (their load reports go with them), returning how many. It is
// the garbage collector for long-dead tasks; derive before from the job's
// task_ttl with a generous multiple, not from the liveness threshold.
func (s *service) DeleteStaleTasks(ctx context.Context, jobID string, before time.Time) (int, error) {
	res, err := s.deps.DB.Exec(ctx, `DELETE FROM tasks WHERE job_id = $1 AND last_heartbeat_at < $2`, jobID, before)
	if err != nil {
		return 0, fmt.Errorf("store: delete stale tasks %s: %w", jobID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: delete stale tasks %s: %w", jobID, err)
	}
	return int(n), nil
}

// ListLoadReports returns the latest load report of every task of the job
// that has one, ordered by task id. A report whose payload cannot be decoded
// is skipped with a warning: load is advisory, and one bad row must not stall
// the rebalance sweep.
func (s *service) ListLoadReports(ctx context.Context, jobID string) ([]LoadReport, error) {
	rows, err := s.deps.DB.Query(ctx, `SELECT task_id, generation, window_start, window_end, payload, reported_at,
			EXTRACT(EPOCH FROM (now() - reported_at))::float8
		FROM task_load_reports WHERE job_id = $1 ORDER BY task_id`, jobID)
	if err != nil {
		return nil, fmt.Errorf("store: list load reports %s: %w", jobID, err)
	}
	defer func() { _ = rows.Close() }()
	var out []LoadReport
	for rows.Next() {
		var (
			r       LoadReport
			gen     int64
			payload []byte
			ageSec  float64
		)
		if err := rows.Scan(&r.TaskID, &gen, &r.WindowStart, &r.WindowEnd, &payload, &r.ReportedAt, &ageSec); err != nil {
			return nil, fmt.Errorf("store: read load report: %w", err)
		}
		r.Generation = uint64(gen)
		r.Age = secondsToDuration(ageSec)
		r.Report = &sharedv1.LoadReport{}
		if err := proto.Unmarshal(payload, r.Report); err != nil {
			s.log().Warn("skipping undecodable load report", "job_id", jobID, "task_id", r.TaskID, "error", err)
			continue
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list load reports %s: %w", jobID, err)
	}
	return out, nil
}

func scanTask(r rowScanner) (Task, error) {
	var (
		t       Task
		labels  []byte
		gen     int64
		ageSec  float64
		state   string
		started sql.NullTime
	)
	if err := r.Scan(&t.JobID, &t.TaskID, &t.Incarnation, &t.Address, &t.Capacity, &t.Zone, &labels, &state,
		&gen, &t.RegisteredAt, &started, &t.LastHeartbeatAt, &ageSec); err != nil {
		return Task{}, fmt.Errorf("store: read task: %w", err)
	}
	t.StartedAt = started.Time
	t.State = TaskState(state)
	t.AppliedGeneration = uint64(gen)
	t.HeartbeatAge = secondsToDuration(ageSec)
	t.Labels = map[string]string{}
	if len(labels) > 0 {
		if err := json.Unmarshal(labels, &t.Labels); err != nil {
			return Task{}, fmt.Errorf("store: task %s/%s has unreadable labels: %w", t.JobID, t.TaskID, err)
		}
	}
	return t, nil
}
