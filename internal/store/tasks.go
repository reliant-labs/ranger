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
	registered_at, started_at, last_heartbeat_at, EXTRACT(EPOCH FROM (now() - last_heartbeat_at))::float8,
	lease_fence, EXTRACT(EPOCH FROM (now() - fence_heartbeat_at))::float8,
	EXTRACT(EPOCH FROM (now() - predecessor_heartbeat_at))::float8, COALESCE(active_incarnation, ''), incarnation_seq`

// latestGenerationSQL is the job's latest published generation, as a scalar
// subquery on $1. Statements that use it run after the task row (or the
// job's registration lock) is held, so under READ COMMITTED they see every
// publish that committed before the lock was granted.
const latestGenerationSQL = `(SELECT COALESCE(max(generation), 0) FROM assignments WHERE job_id = $1)`

// registrationLockSQL takes the job's transaction-scoped registration lock
// on $1: shared by heartbeats that insert a task row, exclusive by a LEASED
// publish that drops tasks as dead. A missing row has nothing to lock, so
// without it a publish that saw a task's row gone (dead) could commit while
// the task re-registers with a fence below the publish's generation.
const registrationLockSQL = `hashtextextended('ranger.tasks:' || $1, 0)`

// Heartbeat registers or refreshes a task of a job and, in the same
// transaction, records its load report when load is non-nil.
//
// Load reports are kept as a short history, one row per reported window, so
// the load source can measure over a window longer than one heartbeat. A new
// report replaces any earlier report of the task whose window overlaps it (a
// window the rangelet re-sent folded into a later one after a heartbeat whose
// reply was lost), and the task's reports older than load_report_max_age are
// pruned. Reports of a previous incarnation are kept until they age out: they
// measured real load on the keys the task served.
//
// A heartbeat under a new incarnation replaces the task's row and resets
// registered_at — but only when the new incarnation is the newer process. Incarnations are ordered by
// HeartbeatInput.StartedAt: the heartbeat replaces the stored incarnation
// when its StartedAt is later than the stored one (a stored row without one
// counts as oldest; a heartbeat without one counts as older than any stored
// one, so an old SDK cannot displace a new one), or when the stored
// incarnation has been silent for StaleAfter. Otherwise it is refused:
// HeartbeatResult.Superseded is set and nothing is written, so a zombie
// process still heartbeating under its replacement's task id can neither
// flip the row back and forth nor record load. When neither
// side carries a StartedAt (two old SDKs) the newcomer wins, as before.
//
// last_heartbeat_at never moves backwards (GREATEST with now(), the
// transaction's start), so it bounds every grant a heartbeat has returned.
// For a LEASED job (HeartbeatInput.LeaseGap > 0) the row's lease fence is
// raised to the job's latest generation, snapshotting fence_heartbeat_at to
// the previous last_heartbeat_at, when the heartbeat inserts the row,
// replaces its incarnation (also recording predecessor_heartbeat_at), or
// arrives more than LeaseGap after the previous one (every grant lapsed),
// judged at the moment the row lock is held, not at the transaction's start;
// see docs/design/leased-consistency.md, "Fences and release".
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
	if in.LeaseGap < 0 {
		return HeartbeatResult{}, invalidf("lease gap %v must not be negative", in.LeaseGap)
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
	leased := in.LeaseGap > 0

	var res HeartbeatResult
	// READ COMMITTED: correctness comes from FOR UPDATE on the task row (and,
	// for an insert, the job's registration lock); the statements that read
	// the latest generation run after the lock is held.
	err = s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		// Two passes at most: an insert that loses a race with a concurrent
		// insert of the same task finds the row on the second pass.
		for attempt := 0; ; attempt++ {
			res = HeartbeatResult{}
			old, err := scanTask(s.deps.DB.QueryRow(ctx, `SELECT `+taskColumns+`
				FROM tasks WHERE job_id = $1 AND task_id = $2 FOR UPDATE`, jobID, in.TaskID))
			exists := err == nil
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}

			if !exists {
				if leased {
					if _, err := s.deps.DB.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(`+registrationLockSQL+`)`, jobID); err != nil {
						return err
					}
				}
				// A LEASED insert records its own incarnation as active: a
				// re-registering zombie may run an incarnation an assignment
				// still lists ACTIVE, and its successor must wait it out
				// (design fix 27).
				t, err := scanTask(s.deps.DB.QueryRow(ctx, `INSERT INTO tasks AS t (job_id, task_id, incarnation, address, capacity, zone,
						labels, state, applied_generation, registered_at, started_at, last_heartbeat_at, lease_fence, active_incarnation)
					VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, now(), $10::timestamptz, now(),
						CASE WHEN $11 THEN `+latestGenerationSQL+` ELSE 0 END, CASE WHEN $11 THEN $3 END)
					ON CONFLICT (job_id, task_id) DO NOTHING
					RETURNING `+taskColumns,
					jobID, in.TaskID, in.Incarnation, in.Address, in.Capacity, in.Zone, string(labelsJSON), string(in.State),
					int64(in.AppliedGeneration), startedAt, leased))
				if errors.Is(err, sql.ErrNoRows) && attempt == 0 {
					continue // inserted concurrently: take the update path
				}
				if err != nil {
					return err
				}
				res.Task, res.Joined, res.Changed = t, true, true
				break
			}

			if old.Incarnation != in.Incarnation && !supersedes(in, old) {
				res.Superseded, res.Task = true, old
				res.PreviousHeartbeatAge = old.HeartbeatAge
				return nil
			}
			res.PreviousHeartbeatAge = old.HeartbeatAge
			res.IncarnationChanged = old.Incarnation != in.Incarnation
			res.Changed = res.IncarnationChanged || old.Address != in.Address || old.Zone != in.Zone ||
				old.Capacity != in.Capacity || old.State != in.State
			replaced := leased && res.IncarnationChanged
			// The lapse ("every grant has ended, raise the fence") is judged
			// in the UPDATE, at lock_time: clock_timestamp() taken once, while
			// this transaction holds the row lock. NOT by old.HeartbeatAge,
			// which is measured from now(), the transaction's START: a LEASED
			// publish that started later but locked the row first may have
			// judged the task dead (past the gap) at its own start and dropped
			// it, and a "not lapsed" verdict from an earlier instant would then
			// hand the task a grant still covering the assignment it was
			// dropped from. Judged at lock time, the verdict is "lapsed"
			// whenever such a publish committed first, so the fence rises to
			// at least its generation. ("Expired" claims made at an earlier
			// instant, like the publish's, stay true and need no such care.)
			// Found by the deterministic safety simulation (internal/leasesim).
			//
			// A replacement snapshots the replaced incarnation (as the
			// predecessor, and as the fence snapshot) only if it was the
			// task's active_incarnation, the last one a published assignment
			// listed ACTIVE (design fix 17b). In the SET expressions
			// incarnation is the OLD value. An incarnation never ACTIVE in any
			// published assignment can serve nothing, so its leases need not
			// be waited out — which is what keeps a crash loop of
			// never-promoted processes from blocking its ranges forever.
			t, err := scanTask(s.deps.DB.QueryRow(ctx, `UPDATE tasks SET incarnation = $3, address = $4, capacity = $5, zone = $6,
					labels = $7::jsonb, state = $8, applied_generation = $9,
					registered_at = CASE WHEN incarnation = $3 THEN registered_at ELSE now() END,
					incarnation_seq = CASE WHEN incarnation = $3 THEN incarnation_seq ELSE nextval('task_incarnation_seq') END,
					started_at = CASE WHEN incarnation = $3 THEN COALESCE($10::timestamptz, started_at) ELSE $10::timestamptz END,
					last_heartbeat_at = GREATEST(last_heartbeat_at, now()),
					lease_fence = CASE WHEN $11 OR ($12 AND lock_time.at - last_heartbeat_at > make_interval(secs => $13))
						THEN GREATEST(lease_fence, `+latestGenerationSQL+`) ELSE lease_fence END,
					fence_heartbeat_at = CASE
						WHEN $11 AND incarnation IS NOT DISTINCT FROM active_incarnation THEN last_heartbeat_at
						WHEN NOT $11 AND $12 AND lock_time.at - last_heartbeat_at > make_interval(secs => $13) THEN last_heartbeat_at
						ELSE fence_heartbeat_at END,
					predecessor_heartbeat_at = CASE WHEN $11 AND incarnation IS NOT DISTINCT FROM active_incarnation
						THEN last_heartbeat_at ELSE predecessor_heartbeat_at END
				FROM (SELECT clock_timestamp() AS at) AS lock_time
				WHERE job_id = $1 AND task_id = $2
				RETURNING `+taskColumns,
				jobID, in.TaskID, in.Incarnation, in.Address, in.Capacity, in.Zone, string(labelsJSON), string(in.State),
				int64(in.AppliedGeneration), startedAt, replaced, leased, in.LeaseGap.Seconds()))
			if err != nil {
				return err
			}
			res.Task = t
			res.FenceReached = leased && !res.IncarnationChanged && old.AppliedGeneration < old.LeaseFence &&
				t.AppliedGeneration >= t.LeaseFence
			break
		}

		if load != nil {
			return s.recordTaskLoad(ctx, jobID, in.TaskID, load, payload)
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

// recordTaskLoad stores one task load report inside the Heartbeat
// transaction: it drops what the report supersedes or what has aged out,
// records it, and trims the task to its newest maxLoadReportRows windows.
func (s *service) recordTaskLoad(ctx context.Context, jobID, taskID string, load *sharedv1.LoadReport, payload []byte) error {
	var ws, we any
	if load.GetWindowStart() != nil {
		ws = load.GetWindowStart().AsTime()
	}
	if load.GetWindowEnd() != nil {
		we = load.GetWindowEnd().AsTime()
	}
	// Drop what the new report supersedes (an overlapping window)
	// and what has aged out, then record it.
	if _, err := s.deps.DB.Exec(ctx, `DELETE FROM task_load_reports WHERE job_id = $1 AND task_id = $2
			AND (window_end > COALESCE($3::timestamptz, now()) OR reported_at < now() - make_interval(secs => $4))`,
		jobID, taskID, ws, s.loadReportRetention().Seconds()); err != nil {
		return err
	}
	_, err := s.deps.DB.Exec(ctx, `INSERT INTO task_load_reports (job_id, task_id, generation, window_start, window_end, payload, reported_at)
			VALUES ($1, $2, $3, COALESCE($4::timestamptz, now()), COALESCE($5::timestamptz, now()), $6, now())
			ON CONFLICT (job_id, task_id, window_end) DO UPDATE SET generation = EXCLUDED.generation,
				window_start = EXCLUDED.window_start, payload = EXCLUDED.payload, reported_at = now()`,
		jobID, taskID, int64(load.GetGeneration()), ws, we, payload)
	if err != nil {
		return err
	}
	// Keep the task's newest maxLoadReportRows windows (the same
	// bound router reports get): a task sending non-overlapping
	// forward windows adds a row per heartbeat, and nothing else
	// prunes them until they age out. A statement after the
	// insert, on rows of the task whose row this transaction
	// already holds: no new lock order.
	if _, err := s.deps.DB.Exec(ctx, `DELETE FROM task_load_reports WHERE job_id = $1 AND task_id = $2
			AND window_end < (SELECT window_end FROM task_load_reports WHERE job_id = $1 AND task_id = $2
				ORDER BY window_end DESC LIMIT 1 OFFSET $3::int)`,
		jobID, taskID, s.maxLoadReportRows()-1); err != nil {
		return err
	}
	return nil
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
// incarnation, reporting whether the row was removed or changed. A task that
// has since restarted under a newer incarnation is left alone, so a late
// deregister of a dying process cannot evict its replacement.
//
// For a LEASED job (leaseGap > 0, the job's lease_duration + lease.Slack) a
// deleted row tells the assigner that no process under the task ID holds a
// grant. The deregistering process vouches for itself (it drops its lease
// first), but not for a predecessor it replaced less than leaseGap ago: such
// a row is kept, marked DRAINING, and left to expire instead.
func (s *service) Deregister(ctx context.Context, jobID, taskID, incarnation string, leaseGap time.Duration) (bool, error) {
	var n int64
	err := s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		// READ COMMITTED: each statement is one row's atomic write.
		if err := s.declareLeaseAware(ctx); err != nil {
			return err
		}
		res, err := s.deps.DB.Exec(ctx, `DELETE FROM tasks WHERE job_id = $1 AND task_id = $2 AND incarnation = $3
			AND ($4 <= 0 OR predecessor_heartbeat_at IS NULL OR predecessor_heartbeat_at < now() - make_interval(secs => $4))`,
			jobID, taskID, incarnation, leaseGap.Seconds())
		if err != nil {
			return err
		}
		if n, err = res.RowsAffected(); err != nil || n > 0 || leaseGap <= 0 {
			return err
		}
		res, err = s.deps.DB.Exec(ctx, `UPDATE tasks SET state = 'DRAINING'
			WHERE job_id = $1 AND task_id = $2 AND incarnation = $3 AND state <> 'DRAINING'`, jobID, taskID, incarnation)
		if err != nil {
			return err
		}
		n, err = res.RowsAffected()
		return err
	})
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

// DeleteStaleTasks deletes tasks of the leased job whose last heartbeat is
// more than olderThan ago by the DATABASE's clock (their load reports go with
// them), returning how many. It is the garbage collector for long-dead tasks;
// derive olderThan from the job's task_ttl with a generous multiple, not from
// the liveness threshold. A deleted row reads as "dead" to a LEASED job's
// assigner, so the age is never judged by a Go clock, and the delete runs
// only while lease (the caller's job leadership) still holds at its epoch
// (else ErrFenced, nothing deleted). Rows are locked in task_id order, the
// order every multi-row writer uses.
func (s *service) DeleteStaleTasks(ctx context.Context, lease Lease, olderThan time.Duration) (int, error) {
	if lease.JobID == "" || lease.Holder == "" || lease.Epoch > math.MaxInt64 || olderThan <= 0 {
		return 0, invalidf("delete stale tasks needs a held lease and a positive age")
	}
	var n int
	// READ COMMITTED: the lease row and the task rows are locked.
	err := s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		if err := s.lockLease(ctx, lease); err != nil {
			return err
		}
		if err := s.declareLeaseAware(ctx); err != nil {
			return err
		}
		var ids []string
		rows, err := s.deps.DB.Query(ctx, `SELECT task_id FROM tasks WHERE job_id = $1
			AND last_heartbeat_at < now() - make_interval(secs => $2) ORDER BY task_id FOR UPDATE`, lease.JobID, olderThan.Seconds())
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		res, err := s.deps.DB.Exec(ctx, `DELETE FROM tasks WHERE job_id = $1 AND task_id = ANY($2::text[])`, lease.JobID, ids)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		n = int(affected)
		return err
	})
	switch {
	case errors.Is(err, ErrFenced):
		return 0, err
	case err != nil:
		return 0, fmt.Errorf("store: delete stale tasks %s: %w", lease.JobID, err)
	}
	return n, nil
}

// declareLeaseAware marks the transaction as v0.2's store, which the
// tasks delete guard (migration 20261130000003) requires before a LEASED
// job's task row may be deleted.
func (s *service) declareLeaseAware(ctx context.Context) error {
	_, err := s.deps.DB.Exec(ctx, `SELECT set_config('ranger.lease_aware', 'on', true)`)
	return err
}

// lockLease locks the job's lease row and requires it to be held by lease
// at its epoch and unexpired by the database clock, else ErrFenced.
func (s *service) lockLease(ctx context.Context, lease Lease) error {
	var one int
	err := s.deps.DB.QueryRow(ctx, `SELECT 1 FROM job_leases
		WHERE job_id = $1 AND holder = $2 AND epoch = $3 AND expires_at > now() FOR UPDATE`,
		lease.JobID, lease.Holder, int64(lease.Epoch)).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrFenced
	}
	return err
}

// LeaseTombstone returns how long, by the database clock, until a deleted
// LEASED job with this namespace and name has certainly lost every lease it
// granted (0 when there is no live tombstone): a job recreated under the
// name must not promote anything before then (design fix 13).
func (s *service) LeaseTombstone(ctx context.Context, namespace, name string) (time.Duration, error) {
	var sec float64
	err := s.deps.DB.QueryRow(ctx, `SELECT COALESCE(max(EXTRACT(EPOCH FROM (expires_at - now()))), 0)::float8
		FROM job_tombstones WHERE namespace = $1 AND name = $2 AND expires_at > now()`,
		NormalizeNamespace(namespace), name).Scan(&sec)
	if err != nil {
		return 0, fmt.Errorf("store: lease tombstone %s/%s: %w", namespace, name, err)
	}
	return max(secondsToDuration(sec), 0), nil
}

// ListLoadReports returns the load reports of the job's tasks received within
// the last within (by the database's clock; within <= 0 means every stored
// report), ordered by task id and then window. A report whose payload cannot
// be decoded is skipped with a warning: load is advisory, and one bad row
// must not stall the rebalance sweep.
func (s *service) ListLoadReports(ctx context.Context, jobID string, within time.Duration) ([]LoadReport, error) {
	rows, err := s.deps.DB.Query(ctx, `SELECT task_id, generation, window_start, window_end, payload, reported_at,
			EXTRACT(EPOCH FROM (now() - reported_at))::float8
		FROM task_load_reports WHERE job_id = $1 AND ($2 <= 0 OR reported_at > now() - make_interval(secs => $2))
		ORDER BY task_id, window_end`, jobID, within.Seconds())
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
		t                 Task
		labels            []byte
		gen, fence        int64
		ageSec            float64
		fenceAge, predAge sql.NullFloat64
		state             string
		started           sql.NullTime
	)
	if err := r.Scan(&t.JobID, &t.TaskID, &t.Incarnation, &t.Address, &t.Capacity, &t.Zone, &labels, &state,
		&gen, &t.RegisteredAt, &started, &t.LastHeartbeatAt, &ageSec, &fence, &fenceAge, &predAge, &t.ActiveIncarnation,
		&t.IncarnationSeq); err != nil {
		return Task{}, fmt.Errorf("store: read task: %w", err)
	}
	t.LeaseFence = uint64(fence)
	t.FenceHeartbeatAge, t.PredecessorHeartbeatAge = nullableAge(fenceAge), nullableAge(predAge)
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

// nullableAge converts a nullable age column: NULL is -1ns, and a present
// age is clamped at 0. A timestamp written by a transaction that started
// after the reading one is "just now", and must never read as negative,
// which callers take for NULL (never raised: expired).
func nullableAge(sec sql.NullFloat64) time.Duration {
	if !sec.Valid {
		return -1
	}
	return max(secondsToDuration(sec.Float64), 0)
}

// DefaultLoadReportRetention is how long load reports are kept when the
// configuration does not say (ranger.load_report_max_age).
const DefaultLoadReportRetention = 5 * time.Minute

// loadReportRetention is how long a task's load reports are kept: the
// configured load_report_max_age, past which the load source ignores them.
func (s *service) loadReportRetention() time.Duration {
	if d := s.deps.Config.GetRanger().GetLoadReportMaxAge().AsDuration(); d > 0 {
		return d
	}
	return DefaultLoadReportRetention
}
