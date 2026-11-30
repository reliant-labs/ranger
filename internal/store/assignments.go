package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/orm"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const (
	// NotifyChannel is the Postgres channel PublishAssignment notifies on; the
	// payload is "<job_id>:<generation>".
	NotifyChannel = "ranger_assignments"

	// DefaultHistoryLimit is how many generations PublishAssignment keeps when
	// its historyLimit is not positive.
	DefaultHistoryLimit = 32

	// maxNotifyPayload is Postgres's NOTIFY payload limit (8000 bytes).
	maxNotifyPayload = 7900
)

const metaColumns = `job_id, generation, leader, epoch, created_at, imbalance, key_churn, total_load,
	slice_count, task_count, balancer, reason, COALESCE(publish_id, '')`

// LatestAssignment returns the newest published generation of a job with its
// metadata, or ErrNotFound when none has been published.
func (s *service) LatestAssignment(ctx context.Context, jobID string) (*sharedv1.Assignment, AssignmentMeta, error) {
	row := s.deps.DB.QueryRow(ctx, `SELECT payload, `+metaColumns+` FROM assignments
		WHERE job_id = $1 ORDER BY generation DESC LIMIT 1`, jobID)
	return scanAssignment(row, fmt.Sprintf("job %s", jobID))
}

// GetAssignment returns one generation of a job, or ErrNotFound (never
// published, or pruned from history).
func (s *service) GetAssignment(ctx context.Context, jobID string, generation uint64) (*sharedv1.Assignment, AssignmentMeta, error) {
	if generation > math.MaxInt64 {
		return nil, AssignmentMeta{}, fmt.Errorf("%w: job %s generation %d", ErrNotFound, jobID, generation)
	}
	row := s.deps.DB.QueryRow(ctx, `SELECT payload, `+metaColumns+` FROM assignments
		WHERE job_id = $1 AND generation = $2`, jobID, int64(generation))
	return scanAssignment(row, fmt.Sprintf("job %s generation %d", jobID, generation))
}

// LatestGeneration returns the newest published generation of a job, 0 when
// none has been (also for an unknown job). It reads one index entry and is
// meant for polling.
func (s *service) LatestGeneration(ctx context.Context, jobID string) (uint64, error) {
	var gen int64
	if err := s.deps.DB.QueryRow(ctx, `SELECT COALESCE(max(generation), 0) FROM assignments WHERE job_id = $1`, jobID).Scan(&gen); err != nil {
		return 0, fmt.Errorf("store: latest generation %s: %w", jobID, err)
	}
	return uint64(gen), nil
}

// AssignmentMetaAt returns the metadata (no payload) of one retained
// generation of a job, or ErrNotFound (never published, or pruned).
func (s *service) AssignmentMetaAt(ctx context.Context, jobID string, generation uint64) (AssignmentMeta, error) {
	if generation > math.MaxInt64 {
		return AssignmentMeta{}, fmt.Errorf("%w: job %s generation %d", ErrNotFound, jobID, generation)
	}
	m, err := scanMeta(s.deps.DB.QueryRow(ctx, `SELECT `+metaColumns+` FROM assignments
		WHERE job_id = $1 AND generation = $2`, jobID, int64(generation)))
	if errors.Is(err, sql.ErrNoRows) {
		return AssignmentMeta{}, fmt.Errorf("%w: job %s generation %d", ErrNotFound, jobID, generation)
	}
	return m, err
}

// LatestAssignmentMeta returns the metadata (no payload) of a job's newest
// published generation, or ErrNotFound when none has been published.
func (s *service) LatestAssignmentMeta(ctx context.Context, jobID string) (AssignmentMeta, error) {
	m, err := scanMeta(s.deps.DB.QueryRow(ctx, `SELECT `+metaColumns+` FROM assignments
		WHERE job_id = $1 ORDER BY generation DESC LIMIT 1`, jobID))
	if errors.Is(err, sql.ErrNoRows) {
		return AssignmentMeta{}, fmt.Errorf("%w: assignment for job %s", ErrNotFound, jobID)
	}
	return m, err
}

// LatestGenerations returns the newest published generation of each of the
// given jobs in one query. A job that exists but has published nothing maps
// to 0; a job id that names no job is ABSENT from the result, so a caller
// polling cached jobs also learns which were deleted.
func (s *service) LatestGenerations(ctx context.Context, jobIDs []string) (map[string]uint64, error) {
	out := make(map[string]uint64, len(jobIDs))
	if len(jobIDs) == 0 {
		return out, nil
	}
	rows, err := s.deps.DB.Query(ctx, `SELECT j.id, COALESCE(max(a.generation), 0) FROM jobs j
		LEFT JOIN assignments a ON a.job_id = j.id
		WHERE j.id = ANY($1::text[]) GROUP BY j.id`, jobIDs)
	if err != nil {
		return nil, fmt.Errorf("store: latest generations: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			id  string
			gen int64
		)
		if err := rows.Scan(&id, &gen); err != nil {
			return nil, fmt.Errorf("store: latest generations: %w", err)
		}
		out[id] = uint64(gen)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: latest generations: %w", err)
	}
	return out, nil
}

// ListGenerations returns the metadata (no payload) of a job's retained
// generations, newest first: at most limit of them (<= 0 means all
// retained), and only those below generation before (0 means from the
// newest) — so a page continues from the last generation of the previous one.
func (s *service) ListGenerations(ctx context.Context, jobID string, limit int, before uint64) ([]AssignmentMeta, error) {
	if limit <= 0 {
		limit = math.MaxInt32
	}
	if before == 0 || before > math.MaxInt64 {
		before = math.MaxInt64
	}
	rows, err := s.deps.DB.Query(ctx, `SELECT `+metaColumns+` FROM assignments
		WHERE job_id = $1 AND generation < $2 ORDER BY generation DESC LIMIT $3`, jobID, int64(before), limit)
	if err != nil {
		return nil, fmt.Errorf("store: list generations %s: %w", jobID, err)
	}
	defer func() { _ = rows.Close() }()
	var out []AssignmentMeta
	for rows.Next() {
		m, err := scanMeta(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list generations %s: %w", jobID, err)
	}
	return out, nil
}

// PublishAssignment atomically publishes a new generation of a job under a
// lease. In ONE transaction it: locks the lease row and requires it to still
// be held by lease.Holder at lease.Epoch and unexpired at the database's
// clock (else ErrFenced, nothing written); requires a.Generation to be above
// the latest stored generation (else ErrConflict) — normally latest+1, but a
// leader resuming after a database restore publishes above what tasks report
// having applied, so any higher generation is accepted; inserts the row —
// whose primary key (job_id, generation) is the final compare-and-swap;
// NOTIFYs NotifyChannel with "<job_id>:<generation>" (delivered on commit);
// and prunes all but the newest historyLimit generations (<= 0 means
// DefaultHistoryLimit).
//
// The assignment is validated (keyspace.Validate) first: an invalid one is
// ErrInvalid. a.JobId must be empty or lease.JobID; a is never modified.
func (s *service) PublishAssignment(ctx context.Context, lease Lease, a *sharedv1.Assignment, historyLimit int) (AssignmentMeta, error) {
	return s.publish(ctx, lease, a, historyLimit, nil)
}

// PublishLeasedAssignment is PublishAssignment for a LEASED job: in the same
// transaction, after the lease check, it applies f to the job's task rows
// (docs/design/leased-consistency.md, "Fences and release"):
//
//   - ErrConflict unless the latest stored generation is f.ExpectLatest
//     (when set): the assignment was reconciled against that generation;
//   - takes the job's registration lock exclusively when f.DroppedDead is
//     set, and locks every task row it touches in task_id order;
//   - ErrStale (nothing written) unless each task in f.DroppedDead is still
//     gone or silent for more than f.Gap by the database's clock, so a task
//     that came back after the assigner judged it dead keeps its replica;
//   - ErrStale unless every task in f.Active still runs the incarnation the
//     assignment lists ACTIVE, which it then records as active_incarnation;
//   - raises the lease fence of every task in f.Revoke (or of every task,
//     with f.FenceAll) to the new generation, snapshotting
//     fence_heartbeat_at = last_heartbeat_at. The row locks serialize this
//     with heartbeats: one that committed first is in the snapshot, one that
//     commits after returns the new fence.
//
// The assignment must be Leased (keyspace: LEASED replica states only), else
// ErrInvalid.
func (s *service) PublishLeasedAssignment(ctx context.Context, lease Lease, a *sharedv1.Assignment, historyLimit int, f Fencing) (AssignmentMeta, error) {
	if ka, err := keyspace.FromProto(a); err != nil || !ka.Leased {
		return AssignmentMeta{}, invalidf("a leased assignment carries only LEASED replica states (PENDING, REVOKING, LEASED_ACTIVE)")
	}
	if a.GetPublishId() == "" || len(a.GetPublishId()) > 64 {
		return AssignmentMeta{}, invalidf("a leased assignment needs a publish_id of at most 64 bytes")
	}
	if f.Gap <= 0 || f.ExpectLatest > math.MaxInt64 {
		return AssignmentMeta{}, invalidf("leased publish needs a positive lease gap and a valid expected generation")
	}
	return s.publish(ctx, lease, a, historyLimit, &f)
}

// publish is PublishAssignment, plus the LEASED fencing when f is non-nil.
func (s *service) publish(ctx context.Context, lease Lease, a *sharedv1.Assignment, historyLimit int, f *Fencing) (AssignmentMeta, error) {
	if a == nil {
		return AssignmentMeta{}, invalidf("assignment is nil")
	}
	if lease.JobID == "" || lease.Holder == "" {
		return AssignmentMeta{}, invalidf("lease has no job or holder")
	}
	if a.GetJobId() != "" && a.GetJobId() != lease.JobID {
		return AssignmentMeta{}, invalidf("assignment is for job %q, lease for %q", a.GetJobId(), lease.JobID)
	}
	if a.GetGeneration() == 0 || a.GetGeneration() > math.MaxInt64 || lease.Epoch > math.MaxInt64 {
		return AssignmentMeta{}, invalidf("generation %d or epoch %d out of range", a.GetGeneration(), lease.Epoch)
	}
	if _, err := keyspace.FromProto(a); err != nil {
		return AssignmentMeta{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if historyLimit <= 0 {
		historyLimit = DefaultHistoryLimit
	}
	notify := fmt.Sprintf("%s:%d", lease.JobID, a.GetGeneration())
	if len(notify) > maxNotifyPayload {
		return AssignmentMeta{}, invalidf("job id too long to notify")
	}

	stored := proto.Clone(a).(*sharedv1.Assignment)
	stored.JobId = lease.JobID
	stored.CreatedAt = nil // the row's created_at, by the database's clock, is the truth; readers fill it in
	payload, err := proto.Marshal(stored)
	if err != nil {
		return AssignmentMeta{}, invalidf("encode assignment: %v", err)
	}
	st := a.GetStats()
	rangeCount, taskCount := len(a.GetRanges().GetStartDeltas()), len(a.GetTasks())

	var meta AssignmentMeta
	// READ COMMITTED: the FOR UPDATE on the lease row serializes publishers of
	// this job; the primary key backstops it.
	err = s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		var one int
		err := s.deps.DB.QueryRow(ctx, `SELECT 1 FROM job_leases
			WHERE job_id = $1 AND holder = $2 AND epoch = $3 AND expires_at > now() FOR UPDATE`,
			lease.JobID, lease.Holder, int64(lease.Epoch)).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrFenced
		}
		if err != nil {
			return err
		}

		var latest int64
		if err := s.deps.DB.QueryRow(ctx, `SELECT COALESCE(max(generation), 0) FROM assignments WHERE job_id = $1`, lease.JobID).Scan(&latest); err != nil {
			return err
		}
		if a.GetGeneration() <= uint64(latest) {
			return fmt.Errorf("%w: job %s publishing generation %d, latest is %d", ErrConflict, lease.JobID, a.GetGeneration(), latest)
		}
		if f != nil {
			if err := s.fence(ctx, lease.JobID, int64(a.GetGeneration()), latest, *f); err != nil {
				return err
			}
		}

		row := s.deps.DB.QueryRow(ctx, `INSERT INTO assignments (job_id, generation, payload, imbalance, key_churn,
				total_load, slice_count, task_count, balancer, reason, leader, epoch, publish_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NULLIF($13, '')) RETURNING `+metaColumns,
			lease.JobID, int64(a.GetGeneration()), payload, st.GetImbalance(), st.GetKeyChurn(),
			finiteOrZero(st.GetTotalLoad()), rangeCount, taskCount, st.GetBalancer(), st.GetReason(),
			lease.Holder, int64(lease.Epoch), a.GetPublishId())
		if meta, err = scanMeta(row); err != nil {
			return err
		}

		if _, err := s.deps.DB.Exec(ctx, `SELECT pg_notify($1, $2)`, NotifyChannel, notify); err != nil {
			return err
		}
		_, err = s.deps.DB.Exec(ctx, `DELETE FROM assignments WHERE job_id = $1 AND generation <= $2`,
			lease.JobID, int64(a.GetGeneration())-int64(historyLimit))
		return err
	})
	switch {
	case errors.Is(err, ErrFenced), errors.Is(err, ErrConflict), errors.Is(err, ErrStale):
		return AssignmentMeta{}, err
	case pgCode(err) == pgUniqueViolation:
		return AssignmentMeta{}, fmt.Errorf("%w: job %s generation %d already published", ErrConflict, lease.JobID, a.GetGeneration())
	case err != nil:
		return AssignmentMeta{}, fmt.Errorf("store: publish assignment %s: %w", lease.JobID, err)
	}
	return meta, nil
}

// fence applies a LEASED publish's Fencing inside its transaction; see
// PublishLeasedAssignment. latest is the latest stored generation. Every
// task row it touches is locked first, in task_id order (the order every
// multi-row writer uses), after the job's registration lock when a task is
// dropped as dead.
func (s *service) fence(ctx context.Context, jobID string, gen, latest int64, f Fencing) error {
	if f.ExpectLatest != 0 && uint64(latest) != f.ExpectLatest {
		return fmt.Errorf("%w: job %s reconciled against generation %d, latest is %d", ErrConflict, jobID, f.ExpectLatest, latest)
	}
	if f.ExpectLatest != 0 && f.ExpectPublishID != "" {
		var pid string
		if err := s.deps.DB.QueryRow(ctx, `SELECT COALESCE(publish_id, '') FROM assignments WHERE job_id = $1 AND generation = $2`,
			jobID, latest).Scan(&pid); err != nil {
			return err
		}
		if pid != f.ExpectPublishID {
			return fmt.Errorf("%w: job %s generation %d is not the assignment it was reconciled against (restored?)", ErrConflict, jobID, latest)
		}
	}
	if len(f.DroppedDead) > 0 {
		if _, err := s.deps.DB.Exec(ctx, `SELECT pg_advisory_xact_lock(`+registrationLockSQL+`)`, jobID); err != nil {
			return err
		}
	}
	touched := map[string]bool{}
	for _, ids := range [][]string{f.DroppedDead, f.Revoke} {
		for _, id := range ids {
			touched[id] = true
		}
	}
	for id := range f.Active {
		touched[id] = true
	}
	ids := make([]string, 0, len(touched))
	for id := range touched {
		ids = append(ids, id)
	}
	rows, err := s.lockTasks(ctx, jobID, ids, f.FenceAll, f.Gap)
	if err != nil {
		return err
	}
	// Re-check death: a task that came back since the rows were read keeps
	// its replica (the dead ones are locked too, so a heartbeat on one waits
	// for this commit and then sees the new generation).
	alive := 0
	for _, id := range f.DroppedDead {
		if r, ok := rows[id]; ok && r.fresh {
			alive++
		}
	}
	if alive > 0 {
		return fmt.Errorf("%w: job %s: %d task(s) dropped as dead have heartbeated since", ErrStale, jobID, alive)
	}
	// An ACTIVE replica names the incarnation the leader read; if the task
	// restarted since, the replacement may not have snapshotted it (it was
	// not active then), so the publish must not make it active now.
	activeIDs, activeIncs := make([]string, 0, len(f.Active)), make([]string, 0, len(f.Active))
	for id, a := range f.Active {
		if r, ok := rows[id]; !ok || r.incarnation != a.Incarnation || r.seq != a.Seq {
			return fmt.Errorf("%w: job %s: task %s restarted since its row was read", ErrStale, jobID, id)
		}
		if rows[id].active != a.Incarnation {
			activeIDs, activeIncs = append(activeIDs, id), append(activeIncs, a.Incarnation)
		}
	}
	if len(activeIDs) > 0 {
		if _, err := s.deps.DB.Exec(ctx, `UPDATE tasks t SET active_incarnation = v.inc
			FROM unnest($2::text[], $3::text[]) AS v(id, inc) WHERE t.job_id = $1 AND t.task_id = v.id`,
			jobID, activeIDs, activeIncs); err != nil {
			return err
		}
	}
	switch {
	case f.FenceAll:
		_, err := s.deps.DB.Exec(ctx, `UPDATE tasks SET lease_fence = GREATEST(lease_fence, $2),
			fence_heartbeat_at = last_heartbeat_at WHERE job_id = $1`, jobID, gen)
		return err
	case len(f.Revoke) > 0:
		_, err := s.deps.DB.Exec(ctx, `UPDATE tasks SET lease_fence = GREATEST(lease_fence, $2),
			fence_heartbeat_at = last_heartbeat_at WHERE job_id = $1 AND task_id = ANY($3::text[])`, jobID, gen, f.Revoke)
		return err
	}
	return nil
}

// lockedTask is what fence needs of a locked task row.
type lockedTask struct {
	incarnation, active string
	seq                 int64
	// fresh: heartbeated within the gap (by the database clock).
	fresh bool
}

// lockTasks locks the job's task rows named by ids (every row with all) in
// task_id order and returns them by id.
func (s *service) lockTasks(ctx context.Context, jobID string, ids []string, all bool, gap time.Duration) (map[string]lockedTask, error) {
	out := map[string]lockedTask{}
	if len(ids) == 0 && !all {
		return out, nil
	}
	rows, err := s.deps.DB.Query(ctx, `SELECT task_id, incarnation, COALESCE(active_incarnation, ''), incarnation_seq,
			last_heartbeat_at >= now() - make_interval(secs => $4)
		FROM tasks WHERE job_id = $1 AND ($3 OR task_id = ANY($2::text[])) ORDER BY task_id FOR UPDATE`,
		jobID, ids, all, gap.Seconds())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			id string
			t  lockedTask
		)
		if err := rows.Scan(&id, &t.incarnation, &t.active, &t.seq, &t.fresh); err != nil {
			return nil, err
		}
		out[id] = t
	}
	return out, rows.Err()
}

func scanAssignment(r rowScanner, what string) (*sharedv1.Assignment, AssignmentMeta, error) {
	var (
		payload []byte
		meta    AssignmentMeta
		gen, ep int64
	)
	err := r.Scan(&payload, &meta.JobID, &gen, &meta.Leader, &ep, &meta.CreatedAt, &meta.Imbalance,
		&meta.KeyChurn, &meta.TotalLoad, &meta.RangeCount, &meta.TaskCount, &meta.Balancer, &meta.Reason, &meta.PublishID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, AssignmentMeta{}, fmt.Errorf("%w: assignment for %s", ErrNotFound, what)
	}
	if err != nil {
		return nil, AssignmentMeta{}, fmt.Errorf("store: read assignment: %w", err)
	}
	meta.Generation, meta.Epoch = uint64(gen), uint64(ep)
	a := &sharedv1.Assignment{}
	if err := proto.Unmarshal(payload, a); err != nil {
		return nil, AssignmentMeta{}, fmt.Errorf("store: assignment for %s is undecodable: %w", what, err)
	}
	a.JobId = meta.JobID
	a.Generation = meta.Generation
	a.CreatedAt = timestamppb.New(meta.CreatedAt)
	return a, meta, nil
}

// scanMeta reads one metaColumns row. sql.ErrNoRows is returned unwrapped
// in the chain (errors.Is still matches it).
func scanMeta(r rowScanner) (AssignmentMeta, error) {
	var (
		m       AssignmentMeta
		gen, ep int64
	)
	if err := r.Scan(&m.JobID, &gen, &m.Leader, &ep, &m.CreatedAt, &m.Imbalance, &m.KeyChurn, &m.TotalLoad,
		&m.RangeCount, &m.TaskCount, &m.Balancer, &m.Reason, &m.PublishID); err != nil {
		return AssignmentMeta{}, fmt.Errorf("store: read assignment meta: %w", err)
	}
	m.Generation, m.Epoch = uint64(gen), uint64(ep)
	return m, nil
}

// finiteOrZero maps NaN and ±Inf to 0: a non-finite total load is
// "unmeasured", and Postgres would store it but no reader wants it.
func finiteOrZero(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}
