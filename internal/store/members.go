package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/forge/pkg/orm"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// Member is one task of a job whose membership comes from an external
// source (membership_source "kubernetes") rather than from its own
// heartbeats: what the source says about it. Capacity is always 1.
type Member struct {
	TaskID      string
	Incarnation string
	Address     string
	Zone        string
	// State is TaskStateActive or TaskStateDraining.
	State TaskState
}

// SyncResult says what SyncMembers changed.
type SyncResult struct {
	// Changed is true when the job's task set changed in a way the
	// assigner must react to: a member joined, left, was recreated (new
	// incarnation) or changed address, zone or state. A refresh alone is
	// not Changed.
	Changed bool
	// Joined, Left and Updated count the rows inserted, deleted, and
	// changed (incarnation, address, zone or state).
	Joined, Left, Updated int
}

// SyncMembers makes the leased job's task rows exactly members: every
// member is upserted with last_heartbeat_at = now() (so it reads as live
// for one task_ttl, like a heartbeat), and every other row of the job is
// deleted with its load reports. A member whose incarnation changed gets a
// fresh registered_at and incarnation_seq and applied generation 0, as a
// restarted task does.
//
// It is the only membership writer of a job whose membership_source is
// external: the job's leader calls it after reading the source, and it runs
// only while lease (that leadership) still holds at its epoch, by the
// database's clock — a deposed leader's sync is ErrFenced and writes
// nothing. Rows are locked in task_id order, the order every multi-row
// writer uses. Duplicate or malformed members are ErrInvalid.
//
// Never call it for a LEASED job: such a job's rows carry lease state that
// only heartbeats may move (and the tasks delete guard refuses the delete).
func (s *service) SyncMembers(ctx context.Context, lease Lease, members []Member) (SyncResult, error) {
	if lease.JobID == "" || lease.Holder == "" || lease.Epoch > math.MaxInt64 {
		return SyncResult{}, invalidf("sync members needs a held lease")
	}
	n := len(members)
	ids, incs, addrs, zones, states := make([]string, 0, n), make([]string, 0, n), make([]string, 0, n), make([]string, 0, n), make([]string, 0, n)
	want := make(map[string]Member, n)
	for _, m := range members {
		if m.TaskID == "" || m.Incarnation == "" {
			return SyncResult{}, invalidf("member needs a task id and an incarnation")
		}
		if m.State != TaskStateActive && m.State != TaskStateDraining {
			return SyncResult{}, invalidf("member %s: state %q must be ACTIVE or DRAINING", m.TaskID, m.State)
		}
		if _, dup := want[m.TaskID]; dup {
			return SyncResult{}, invalidf("member %s listed twice", m.TaskID)
		}
		want[m.TaskID] = m
		ids, incs, addrs, zones = append(ids, m.TaskID), append(incs, m.Incarnation), append(addrs, m.Address), append(zones, m.Zone)
		states = append(states, string(m.State))
	}

	var res SyncResult
	// READ COMMITTED: the lease row and the job's task rows are locked
	// before anything is written.
	err := s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		res = SyncResult{}
		if err := s.lockLease(ctx, lease); err != nil {
			return err
		}
		rows, err := s.deps.DB.Query(ctx, `SELECT task_id, incarnation, address, zone, state, capacity
			FROM tasks WHERE job_id = $1 ORDER BY task_id FOR UPDATE`, lease.JobID)
		if err != nil {
			return err
		}
		have := map[string]bool{}
		for rows.Next() {
			var (
				old      Member
				state    string
				capacity float64
			)
			if err := rows.Scan(&old.TaskID, &old.Incarnation, &old.Address, &old.Zone, &state, &capacity); err != nil {
				_ = rows.Close()
				return err
			}
			have[old.TaskID] = true
			m, ok := want[old.TaskID]
			switch {
			case !ok:
				res.Left++
			case m.Incarnation != old.Incarnation || m.Address != old.Address || m.Zone != old.Zone ||
				string(m.State) != state || capacity != 1:
				res.Updated++
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		for id := range want {
			if !have[id] {
				res.Joined++
			}
		}
		res.Changed = res.Joined+res.Left+res.Updated > 0

		if n > 0 {
			if _, err := s.deps.DB.Exec(ctx, `INSERT INTO tasks AS t (job_id, task_id, incarnation, address, capacity, zone,
					state, registered_at, last_heartbeat_at)
				SELECT $1, m.task_id, m.incarnation, m.address, 1, m.zone, m.state, now(), now()
				FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::text[]) AS m(task_id, incarnation, address, zone, state)
				ORDER BY m.task_id
				ON CONFLICT (job_id, task_id) DO UPDATE SET
					incarnation = EXCLUDED.incarnation, address = EXCLUDED.address, zone = EXCLUDED.zone,
					state = EXCLUDED.state, capacity = EXCLUDED.capacity,
					registered_at = CASE WHEN t.incarnation = EXCLUDED.incarnation THEN t.registered_at ELSE now() END,
					incarnation_seq = CASE WHEN t.incarnation = EXCLUDED.incarnation THEN t.incarnation_seq ELSE nextval('task_incarnation_seq') END,
					applied_generation = CASE WHEN t.incarnation = EXCLUDED.incarnation THEN t.applied_generation ELSE 0 END,
					started_at = CASE WHEN t.incarnation = EXCLUDED.incarnation THEN t.started_at END,
					last_heartbeat_at = GREATEST(t.last_heartbeat_at, now())`,
				lease.JobID, ids, incs, addrs, zones, states); err != nil {
				return err
			}
		}
		if res.Left > 0 {
			if _, err := s.deps.DB.Exec(ctx, `DELETE FROM tasks WHERE job_id = $1 AND task_id <> ALL($2::text[])`,
				lease.JobID, ids); err != nil {
				return err
			}
		}
		return nil
	})
	switch {
	case errors.Is(err, ErrFenced):
		return SyncResult{}, err
	case err != nil:
		return SyncResult{}, fmt.Errorf("store: sync members %s: %w", lease.JobID, err)
	}
	return res, nil
}

// RecordMemberReport records what a task of an externally-membered job
// (membership_source "kubernetes") reports in a heartbeat — its applied
// generation and, when load is non-nil, its load report — without touching
// membership: no row is inserted and no address, zone, state or incarnation
// changes. Malformed input is ErrInvalid.
//
// Reports are keyed by task id, which a StatefulSet reuses across a
// recreate, so they are ordered by the reporting process's startedAt (zero:
// it did not say), as heartbeats order incarnations: the row keeps the
// newest startedAt reported for its current incarnation (SyncMembers resets
// it when the pod UID changes), and a report from a process that started
// earlier — the dying predecessor's late heartbeat — or without a startedAt
// once one is known is ignored.
//
// recorded is false, and nothing is written, when the job's leader has not
// made taskID a member or the report is from an older process.
func (s *service) RecordMemberReport(ctx context.Context, jobID, taskID string, startedAt time.Time, appliedGeneration uint64, load *sharedv1.LoadReport) (recorded bool, err error) {
	if jobID == "" || taskID == "" {
		return false, invalidf("member report needs a job id and a task id")
	}
	if appliedGeneration > math.MaxInt64 {
		return false, invalidf("applied generation %d out of range", appliedGeneration)
	}
	var payload []byte
	if load != nil {
		if load.GetGeneration() > math.MaxInt64 {
			return false, invalidf("load report generation %d out of range", load.GetGeneration())
		}
		var err error
		if payload, err = proto.Marshal(load); err != nil {
			return false, invalidf("encode load report: %v", err)
		}
	}
	var started any
	if !startedAt.IsZero() {
		started = startedAt
	}
	found := false
	// READ COMMITTED: the task row is locked (FOR UPDATE through the UPDATE)
	// before its load reports are written, as in Heartbeat.
	err = s.deps.DB.RunTx(ctx, orm.ReadCommitted, func(ctx context.Context) error {
		var one int
		// GREATEST ignores NULLs: the row keeps the newest started_at.
		err := s.deps.DB.QueryRow(ctx, `UPDATE tasks SET applied_generation = $3,
				started_at = GREATEST(started_at, $4::timestamptz)
			WHERE job_id = $1 AND task_id = $2
				AND (started_at IS NULL OR $4::timestamptz >= started_at)
			RETURNING 1`, jobID, taskID, int64(appliedGeneration), started).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		if load != nil {
			return s.recordTaskLoad(ctx, jobID, taskID, load, payload)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("store: member report %s/%s: %w", jobID, taskID, err)
	}
	return found, nil
}
