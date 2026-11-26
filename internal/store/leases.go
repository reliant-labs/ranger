package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const leaseColumns = `job_id, holder, epoch, expires_at, acquired_at, expires_at <= now()`

// AcquireLease takes or renews the leadership lease of a job for ttl, by the
// database's clock. The lease is taken when absent or expired (epoch + 1
// when the holder changes) and renewed, with the same epoch, when holder
// already holds it — even if it lapsed and nobody else took it in between,
// since no other leader could have published meanwhile. Otherwise it is not
// acquired: acquired is false and the returned Lease is the current holder's
// (Expired false). An unknown job is ErrNotFound.
//
// holder must identify one process (replica name plus a random suffix): two
// processes presenting the same holder share the lease and defeat fencing.
func (s *service) AcquireLease(ctx context.Context, jobID, holder string, ttl time.Duration) (Lease, bool, error) {
	if jobID == "" || holder == "" {
		return Lease{}, false, invalidf("lease needs a job id and holder")
	}
	if ttl <= 0 {
		return Lease{}, false, invalidf("lease ttl %v must be positive", ttl)
	}
	row := s.deps.DB.QueryRow(ctx, `INSERT INTO job_leases AS l (job_id, holder, epoch, expires_at, acquired_at)
		VALUES ($1, $2, 1, now() + make_interval(secs => $3::float8), now())
		ON CONFLICT (job_id) DO UPDATE SET
			holder = EXCLUDED.holder,
			epoch = CASE WHEN l.holder = EXCLUDED.holder THEN l.epoch ELSE l.epoch + 1 END,
			expires_at = EXCLUDED.expires_at,
			acquired_at = CASE WHEN l.holder = EXCLUDED.holder AND l.expires_at > now() THEN l.acquired_at ELSE now() END
		WHERE l.holder = EXCLUDED.holder OR l.expires_at <= now()
		RETURNING `+leaseColumns, jobID, holder, ttl.Seconds())
	lease, err := scanLease(row)
	switch {
	case err == nil:
		return lease, true, nil
	case errors.Is(err, sql.ErrNoRows):
		// Someone else holds an unexpired lease (the WHERE rejected the update).
		cur, gerr := s.GetLease(ctx, jobID)
		if gerr != nil {
			return Lease{}, false, gerr
		}
		return cur, false, nil
	case pgCode(err) == pgForeignKeyViolation:
		return Lease{}, false, fmt.Errorf("%w: job %s", ErrNotFound, jobID)
	default:
		return Lease{}, false, fmt.Errorf("store: acquire lease %s: %w", jobID, err)
	}
}

// LeaseCandidates returns, in one read, the ids of the jobs whose lease
// holder could take right now: jobs with no lease, an expired one, or one
// holder already holds. A sweep calls AcquireLease only for these, so jobs
// led elsewhere under a live lease cost nothing per sweep (an AcquireLease
// that loses still locks the lease row and writes a tuple lock).
func (s *service) LeaseCandidates(ctx context.Context, holder string) ([]string, error) {
	rows, err := s.deps.DB.Query(ctx, `SELECT j.id FROM jobs j LEFT JOIN job_leases l ON l.job_id = j.id
		WHERE l.job_id IS NULL OR l.expires_at <= now() OR l.holder = $1 ORDER BY j.id`, holder)
	if err != nil {
		return nil, fmt.Errorf("store: lease candidates: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store: lease candidates: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: lease candidates: %w", err)
	}
	return out, nil
}

// ReleaseLease gives up a lease early by expiring it now, so the next
// AcquireLease by anyone succeeds immediately. It only acts while the lease
// is still the caller's (same holder and epoch) and reports whether it did;
// releasing a lease already lost is not an error.
func (s *service) ReleaseLease(ctx context.Context, lease Lease) (bool, error) {
	res, err := s.deps.DB.Exec(ctx, `UPDATE job_leases SET expires_at = now()
		WHERE job_id = $1 AND holder = $2 AND epoch = $3 AND expires_at > now()`,
		lease.JobID, lease.Holder, int64(lease.Epoch))
	if err != nil {
		return false, fmt.Errorf("store: release lease %s: %w", lease.JobID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store: release lease %s: %w", lease.JobID, err)
	}
	return n > 0, nil
}

// GetLease returns a job's lease row, including an expired one (see
// Lease.Expired), or ErrNotFound when none was ever taken.
func (s *service) GetLease(ctx context.Context, jobID string) (Lease, error) {
	lease, err := scanLease(s.deps.DB.QueryRow(ctx, `SELECT `+leaseColumns+` FROM job_leases WHERE job_id = $1`, jobID))
	if errors.Is(err, sql.ErrNoRows) {
		return Lease{}, fmt.Errorf("%w: lease for job %s", ErrNotFound, jobID)
	}
	return lease, err
}

func scanLease(r rowScanner) (Lease, error) {
	var (
		l  Lease
		ep int64
	)
	if err := r.Scan(&l.JobID, &l.Holder, &ep, &l.ExpiresAt, &l.AcquiredAt, &l.Expired); err != nil {
		return Lease{}, err
	}
	l.Epoch = uint64(ep)
	return l, nil
}
