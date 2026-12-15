package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
)

const jobColumns = `id, namespace, name, description, spec, labels, created_at, updated_at`

// ResolveJob returns the job named namespace/name. An empty namespace means
// DefaultNamespace; a job stored under ” or 'default' is the default
// namespace's, and ” wins if (against advice) both exist.
func (s *service) ResolveJob(ctx context.Context, namespace, name string) (Job, error) {
	if name == "" {
		return Job{}, invalidf("job name is required")
	}
	namespace = NormalizeNamespace(namespace)
	var row *sql.Row
	if namespace == DefaultNamespace {
		row = s.deps.DB.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs
			WHERE name = $1 AND namespace IN ('', 'default') ORDER BY namespace LIMIT 1`, name)
	} else {
		row = s.deps.DB.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs
			WHERE name = $1 AND namespace = $2`, name, namespace)
	}
	return scanJob(row, namespace+"/"+name)
}

// GetJob returns the job with the given id.
func (s *service) GetJob(ctx context.Context, id string) (Job, error) {
	row := s.deps.DB.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id)
	return scanJob(row, id)
}

// ListJobs returns every job, ordered by namespace then name.
func (s *service) ListJobs(ctx context.Context) ([]Job, error) {
	rows, err := s.deps.DB.Query(ctx, `SELECT `+jobColumns+` FROM jobs ORDER BY namespace, name`)
	if err != nil {
		return nil, fmt.Errorf("store: list jobs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Job
	for rows.Next() {
		j, err := scanJob(rows, "")
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: list jobs: %w", err)
	}
	return out, nil
}

type rowScanner interface{ Scan(dest ...any) error }

func scanJob(r rowScanner, what string) (Job, error) {
	var (
		j            Job
		spec, labels []byte
	)
	err := r.Scan(&j.ID, &j.Namespace, &j.Name, &j.Description, &spec, &labels, &j.CreatedAt, &j.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, fmt.Errorf("%w: job %s", ErrNotFound, what)
	}
	if err != nil {
		return Job{}, fmt.Errorf("store: read job: %w", err)
	}
	j.Namespace = NormalizeNamespace(j.Namespace)
	j.Spec = &jobsv1.JobSpec{}
	if len(spec) > 0 && string(spec) != "null" {
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(spec, j.Spec); err != nil {
			return Job{}, fmt.Errorf("store: job %s/%s has an unreadable spec: %w", j.Namespace, j.Name, err)
		}
	}
	if len(labels) > 0 && string(labels) != "null" && string(labels) != "{}" {
		if err := json.Unmarshal(labels, &j.Labels); err != nil {
			return Job{}, fmt.Errorf("store: job %s/%s has unreadable labels: %w", j.Namespace, j.Name, err)
		}
	}
	return j, nil
}

func secondsToDuration(sec float64) time.Duration {
	return time.Duration(sec * float64(time.Second))
}
