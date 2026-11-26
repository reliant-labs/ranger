package loadsource

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func init() { Register("slicelet", newSlicelet) }

// defaultMaxReportAge applies when Env.MaxReportAge is not positive.
const defaultMaxReportAge = 5 * time.Minute

// slicelet serves the per-slice load reports tasks send with their heartbeats.
type slicelet struct {
	store  Store
	maxAge time.Duration
}

func newSlicelet(p Params, env Env) (Source, error) {
	if err := p.Check(); err != nil {
		return nil, err
	}
	maxAge := env.MaxReportAge
	if maxAge <= 0 {
		maxAge = defaultMaxReportAge
	}
	return &slicelet{store: env.Store, maxAge: maxAge}, nil
}

// Load returns the fresh reports of live tasks, each range's load converted
// to a rate (load per second of its report's window) so reports of different
// window lengths are comparable.
func (s *slicelet) Load(ctx context.Context, job store.Job, tasks []store.Task, _ *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	if s.store == nil {
		return nil, errors.New("slicelet load source: no store configured")
	}
	reports, err := s.store.ListLoadReports(ctx, job.ID)
	if err != nil {
		return nil, fmt.Errorf("slicelet load source: list load reports of job %q: %w", job.ID, err)
	}
	live := make(map[string]struct{}, len(tasks))
	for _, t := range tasks {
		live[t.TaskID] = struct{}{}
	}
	var out []keyspace.RangeLoad
	for _, r := range reports {
		if _, ok := live[r.TaskID]; !ok || r.Age >= s.maxAge || r.Report == nil {
			continue
		}
		window := r.WindowEnd.Sub(r.WindowStart).Seconds()
		if window <= 0 {
			continue
		}
		for _, rl := range keyspace.LoadFromProto(r.Report) {
			out = append(out, keyspace.RangeLoad{Range: rl.Range, Load: rl.Load / window})
		}
	}
	return out, nil
}
