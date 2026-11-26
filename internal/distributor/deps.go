// forge:deps — consumer-declared interfaces for this package's Deps.
// yours: scaffolded once, never touched again — forge will not overwrite this file
package distributor

import (
	"context"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// Store is the part of the store the distributor reads: the latest
// assignment of a job, the latest generation of many jobs in one query (the
// poll; a job id absent from the result was deleted), and the stream of
// publish notifications.
type Store interface {
	LatestAssignment(ctx context.Context, jobID string) (*sharedv1.Assignment, store.AssignmentMeta, error)
	LatestGenerations(ctx context.Context, jobIDs []string) (map[string]uint64, error)
	ListenAssignments(ctx context.Context, fn func(jobID string, generation uint64)) error
}
