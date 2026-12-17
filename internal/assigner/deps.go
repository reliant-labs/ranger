// forge:deps — consumer-declared interfaces for this package's Deps.
package assigner

import (
	"context"
	"time"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/store"
)

// Store is the part of the store the assigner drives jobs through: the job
// list, leadership leases, membership, load reports, the assignment history
// and the job-event wake-ups.
type Store interface {
	Publisher
	TaskKeeper
	Leaser

	ListJobs(ctx context.Context) ([]store.Job, error)
	LatestAssignmentMeta(ctx context.Context, jobID string) (store.AssignmentMeta, error)
	MaxAppliedGeneration(ctx context.Context, jobID string) (uint64, error)
	LatestAssignment(ctx context.Context, jobID string) (*sharedv1.Assignment, store.AssignmentMeta, error)
	ListTasks(ctx context.Context, jobID string) ([]store.Task, error)
	// The load reports the job's load source reads (rangelet and router).
	loadsource.Store
	ListenJobEvents(ctx context.Context, fn func(jobID string, event store.JobEvent)) error
}

// Leaser is job leadership: which jobs this replica could lead, taking,
// renewing and releasing their leases.
type Leaser interface {
	LeaseCandidates(ctx context.Context, holder string) ([]string, error)
	AcquireLease(ctx context.Context, jobID, holder string, ttl time.Duration) (store.Lease, bool, error)
	// RenewLease renews a lease this replica leads under, storing what its
	// loop is doing for GetJobStatus.
	RenewLease(ctx context.Context, jobID, holder string, ttl time.Duration, rep store.LeaderReport) (store.Lease, bool, error)
	ReleaseLease(ctx context.Context, lease store.Lease) (bool, error)
}

// TaskKeeper is the upkeep of a led job's task rows and its predecessors:
// garbage collection under the job lease, and the tombstone a deleted LEASED
// job of the same name left.
type TaskKeeper interface {
	DeleteStaleTasks(ctx context.Context, lease store.Lease, olderThan time.Duration) (int, error)
	// SyncMembers mirrors a kubernetes job's members into its task rows.
	SyncMembers(ctx context.Context, lease store.Lease, members []store.Member) (store.SyncResult, error)
	LeaseTombstone(ctx context.Context, namespace, name string) (time.Duration, error)
}

// Publisher writes a job's next generation under its leadership lease;
// PublishLeasedAssignment also fences the job's task rows (LEASED jobs).
type Publisher interface {
	PublishAssignment(ctx context.Context, lease store.Lease, a *sharedv1.Assignment, historyLimit int) (store.AssignmentMeta, error)
	PublishLeasedAssignment(ctx context.Context, lease store.Lease, a *sharedv1.Assignment, historyLimit int, f store.Fencing) (store.AssignmentMeta, error)
}

// KubernetesMembership is the kubernetes membership source
// (internal/membership/k8s): a leader subscribes to the Service its job
// names and reads the members from the source's cache.
type KubernetesMembership interface {
	Subscribe(p membership.KubernetesParams, onChange func()) (membership.Subscription, error)
	// Allows reports whether this replica may watch Services in
	// namespace; a replica that may not does not lead the job.
	Allows(namespace string) bool
}
