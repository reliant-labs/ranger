package store

import (
	"strings"
	"time"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// DefaultNamespace is the canonical name of the namespace an empty one means.
const DefaultNamespace = "default"

// NormalizeNamespace maps the empty namespace to DefaultNamespace. Every
// namespace the store RETURNS is normalized this way. The jobs table may hold
// either ” (the column default) or 'default' for the default namespace; the
// store reads both as one namespace and prefers the ” row when both exist,
// and writers of jobs should store the normalized form.
func NormalizeNamespace(ns string) string {
	if ns == "" {
		return DefaultNamespace
	}
	return ns
}

// ParseJobRef parses "namespace/name" or a bare "name" (default namespace)
// into a normalized namespace and name.
func ParseJobRef(ref string) (namespace, name string, err error) {
	ns, nm, found := strings.Cut(ref, "/")
	if !found {
		ns, nm = "", ns
	}
	if nm == "" || strings.Contains(nm, "/") {
		return "", "", invalidf("job reference %q: want name or namespace/name", ref)
	}
	return NormalizeNamespace(ns), nm, nil
}

// Job is a sharded application as the control plane reads it.
type Job struct {
	ID string
	// Namespace is normalized (never empty).
	Namespace   string
	Name        string
	Description string
	// Spec is the job's configuration; never nil (an empty spec when none is
	// stored). Unknown fields in the stored JSON are ignored.
	Spec *jobsv1.JobSpec
	// Labels are the job's automation metadata (Job.labels); nil when none.
	Labels    map[string]string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// TaskState is a task's lifecycle as it reports it.
type TaskState string

// Task states.
const (
	// TaskStateActive means the task wants ranges.
	TaskStateActive TaskState = "ACTIVE"
	// TaskStateDraining means the task is shutting down and wants none.
	TaskStateDraining TaskState = "DRAINING"
)

// HeartbeatInput is what a task reports about itself on every heartbeat.
type HeartbeatInput struct {
	TaskID string
	// Incarnation is random per process start; a change means a restart.
	Incarnation string
	// Address is where clients reach the task (host:port).
	Address string
	// Capacity is the task's relative capacity; 0 means 1.
	Capacity float64
	Zone     string
	Labels   map[string]string
	// State defaults to TaskStateActive.
	State TaskState
	// AppliedGeneration is the assignment generation the task has applied.
	AppliedGeneration uint64
	// StartedAt is when this incarnation (the process) started, by its own
	// clock; zero when the task did not say (an older SDK). It orders the
	// incarnations of one task id: see Service.Heartbeat.
	StartedAt time.Time
	// StaleAfter is how long the stored incarnation may have been silent
	// before any other incarnation replaces it regardless of StartedAt (the
	// job's task_ttl); <= 0 means never. A replacement whose clock is behind
	// its dead predecessor's is therefore admitted once the row is stale.
	StaleAfter time.Duration
	// LeaseGap is the job's lease_duration plus lease.Slack for a LEASED
	// job, 0 for an EVENTUAL one. When set the heartbeat keeps the row's
	// lease fence: see Service.Heartbeat.
	LeaseGap time.Duration
}

// HeartbeatResult says what a heartbeat changed.
type HeartbeatResult struct {
	// Changed is true when the assigner must react: the task joined, was
	// restarted (incarnation changed), or its address, capacity, zone or
	// state changed. Liveness refreshes alone, label changes and a new
	// AppliedGeneration are not Changed.
	Changed bool
	// Joined is true when no row for the task existed.
	Joined bool
	// IncarnationChanged is true when a row existed under another incarnation.
	IncarnationChanged bool
	// Superseded is true when the heartbeat was refused, because a newer
	// incarnation of the task id is registered (and live): nothing was
	// written, and Task is the newer incarnation's row. Changed, Joined and
	// IncarnationChanged are false.
	Superseded bool
	// PreviousHeartbeatAge is how long before this heartbeat the task last
	// heartbeated, by the database's clock; 0 when Joined. A caller that
	// treats a task silent past the job's task_ttl as gone uses it to see a
	// task coming back from the dead.
	PreviousHeartbeatAge time.Duration
	// Task is the row as stored after the heartbeat. For a LEASED job its
	// LeaseFence is the min_generation of the lease the heartbeat grants.
	Task Task
	// FenceReached is true when, for a LEASED job, this heartbeat moved the
	// task's applied generation from below its lease fence to at or above
	// it: the task acknowledged a revocation, so the job's leader may be
	// able to complete a handoff now.
	FenceReached bool
}

// Task is one registered server process of a job.
type Task struct {
	JobID             string
	TaskID            string
	Incarnation       string
	Address           string
	Capacity          float64
	Zone              string
	Labels            map[string]string
	State             TaskState
	AppliedGeneration uint64
	// RegisteredAt is when the current incarnation first heartbeated.
	RegisteredAt time.Time
	// StartedAt is when the current incarnation says it started; zero when
	// it did not say.
	StartedAt       time.Time
	LastHeartbeatAt time.Time
	// HeartbeatAge is now() - LastHeartbeatAt by the database's clock, so
	// liveness (HeartbeatAge < task_ttl) never depends on a Go clock.
	HeartbeatAge time.Duration

	// LeaseFence, FenceHeartbeatAge and PredecessorHeartbeatAge are the
	// LEASED-mode lease state (docs/design/leased-consistency.md): the fence
	// the next grant carries, and the ages by the database's clock of the
	// heartbeat snapshotted when the fence was last raised and of the
	// previous incarnation's last heartbeat. An age is negative when the
	// column is NULL.
	LeaseFence              uint64
	FenceHeartbeatAge       time.Duration
	PredecessorHeartbeatAge time.Duration
	// ActiveIncarnation is the latest incarnation a published LEASED
	// assignment listed with an ACTIVE replica, or that a LEASED insert
	// registered ("" when none).
	ActiveIncarnation string
	// IncarnationSeq changes (from a database sequence) on every insert and
	// incarnation change, so A -> B -> A is told apart from A.
	IncarnationSeq int64
}

// ActiveIncarnation names one process of a task as a LEASED publish makes
// it ACTIVE: the incarnation and the row's IncarnationSeq the leader read.
type ActiveIncarnation struct {
	Incarnation string
	Seq         int64
}

// Fencing is what a LEASED publish does to the job's task rows in the same
// transaction as the insert (see Service.PublishLeasedAssignment).
type Fencing struct {
	// ExpectLatest is the generation the assignment was reconciled against:
	// the publish is ErrConflict unless it is still the latest stored one.
	// 0 skips the check (the job's first publish, or a resync after the
	// history regressed, which reconciles against what tasks may hold).
	ExpectLatest uint64
	// Revoke lists tasks with a newly revoking replica: their lease fence
	// rises to the new generation, snapshotting fence_heartbeat_at.
	Revoke []string
	// DroppedDead lists tasks the generation drops from an active replica
	// because they were judged dead. Each is locked and re-checked: the
	// publish is ErrStale unless every one is still gone or silent for more
	// than Gap.
	DroppedDead []string
	// FenceAll raises every task's fence (a history regression).
	FenceAll bool
	// Active maps every task with an ACTIVE replica in the assignment to the
	// process the assignment lists for it. Each row must still have that
	// incarnation and IncarnationSeq (else ErrStale: the task restarted since
	// the rows were read, possibly back to the same incarnation) and records
	// it as its active_incarnation.
	Active map[string]ActiveIncarnation
	// ExpectPublishID, with ExpectLatest, is the publish_id of the
	// generation the assignment was reconciled against: after a restore the
	// stored latest can carry the same number with other content
	// (ErrConflict). Empty skips it.
	ExpectPublishID string
	// Gap is the job's lease_duration plus lease.Slack.
	Gap time.Duration
}

// LoadReport is the latest load report of one task.
type LoadReport struct {
	TaskID string
	// Generation is the assignment generation the report's ranges follow.
	Generation  uint64
	WindowStart time.Time
	WindowEnd   time.Time
	Report      *sharedv1.LoadReport
	ReportedAt  time.Time
	// Age is now() - ReportedAt by the database's clock.
	Age time.Duration
}

// RouterLoadInput names the router process a load report came from.
type RouterLoadInput struct {
	// ReporterID is the stable name of the reporting process, e.g. its pod
	// name.
	ReporterID string
	// Incarnation is random per process start; one reporter's reports are
	// kept per incarnation, so a restart does not replace its predecessor's.
	Incarnation string
}

// RouterLoadReport is one stored window of load a router reported.
type RouterLoadReport struct {
	ReporterID  string
	Incarnation string
	// Generation is the assignment generation the report's ranges follow.
	Generation  uint64
	WindowStart time.Time
	WindowEnd   time.Time
	Report      *sharedv1.LoadReport
	ReportedAt  time.Time
	// Age is now() - ReportedAt by the database's clock.
	Age time.Duration
}

// AssignmentMeta describes one published generation without its payload.
type AssignmentMeta struct {
	JobID      string
	Generation uint64
	// Leader and Epoch identify the lease the generation was published under.
	Leader     string
	Epoch      uint64
	CreatedAt  time.Time
	Imbalance  float64
	KeyChurn   float64
	TotalLoad  float64
	RangeCount int
	TaskCount  int
	Balancer   string
	Reason     string
	// PublishID is the LEASED publish's random id ("" for EVENTUAL).
	PublishID string
}

// Lease is a job's leadership lease. Epoch fences writes: it changes whenever
// leadership is not continuous.
type Lease struct {
	JobID      string
	Holder     string
	Epoch      uint64
	ExpiresAt  time.Time
	AcquiredAt time.Time
	// Expired is true when ExpiresAt had passed at the database's clock when
	// the lease was read. Only set by GetLease and the not-acquired result of
	// AcquireLease.
	Expired bool
	// Report is what the holder last said about its loop with a renewal
	// (RenewLease), by the database's clock; zero before its first.
	Report LeaderReportRow
	// ReadAt is the database's clock when the lease was read or written.
	ReadAt time.Time
}

// LeaderReport is what a job's leader says about its loop with a lease
// renewal (RenewLease). Every time is an age, so the stored times are the
// database's whatever the leader's clock says.
type LeaderReport struct {
	// QuarantineLeft is how much longer the leader's quarantine runs (0:
	// none); QuarantineReason why it began.
	QuarantineLeft   time.Duration
	QuarantineReason string
	// StepOutcome is the last step's outcome ("": none yet) and StepAge
	// how long ago it ended.
	StepOutcome string
	StepAge     time.Duration
	// ProgressAge is how long ago the leader last decided (published, or
	// found nothing to change); from when it took the job before its first.
	ProgressAge time.Duration
	// AwaitingLeft is how much longer the leader holds the first assignment
	// for min_tasks (0: it does not); AwaitingHave how many tasks it has.
	AwaitingLeft time.Duration
	AwaitingHave int
}

// LeaderReportRow is a stored LeaderReport. A zero time is NULL.
type LeaderReportRow struct {
	ReportedAt       time.Time
	QuarantinedUntil time.Time
	QuarantineReason string
	LastStepAt       time.Time
	LastStepOutcome  string
	LastProgressAt   time.Time
	// AwaitingPublishBy and AwaitingHave describe a first assignment held for
	// min_tasks; meaningful while LastStepOutcome is awaiting_min_tasks.
	AwaitingPublishBy time.Time
	AwaitingHave      int
}

// Role is what an API key may do.
type Role string

// API key roles.
const (
	// RoleAdmin may administer everything.
	RoleAdmin Role = "admin"
	// RoleDataplane is for tasks (rangelets): it may heartbeat and
	// deregister tasks of its job (or every job) and do everything a routing key can.
	RoleDataplane Role = "dataplane"
	// RoleRouter is read-only: it may read and watch the assignments of its
	// job (or every job) and read job status without incarnations. A routing
	// key cannot register, impersonate or evict a task.
	RoleRouter Role = "routing"
	// RoleProxy is for routers that measure load (ranger extproc, an SDK
	// client): it may do everything a routing key can and report the load it
	// routed (LoadService.ReportLoad), and nothing a dataplane key does: it
	// cannot register, heartbeat or evict a task.
	RoleProxy Role = "proxy"
)

// Roles lists every API key role, for messages and flag help.
var Roles = []Role{RoleAdmin, RoleDataplane, RoleRouter, RoleProxy}

func (r Role) valid() bool {
	return r == RoleAdmin || r == RoleDataplane || r == RoleRouter || r == RoleProxy
}

// Principal is who a validated API key (or admin token) is.
type Principal struct {
	// Name is the key's label (the token subject for a token principal).
	Name string
	Role Role
	// JobID scopes a dataplane, routing or proxy key to one job (jobs.id); empty
	// means every job.
	JobID string
	// KeyPrefix is the key's lookup prefix; empty for a token principal.
	KeyPrefix string
}

// CreatedBy is the value a key this principal mints records in created_by:
// "apikey:<name>/<prefix>" for an API key, "jwt:<subject>" for a token. It
// names a credential the holder can revoke, never its secret.
func (p Principal) CreatedBy() string {
	if p.KeyPrefix != "" {
		return "apikey:" + p.Name + "/" + p.KeyPrefix
	}
	return "jwt:" + p.Name
}

// CanAccessJob reports whether p may READ the job with the given id: its
// assignments and status. Admins may read every job; dataplane, routing and
// proxy keys the job they are scoped to, or every job when unscoped.
func (p Principal) CanAccessJob(jobID string) bool {
	switch p.Role {
	case RoleAdmin:
		return true
	case RoleDataplane, RoleRouter, RoleProxy:
		return p.JobID == "" || p.JobID == jobID
	}
	return false
}

// CanActAsTask reports whether p may register, heartbeat and deregister
// tasks of the job with the given id: an admin, or a dataplane key valid for
// the job. Router keys may not.
func (p Principal) CanActAsTask(jobID string) bool {
	return p.Role == RoleAdmin || (p.Role == RoleDataplane && p.CanAccessJob(jobID))
}

// CanReportLoad reports whether p may report router load for the job with the
// given id (LoadService.ReportLoad): an admin, or a proxy key valid for the
// job. Dataplane and routing keys may not: a routing key is read-only, and a
// task reports its own load with its heartbeat.
func (p Principal) CanReportLoad(jobID string) bool {
	return p.Role == RoleAdmin || (p.Role == RoleProxy && p.CanAccessJob(jobID))
}

// SeesIncarnations reports whether p may read task incarnations (in
// GetJobStatus). Only admins may: an incarnation is what Deregister takes, so
// handing it to every data-plane caller would let any of them evict tasks.
func (p Principal) SeesIncarnations() bool { return p.Role == RoleAdmin }

// Key identifies the credential behind p for per-caller limits: the API
// key's prefix, or the token subject for a signed-in admin.
func (p Principal) Key() string {
	if p.KeyPrefix != "" {
		return "key:" + p.KeyPrefix
	}
	return "user:" + p.Name
}

// APIKey is a stored key, without its secret.
type APIKey struct {
	Prefix string
	Name   string
	Role   Role
	// JobID, JobNamespace and JobName name the job the key is scoped to;
	// all empty for a key valid for every job. JobNamespace and JobName are
	// empty while JobID is not when the job has since been deleted (the key
	// then authorizes nothing).
	JobID        string
	JobNamespace string
	JobName      string
	CreatedAt    time.Time
	// ExpiresAt and RevokedAt are zero when the key never expires / is live.
	ExpiresAt time.Time
	RevokedAt time.Time
	// LastUsedAt is when the key last authenticated a request, to within
	// about a minute (recorded best-effort); zero when never.
	LastUsedAt time.Time
	// CreatedBy is who minted the key: "cli" for `ranger apikey create`,
	// "apikey:<name>/<prefix>" or "jwt:<subject>" for APIKeysService.CreateAPIKey.
	// Empty for keys minted before it was recorded.
	CreatedBy string
}

// CreateAPIKeyInput is the input to Service.CreateAPIKey.
type CreateAPIKeyInput struct {
	Name string
	Role Role
	// JobID scopes a dataplane, routing or proxy key to one job; empty means every
	// job. An admin key cannot be scoped.
	JobID string
	// ExpiresAt is zero for a key that never expires.
	ExpiresAt time.Time
	// CreatedBy records who minted the key (see APIKey.CreatedBy); Principal.CreatedBy
	// builds it for an API caller.
	CreatedBy string
}

// ListAPIKeysFilter narrows Service.ListAPIKeys. The zero value lists the
// first page of the keys that have not been revoked.
type ListAPIKeysFilter struct {
	// NamePrefix keeps only keys whose name starts with it. It is matched
	// literally: "%" and "_" are ordinary characters.
	NamePrefix string
	// IncludeRevoked also returns revoked keys.
	IncludeRevoked bool
	// PageSize is the most keys to return: 0 means DefaultAPIKeyPageSize,
	// and it is clamped to MaxAPIKeyPageSize.
	PageSize int
	// PageToken is the NextPageToken of the previous page; empty for the
	// first. A token that is not one is ErrInvalid.
	PageToken string
}

// Page sizes of ListAPIKeys.
const (
	DefaultAPIKeyPageSize = 100
	MaxAPIKeyPageSize     = 1000
)

// APIKeyPage is one page of ListAPIKeys.
type APIKeyPage struct {
	Keys []APIKey
	// NextPageToken is empty on the last page.
	NextPageToken string
}

// AdoptableByLabel is the job label a Ranger admin sets to let one
// Kubernetes RangerJob (by UID) adopt an existing job (docs/design/operator.md,
// Revisions after review, M1). It is the same string as the operator's
// v1alpha1.JobLabelAdoptableBy; the store cannot import the operator package.
const AdoptableByLabel = "ranger.reliantlabs.io/adoptable-by"

// CreatedAPIKey is a new key. Key is the plaintext, available only now.
type CreatedAPIKey struct {
	Key    string
	APIKey APIKey
}
