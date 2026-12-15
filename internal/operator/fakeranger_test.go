package operator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/utils/clock"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/gen/services/apikeys/v1/apikeysv1connect"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	"github.com/reliant-labs/ranger/gen/services/jobs/v1/jobsv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// fakeRanger is an in-memory Ranger: the jobs and API keys services over a
// real Connect server, so the reconciler's clients are the production ones.
// It follows the real handlers where the reconciler depends on them: the
// namespace "" is "default", CreateJob refuses a duplicate, a LEASED job is
// stored with its resolved lease_duration and task_ttl, UpdateJob honours the
// mask and refuses a consistency or lease change, and DeleteJob drops the
// job (a key scoped to it keeps its job_id).
type fakeRanger struct {
	t     *testing.T
	clock clock.PassiveClock

	mu      sync.Mutex
	nextID  int
	jobs    map[string]*jobsv1.Job // by id
	tasks   map[string][]*jobsv1.TaskStatus
	gen     map[string]uint64
	keys    []*fakeKey
	failAll error // returned by every call while set
	failOps map[string]error
	calls   map[string]int
	minted  []string // every key secret ever minted, for leak checks
	// hooks run once, before the named call is handled and without the lock:
	// a test uses one to change the world between the operator's read and
	// its write.
	hooks map[string]func()
	// pageLimit caps the keys one ListAPIKeys page returns (0: 1000, the real
	// server's maximum), so a test can force many pages with few keys.
	pageLimit int
	// What the operator sent, in order, for assertions about preconditions
	// and scopes.
	updates []*jobsv1.UpdateJobRequest
	deletes []*jobsv1.DeleteJobRequest
	creates []*apikeysv1.CreateAPIKeyRequest
	revokes []*apikeysv1.RevokeAPIKeyRequest

	validator protovalidate.Validator

	URL string
}

type fakeKey struct {
	secret string
	rec    *apikeysv1.APIKey
}

func newFakeRanger(t *testing.T, clk clock.PassiveClock) *fakeRanger {
	t.Helper()
	f := &fakeRanger{
		t: t, clock: clk,
		jobs: map[string]*jobsv1.Job{}, tasks: map[string][]*jobsv1.TaskStatus{}, gen: map[string]uint64{},
		failOps: map[string]error{}, calls: map[string]int{}, hooks: map[string]func(){},
	}
	v, err := protovalidate.New()
	if err != nil {
		t.Fatal(err)
	}
	f.validator = v
	srv := connect.NewServer()
	jobsv1connect.RegisterJobsServiceHandler(srv, (*fakeJobs)(f))
	apikeysv1connect.RegisterAPIKeysServiceHandler(srv, (*fakeAPIKeys)(f))
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)
	f.URL = hs.URL
	return f
}

func (f *fakeRanger) clients() (jobsv1connect.JobsServiceClient, apikeysv1connect.APIKeysServiceClient) {
	c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, f.URL))
	return jobsv1connect.NewJobsServiceClient(c), apikeysv1connect.NewAPIKeysServiceClient(c)
}

// enter counts a call and returns the injected failure for it, if any.
func (f *fakeRanger) enter(op string, req proto.Message) error {
	f.mu.Lock()
	hook := f.hooks[op]
	delete(f.hooks, op)
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[op]++
	if f.failAll != nil {
		return f.failAll
	}
	if err := f.failOps[op]; err != nil {
		return err
	}
	// The real server validates every request against the proto's
	// protovalidate rules before a handler runs.
	if err := f.validator.Validate(req); err != nil {
		return connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	return nil
}

// before runs fn once, just before the next op call is handled.
func (f *fakeRanger) before(op string, fn func()) {
	f.mu.Lock()
	f.hooks[op] = fn
	f.mu.Unlock()
}

// limitPages makes ListAPIKeys return at most n keys per page.
func (f *fakeRanger) limitPages(n int) {
	f.mu.Lock()
	f.pageLimit = n
	f.mu.Unlock()
}

func ns(n string) string {
	if n == "" {
		return "default"
	}
	return n
}

// Failure injection.

func (f *fakeRanger) failEverything(err error) {
	f.mu.Lock()
	f.failAll = err
	f.mu.Unlock()
}

func (f *fakeRanger) failOp(op string, err error) {
	f.mu.Lock()
	f.failOps[op] = err
	f.mu.Unlock()
}

func (f *fakeRanger) callCount(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[op]
}

func (f *fakeRanger) resetCalls() {
	f.mu.Lock()
	f.calls = map[string]int{}
	f.mu.Unlock()
}

// Direct state access for tests (no counting, no failure injection).

func (f *fakeRanger) findJob(namespace, name string) *jobsv1.Job {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, j := range f.jobs {
		if j.GetNamespace() == ns(namespace) && j.GetName() == name {
			return proto.Clone(j).(*jobsv1.Job)
		}
	}
	return nil
}

// seedJob stores a job as an admin created it through the API.
func (f *fakeRanger) seedJob(namespace, name string, spec *jobsv1.JobSpec, labels map[string]string) *jobsv1.Job {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.storeJobLocked(namespace, name, "", spec, labels)
}

func (f *fakeRanger) storeJobLocked(namespace, name, desc string, spec *jobsv1.JobSpec, labels map[string]string) *jobsv1.Job {
	f.nextID++
	if spec == nil {
		spec = &jobsv1.JobSpec{}
	}
	spec = proto.Clone(spec).(*jobsv1.JobSpec)
	if spec.GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED {
		// The server stores the resolved defaults (handlers/jobs fixLease).
		if spec.TaskTtl == nil {
			spec.TaskTtl = durationpb.New(15 * time.Second)
		}
		if spec.LeaseDuration == nil {
			spec.LeaseDuration = durationpb.New(10 * time.Second)
		}
	}
	j := &jobsv1.Job{
		Id: fmt.Sprintf("job-%d", f.nextID), Namespace: ns(namespace), Name: name,
		Description: desc, Spec: spec, Labels: cloneLabels(labels),
		CreatedAt: timestamppb.New(f.clock.Now()), UpdatedAt: timestamppb.New(f.clock.Now()),
	}
	f.jobs[j.Id] = j
	return j
}

func cloneLabels(m map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		out[k] = v
	}
	return out
}

// setTasks gives the job a published assignment with the given tasks.
func (f *fakeRanger) setTasks(jobID string, generation uint64, tasks ...*jobsv1.TaskStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tasks[jobID] = tasks
	f.gen[jobID] = generation
}

// setJob edits a stored job out of band, as a human with the CLI would.
func (f *fakeRanger) setJob(id string, edit func(*jobsv1.Job)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	edit(f.jobs[id])
}

func (f *fakeRanger) deleteJobDirect(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.jobs, id)
}

// listedKeys returns the keys, revoked ones included, in creation order.
func (f *fakeRanger) listedKeys() []*apikeysv1.APIKey {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*apikeysv1.APIKey
	for _, k := range f.keys {
		out = append(out, proto.Clone(k.rec).(*apikeysv1.APIKey))
	}
	return out
}

func (f *fakeRanger) activeKeys() []*apikeysv1.APIKey {
	var out []*apikeysv1.APIKey
	for _, k := range f.listedKeys() {
		if k.GetRevokedAt() == nil {
			out = append(out, k)
		}
	}
	return out
}

// liveKeys are the keys that authenticate right now: not revoked and not
// expired by the fake's clock.
func (f *fakeRanger) liveKeys() []*apikeysv1.APIKey {
	var out []*apikeysv1.APIKey
	for _, k := range f.activeKeys() {
		if k.GetExpiresAt() == nil || k.GetExpiresAt().AsTime().After(f.clock.Now()) {
			out = append(out, k)
		}
	}
	return out
}

func (f *fakeRanger) lastUpdate() *jobsv1.UpdateJobRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.updates) == 0 {
		return nil
	}
	return f.updates[len(f.updates)-1]
}

func (f *fakeRanger) keyByPrefix(prefix string) *apikeysv1.APIKey {
	for _, k := range f.listedKeys() {
		if k.GetPrefix() == prefix {
			return k
		}
	}
	return nil
}

func (f *fakeRanger) revokeDirect(prefix string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range f.keys {
		if k.rec.Prefix == prefix {
			k.rec.RevokedAt = timestamppb.New(f.clock.Now())
		}
	}
}

// addKey stores a key as if minted earlier, at createdAt, and returns its prefix.
func (f *fakeRanger) addKey(name string, role apikeysv1.APIKeyRole, jobID string, createdAt time.Time) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := f.newKeyLocked(name, role, jobID)
	k.rec.CreatedAt = timestamppb.New(createdAt)
	return k.rec.Prefix
}

func (f *fakeRanger) newKeyLocked(name string, role apikeysv1.APIKeyRole, jobID string) *fakeKey {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	body := hex.EncodeToString(b)
	secret := "fk_" + body
	k := &fakeKey{secret: secret, rec: &apikeysv1.APIKey{
		Prefix: body[:8], Name: name, Role: role, JobId: jobID,
		CreatedAt: timestamppb.New(f.clock.Now()), CreatedBy: "apikey:operator/test",
	}}
	f.keys = append(f.keys, k)
	f.minted = append(f.minted, secret)
	return k
}

// jobs service

type fakeJobs fakeRanger

func (j *fakeJobs) f() *fakeRanger { return (*fakeRanger)(j) }

func (j *fakeJobs) GetJobStatus(_ context.Context, req *jobsv1.GetJobStatusRequest) (*jobsv1.GetJobStatusResponse, error) {
	f := j.f()
	if err := f.enter("GetJobStatus", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, job := range f.jobs {
		if job.Namespace == ns(req.GetJob().GetNamespace()) && job.Name == req.GetJob().GetName() {
			resp := &jobsv1.GetJobStatusResponse{
				Job: proto.Clone(job).(*jobsv1.Job), Leader: "ranger-0", Generation: f.gen[job.Id],
				Stats: &sharedv1.AssignmentStats{Imbalance: 1.04},
			}
			for _, t := range f.tasks[job.Id] {
				resp.Tasks = append(resp.Tasks, proto.Clone(t).(*jobsv1.TaskStatus))
			}
			return resp, nil
		}
	}
	return nil, connect.NewError(connect.CodeNotFound, "job not found")
}

func (j *fakeJobs) CreateJob(_ context.Context, req *jobsv1.CreateJobRequest) (*jobsv1.CreateJobResponse, error) {
	f := j.f()
	if err := f.enter("CreateJob", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, job := range f.jobs {
		if job.Namespace == ns(req.GetNamespace()) && job.Name == req.GetName() {
			return nil, connect.NewError(connect.CodeAlreadyExists, "job exists")
		}
	}
	if m := req.GetSpec().GetMembershipSource(); m != "" && m != "heartbeat" && m != "kubernetes" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "unknown membership_source "+m)
	}
	job := f.storeJobLocked(req.GetNamespace(), req.GetName(), req.GetDescription(), req.GetSpec(), req.GetLabels())
	return &jobsv1.CreateJobResponse{Job: proto.Clone(job).(*jobsv1.Job)}, nil
}

func (j *fakeJobs) GetJob(_ context.Context, req *jobsv1.GetJobRequest) (*jobsv1.GetJobResponse, error) {
	f := j.f()
	if err := f.enter("GetJob", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	job, ok := f.jobs[req.GetId()]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, "job not found")
	}
	return &jobsv1.GetJobResponse{Job: proto.Clone(job).(*jobsv1.Job)}, nil
}

func (j *fakeJobs) UpdateJob(_ context.Context, req *jobsv1.UpdateJobRequest) (*jobsv1.UpdateJobResponse, error) {
	f := j.f()
	if err := f.enter("UpdateJob", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	job, ok := f.jobs[req.GetJob().GetId()]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, "job not found")
	}
	f.updates = append(f.updates, proto.Clone(req).(*jobsv1.UpdateJobRequest))
	if err := checkExpectedLabels(job, req.GetExpectedLabels()); err != nil {
		return nil, err
	}
	for _, p := range req.GetUpdateMask().GetPaths() {
		if !slices.Contains([]string{"spec", "description", "labels"}, p) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "unsupported update_mask path "+p)
		}
	}
	paths := req.GetUpdateMask().GetPaths()
	if slices.Contains(paths, "spec") {
		next, err := nextSpec(job.GetSpec(), req.GetJob().GetSpec())
		if err != nil {
			return nil, err
		}
		job.Spec = next
	}
	if slices.Contains(paths, "description") {
		job.Description = req.GetJob().GetDescription()
	}
	if slices.Contains(paths, "labels") {
		job.Labels = cloneLabels(req.GetJob().GetLabels())
	}
	job.UpdatedAt = timestamppb.New(f.clock.Now())
	return &jobsv1.UpdateJobResponse{Job: proto.Clone(job).(*jobsv1.Job)}, nil
}

func (j *fakeJobs) DeleteJob(_ context.Context, req *jobsv1.DeleteJobRequest) (*jobsv1.DeleteJobResponse, error) {
	f := j.f()
	if err := f.enter("DeleteJob", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	job, ok := f.jobs[req.GetId()]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, "job not found")
	}
	f.deletes = append(f.deletes, proto.Clone(req).(*jobsv1.DeleteJobRequest))
	if err := checkExpectedLabels(job, req.GetExpectedLabels()); err != nil {
		return nil, err
	}
	delete(f.jobs, req.GetId())
	return &jobsv1.DeleteJobResponse{}, nil
}

func (j *fakeJobs) ListJobs(_ context.Context, req *jobsv1.ListJobsRequest) (*jobsv1.ListJobsResponse, error) {
	f := j.f()
	if err := f.enter("ListJobs", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &jobsv1.ListJobsResponse{}
	for _, job := range f.jobs {
		resp.Jobs = append(resp.Jobs, proto.Clone(job).(*jobsv1.Job))
	}
	resp.TotalCount = int32(len(resp.Jobs))
	return resp, nil
}

// API keys service

type fakeAPIKeys fakeRanger

func (a *fakeAPIKeys) f() *fakeRanger { return (*fakeRanger)(a) }

func (a *fakeAPIKeys) CreateAPIKey(_ context.Context, req *apikeysv1.CreateAPIKeyRequest) (*apikeysv1.CreateAPIKeyResponse, error) {
	f := a.f()
	if err := f.enter("CreateAPIKey", req); err != nil {
		return nil, err
	}
	if req.GetRole() == apikeysv1.APIKeyRole_API_KEY_ROLE_ADMIN || req.GetRole() == apikeysv1.APIKeyRole_API_KEY_ROLE_UNSPECIFIED {
		return nil, connect.NewError(connect.CodeInvalidArgument, "role refused")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates = append(f.creates, proto.Clone(req).(*apikeysv1.CreateAPIKeyRequest))
	jobID := ""
	if ref := req.GetJob(); ref != nil {
		for _, job := range f.jobs {
			if job.Namespace == ns(ref.GetNamespace()) && job.Name == ref.GetName() {
				jobID = job.Id
			}
		}
		if jobID == "" {
			return nil, connect.NewError(connect.CodeNotFound, "job not found")
		}
	}
	if id := req.GetJobId(); id != "" {
		// An id pins one incarnation of the job: a recreated job has another.
		if _, ok := f.jobs[id]; !ok {
			return nil, connect.NewError(connect.CodeNotFound, "job not found")
		}
		jobID = id
	}
	k := f.newKeyLocked(req.GetName(), req.GetRole(), jobID)
	return &apikeysv1.CreateAPIKeyResponse{ApiKey: proto.Clone(k.rec).(*apikeysv1.APIKey), Key: k.secret}, nil
}

func (a *fakeAPIKeys) ListAPIKeys(_ context.Context, req *apikeysv1.ListAPIKeysRequest) (*apikeysv1.ListAPIKeysResponse, error) {
	f := a.f()
	if err := f.enter("ListAPIKeys", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	size := int(req.GetPageSize())
	if size == 0 {
		size = 100
	}
	if f.pageLimit > 0 && size > f.pageLimit {
		size = f.pageLimit
	}
	// Keyset pagination in (created_at, prefix) order, as the real server:
	// the token names the last key returned, so revoking keys between pages
	// skips none.
	var matching []*apikeysv1.APIKey
	for _, k := range f.keys {
		if req.NamePrefix != nil && !strings.HasPrefix(k.rec.Name, req.GetNamePrefix()) {
			continue
		}
		if k.rec.RevokedAt != nil && !req.GetIncludeRevoked() {
			continue
		}
		matching = append(matching, k.rec)
	}
	slices.SortFunc(matching, func(a, b *apikeysv1.APIKey) int {
		if c := a.CreatedAt.AsTime().Compare(b.CreatedAt.AsTime()); c != 0 {
			return c
		}
		return strings.Compare(a.Prefix, b.Prefix)
	})
	after := req.GetPageToken()
	resp := &apikeysv1.ListAPIKeysResponse{}
	for _, k := range matching {
		if after != "" && keyToken(k) <= after {
			continue
		}
		if len(resp.ApiKeys) == size {
			resp.NextPageToken = keyToken(resp.ApiKeys[len(resp.ApiKeys)-1])
			break
		}
		resp.ApiKeys = append(resp.ApiKeys, proto.Clone(k).(*apikeysv1.APIKey))
	}
	return resp, nil
}

func (a *fakeAPIKeys) RevokeAPIKey(_ context.Context, req *apikeysv1.RevokeAPIKeyRequest) (*apikeysv1.RevokeAPIKeyResponse, error) {
	f := a.f()
	if err := f.enter("RevokeAPIKey", req); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokes = append(f.revokes, proto.Clone(req).(*apikeysv1.RevokeAPIKeyRequest))
	for _, k := range f.keys {
		if k.rec.Prefix == req.GetPrefix() {
			switch at := req.GetAt(); {
			case at == nil:
				if k.rec.RevokedAt == nil {
					k.rec.RevokedAt = timestamppb.New(f.clock.Now())
				}
			case !at.AsTime().After(f.clock.Now()):
				return nil, connect.NewError(connect.CodeInvalidArgument, "at is in the past")
			case k.rec.ExpiresAt == nil || at.AsTime().Before(k.rec.ExpiresAt.AsTime()):
				// A key never lives longer for it.
				k.rec.ExpiresAt = at
			}
			return &apikeysv1.RevokeAPIKeyResponse{}, nil
		}
	}
	return nil, connect.NewError(connect.CodeNotFound, "no such key")
}

// nextSpec applies the update rules of handlers/jobs: consistency is fixed, a
// LEASED job keeps its stored lease_duration (and task_ttl when omitted), and
// the membership source must be known.
func nextSpec(cur, in *jobsv1.JobSpec) (*jobsv1.JobSpec, error) {
	next := proto.Clone(in).(*jobsv1.JobSpec)
	if next == nil {
		next = &jobsv1.JobSpec{}
	}
	curLeased := cur.GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	nextLeased := next.GetConsistency() == sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	if curLeased != nextLeased {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "consistency is fixed when a job is created; create a new job to change it")
	}
	if nextLeased {
		if next.TaskTtl == nil {
			next.TaskTtl = cur.GetTaskTtl()
		}
		if next.LeaseDuration == nil {
			next.LeaseDuration = cur.GetLeaseDuration()
		} else if !proto.Equal(next.LeaseDuration, cur.GetLeaseDuration()) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "lease_duration is fixed when a LEASED job is created")
		}
	}
	if m := next.GetMembershipSource(); m != "" && m != "heartbeat" && m != "kubernetes" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "unknown membership_source "+m)
	}
	return next, nil
}

// keyToken is the keyset position of a key: sortable text for (created_at, prefix).
func keyToken(k *apikeysv1.APIKey) string {
	return fmt.Sprintf("%020d|%s", k.CreatedAt.AsTime().UnixNano(), k.Prefix)
}

// checkExpectedLabels is the precondition of UpdateJob and DeleteJob: each
// listed label must have exactly the given value, "" meaning absent.
func checkExpectedLabels(job *jobsv1.Job, want map[string]string) error {
	for k, v := range want {
		have, present := job.Labels[k]
		if (v == "" && present) || (v != "" && (!present || have != v)) {
			return connect.NewError(connect.CodeFailedPrecondition, "label "+k+" does not have the expected value")
		}
	}
	return nil
}

// setKeyExpiry sets a stored key's expires_at, as a mint with an expiry would.
func (f *fakeRanger) setKeyExpiry(prefix string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range f.keys {
		if k.rec.Prefix == prefix {
			k.rec.ExpiresAt = timestamppb.New(at)
		}
	}
}
