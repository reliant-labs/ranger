//go:build integration

package app_test

// The API-key and job-label API end to end: the real composition graph, the
// real auth chain and Postgres. An admin key mints scoped keys over the
// API; each minted key must hold exactly the standing SECURITY.md gives its
// role, and a revoked one must stop authenticating at once.

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	apikeysv1 "github.com/reliant-labs/ranger/gen/services/apikeys/v1"
	"github.com/reliant-labs/ranger/gen/services/apikeys/v1/apikeysv1connect"
	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	loadv1 "github.com/reliant-labs/ranger/gen/services/load/v1"
	"github.com/reliant-labs/ranger/gen/services/load/v1/loadv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func TestAPIKeysAndJobLabelsEndToEnd(t *testing.T) {
	// No testkit.Slow: the integration build tag is this test's gate.
	ctx := t.Context()
	dsn, st := migratedDSN(t)
	a := startReplica(t, dsn, "replica-a")
	fr := newFront(t)
	fr.point(a)

	// The bootstrap admin key, minted with database access as `ranger apikey
	// create` does.
	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "operator", Role: store.RoleAdmin, CreatedBy: "cli"})
	if err != nil {
		t.Fatal(err)
	}
	transport := func(key string) *connect.Client {
		return connect.NewClient(connecthttp.NewTransport(http.DefaultClient, fr.srv.URL), keyInterceptor(key))
	}
	keysAs := func(key string) apikeysv1connect.APIKeysServiceClient {
		return apikeysv1connect.NewAPIKeysServiceClient(transport(key))
	}
	loadAs := func(key string) loadv1connect.LoadServiceClient {
		return loadv1connect.NewLoadServiceClient(transport(key))
	}
	jobs, _ := clients(fr.srv.URL, admin.Key)
	adminKeys := keysAs(admin.Key)
	ref := &sharedv1.JobRef{Name: "web"}
	code := func(err error) connect.Code { return connect.CodeOf(err) }

	// --- Job labels, through the real server ---
	want := map[string]string{"ranger.reliantlabs.io/owner-uid": "uid-1", "team": "infra"}
	created, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{
		Name: "web", Labels: want, Spec: &jobsv1.JobSpec{LoadSource: "router"},
	})
	if err != nil {
		t.Fatalf("CreateJob with labels: %v", err)
	}
	jobID := created.GetJob().GetId()
	if got := created.GetJob().GetLabels(); !maps.Equal(got, want) {
		t.Errorf("created labels = %v, want %v", got, want)
	}
	got, err := jobs.GetJob(ctx, &jobsv1.GetJobRequest{Id: jobID})
	if err != nil || !maps.Equal(got.GetJob().GetLabels(), want) {
		t.Errorf("GetJob labels = %v, %v; want %v", got.GetJob().GetLabels(), err, want)
	}
	if _, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "bad", Labels: map[string]string{"not a label": "v"}}); code(err) != connect.CodeInvalidArgument {
		t.Errorf("CreateJob with an invalid label key = %v, want invalid_argument", err)
	}
	replaced := map[string]string{"team": "platform"}
	upd, err := jobs.UpdateJob(ctx, &jobsv1.UpdateJobRequest{
		Job: &jobsv1.Job{Id: jobID, Name: "web", Labels: replaced}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
	})
	if err != nil || !maps.Equal(upd.GetJob().GetLabels(), replaced) {
		t.Errorf("UpdateJob labels = %v, %v; want %v", upd.GetJob().GetLabels(), err, replaced)
	}
	if _, err := jobs.UpdateJob(ctx, &jobsv1.UpdateJobRequest{
		Job: &jobsv1.Job{Id: jobID, Name: "web", Labels: replaced}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels.team"}},
	}); code(err) != connect.CodeInvalidArgument {
		t.Errorf("UpdateJob with a nested label path = %v, want invalid_argument", err)
	}
	// A full replace keeps the labels (an old client must not erase them).
	if _, err := jobs.UpdateJob(ctx, &jobsv1.UpdateJobRequest{Job: &jobsv1.Job{Id: jobID, Name: "web", Description: "kept", Spec: &jobsv1.JobSpec{LoadSource: "router"}}}); err != nil {
		t.Errorf("full-replace UpdateJob: %v", err)
	}
	if got, err := jobs.GetJob(ctx, &jobsv1.GetJobRequest{Id: jobID}); err != nil || !maps.Equal(got.GetJob().GetLabels(), replaced) || got.GetJob().GetDescription() != "kept" {
		t.Errorf("after a full replace: %v, %v; want labels %v kept", got.GetJob(), err, replaced)
	}
	// expected_labels: stale refused, met applied; "" means absent.
	if _, err := jobs.UpdateJob(ctx, &jobsv1.UpdateJobRequest{
		Job: &jobsv1.Job{Id: jobID, Name: "web", Description: "stale"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
		ExpectedLabels: map[string]string{"team": "someone-else"},
	}); code(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "team") {
		t.Errorf("UpdateJob with a stale expected_labels = %v, want failed_precondition naming team", err)
	}
	if _, err := jobs.UpdateJob(ctx, &jobsv1.UpdateJobRequest{
		Job: &jobsv1.Job{Id: jobID, Name: "web", Description: "mine"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
		ExpectedLabels: map[string]string{"team": "platform", "ranger.reliantlabs.io/owner-uid": ""},
	}); err != nil {
		t.Errorf("UpdateJob with a met expected_labels: %v", err)
	}
	if got, _ := jobs.GetJob(ctx, &jobsv1.GetJobRequest{Id: jobID}); got.GetJob().GetDescription() != "mine" {
		t.Errorf("description = %q after the conditional updates", got.GetJob().GetDescription())
	}
	if _, err := jobs.DeleteJob(ctx, &jobsv1.DeleteJobRequest{Id: jobID, ExpectedLabels: map[string]string{"team": "nobody"}}); code(err) != connect.CodeFailedPrecondition {
		t.Errorf("DeleteJob with a stale expected_labels = %v, want failed_precondition", err)
	}
	listed, err := jobs.ListJobs(ctx, &jobsv1.ListJobsRequest{})
	if err != nil || len(listed.GetJobs()) != 1 || !maps.Equal(listed.GetJobs()[0].GetLabels(), replaced) {
		t.Errorf("ListJobs = %v, %v", listed, err)
	}

	// --- Minting over the API ---
	mint := func(name string, role apikeysv1.APIKeyRole, job *sharedv1.JobRef) *apikeysv1.CreateAPIKeyResponse {
		t.Helper()
		req := &apikeysv1.CreateAPIKeyRequest{Name: name, Role: role}
		if job != nil {
			req.Scope = &apikeysv1.CreateAPIKeyRequest_Job{Job: job}
		}
		resp, err := adminKeys.CreateAPIKey(ctx, req)
		if err != nil {
			t.Fatalf("CreateAPIKey %s: %v", name, err)
		}
		if !strings.HasPrefix(resp.GetKey(), "fk_") || resp.GetApiKey().GetPrefix() != resp.GetKey()[3:11] {
			t.Fatalf("CreateAPIKey %s returned %v", name, resp)
		}
		return resp
	}
	proxy := mint("rangerjob/uid-1/proxy", apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, ref)
	routing := mint("rangerjob/uid-1/routing", apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING, ref)
	dataplane := mint("rangerjob/uid-1/dataplane", apikeysv1.APIKeyRole_API_KEY_ROLE_DATAPLANE, ref)
	other := mint("rangerjob/uid-2/proxy", apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, nil)

	wantBy := "apikey:operator/" + admin.APIKey.Prefix
	for _, k := range []*apikeysv1.CreateAPIKeyResponse{proxy, routing, dataplane, other} {
		if k.GetApiKey().GetCreatedBy() != wantBy {
			t.Errorf("%s created_by = %q, want %q", k.GetApiKey().GetName(), k.GetApiKey().GetCreatedBy(), wantBy)
		}
	}
	if k := proxy.GetApiKey(); k.GetJobId() != jobID || k.GetJob().GetName() != "web" || k.GetJob().GetNamespace() != "default" ||
		k.GetRole() != apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY {
		t.Errorf("proxy key = %v", k)
	}

	// An admin key cannot be minted over the API; nor can a bad request pass.
	if _, err := adminKeys.CreateAPIKey(ctx, &apikeysv1.CreateAPIKeyRequest{Name: "boss", Role: apikeysv1.APIKeyRole_API_KEY_ROLE_ADMIN}); code(err) != connect.CodePermissionDenied {
		t.Errorf("CreateAPIKey admin = %v, want permission_denied", err)
	}
	for name, req := range map[string]*apikeysv1.CreateAPIKeyRequest{
		"unspecified role": {Name: "x"},
		"empty name":       {Role: apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY},
		"past expiry":      {Name: "x", Role: apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, ExpiresAt: timestamppb.New(time.Now().Add(-time.Hour))},
	} {
		if _, err := adminKeys.CreateAPIKey(ctx, req); code(err) != connect.CodeInvalidArgument {
			t.Errorf("CreateAPIKey %s = %v, want invalid_argument", name, err)
		}
	}
	if _, err := adminKeys.CreateAPIKey(ctx, &apikeysv1.CreateAPIKeyRequest{
		Name: "x", Role: apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, Scope: &apikeysv1.CreateAPIKeyRequest_Job{Job: &sharedv1.JobRef{Name: "nope"}},
	}); code(err) != connect.CodeNotFound {
		t.Errorf("CreateAPIKey for an unknown job = %v, want not_found", err)
	}

	// A key pinned to a job id (M3): the id must exist.
	byID, err := adminKeys.CreateAPIKey(ctx, &apikeysv1.CreateAPIKeyRequest{
		Name: "byid/job-id-scoped", Role: apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING,
		Scope: &apikeysv1.CreateAPIKeyRequest_JobId{JobId: jobID},
	})
	if err != nil || byID.GetApiKey().GetJobId() != jobID || byID.GetApiKey().GetJob().GetName() != "web" {
		t.Errorf("CreateAPIKey by job_id = %v, %v", byID, err)
	}
	if _, err := adminKeys.CreateAPIKey(ctx, &apikeysv1.CreateAPIKeyRequest{
		Name: "x", Role: apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING, Scope: &apikeysv1.CreateAPIKeyRequest_JobId{JobId: "no-such-job-id"},
	}); code(err) != connect.CodeNotFound {
		t.Errorf("CreateAPIKey for an unknown job_id = %v, want not_found", err)
	}
	if _, err := adminKeys.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: byID.GetApiKey().GetPrefix()}); err != nil {
		t.Fatal(err)
	}

	// Only an admin may manage keys: no minted key can.
	for name, key := range map[string]string{"proxy": proxy.GetKey(), "routing": routing.GetKey(), "dataplane": dataplane.GetKey()} {
		kc := keysAs(key)
		if _, err := kc.CreateAPIKey(ctx, &apikeysv1.CreateAPIKeyRequest{Name: "x", Role: apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING}); code(err) != connect.CodePermissionDenied {
			t.Errorf("%s key CreateAPIKey = %v, want permission_denied", name, err)
		}
		if _, err := kc.ListAPIKeys(ctx, &apikeysv1.ListAPIKeysRequest{}); code(err) != connect.CodePermissionDenied {
			t.Errorf("%s key ListAPIKeys = %v, want permission_denied", name, err)
		}
		if _, err := kc.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: admin.APIKey.Prefix}); code(err) != connect.CodePermissionDenied {
			t.Errorf("%s key RevokeAPIKey = %v, want permission_denied", name, err)
		}
	}

	if st, err := jobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: ref}); err != nil || !maps.Equal(st.GetJob().GetLabels(), replaced) {
		t.Errorf("admin GetJobStatus labels = %v, %v; want %v", st.GetJob().GetLabels(), err, replaced)
	}

	// --- What each minted key may do (SECURITY.md, Roles) ---
	authRefused := func(err error) bool {
		return code(err) == connect.CodePermissionDenied || code(err) == connect.CodeUnauthenticated
	}
	report := func(key string) error {
		now := time.Now()
		_, err := loadAs(key).ReportLoad(ctx, &loadv1.ReportLoadRequest{
			Job: ref, ReporterId: "probe", Incarnation: "x",
			Load: &sharedv1.LoadReport{
				WindowStart: timestamppb.New(now.Add(-time.Second)), WindowEnd: timestamppb.New(now),
				Ranges: []*sharedv1.Range{{Start: 0, End: keyspace.Size, Load: 1}},
			},
		})
		return err
	}
	for name, key := range map[string]string{"proxy": proxy.GetKey(), "routing": routing.GetKey(), "dataplane": dataplane.GetKey()} {
		kJobs, kAssign := clients(fr.srv.URL, key)
		st, err := kJobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: ref})
		if err != nil {
			t.Errorf("%s key GetJobStatus for its job: %v", name, err)
		} else if len(st.GetJob().GetLabels()) != 0 {
			t.Errorf("%s key GetJobStatus returned the job's labels %v: admin only", name, st.GetJob().GetLabels())
		}
		// No task has registered, so there may be no assignment yet; what
		// matters is that the call is not refused.
		if _, err := kAssign.GetAssignment(ctx, &assignmentsv1.GetAssignmentRequest{Job: ref}); authRefused(err) {
			t.Errorf("%s key GetAssignment for its job refused: %v", name, err)
		}
		if _, err := kJobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "nope"}); code(err) != connect.CodePermissionDenied {
			t.Errorf("%s key CreateJob = %v, want permission_denied", name, err)
		}
	}
	if err := report(proxy.GetKey()); err != nil {
		t.Errorf("proxy key ReportLoad: %v", err)
	}
	for name, key := range map[string]string{"routing": routing.GetKey(), "dataplane": dataplane.GetKey()} {
		if err := report(key); code(err) != connect.CodePermissionDenied {
			t.Errorf("%s key ReportLoad = %v, want permission_denied", name, err)
		}
	}
	// The unscoped key reads every job; the scoped ones only theirs.
	if _, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "second"}); err != nil {
		t.Fatal(err)
	}
	second := &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "second"}}
	scopedJobs, _ := clients(fr.srv.URL, proxy.GetKey())
	if _, err := scopedJobs.GetJobStatus(ctx, second); code(err) != connect.CodePermissionDenied {
		t.Errorf("job-scoped proxy key GetJobStatus of another job = %v, want permission_denied", err)
	}
	anyJobs, _ := clients(fr.srv.URL, other.GetKey())
	if _, err := anyJobs.GetJobStatus(ctx, second); err != nil {
		t.Errorf("unscoped proxy key GetJobStatus: %v", err)
	}

	// --- Listing ---
	listKeys := func(f *apikeysv1.ListAPIKeysRequest) []*apikeysv1.APIKey {
		t.Helper()
		resp, err := adminKeys.ListAPIKeys(ctx, f)
		if err != nil {
			t.Fatalf("ListAPIKeys: %v", err)
		}
		return resp.GetApiKeys()
	}
	prefixesOf := func(keys []*apikeysv1.APIKey) []string {
		var out []string
		for _, k := range keys {
			out = append(out, k.GetPrefix())
		}
		slices.Sort(out)
		return out
	}
	wantPrefixes := func(rs ...*apikeysv1.CreateAPIKeyResponse) []string {
		var out []string
		for _, r := range rs {
			out = append(out, r.GetApiKey().GetPrefix())
		}
		slices.Sort(out)
		return out
	}
	np := "rangerjob/uid-1/"
	if got := prefixesOf(listKeys(&apikeysv1.ListAPIKeysRequest{NamePrefix: &np})); !slices.Equal(got, wantPrefixes(proxy, routing, dataplane)) {
		t.Errorf("list by name_prefix = %v, want %v", got, wantPrefixes(proxy, routing, dataplane))
	}
	all := "rangerjob/"
	if got := prefixesOf(listKeys(&apikeysv1.ListAPIKeysRequest{NamePrefix: &all})); !slices.Equal(got, wantPrefixes(proxy, routing, dataplane, other)) {
		t.Errorf("list by wider name_prefix = %v", got)
	}
	// The bootstrap key shows who minted it, and the listing maps roles.
	for _, k := range listKeys(&apikeysv1.ListAPIKeysRequest{}) {
		switch k.GetPrefix() {
		case admin.APIKey.Prefix:
			if k.GetCreatedBy() != "cli" || k.GetRole() != apikeysv1.APIKeyRole_API_KEY_ROLE_ADMIN {
				t.Errorf("admin listing = %v", k)
			}
		case routing.GetApiKey().GetPrefix():
			if k.GetRole() != apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING || k.GetJobId() != jobID {
				t.Errorf("routing listing = %v", k)
			}
		}
	}

	// --- Pagination: every page, none skipped, also while revoking ---
	var minted []string
	for i := range 7 {
		k := mint(fmt.Sprintf("page/%d", i), apikeysv1.APIKeyRole_API_KEY_ROLE_ROUTING, nil)
		minted = append(minted, k.GetApiKey().GetPrefix())
	}
	pp := "page/"
	var walked []string
	token := ""
	for pages := 0; ; pages++ {
		resp, err := adminKeys.ListAPIKeys(ctx, &apikeysv1.ListAPIKeysRequest{NamePrefix: &pp, PageSize: 3, PageToken: token})
		if err != nil {
			t.Fatalf("ListAPIKeys page %d: %v", pages, err)
		}
		for _, k := range resp.GetApiKeys() {
			walked = append(walked, k.GetPrefix())
			// Revoke each key as it is seen: the next page must not skip any.
			if _, err := adminKeys.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: k.GetPrefix()}); err != nil {
				t.Fatal(err)
			}
		}
		if token = resp.GetNextPageToken(); token == "" {
			break
		}
		if pages > 10 {
			t.Fatal("pagination does not terminate")
		}
	}
	if !slices.Equal(walked, minted) {
		t.Errorf("a revoking walk saw %v, want every key once, in order: %v", walked, minted)
	}
	if _, err := adminKeys.ListAPIKeys(ctx, &apikeysv1.ListAPIKeysRequest{PageToken: "not-a-token"}); code(err) != connect.CodeInvalidArgument {
		t.Errorf("ListAPIKeys with a bad page_token = %v, want invalid_argument", err)
	}

	// --- Revocation at a time: the key works until then ---
	timed := mint("timed/grace", apikeysv1.APIKeyRole_API_KEY_ROLE_PROXY, ref)
	if _, err := adminKeys.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: timed.GetApiKey().GetPrefix(), At: timestamppb.New(time.Now().Add(-time.Minute))}); code(err) != connect.CodeInvalidArgument {
		t.Errorf("RevokeAPIKey at a past time = %v, want invalid_argument", err)
	}
	until := time.Now().Add(time.Hour)
	if _, err := adminKeys.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: timed.GetApiKey().GetPrefix(), At: timestamppb.New(until)}); err != nil {
		t.Fatalf("RevokeAPIKey at a future time: %v", err)
	}
	if err := report(timed.GetKey()); err != nil {
		t.Errorf("a key revoked at a future time stopped working at once: %v", err)
	}
	for _, k := range listKeys(&apikeysv1.ListAPIKeysRequest{NamePrefix: strPtr("timed/")}) {
		if d := k.GetExpiresAt().AsTime().Sub(until); d < -time.Second || d > time.Second || k.GetRevokedAt() != nil {
			t.Errorf("timed key = %v, want expires_at %v and not revoked", k, until)
		}
	}

	// --- Revocation ---
	if _, err := adminKeys.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: proxy.GetApiKey().GetPrefix()}); err != nil {
		t.Fatalf("RevokeAPIKey: %v", err)
	}
	if _, err := adminKeys.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: proxy.GetApiKey().GetPrefix()}); err != nil {
		t.Errorf("second RevokeAPIKey (idempotent): %v", err)
	}
	if _, err := adminKeys.RevokeAPIKey(ctx, &apikeysv1.RevokeAPIKeyRequest{Prefix: "nosuchpx"}); code(err) != connect.CodeNotFound {
		t.Errorf("RevokeAPIKey of an unknown prefix = %v, want not_found", err)
	}
	if err := report(proxy.GetKey()); code(err) != connect.CodeUnauthenticated {
		t.Errorf("revoked key ReportLoad = %v, want unauthenticated", err)
	}
	if _, err := keysAs(proxy.GetKey()).ListAPIKeys(ctx, &apikeysv1.ListAPIKeysRequest{}); code(err) != connect.CodeUnauthenticated {
		t.Errorf("revoked key ListAPIKeys = %v, want unauthenticated", err)
	}
	if err := report(admin.Key); err != nil {
		t.Errorf("admin key broken by revoking another: %v", err)
	}
	if got := prefixesOf(listKeys(&apikeysv1.ListAPIKeysRequest{NamePrefix: &np})); !slices.Equal(got, wantPrefixes(routing, dataplane)) {
		t.Errorf("list after revoke = %v, want %v", got, wantPrefixes(routing, dataplane))
	}
	include := true
	revoked := listKeys(&apikeysv1.ListAPIKeysRequest{NamePrefix: &np, IncludeRevoked: &include})
	if got := prefixesOf(revoked); !slices.Equal(got, wantPrefixes(proxy, routing, dataplane)) {
		t.Errorf("list include_revoked = %v", got)
	}
	for _, k := range revoked {
		if (k.GetPrefix() == proxy.GetApiKey().GetPrefix()) != (k.GetRevokedAt() != nil) {
			t.Errorf("revoked_at wrong on %v", k)
		}
	}
}

func strPtr(s string) *string { return &s }
