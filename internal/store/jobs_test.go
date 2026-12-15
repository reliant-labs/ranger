package store_test

import (
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/svcerr"

	"github.com/reliant-labs/ranger/internal/store"
)

func TestResolveJob(t *testing.T) {
	h := newHarness(t)
	spec := `{"balancer":"uniform","minReplicas":2,"rebalanceInterval":"30s","someFutureField":true}`
	emptyNS := h.seedJob(t, "", "kv", spec)
	teamNS := h.seedJob(t, "team-a", "kv", "")

	tests := []struct {
		name, ns, job string
		wantID        string
		wantNS        string
		wantErr       error
	}{
		{"empty namespace is default", "", "kv", emptyNS, "default", nil},
		{"explicit default is the same job", "default", "kv", emptyNS, "default", nil},
		{"other namespace is separate", "team-a", "kv", teamNS, "team-a", nil},
		{"unknown name", "", "nope", "", "", store.ErrNotFound},
		{"unknown namespace", "team-z", "kv", "", "", store.ErrNotFound},
		{"missing name", "", "", "", "", store.ErrInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			j, err := h.st.ResolveJob(h.ctx, tt.ns, tt.job)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if j.ID != tt.wantID || j.Namespace != tt.wantNS || j.Name != "kv" {
				t.Errorf("got %s %s/%s", j.ID, j.Namespace, j.Name)
			}
		})
	}

	j, err := h.st.GetJob(h.ctx, emptyNS)
	if err != nil {
		t.Fatal(err)
	}
	if j.Spec.GetBalancer() != "uniform" || j.Spec.GetMinReplicas() != 2 || j.Spec.GetRebalanceInterval().AsDuration() != 30*time.Second {
		t.Errorf("spec decoded wrong (unknown fields must be ignored): %v", j.Spec)
	}
	if _, err := h.st.GetJob(h.ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("GetJob(missing) err = %v, want ErrNotFound", err)
	}

	jobs, err := h.st.ListJobs(h.ctx)
	if err != nil || len(jobs) != 2 {
		t.Fatalf("ListJobs = %d jobs, %v; want 2", len(jobs), err)
	}
	if jobs[0].Namespace != "default" || jobs[1].Namespace != "team-a" {
		t.Errorf("ListJobs order/normalization: %s, %s", jobs[0].Namespace, jobs[1].Namespace)
	}
}

func TestErrorsMapToSvcerr(t *testing.T) {
	for _, tt := range []struct {
		err, kind error
	}{
		{store.ErrNotFound, svcerr.ErrNotFound},
		{store.ErrFenced, svcerr.ErrFailedPrecondition},
		{store.ErrConflict, svcerr.ErrAborted},
		{store.ErrInvalid, svcerr.ErrInvalidArgument},
		{store.ErrInvalidAPIKey, svcerr.ErrUnauthenticated},
	} {
		if !errors.Is(tt.err, tt.kind) {
			t.Errorf("%v does not wrap %v", tt.err, tt.kind)
		}
	}
}

func TestParseJobRef(t *testing.T) {
	for _, tt := range []struct {
		in, ns, name string
		bad          bool
	}{
		{"kv", "default", "kv", false},
		{"prod/kv", "prod", "kv", false},
		{"/kv", "default", "kv", false},
		{"", "", "", true},
		{"prod/", "", "", true},
		{"a/b/c", "", "", true},
	} {
		ns, name, err := store.ParseJobRef(tt.in)
		if (err != nil) != tt.bad || ns != tt.ns || name != tt.name {
			t.Errorf("ParseJobRef(%q) = %q, %q, %v", tt.in, ns, name, err)
		}
	}
}

// TestJobLabelsAreRead: every job read carries the job's labels, since
// GetJobStatus (through ResolveJob) is how the Kubernetes operator learns
// which RangerJob owns a job (docs/design/operator.md, Decision 3).
func TestJobLabelsAreRead(t *testing.T) {
	h := newHarness(t)
	id := h.seedJob(t, "shop", "cart", "")
	bare := h.seedJob(t, "shop", "bare", "")
	h.exec(t, `UPDATE jobs SET labels = '{"ranger.reliantlabs.io/owner-uid":"u-1","team":"cart"}' WHERE id = $1`, id)

	want := map[string]string{"ranger.reliantlabs.io/owner-uid": "u-1", "team": "cart"}
	byName, err := h.st.ResolveJob(h.ctx, "shop", "cart")
	if err != nil || !maps.Equal(byName.Labels, want) {
		t.Fatalf("ResolveJob labels = %v, %v; want %v", byName.Labels, err, want)
	}
	byID, err := h.st.GetJob(h.ctx, id)
	if err != nil || !maps.Equal(byID.Labels, want) {
		t.Fatalf("GetJob labels = %v, %v; want %v", byID.Labels, err, want)
	}
	unlabelled, err := h.st.GetJob(h.ctx, bare)
	if err != nil || len(unlabelled.Labels) != 0 {
		t.Fatalf("unlabelled job: labels = %v, %v", unlabelled.Labels, err)
	}
}
