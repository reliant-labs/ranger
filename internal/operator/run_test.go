package operator

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/operator/v1alpha1"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

func goodOptions() Options {
	return Options{
		RangerURL:      "http://ranger:8080",
		APIKey:         "k",
		LeaderElect:    true,
		LeaseName:      "ranger-operator",
		LeaseNamespace: "ranger-system",
		Identity:       "pod-1",
		ResyncInterval: 30 * time.Second,
		Workers:        4,
		Instance:       "default",
	}
}

func TestOptionsValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Options)
		wantErr string // substring; "" is valid
		watch   []string
	}{
		{"defaults watch the lease namespace", func(*Options) {}, "", []string{"ranger-system"}},
		{"explicit namespaces", func(o *Options) { o.Namespaces = " a, b ,a" }, "", []string{"a", "b"}},
		{"all namespaces", func(o *Options) { o.Namespaces = "*" }, "", []string{""}},
		{"no leader election needs no identity or lease name", func(o *Options) { o.LeaderElect, o.Identity, o.LeaseName = false, "", "" }, "", []string{"ranger-system"}},
		{"no lease namespace is fine with explicit namespaces and no election", func(o *Options) {
			o.LeaderElect, o.LeaseNamespace, o.Namespaces = false, "", "a"
		}, "", []string{"a"}},

		{"bad ranger url", func(o *Options) { o.RangerURL = "ranger:8080" }, "--ranger", nil},
		{"empty ranger url", func(o *Options) { o.RangerURL = "" }, "--ranger", nil},
		{"no api key", func(o *Options) { o.APIKey = "" }, "RANGER_API_KEY", nil},
		{"bad advertise url", func(o *Options) { o.AdvertiseURL = "nope" }, "--advertise-url", nil},
		{"resync too short", func(o *Options) { o.ResyncInterval = 4 * time.Second }, "--resync-interval", nil},
		{"no workers", func(o *Options) { o.Workers = 0 }, "--workers", nil},
		{"too many workers", func(o *Options) { o.Workers = 65 }, "--workers", nil},
		{"election without identity", func(o *Options) { o.Identity = "" }, "--identity", nil},
		{"election without lease namespace", func(o *Options) { o.LeaseNamespace = "" }, "--lease-namespace", nil},
		{"no namespaces and no lease namespace", func(o *Options) { o.LeaderElect, o.LeaseNamespace = false, "" }, "--lease-namespace", nil},
		{"star mixed with names", func(o *Options) { o.Namespaces = "*,a" }, "cannot be combined", nil},
		{"invalid namespace name", func(o *Options) { o.Namespaces = "Bad_Name" }, "not a namespace name", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := goodOptions()
			tt.mutate(&o)
			r, err := o.validate()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want one mentioning %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(r.watch, tt.watch) {
				t.Fatalf("watch = %q, want %q", r.watch, tt.watch)
			}
		})
	}
}

func TestAdminHandler(t *testing.T) {
	ready := false
	h := AdminHandler(func() (bool, string) { return ready, "caches not synced" }, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "metrics")
	}))
	get := func(path string) (int, string) {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		return rr.Code, rr.Body.String()
	}
	if code, _ := get("/healthz"); code != http.StatusOK {
		t.Errorf("/healthz = %d, want 200 even when not ready", code)
	}
	if code, body := get("/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "caches not synced") {
		t.Errorf("/readyz not ready = %d %q", code, body)
	}
	ready = true
	if code, _ := get("/readyz"); code != http.StatusOK {
		t.Errorf("/readyz ready = %d", code)
	}
	if code, body := get("/metrics"); code != http.StatusOK || body != "metrics" {
		t.Errorf("/metrics = %d %q", code, body)
	}
	if code, _ := get("/debug/pprof/"); code != http.StatusNotFound {
		t.Errorf("/debug/pprof/ = %d, want 404: the admin port is reachable on the pod IP", code)
	}

	noMetrics := AdminHandler(nil, nil)
	rr := httptest.NewRecorder()
	noMetrics.ServeHTTP(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusNotFound {
		t.Errorf("/metrics without a handler = %d, want 404", rr.Code)
	}
	rr = httptest.NewRecorder()
	noMetrics.ServeHTTP(rr, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	if rr.Code != http.StatusOK {
		t.Errorf("/readyz without a ReadyFunc = %d, want 200", rr.Code)
	}
}

// TestRunServesAdminAndStopsOnCancel runs the whole operator over a fake
// Kubernetes API: with leader election on it takes the Lease, reports ready
// once the caches sync, and on shutdown releases the Lease.
func TestRunServesAdminAndStopsOnCancel(t *testing.T) {
	fake := newFakeDynamic()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	o := goodOptions()
	o.Client = fake
	o.AdminListener = l
	o.LeaseNamespace = testLeaseNS
	o.LeaseName = testLeaseName
	o.Identity = "me"

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, o) }()

	base := "http://" + l.Addr().String()
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := httpGet(t.Context(), base+"/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && leaseHolder(fake) == "me" {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("never ready and leading (last err %v)", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	resp, err := httpGet(t.Context(), base+"/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz = %v, %v", resp, err)
	}
	_ = resp.Body.Close()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil on a requested shutdown", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return")
	}
	if got := holderOf(t, fake); got != "" {
		t.Fatalf("holder after shutdown = %q, want the Lease released", got)
	}
}

func TestRunRejectsBadOptionsBeforeTouchingKubernetes(t *testing.T) {
	o := goodOptions()
	o.RangerURL = "nope"
	o.Client = newFakeDynamic()
	if err := Run(t.Context(), o); err == nil || !strings.Contains(err.Error(), "--ranger") {
		t.Fatalf("Run = %v", err)
	}
}

// leaseHolder is holderOf for a poll: a Lease that does not exist yet has no holder.
func leaseHolder(c *dynamicfake.FakeDynamicClient) string {
	u, err := c.Resource(leaseGVR).Namespace(testLeaseNS).Get(context.Background(), testLeaseName, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	h, _, _ := unstructured.NestedString(u.Object, "spec", "holderIdentity")
	return h
}

func httpGet(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return http.DefaultClient.Do(req)
}

func TestValidateInstance(t *testing.T) {
	for _, tt := range []struct {
		in      string
		wantErr bool
	}{
		{"default", false},
		{"team-a", false},
		{"a", false},
		{strings.Repeat("a", MaxInstanceLength), false},
		{strings.Repeat("a", MaxInstanceLength+1), true},
		{"", true},
		{"Upper", true},
		{"under_score", true},
		{"-lead", true},
		{"trail-", true},
		{"dot.ted", true},
	} {
		if err := ValidateInstance(tt.in); (err != nil) != tt.wantErr {
			t.Errorf("ValidateInstance(%q) = %v, wantErr %v", tt.in, err, tt.wantErr)
		}
	}
}

func TestOptionsValidateInstance(t *testing.T) {
	o := goodOptions()
	o.Instance = ""
	r, err := o.validate()
	if err != nil || r.Instance != "default" {
		t.Fatalf("empty instance = %q, %v; want it to default", r.Instance, err)
	}
	o.Instance = "Bad_Instance"
	if _, err := o.validate(); err == nil || !strings.Contains(err.Error(), "--instance") {
		t.Fatalf("err = %v, want one mentioning --instance", err)
	}
	o.Instance = strings.Repeat("a", MaxInstanceLength+1)
	if _, err := o.validate(); err == nil || !strings.Contains(err.Error(), "--instance") {
		t.Fatalf("err = %v, want one mentioning --instance", err)
	}
}

func TestParsePolicy(t *testing.T) {
	tests := []struct {
		name        string
		sources     string
		maxReplicas int32
		rebal, ttl  time.Duration
		want        v1alpha1.Policy
		wantErr     string
	}{
		{"defaults", "rangelet,router,none", 4, 10 * time.Second, 5 * time.Second,
			v1alpha1.Policy{LoadSources: []string{"rangelet", "router", "none"}, MaxReplicas: 4, MinRebalanceInterval: 10 * time.Second, MinTaskTTL: 5 * time.Second}, ""},
		{"spaces and duplicates", " rangelet , prometheus,rangelet ", 1, 0, 0,
			v1alpha1.Policy{LoadSources: []string{"rangelet", "prometheus"}, MaxReplicas: 1}, ""},
		{"empty source name", "rangelet,,router", 4, 0, 0, v1alpha1.Policy{}, "--policy-load-sources"},
		{"no sources", "", 4, 0, 0, v1alpha1.Policy{}, "--policy-load-sources"},
		{"only blanks", " , ", 4, 0, 0, v1alpha1.Policy{}, "--policy-load-sources"},
		{"zero max replicas", "none", 0, 0, 0, v1alpha1.Policy{}, "--policy-max-replicas"},
		{"negative max replicas", "none", -1, 0, 0, v1alpha1.Policy{}, "--policy-max-replicas"},
		{"too many replicas", "none", 256, 0, 0, v1alpha1.Policy{}, "--policy-max-replicas"},
		{"negative rebalance", "none", 4, -time.Second, 0, v1alpha1.Policy{}, "--policy-min-rebalance-interval"},
		{"negative ttl", "none", 4, 0, -time.Second, v1alpha1.Policy{}, "--policy-min-task-ttl"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParsePolicy(tt.sources, tt.maxReplicas, tt.rebal, tt.ttl)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want one mentioning %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("policy = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestRangerClientsRefuseRedirects is L5: a Ranger URL (or a proxy in front of
// it) that answers 307 must not make the operator re-send its admin key to
// wherever the Location points. The first version used the default client,
// which follows a 307/308 and copies custom headers, X-API-Key included.
func TestRangerClientsRefuseRedirects(t *testing.T) {
	var gotKey atomic.Value
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		gotKey.Store(r.Header.Get(rangerclient.APIKeyHeader))
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()

	for name, hc := range map[string]*http.Client{"default client": nil, "caller-supplied client": {Timeout: 5 * time.Second}} {
		t.Run(name, func(t *testing.T) {
			hits.Store(0)
			o := goodOptions()
			o.RangerURL = redirector.URL
			o.APIKey = "secret-admin-key"
			o.HTTPClient = hc
			r, err := o.validate()
			if err != nil {
				t.Fatal(err)
			}
			jobs, _ := rangerClients(r)
			_, err = jobs.GetJobStatus(t.Context(), &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Namespace: "shop", Name: "cart"}})
			if err == nil {
				t.Fatal("a redirected call must fail")
			}
			if n := hits.Load(); n != 0 {
				t.Fatalf("the redirect target received %d request(s) (X-API-Key %q): the operator followed the redirect", n, gotKey.Load())
			}
		})
	}
}
