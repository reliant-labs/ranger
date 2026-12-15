package operator

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	dynamicfake "k8s.io/client-go/dynamic/fake"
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
