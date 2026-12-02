package app_test

// Kubernetes membership end to end, in process: a control-plane replica
// configured with ranger.kubernetes_namespaces and a kubeconfig that points
// at a fake Kubernetes API server (LIST and WATCH of EndpointSlices, as the
// real one serves them), real Postgres, and the real API. Pods become tasks
// with no Rangelet anywhere; a terminating pod drains and a deleted one
// leaves in well under the job's task_ttl; a new pod joins.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/reliant-labs/forge/pkg/testkit"

	jobsv1 "github.com/reliant-labs/ranger/gen/services/jobs/v1"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/store"
)

// fakeKubeAPI serves the EndpointSlices of namespace "shop" over the
// Kubernetes REST protocol: a LIST, and a WATCH that streams later changes.
type fakeKubeAPI struct {
	mu       sync.Mutex
	rv       int
	slices   map[string]*discoveryv1.EndpointSlice
	watchers map[chan metav1.WatchEvent]struct{}
}

func newFakeKubeAPI(t *testing.T) (*fakeKubeAPI, string) {
	t.Helper()
	f := &fakeKubeAPI{slices: map[string]*discoveryv1.EndpointSlice{}, watchers: map[chan metav1.WatchEvent]struct{}{}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	cfg := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters: [{name: fake, cluster: {server: %q}}]
users: [{name: ranger, user: {token: test}}]
contexts: [{name: fake, context: {cluster: fake, user: ranger}}]
current-context: fake
`, srv.URL)
	if err := os.WriteFile(kubeconfig, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return f, kubeconfig
}

func (f *fakeKubeAPI) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/apis/discovery.k8s.io/v1/namespaces/shop/endpointslices" {
		http.NotFound(w, r)
		return
	}
	// Equality requirements only (k=v,k=v), which is all the source sends.
	selector := strings.Split(r.URL.Query().Get("labelSelector"), ",")
	matches := func(s *discoveryv1.EndpointSlice) bool {
		for _, req := range selector {
			k, v, _ := strings.Cut(req, "=")
			if s.Labels[k] != v {
				return false
			}
		}
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Query().Get("watch") == "true" || r.URL.Query().Get("watch") == "1" {
		ch := make(chan metav1.WatchEvent, 64)
		f.mu.Lock()
		f.watchers[ch] = struct{}{}
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			delete(f.watchers, ch)
			f.mu.Unlock()
		}()
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		enc := json.NewEncoder(w)
		for {
			select {
			case <-r.Context().Done():
				return
			case ev := <-ch:
				var s discoveryv1.EndpointSlice
				if err := json.Unmarshal(ev.Object.Raw, &s); err != nil || !matches(&s) {
					continue
				}
				if err := enc.Encode(ev); err != nil {
					return
				}
				w.(http.Flusher).Flush()
			}
		}
	}
	f.mu.Lock()
	list := discoveryv1.EndpointSliceList{
		TypeMeta: metav1.TypeMeta{APIVersion: "discovery.k8s.io/v1", Kind: "EndpointSliceList"},
		ListMeta: metav1.ListMeta{ResourceVersion: strconv.Itoa(f.rv)},
	}
	for _, s := range f.slices {
		if matches(s) {
			list.Items = append(list.Items, *s)
		}
	}
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(&list)
}

// set stores the Service's one slice and streams the change to watchers.
func (f *fakeKubeAPI) set(t *testing.T, service string, eps ...discoveryv1.Endpoint) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rv++
	name := service + "-slice"
	evType := "MODIFIED"
	if _, ok := f.slices[name]; !ok {
		evType = "ADDED"
	}
	s := &discoveryv1.EndpointSlice{
		TypeMeta: metav1.TypeMeta{APIVersion: "discovery.k8s.io/v1", Kind: "EndpointSlice"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "shop", ResourceVersion: strconv.Itoa(f.rv),
			Labels: map[string]string{discoveryv1.LabelServiceName: service, discoveryv1.LabelManagedBy: "endpointslice-controller.k8s.io"}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Name: ptrTo("http"), Port: ptrTo(int32(8000))}},
		Endpoints:   eps,
	}
	f.slices[name] = s
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	for ch := range f.watchers {
		ch <- metav1.WatchEvent{Type: evType, Object: runtime.RawExtension{Raw: raw}}
	}
}

func ptrTo[T any](v T) *T { return &v }

// podEndpoint is pod name's endpoint; terminating pods still serve.
func podEndpoint(name, ip string, terminating bool) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses: []string{ip},
		Conditions: discoveryv1.EndpointConditions{
			Ready: ptrTo(!terminating), Serving: ptrTo(true), Terminating: ptrTo(terminating),
		},
		TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: "shop", Name: name, UID: types.UID("uid-" + name)},
		Zone:      ptrTo("zone-a"),
	}
}

func TestKubernetesMembershipEndToEnd(t *testing.T) {
	testkit.Slow(t, "boots Postgres, a control-plane replica and a fake Kubernetes API, and drives pod churn")
	ctx := t.Context()
	api, kubeconfig := newFakeKubeAPI(t)
	api.set(t, "web",
		podEndpoint("web-0", "10.1.0.10", false),
		podEndpoint("web-1", "10.1.0.11", false),
		podEndpoint("web-2", "10.1.0.12", false))

	dsn, st := migratedDSN(t)
	rep := startReplica(t, dsn, "replica-k8s", func(c *config.Config) {
		c.GetRanger().KubernetesNamespaces = "shop"
		c.GetRanger().Kubeconfig = kubeconfig
	})
	admin, err := st.CreateAPIKey(ctx, store.CreateAPIKeyInput{Name: "admin", Role: store.RoleAdmin})
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := clients(rep.url, admin.Key)

	spec := func(namespace string) *jobsv1.JobSpec {
		params, err := structpb.NewStruct(map[string]any{"namespace": namespace, "service": "web", "port": "http"})
		if err != nil {
			t.Fatal(err)
		}
		// A long task_ttl: every removal below must beat it by far.
		return &jobsv1.JobSpec{MembershipSource: "kubernetes", MembershipSourceParams: params, LoadSource: "router",
			TaskTtl: durationpb.New(time.Minute)}
	}
	if _, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "elsewhere", Spec: spec("kube-system")}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("CreateJob outside the allowlist = %v, want invalid_argument", err)
	}
	leased := spec("shop")
	leased.Consistency = sharedv1.ConsistencyMode_CONSISTENCY_MODE_LEASED
	if _, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "leased", Spec: leased}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("CreateJob kubernetes+LEASED = %v, want invalid_argument", err)
	}
	if _, err := jobs.CreateJob(ctx, &jobsv1.CreateJobRequest{Name: "web", Spec: spec("shop")}); err != nil {
		t.Fatal(err)
	}

	status := func() *jobsv1.GetJobStatusResponse {
		s, err := jobs.GetJobStatus(ctx, &jobsv1.GetJobStatusRequest{Job: &sharedv1.JobRef{Name: "web"}})
		if err != nil {
			return nil
		}
		return s
	}
	byID := func(s *jobsv1.GetJobStatusResponse) map[string]*jobsv1.TaskStatus {
		out := map[string]*jobsv1.TaskStatus{}
		for _, ts := range s.GetTasks() {
			out[ts.GetTaskId()] = ts
		}
		return out
	}
	eventually(t, "every pod a live task with ranges", func() bool {
		s := status()
		tasks := byID(s)
		if s.GetGeneration() == 0 || len(tasks) != 3 {
			return false
		}
		for _, ts := range tasks {
			if !ts.GetLive() || ts.GetRangeCount() == 0 {
				return false
			}
		}
		return tasks["web-0"].GetAddress() == "10.1.0.10:8000" && tasks["web-0"].GetZone() == "zone-a"
	})

	// kubectl delete pod web-1: terminating first (its ranges move while it
	// serves), then gone. Both well inside the minute-long task_ttl.
	start := time.Now()
	api.set(t, "web",
		podEndpoint("web-0", "10.1.0.10", false),
		podEndpoint("web-1", "10.1.0.11", true),
		podEndpoint("web-2", "10.1.0.12", false))
	eventually(t, "the terminating pod drained", func() bool {
		ts := byID(status())["web-1"]
		return ts != nil && ts.GetDraining() && ts.GetRangeCount() == 0
	})
	api.set(t, "web", podEndpoint("web-0", "10.1.0.10", false), podEndpoint("web-2", "10.1.0.12", false))
	eventually(t, "the deleted pod gone", func() bool {
		tasks := byID(status())
		return len(tasks) == 2 && tasks["web-1"] == nil
	})
	if took := time.Since(start); took > 15*time.Second {
		t.Fatalf("eviction took %s", took)
	}

	// Scale up: a new pod joins and is given ranges.
	api.set(t, "web",
		podEndpoint("web-0", "10.1.0.10", false),
		podEndpoint("web-2", "10.1.0.12", false),
		podEndpoint("web-3", "10.1.0.13", false))
	eventually(t, "the new pod a task with ranges", func() bool {
		ts := byID(status())["web-3"]
		return ts != nil && ts.GetLive() && ts.GetRangeCount() > 0
	})
}
