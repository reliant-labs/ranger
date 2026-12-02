package k8s

import (
	"reflect"
	"sort"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/store"
)

func ptr[T any](v T) *T { return &v }

// ep is an endpoint of pod name (uid uid) at addr with the given conditions
// (nil leaves a condition unset).
func ep(name, uid, addr string, ready, serving, terminating *bool) discoveryv1.Endpoint {
	e := discoveryv1.Endpoint{
		Addresses:  []string{addr},
		Conditions: discoveryv1.EndpointConditions{Ready: ready, Serving: serving, Terminating: terminating},
	}
	if name != "" {
		e.TargetRef = &corev1.ObjectReference{Kind: "Pod", Name: name, UID: types.UID(uid), Namespace: "shop"}
	}
	return e
}

func slice(name string, family discoveryv1.AddressType, ports []discoveryv1.EndpointPort, eps ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "shop",
			Labels: map[string]string{discoveryv1.LabelServiceName: "cart", discoveryv1.LabelManagedBy: membership.DefaultManagedBy},
		},
		AddressType: family,
		Ports:       ports,
		Endpoints:   eps,
	}
}

func port(name string, n int32) discoveryv1.EndpointPort {
	return discoveryv1.EndpointPort{Name: ptr(name), Port: ptr(n)}
}

var (
	yes = ptr(true)
	no  = ptr(false)
)

func TestDeriveConditions(t *testing.T) {
	p := membership.KubernetesParams{Namespace: "shop", Service: "cart", Port: "http", AddressType: membership.AddressIPv4}
	s := slice("cart-a", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("metrics", 9090), port("http", 8000)},
		ep("ready", "u1", "10.0.0.1", yes, yes, no),
		ep("unset", "u2", "10.0.0.2", nil, nil, nil), // all unset: ready
		ep("starting", "u3", "10.0.0.3", no, no, no),
		ep("draining", "u4", "10.0.0.4", no, yes, yes), // terminating, still serving
		ep("stopped", "u5", "10.0.0.5", no, no, yes),
		ep("terminating-unset-serving", "u6", "10.0.0.6", yes, nil, yes), // serving defaults to ready
		ep("", "", "10.0.0.7", yes, yes, no),                             // no pod
	)
	s.Endpoints[0].Zone = ptr("us-east-1a")
	got, skipped := Derive([]*discoveryv1.EndpointSlice{s}, p)
	want := []store.Member{
		{TaskID: "draining", Incarnation: "u4", Address: "10.0.0.4:8000", State: store.TaskStateDraining},
		{TaskID: "ready", Incarnation: "u1", Address: "10.0.0.1:8000", Zone: "us-east-1a", State: store.TaskStateActive},
		{TaskID: "terminating-unset-serving", Incarnation: "u6", Address: "10.0.0.6:8000", State: store.TaskStateDraining},
		{TaskID: "unset", Incarnation: "u2", Address: "10.0.0.2:8000", State: store.TaskStateActive},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("members:\n got %+v\nwant %+v", got, want)
	}
	if skipped != (membership.Skipped{NoPod: 1, NotServing: 2}) {
		t.Fatalf("skipped = %+v", skipped)
	}
}

func TestDerivePorts(t *testing.T) {
	one := slice("one", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{{Port: ptr(int32(8000))}}, ep("a", "u", "10.0.0.1", yes, yes, no))
	two := slice("two", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("http", 8000), port("grpc", 9000)}, ep("b", "u", "10.0.0.2", yes, yes, no))
	allPorts := slice("all", discoveryv1.AddressTypeIPv4, nil, ep("c", "u", "10.0.0.3", yes, yes, no))
	base := membership.KubernetesParams{Namespace: "shop", Service: "cart", AddressType: membership.AddressIPv4}

	// No port named: only the single-port slice yields an address.
	got, skipped := Derive([]*discoveryv1.EndpointSlice{one, two, allPorts}, base)
	if len(got) != 1 || got[0].Address != "10.0.0.1:8000" || skipped.NoPort != 2 {
		t.Fatalf("unnamed: %+v %+v", got, skipped)
	}
	// Port named: the slice with that name.
	named := base
	named.Port = "grpc"
	got, skipped = Derive([]*discoveryv1.EndpointSlice{one, two, allPorts}, named)
	if len(got) != 1 || got[0].Address != "10.0.0.2:9000" || skipped.NoPort != 2 {
		t.Fatalf("named: %+v %+v", got, skipped)
	}
}

func TestDeriveAddressFamily(t *testing.T) {
	ports := []discoveryv1.EndpointPort{port("http", 8000)}
	v4 := slice("v4", discoveryv1.AddressTypeIPv4, ports, ep("a", "u", "10.0.0.1", yes, yes, no))
	v6 := slice("v6", discoveryv1.AddressTypeIPv6, ports, ep("a", "u", "fd00::1", yes, yes, no))
	p := membership.KubernetesParams{Namespace: "shop", Service: "cart", Port: "http", AddressType: membership.AddressIPv6}
	got, _ := Derive([]*discoveryv1.EndpointSlice{v4, v6}, p)
	if len(got) != 1 || got[0].Address != "[fd00::1]:8000" {
		t.Fatalf("IPv6: %+v", got)
	}
	p.AddressType = membership.AddressIPv4
	got, _ = Derive([]*discoveryv1.EndpointSlice{v4, v6}, p)
	if len(got) != 1 || got[0].Address != "10.0.0.1:8000" {
		t.Fatalf("IPv4: %+v", got)
	}
}

func TestDeriveDuplicatePodAcrossSlices(t *testing.T) {
	ports := []discoveryv1.EndpointPort{port("http", 8000)}
	p := membership.KubernetesParams{Namespace: "shop", Service: "cart", Port: "http", AddressType: membership.AddressIPv4}
	draining := slice("s1", discoveryv1.AddressTypeIPv4, ports, ep("a", "u", "10.0.0.9", no, yes, yes))
	active := slice("s2", discoveryv1.AddressTypeIPv4, ports, ep("a", "u", "10.0.0.5", yes, yes, no))
	for _, order := range [][]*discoveryv1.EndpointSlice{{draining, active}, {active, draining}} {
		got, _ := Derive(order, p)
		if len(got) != 1 || got[0].State != store.TaskStateActive || got[0].Address != "10.0.0.5:8000" {
			t.Fatalf("got %+v", got)
		}
	}
}

func TestDeriveRecreatedPodIsNewIncarnation(t *testing.T) {
	ports := []discoveryv1.EndpointPort{port("http", 8000)}
	p := membership.KubernetesParams{Namespace: "shop", Service: "cart", Port: "http", AddressType: membership.AddressIPv4}
	before, _ := Derive([]*discoveryv1.EndpointSlice{slice("s", discoveryv1.AddressTypeIPv4, ports, ep("db-0", "uid-1", "10.0.0.1", yes, yes, no))}, p)
	after, _ := Derive([]*discoveryv1.EndpointSlice{slice("s", discoveryv1.AddressTypeIPv4, ports, ep("db-0", "uid-2", "10.0.0.1", yes, yes, no))}, p)
	if before[0].TaskID != after[0].TaskID || before[0].Incarnation == after[0].Incarnation {
		t.Fatalf("before %+v after %+v: want the same task id under a new incarnation", before, after)
	}
}

// TestDerivePublishNotReadyAddresses: on a Service with
// publishNotReadyAddresses the controller reports every endpoint ready=true,
// and only serving follows the pod's Ready condition. A pod that is not
// serving must not be a member.
func TestDerivePublishNotReadyAddresses(t *testing.T) {
	p := membership.KubernetesParams{Namespace: "shop", Service: "cart", Port: "http", AddressType: membership.AddressIPv4}
	s := slice("cart-a", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("http", 8000)},
		ep("serving", "u1", "10.0.0.1", yes, yes, no),
		ep("starting", "u2", "10.0.0.2", yes, no, no),       // published, not yet Ready
		ep("draining", "u3", "10.0.0.3", yes, yes, yes),     // terminating, still Ready
		ep("stopping", "u4", "10.0.0.4", yes, no, yes),      // terminating, no longer Ready
		ep("serving-unset", "u5", "10.0.0.5", yes, nil, no), // serving unset defers to ready
	)
	got, skipped := Derive([]*discoveryv1.EndpointSlice{s}, p)
	want := []store.Member{
		{TaskID: "draining", Incarnation: "u3", Address: "10.0.0.3:8000", State: store.TaskStateDraining},
		{TaskID: "serving", Incarnation: "u1", Address: "10.0.0.1:8000", State: store.TaskStateActive},
		{TaskID: "serving-unset", Incarnation: "u5", Address: "10.0.0.5:8000", State: store.TaskStateActive},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("members:\n got %+v\nwant %+v", got, want)
	}
	if skipped.NotServing != 2 {
		t.Fatalf("skipped = %+v, want the starting and the stopping pod not serving", skipped)
	}
}

func TestTerminating(t *testing.T) {
	s := slice("cart-a", discoveryv1.AddressTypeIPv4, []discoveryv1.EndpointPort{port("http", 8000)},
		ep("ready", "u1", "10.0.0.1", yes, yes, no),
		ep("draining", "u2", "10.0.0.2", no, yes, yes),
		ep("stopping", "u3", "10.0.0.3", no, no, yes),
		ep("", "", "10.0.0.4", no, no, yes), // no pod: no task to speak of
	)
	v6 := slice("cart-b", discoveryv1.AddressTypeIPv6, nil, ep("other-family", "u5", "fd00::5", no, no, yes))
	got := Terminating([]*discoveryv1.EndpointSlice{s, v6})
	sort.Strings(got)
	if want := []string{"draining", "other-family", "stopping"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Terminating = %v, want %v (any family or port: the pod is shutting down)", got, want)
	}
}
