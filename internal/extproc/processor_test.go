package extproc

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// fakeRouter routes from a fixed assignment the way routing.Router does
// (with the rendezvous picker), and counts recorded load.
type fakeRouter struct {
	a    atomic.Pointer[keyspace.Assignment]
	mu   sync.Mutex
	load map[keyspace.Key]float64
}

func (f *fakeRouter) RouteKey(k keyspace.Key) (routing.Route, bool) {
	a := f.a.Load()
	if a == nil {
		return routing.Route{}, false
	}
	var reps []routing.Replica
	for _, r := range a.Lookup(k) {
		t := a.Tasks[r.Task]
		reps = append(reps, routing.Replica{TaskID: r.Task, Address: t.Address, Since: r.Since})
	}
	i := rendezvousPicker(k, reps)
	return routing.Route{Key: k, TaskID: reps[i].TaskID, Address: reps[i].Address, Replicas: reps, Generation: a.Generation}, true
}

func (f *fakeRouter) RecordLoadKey(k keyspace.Key, cost float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.load == nil {
		f.load = map[keyspace.Key]float64{}
	}
	f.load[k] += cost
}

// twoRanges is an assignment of two halves: [0, 2^62) served by a (and b as
// a second replica), [2^62, 2^63) by c.
func twoRanges(addrs map[string]string) *keyspace.Assignment {
	a := &keyspace.Assignment{
		Generation: 7,
		Tasks:      map[keyspace.TaskID]keyspace.Task{},
		Ranges: []keyspace.RangeAssignment{
			{Start: 0, Replicas: []keyspace.Replica{{Task: "a"}, {Task: "b"}}},
			{Start: keyspace.Size / 2, Replicas: []keyspace.Replica{{Task: "c"}}},
		},
	}
	for id, addr := range addrs {
		a.Tasks[keyspace.TaskID(id)] = keyspace.Task{ID: keyspace.TaskID(id), Address: addr}
	}
	return a
}

// keyIn returns a key string whose hash falls in the lower (low) or upper
// half of the key space.
func keyIn(t *testing.T, low bool) string {
	t.Helper()
	for i := 0; ; i++ {
		k := "key-" + strings.Repeat("x", i%5) + string(rune('a'+i%26)) + string(rune('0'+i%10))
		if (uint64(keyspace.HashString(k)) < keyspace.Size/2) == low {
			return k
		}
	}
}

type procFixture struct {
	router *fakeRouter
	proc   *processor
	routes *File
}

func newProcFixture(t *testing.T, yaml string, a *keyspace.Assignment, resolve func(string) (string, bool)) *procFixture {
	t.Helper()
	f, err := ParseFile([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	fr := &fakeRouter{}
	if a != nil {
		fr.a.Store(a)
	}
	jobs := map[string]*job{}
	for _, jc := range f.Jobs {
		jobs[jc.Name] = &job{name: jc.Name, prehashed: jc.Prehashed, router: fr, load: fr}
	}
	var routes []*route
	for _, rc := range f.Routes {
		routes = append(routes, compileRoute(rc, jobs[rc.Job]))
	}
	if resolve == nil {
		resolve = func(addr string) (string, bool) { return addr, strings.HasPrefix(addr, "10.") }
	}
	return &procFixture{router: fr, proc: newProcessor(routes, resolve), routes: f}
}

const kvRoutes = `
jobs: [{name: kv}]
routes:
  - name: kv
    job: kv
    match: {path_prefix: /kv/}
    key: [{header: x-key}, {path_segment: 1}]
  - name: strict
    job: kv
    match: {path_prefix: /strict/}
    key: [{path_segment: 1}]
    on_missing_key: reject
    on_unroutable: reject
  - name: multi
    job: kv
    match: {path_prefix: /multi/}
    key: [{path_segment: 1}]
    max_endpoints: 3
`

var addrs = map[string]string{"a": "10.0.0.1:80", "b": "10.0.0.2:80", "c": "10.0.0.3:80"}

func subsetMD(members ...string) *corev3.Metadata {
	vals := make([]any, len(members))
	for i, m := range members {
		vals[i] = m
	}
	s, err := structpb.NewStruct(map[string]any{SubsetKey: vals})
	if err != nil {
		panic(err)
	}
	return &corev3.Metadata{FilterMetadata: map[string]*structpb.Struct{SubsetNamespace: s}}
}

func TestDecide(t *testing.T) {
	low, high := keyIn(t, true), keyIn(t, false)
	ownerLow := "10.0.0.1:80"
	if rendezvousPicker(keyspace.HashString(low), []routing.Replica{{TaskID: "a"}, {TaskID: "b"}}) == 1 {
		ownerLow = "10.0.0.2:80"
	}
	otherLow := map[string]string{"10.0.0.1:80": "10.0.0.2:80", "10.0.0.2:80": "10.0.0.1:80"}[ownerLow]

	cases := []struct {
		name    string
		route   string
		h       headers
		md      *corev3.Metadata
		addrs   map[string]string
		noAssn  bool
		outcome outcome
		reason  reason
		dest    string
	}{
		{name: "header key", h: hdrs(":path", "/kv/ignored", "x-key", high), outcome: outcomeRouted, dest: "10.0.0.3:80"},
		{name: "second source", h: hdrs(":path", "/kv/"+high), outcome: outcomeRouted, dest: "10.0.0.3:80"},
		{name: "replicated range keeps one owner", h: hdrs(":path", "/kv/"+low), outcome: outcomeRouted, dest: ownerLow},
		{name: "route by name", route: "multi", h: hdrs(":path", "/multi/"+low), outcome: outcomeRouted, dest: ownerLow + "," + otherLow},
		// A named route's match still applies: on a wildcard Envoy virtual
		// host, requests for other hosts are not the route's.
		{name: "named route whose match fails", route: "multi", h: hdrs(":path", "/whatever/"+low), outcome: outcomePassthrough, reason: reasonNoRoute},
		{name: "fallback list", h: hdrs(":path", "/multi/"+low), outcome: outcomeRouted, dest: ownerLow + "," + otherLow},
		{name: "fallback list of a single replica", h: hdrs(":path", "/multi/"+high), outcome: outcomeRouted, dest: "10.0.0.3:80"},
		{name: "no route", h: hdrs(":path", "/other"), outcome: outcomePassthrough, reason: reasonNoRoute},
		{name: "unknown route name", route: "nope", h: hdrs(":path", "/kv/x"), outcome: outcomePassthrough, reason: reasonUnknownRoute},
		{name: "missing key falls back", h: hdrs(":path", "/kv/"), outcome: outcomeFallback, reason: reasonMissingKey},
		{name: "missing key rejected", h: hdrs(":path", "/strict/"), outcome: outcomeRejected, reason: reasonMissingKey},
		{name: "no assignment falls back", noAssn: true, h: hdrs(":path", "/kv/"+high), outcome: outcomeFallback, reason: reasonNoAssignment},
		{name: "no assignment rejected", noAssn: true, h: hdrs(":path", "/strict/"+high), outcome: outcomeRejected, reason: reasonNoAssignment},
		{
			name: "unresolvable owner uses the other replica", h: hdrs(":path", "/kv/"+low),
			addrs:   map[string]string{"a": "bad-a:80", "b": "bad-b:80", "c": "10.0.0.3:80", ownerTask(ownerLow): "bad:80", otherTask(ownerLow): otherLow},
			outcome: outcomeRouted, dest: otherLow,
		},
		{
			name: "nothing resolvable falls back", h: hdrs(":path", "/kv/"+high),
			addrs:   map[string]string{"a": "10.0.0.1:80", "b": "10.0.0.2:80", "c": "bad:80"},
			outcome: outcomeFallback, reason: reasonUnresolvable,
		},
		{
			name: "nothing resolvable rejected", h: hdrs(":path", "/strict/"+high),
			addrs:   map[string]string{"a": "10.0.0.1:80", "b": "10.0.0.2:80", "c": "bad:80"},
			outcome: outcomeRejected, reason: reasonUnresolvable,
		},
		{name: "subset containing the owner", h: hdrs(":path", "/kv/"+high), md: subsetMD("10.0.0.3:80", "10.0.0.9:80"), outcome: outcomeRouted, dest: "10.0.0.3:80"},
		{name: "subset excluding the owner picks a replica in it", h: hdrs(":path", "/kv/"+low), md: subsetMD(otherLow), outcome: outcomeRouted, dest: otherLow},
		{name: "subset excluding every replica stays in the subset", h: hdrs(":path", "/kv/"+high), md: subsetMD("10.0.0.9:80"), outcome: outcomeRouted, reason: reasonSubset, dest: "10.0.0.9:80"},
		{name: "subset excluding every replica rejected", h: hdrs(":path", "/strict/"+high), md: subsetMD("10.0.0.9:80"), outcome: outcomeRejected, reason: reasonSubset},
		{name: "empty subset is always 503", h: hdrs(":path", "/kv/"+high), md: subsetMD(), outcome: outcomeRejected, reason: reasonEmptySubset},
		{name: "subset with no assignment stays in the subset", noAssn: true, h: hdrs(":path", "/kv/"+high), md: subsetMD("10.0.0.9:80"), outcome: outcomeRouted, reason: reasonNoAssignment, dest: "10.0.0.9:80"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ad := addrs
			if tc.addrs != nil {
				ad = tc.addrs
			}
			var a *keyspace.Assignment
			if !tc.noAssn {
				a = twoRanges(ad)
			}
			fx := newProcFixture(t, kvRoutes, a, nil)
			d := fx.proc.decide(tc.route, tc.h, tc.md, caller{}, false)
			if d.outcome != tc.outcome || d.reason != tc.reason || d.dest != tc.dest {
				t.Fatalf("decide = {outcome %d reason %s dest %q}, want {outcome %d reason %s dest %q}",
					d.outcome, d.reason, d.dest, tc.outcome, tc.reason, tc.dest)
			}
		})
	}
}

// ownerTask and otherTask name the tasks behind the replicated range's
// addresses in addrs.
func ownerTask(addr string) string {
	if addr == "10.0.0.1:80" {
		return "a"
	}
	return "b"
}

func otherTask(addr string) string {
	if addr == "10.0.0.1:80" {
		return "b"
	}
	return "a"
}

func TestDecidePrehashed(t *testing.T) {
	fx := newProcFixture(t, `
jobs: [{name: p, prehashed: true}]
routes: [{name: r, job: p, key: [{header: x-k}]}]`, twoRanges(addrs), nil)
	for _, tc := range []struct {
		v    string
		dest string
		out  outcome
	}{
		{"0x10", "", outcomeRouted},
		{"4611686018427387904", "10.0.0.3:80", outcomeRouted}, // 2^62: the upper range
		{"9223372036854775808", "", outcomeFallback},          // 2^63: outside the key space
		{"not-a-number", "", outcomeFallback},
	} {
		d := fx.proc.decide("", hdrs("x-k", tc.v), nil, caller{}, false)
		if d.outcome != tc.out || (tc.dest != "" && d.dest != tc.dest) {
			t.Errorf("%s: decide = %+v, want outcome %d dest %q", tc.v, d, tc.out, tc.dest)
		}
	}
}

func TestParsePrehashed(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want uint64
		ok   bool
	}{
		{"0", 0, true},
		{"42", 42, true},
		{"010", 10, true}, // decimal, never octal
		{"0x10", 16, true},
		{"0XfF", 255, true},
		{"9223372036854775807", 1<<63 - 1, true},
		{"9223372036854775808", 0, false}, // 2^63
		{"0x8000000000000000", 0, false},
		{"0b101", 0, false},
		{"0o17", 0, false},
		{"1_000", 0, false},
		{"0x", 0, false},
		{"-1", 0, false},
		{"+1", 0, false},
		{" 1", 0, false},
	} {
		got, ok := parsePrehashed([]byte(tc.in))
		if ok != tc.ok || (ok && uint64(got) != tc.want) {
			t.Errorf("parsePrehashed(%q) = %d, %v; want %d, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestDecideRecordsLoad(t *testing.T) {
	fx := newProcFixture(t, `
jobs: [{name: kv}]
routes:
  - {name: counted, job: kv, match: {path_prefix: /c/}, key: [{path_segment: 1}]}
  - {name: quiet, job: kv, match: {path_prefix: /q/}, key: [{path_segment: 1}], record_load: false}`, twoRanges(addrs), nil)
	for range 3 {
		fx.proc.decide("", hdrs(":path", "/c/k1"), nil, caller{}, false)
	}
	fx.proc.decide("", hdrs(":path", "/q/k1"), nil, caller{}, false)
	fx.proc.decide("", hdrs(":path", "/c/"), nil, caller{}, false) // no key: nothing to count
	if got := fx.router.load[keyspace.HashString("k1")]; got != 3 {
		t.Fatalf("recorded load = %v, want 3 (record_load: false and keyless requests count nothing)", got)
	}
}

func TestRespond(t *testing.T) {
	fx := newProcFixture(t, kvRoutes, twoRanges(addrs), nil)
	high := keyIn(t, false)
	ctx := context.Background()

	resp := fx.proc.handleHeaders(ctx, "", &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{Headers: hdrs(":path", "/kv/"+high, DestinationHeader, "6.6.6.6:1")}}, nil, caller{}, false)
	cr := resp.GetRequestHeaders().GetResponse()
	set := cr.GetHeaderMutation().GetSetHeaders()
	if len(set) != 1 || set[0].GetHeader().GetKey() != DestinationHeader || string(set[0].GetHeader().GetRawValue()) != "10.0.0.3:80" ||
		set[0].GetAppendAction() != corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD {
		t.Fatalf("routed header mutation = %v", cr.GetHeaderMutation())
	}
	if cr.GetClearRouteCache() {
		t.Error("clear_route_cache set without the route asking for it")
	}
	if got := resp.GetDynamicMetadata().GetFields()[LBNamespace].GetStructValue().GetFields()[DestinationHeader].GetStringValue(); got != "10.0.0.3:80" {
		t.Fatalf("envoy.lb metadata = %q, want the header's value", got)
	}

	// Fallback and passthrough strip a client-supplied destination.
	for _, path := range []string{"/kv/", "/elsewhere"} {
		resp = fx.proc.handleHeaders(ctx, "", &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{Headers: hdrs(":path", path, DestinationHeader, "6.6.6.6:1")}}, nil, caller{}, false)
		rm := resp.GetRequestHeaders().GetResponse().GetHeaderMutation().GetRemoveHeaders()
		if len(rm) != 1 || rm[0] != DestinationHeader || resp.GetDynamicMetadata() != nil {
			t.Fatalf("%s: response = %v, want the destination removed and no metadata", path, resp)
		}
	}

	// Reject: an immediate 503, with a gRPC status for gRPC requests.
	for _, grpc := range []bool{false, true} {
		h := hdrs(":path", "/strict/")
		if grpc {
			h = append(h, &corev3.HeaderValue{Key: "content-type", RawValue: []byte("application/grpc+proto")})
		}
		ir := fx.proc.handleHeaders(ctx, "", &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{Headers: h}}, nil, caller{}, false).GetImmediateResponse()
		if ir.GetStatus().GetCode() != typev3.StatusCode_ServiceUnavailable {
			t.Fatalf("reject status = %v", ir.GetStatus())
		}
		if got := string(ir.GetHeaders().GetSetHeaders()[0].GetHeader().GetRawValue()); got != "missing_key" {
			t.Errorf("reason header = %q", got)
		}
		if (ir.GetGrpcStatus() != nil) != grpc || (grpc && ir.GetGrpcStatus().GetStatus() != 14) {
			t.Errorf("grpc=%v: grpc_status = %v", grpc, ir.GetGrpcStatus())
		}
	}
}

func TestRendezvousStability(t *testing.T) {
	reps := []routing.Replica{{TaskID: "a"}, {TaskID: "b"}, {TaskID: "c"}}
	moved, n := 0, 2000
	for i := range n {
		k := keyspace.Key(uint64(i) * 0x9e3779b97f4a7c15 >> 1)
		before := reps[rendezvousPicker(k, reps)].TaskID
		after := reps[:2][rendezvousPicker(k, reps[:2])].TaskID
		if before != "c" && before != after {
			t.Fatalf("key %d moved from %s to %s though its replica stayed", i, before, after)
		}
		if before == "c" {
			moved++
		}
	}
	if moved < n/5 || moved > n/2 {
		t.Errorf("%d of %d keys preferred one of three replicas; want about a third", moved, n)
	}
}
