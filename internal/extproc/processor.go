package extproc

import (
	"context"
	"strconv"
	"strings"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/routing"
)

// The endpoint-picker protocol's names (Gateway API Inference Extension,
// docs/proposals/004-endpoint-picker-protocol, v1.0.0).
const (
	// DestinationHeader carries the picked endpoints, "IP:port[,IP:port…]",
	// first choice first.
	DestinationHeader = "x-gateway-destination-endpoint"
	// LBNamespace is the dynamic metadata namespace the destination is
	// mirrored into (Envoy must list it in metadata_options.
	// receiving_namespaces, or it drops the metadata silently).
	LBNamespace = "envoy.lb"
	// SubsetNamespace and SubsetKey carry the proxy's subset hint: the only
	// endpoints the picker may choose.
	SubsetNamespace = "envoy.lb.subset_hint"
	SubsetKey       = "x-gateway-destination-endpoint-subset"
	// RouteMetadata is the ext_proc stream's gRPC initial metadata entry that
	// names the route (set per Envoy route with ExtProcPerRoute.overrides.
	// grpc_initial_metadata, so clients cannot choose it).
	RouteMetadata = "x-ranger-route"
	// ReasonHeader names why a request was refused, on Ranger's 503s.
	ReasonHeader = "x-ranger-reason"
)

// reason is why a request was not simply routed; it indexes
// metrics.ExtprocReasons.
type reason uint8

const (
	reasonNone reason = iota
	reasonMissingKey
	reasonNoAssignment
	reasonUnresolvable
	reasonSubset
	reasonEmptySubset
	reasonNoRoute
	reasonUnknownRoute
	reasonForbidden
	numReasons
)

func (r reason) String() string { return metrics.ExtprocReasons[r] }

// loadRecorder is a Router that counts load for the router load source
// (routing.Router.RecordLoadKey when load reporting is on).
type loadRecorder interface {
	RecordLoadKey(k keyspace.Key, cost float64)
}

// keyRouter is the part of routing.Router the picker uses.
type keyRouter interface {
	RouteKey(k keyspace.Key) (routing.Route, bool)
}

// job is one followed job.
type job struct {
	name      string
	prehashed bool
	router    keyRouter
	load      loadRecorder // nil when the process does not report load
}

// route is a compiled RouteConfig with its metric attribute sets.
type route struct {
	name            string
	job             *job
	match           matcher
	keys            []extractor
	maxEndpoints    int
	onMissingKey    Policy
	onUnroutable    Policy
	recordLoad      bool
	clearRouteCache bool
	callers         *CallersConfig // nil: any caller

	routed    metrics.ExtprocOutcome
	fallback  [numReasons]metrics.ExtprocOutcome
	rejected  [numReasons]metrics.ExtprocOutcome
	jobMetric metrics.ExtprocJob
}

func compileRoute(rc RouteConfig, j *job) *route {
	r := &route{
		name:            rc.Name,
		job:             j,
		match:           newMatcher(rc.Match),
		maxEndpoints:    rc.MaxEndpoints,
		onMissingKey:    rc.OnMissingKey,
		onUnroutable:    rc.OnUnroutable,
		recordLoad:      rc.RecordLoad == nil || *rc.RecordLoad,
		clearRouteCache: rc.ClearRouteCache,
		callers:         rc.AllowedCallers,
		routed:          metrics.NewExtprocOutcome(j.name, metrics.ExtprocRouted, reasonNone.String()),
		jobMetric:       metrics.NewExtprocJob(j.name),
	}
	for _, k := range rc.Key {
		r.keys = append(r.keys, newExtractor(k))
	}
	for i := range numReasons {
		r.fallback[i] = metrics.NewExtprocOutcome(j.name, metrics.ExtprocFallback, i.String())
		r.rejected[i] = metrics.NewExtprocOutcome(j.name, metrics.ExtprocRejected, i.String())
	}
	return r
}

// outcome is what the picker tells Envoy about one request.
type outcome uint8

const (
	outcomePassthrough outcome = iota // not Ranger's request: strip any client destination
	outcomeRouted                     // dest names the endpoints
	outcomeFallback                   // no destination: Envoy's fallback LB picks
	outcomeRejected                   // 503
	outcomeForbidden                  // the caller may not use the route: the stream ends with PermissionDenied
)

// decision is the picker's verdict on one request.
type decision struct {
	route   *route
	outcome outcome
	reason  reason
	dest    string
	hot     bool // the replica was chosen by the job's hot picker (a load-replicated range)
}

// processor decides requests. It is immutable after construction and safe
// for concurrent use.
type processor struct {
	routes  []*route
	byName  map[string]*route
	resolve func(addr string) (string, bool)

	passthrough  metrics.ExtprocOutcome
	unknownRoute metrics.ExtprocOutcome
}

func newProcessor(routes []*route, resolve func(string) (string, bool)) *processor {
	p := &processor{
		routes:       routes,
		byName:       make(map[string]*route, len(routes)),
		resolve:      resolve,
		passthrough:  metrics.NewExtprocOutcome("", metrics.ExtprocPassthrough, reasonNoRoute.String()),
		unknownRoute: metrics.NewExtprocOutcome("", metrics.ExtprocPassthrough, reasonUnknownRoute.String()),
	}
	for _, r := range routes {
		p.byName[r.name] = r
	}
	return p
}

// selectRoute finds the request's route: the one Envoy named, provided its
// match holds (a route enabled on a wildcard virtual host routes only its
// own requests), else the first whose match holds.
func (p *processor) selectRoute(routeName string, h headers) (*route, reason) {
	if routeName != "" {
		r, ok := p.byName[routeName]
		if !ok {
			return nil, reasonUnknownRoute
		}
		if !r.match.matches(h) {
			return nil, reasonNoRoute
		}
		return r, reasonNone
	}
	for _, r := range p.routes {
		if r.match.matches(h) {
			return r, reasonNone
		}
	}
	return nil, reasonNoRoute
}

// decide picks the destination of one request for caller c (known is false
// when the stream's caller has no identity). It does no I/O and takes no
// lock: the Router and resolver are read through atomic snapshots.
func (p *processor) decide(routeName string, h headers, md *corev3.Metadata, c caller, known bool) decision {
	r, why := p.selectRoute(routeName, h)
	if r == nil {
		return decision{outcome: outcomePassthrough, reason: why}
	}
	if !r.callers.allows(c, known) {
		// Before any key is read or load recorded: a caller the route does
		// not admit learns nothing and counts for nothing.
		return decision{route: r, outcome: outcomeForbidden, reason: reasonForbidden}
	}
	subset, hinted := subsetHint(md)
	if hinted && len(subset) == 0 {
		// The protocol: an empty subset is always a 503.
		return decision{route: r, outcome: outcomeRejected, reason: reasonEmptySubset}
	}

	var raw []byte
	for _, x := range r.keys {
		if raw = x.extract(h); len(raw) > 0 {
			break
		}
	}
	k, ok := r.job.key(raw)
	if !ok {
		return p.unroutable(r, r.onMissingKey, reasonMissingKey, 0, false, subset, hinted)
	}
	if r.recordLoad && r.job.load != nil {
		r.job.load.RecordLoadKey(k, 1)
	}

	rt, ok := r.job.router.RouteKey(k)
	if !ok {
		return p.unroutable(r, r.onUnroutable, reasonNoAssignment, k, true, subset, hinted)
	}
	var eps [maxEndpointsLimit]string
	n, unresolved := 0, false
	add := func(addr string) {
		ip, ok := p.resolve(addr)
		switch {
		case !ok:
			unresolved = true
		case hinted && !contains(subset, ip):
		default:
			eps[n] = ip
			n++
		}
	}
	add(rt.Address)
	// The failover endpoints after the chosen one: ACTIVE replicas first,
	// then PENDING ones, never a REVOKING one. pkg/routing lists a single
	// class and never REVOKING already; the order and the filter are kept
	// here too so Envoy's retry never lands on a replica giving the range up.
	for class := 0; class <= 1; class++ {
		for i := 0; i < len(rt.Replicas) && n < r.maxEndpoints; i++ {
			if rep := &rt.Replicas[i]; rep.TaskID != rt.TaskID && stateClass(rep.State) == class {
				add(rep.Address)
			}
		}
	}
	if n == 0 {
		why := reasonUnresolvable
		if hinted && !unresolved {
			why = reasonSubset
		}
		return p.unroutable(r, r.onUnroutable, why, k, true, subset, hinted)
	}
	dest := eps[0]
	if n > 1 {
		dest = strings.Join(eps[:n], ",")
	}
	return decision{route: r, outcome: outcomeRouted, dest: dest, hot: rt.LoadReplicated}
}

// unroutable applies a route's policy when it cannot name the key's owner.
// Under a subset hint, a fallback still has to stay inside the subset (the
// protocol requires it), so it picks a subset member itself: by rendezvous
// hashing of the key when there is one, so the request keeps its affinity
// among the members, or the first member otherwise.
func (p *processor) unroutable(r *route, pol Policy, why reason, k keyspace.Key, hasKey bool, subset []string, hinted bool) decision {
	if pol == PolicyReject {
		return decision{route: r, outcome: outcomeRejected, reason: why}
	}
	if hinted {
		dest := subset[0]
		if hasKey {
			dest = rendezvousMember(k, subset)
		}
		return decision{route: r, outcome: outcomeRouted, reason: why, dest: dest}
	}
	return decision{route: r, outcome: outcomeFallback, reason: why}
}

// key turns an extracted value into a range key: hashed with the job's hash,
// or parsed as a 63-bit integer for a PREHASHED job (parsePrehashed). ok is false for an empty
// value or an unparsable prehashed one.
func (j *job) key(raw []byte) (keyspace.Key, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	if !j.prehashed {
		return keyspace.Hash(raw), true
	}
	return parsePrehashed(raw)
}

// parsePrehashed parses a PREHASHED key: decimal, or hexadecimal with a 0x
// prefix, below 2^63. Nothing else: strconv's base-0 syntax would also take a
// leading 0 as octal ("010" is 8), 0b/0o prefixes and underscores, so the
// same digits an application means as decimal could route elsewhere.
func parsePrehashed(raw []byte) (keyspace.Key, bool) {
	s, base := string(raw), 10
	if len(s) > 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X') {
		s, base = s[2:], 16
	}
	n, err := strconv.ParseUint(s, base, 63)
	if err != nil {
		return 0, false
	}
	return keyspace.Key(n), true
}

// subsetHint reads the proxy's subset hint. hinted is false when the proxy
// sent none (pick from every endpoint); a present but empty list is hinted
// with no members. A comma-separated string is accepted too.
func subsetHint(md *corev3.Metadata) (subset []string, hinted bool) {
	ns := md.GetFilterMetadata()[SubsetNamespace]
	if ns == nil {
		return nil, false
	}
	v, ok := ns.GetFields()[SubsetKey]
	if !ok {
		return nil, false
	}
	if s, isStr := v.GetKind().(*structpb.Value_StringValue); isStr {
		for e := range strings.SplitSeq(s.StringValue, ",") {
			if e = strings.TrimSpace(e); e != "" {
				subset = append(subset, e)
			}
		}
		return subset, true
	}
	for _, e := range v.GetListValue().GetValues() {
		if s := e.GetStringValue(); s != "" {
			subset = append(subset, s)
		}
	}
	return subset, true
}

func contains(list []string, s string) bool {
	for _, e := range list {
		if e == s {
			return true
		}
	}
	return false
}

// handleHeaders decides one request and builds Envoy's answer, recording
// the decision's metrics.
// A nil response means the caller may not use the route; the stream must
// end with PermissionDenied.
func (p *processor) handleHeaders(ctx context.Context, routeName string, hh *extprocv3.HttpHeaders, md *corev3.Metadata, c caller, known bool) *extprocv3.ProcessingResponse {
	start := time.Now()
	h := headers(hh.GetHeaders().GetHeaders())
	d := p.decide(routeName, h, md, c, known)
	elapsed := time.Since(start).Seconds()
	switch {
	case d.route == nil && d.reason == reasonUnknownRoute:
		metrics.RecordExtprocDecision(ctx, p.unknownRoute, metrics.ExtprocJob{}, elapsed)
	case d.route == nil:
		metrics.RecordExtprocDecision(ctx, p.passthrough, metrics.ExtprocJob{}, elapsed)
	case d.outcome == outcomeRouted:
		metrics.RecordExtprocDecision(ctx, d.route.routed, d.route.jobMetric, elapsed)
		if d.hot {
			metrics.RecordExtprocHotRoute(ctx, d.route.jobMetric)
		}
	case d.outcome == outcomeFallback:
		metrics.RecordExtprocDecision(ctx, d.route.fallback[d.reason], d.route.jobMetric, elapsed)
	default:
		metrics.RecordExtprocDecision(ctx, d.route.rejected[d.reason], d.route.jobMetric, elapsed)
	}
	if d.outcome == outcomeForbidden {
		return nil
	}
	return respond(d, isGRPC(h))
}

// respond builds the ext_proc answer to a request_headers message.
func respond(d decision, grpcRequest bool) *extprocv3.ProcessingResponse {
	switch d.outcome {
	case outcomeRouted:
		return &extprocv3.ProcessingResponse{
			Response: &extprocv3.ProcessingResponse_RequestHeaders{RequestHeaders: &extprocv3.HeadersResponse{
				Response: &extprocv3.CommonResponse{
					// Overwrite, never append: a client-supplied destination is replaced.
					HeaderMutation: &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{{
						Header:       &corev3.HeaderValue{Key: DestinationHeader, RawValue: []byte(d.dest)},
						AppendAction: corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD,
					}}},
					ClearRouteCache: d.route.clearRouteCache,
				},
			}},
			DynamicMetadata: &structpb.Struct{Fields: map[string]*structpb.Value{
				LBNamespace: structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{
					DestinationHeader: structpb.NewStringValue(d.dest),
				}}),
			}},
		}
	case outcomeRejected:
		ir := &extprocv3.ImmediateResponse{
			Status: &typev3.HttpStatus{Code: typev3.StatusCode_ServiceUnavailable},
			Headers: &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{{
				Header:       &corev3.HeaderValue{Key: ReasonHeader, RawValue: []byte(d.reason.String())},
				AppendAction: corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD,
			}}},
			Body:    []byte("ranger: no destination for this request (" + d.reason.String() + ")\n"),
			Details: "ranger_" + d.reason.String(),
		}
		if grpcRequest {
			ir.GrpcStatus = &extprocv3.GrpcStatus{Status: 14} // UNAVAILABLE
		}
		return &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ImmediateResponse{ImmediateResponse: ir}}
	default:
		// Passthrough and fallback: no destination, and none a client sent.
		return &extprocv3.ProcessingResponse{
			Response: &extprocv3.ProcessingResponse_RequestHeaders{RequestHeaders: &extprocv3.HeadersResponse{
				Response: &extprocv3.CommonResponse{
					HeaderMutation: &extprocv3.HeaderMutation{RemoveHeaders: []string{DestinationHeader}},
				},
			}},
		}
	}
}

// isGRPC reports whether the request is a gRPC call, whose 503 must carry a
// gRPC status too.
func isGRPC(h headers) bool {
	ct, _ := h.get("content-type")
	return len(ct) >= 16 && string(ct[:16]) == "application/grpc"
}
