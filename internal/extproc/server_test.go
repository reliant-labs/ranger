package extproc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocfilterv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/routing"
)

const serverRoutes = `
jobs: [{name: test/job}]
routes:
  - name: kv
    job: test/job
    match: {path_prefix: /kv/}
    key: [{path_segment: 1}]
  - name: strict
    job: test/job
    key: [{header: x-key}]
    on_missing_key: reject
`

// harness is a Server following a fake control plane, served over an
// in-memory gRPC connection.
type harness struct {
	fake   *rangertest.Server
	srv    *Server
	client extprocv3.ExternalProcessorClient // over bufconn: the peer is not a loopback address
	health healthpb.HealthClient
	// loopClient reaches the same server over TCP on 127.0.0.1, as Istio's
	// sidecar does (set when the harness has a caller identity source).
	loopClient extprocv3.ExternalProcessorClient
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return newHarnessWith(t, serverRoutes)
}

// newHarnessWith is newHarness with its own route file and fake-server
// options.
func newHarnessWith(t *testing.T, routes string, opts ...rangertest.Option) *harness {
	t.Helper()
	return newHarnessIdentity(t, routes, CallerIdentityNone, opts...)
}

// newHarnessIdentity is newHarnessWith with a caller identity source.
func newHarnessIdentity(t *testing.T, routes string, identity CallerIdentity, opts ...rangertest.Option) *harness {
	t.Helper()
	fake := rangertest.New(t, opts...)
	f, err := ParseFile([]byte(routes))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Options{
		Routes: f, Ranger: fake.Config(), Logger: slog.New(slog.DiscardHandler), ResolveInterval: time.Hour,
		NewRouter: func(cfg routing.Config) (Router, error) {
			cfg.Picker = rendezvousPicker
			cfg.ReportInterval = 50 * time.Millisecond // report load quickly
			return routing.New(cfg)
		},
		CheckJob:       func(context.Context, string, string) error { return nil }, // the fake has no JobsService
		CallerIdentity: identity,
		ReadyGate:      func(context.Context) error { return nil }, // no Istio sidecar here
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)

	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	srv.Register(g)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	h := &harness{fake: fake, srv: srv, client: extprocv3.NewExternalProcessorClient(conn), health: healthpb.NewHealthClient(conn)}
	if identity != CallerIdentityNone {
		var lc net.ListenConfig
		tcp, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = g.Serve(tcp) }()
		loop, err := grpc.NewClient(tcp.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = loop.Close() })
		h.loopClient = extprocv3.NewExternalProcessorClient(loop)
	}
	return h
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func headersReq(kv ...string) *extprocv3.ProcessingRequest {
	return &extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestHeaders{
		RequestHeaders: &extprocv3.HttpHeaders{Headers: &corev3.HeaderMap{Headers: hdrs(kv...)}, EndOfStream: true},
	}}
}

// ipAssignment is an even split over tasks whose addresses are IP literals.
func ipAssignment(gen uint64, ips ...string) *keyspace.Assignment {
	ids := make([]string, len(ips))
	for i := range ips {
		ids[i] = string(rune('a' + i))
	}
	a := rangertest.Even(gen, gen, ids...)
	for i, id := range ids {
		t := a.Tasks[keyspace.TaskID(id)]
		t.Address = ips[i]
		a.Tasks[keyspace.TaskID(id)] = t
	}
	return a
}

func (h *harness) waitReady(t *testing.T) {
	t.Helper()
	if err := h.srv.Ready(testCtx(t)); err != nil {
		t.Fatalf("server never became ready: %v", err)
	}
}

func destOf(resp *extprocv3.ProcessingResponse) string {
	for _, s := range resp.GetRequestHeaders().GetResponse().GetHeaderMutation().GetSetHeaders() {
		if s.GetHeader().GetKey() == DestinationHeader {
			return string(s.GetHeader().GetRawValue())
		}
	}
	return ""
}

func TestProcessStream(t *testing.T) {
	h := newHarness(t)
	ctx := testCtx(t)

	hc, err := h.health.Check(ctx, &healthpb.HealthCheckRequest{Service: HealthReadiness})
	if err != nil || hc.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("readiness before any assignment = %v, %v; want NOT_SERVING", hc, err)
	}
	if hc, err := h.health.Check(ctx, &healthpb.HealthCheckRequest{Service: HealthLiveness}); err != nil || hc.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("liveness = %v, %v; want SERVING", hc, err)
	}

	// Before the first assignment a fallback route names no destination.
	st, err := h.client.Process(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(headersReq(":path", "/kv/k1")); err != nil {
		t.Fatal(err)
	}
	resp, err := st.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if d := destOf(resp); d != "" {
		t.Fatalf("destination before the first assignment = %q, want none", d)
	}
	_ = st.CloseSend()

	h.fake.Publish(ipAssignment(1, "10.0.0.1:80", "10.0.0.2:80"))
	h.waitReady(t)
	for _, svc := range []string{HealthReadiness, extprocv3.ExternalProcessor_ServiceDesc.ServiceName, ""} {
		if hc, err := h.health.Check(ctx, &healthpb.HealthCheckRequest{Service: svc}); err != nil || hc.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("health %q after the first assignment = %v, %v; want SERVING", svc, hc, err)
		}
	}

	// One stream per request: headers, then (if configured) other phases,
	// each acknowledged in order.
	want := "10.0.0.1:80"
	if uint64(keyspace.HashString("k1")) >= keyspace.Size/2 {
		want = "10.0.0.2:80"
	}
	st, err = h.client.Process(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(headersReq(":path", "/kv/k1")); err != nil {
		t.Fatal(err)
	}
	resp, err = st.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if d := destOf(resp); d != want {
		t.Fatalf("destination = %q, want %q", d, want)
	}
	others := []*extprocv3.ProcessingRequest{
		{Request: &extprocv3.ProcessingRequest_RequestBody{RequestBody: &extprocv3.HttpBody{Body: []byte("x"), EndOfStream: true}}},
		{Request: &extprocv3.ProcessingRequest_ResponseHeaders{ResponseHeaders: &extprocv3.HttpHeaders{}}},
		{Request: &extprocv3.ProcessingRequest_ResponseBody{ResponseBody: &extprocv3.HttpBody{}}},
		{Request: &extprocv3.ProcessingRequest_RequestTrailers{RequestTrailers: &extprocv3.HttpTrailers{}}},
		{Request: &extprocv3.ProcessingRequest_ResponseTrailers{ResponseTrailers: &extprocv3.HttpTrailers{}}},
	}
	for _, r := range others {
		if err := st.Send(r); err != nil {
			t.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil {
			t.Fatalf("%T: %v", r.GetRequest(), err)
		}
		if resp.GetImmediateResponse() != nil || resp.GetResponse() == nil {
			t.Fatalf("%T answered with %v, want a plain acknowledgement", r.GetRequest(), resp)
		}
	}
	if err := st.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Recv(); err != io.EOF {
		t.Fatalf("stream end = %v, want EOF", err)
	}

	// A route named by Envoy through stream metadata; an immediate response
	// ends the stream.
	st, err = h.client.Process(metadata.AppendToOutgoingContext(ctx, RouteMetadata, "strict"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(headersReq(":path", "/kv/k1")); err != nil {
		t.Fatal(err)
	}
	resp, err = st.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetImmediateResponse().GetStatus().GetCode() != 503 {
		t.Fatalf("strict route without its key = %v, want an immediate 503", resp)
	}
	if _, err := st.Recv(); err != io.EOF {
		t.Fatalf("after an immediate response the stream = %v, want EOF", err)
	}

	// The assignment moves; the next request follows it.
	h.fake.Publish(ipAssignment(2, "10.0.0.7:80"))
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := h.client.Process(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(headersReq(":path", "/kv/k1")); err != nil {
			t.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		_ = st.CloseSend()
		if destOf(resp) == "10.0.0.7:80" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("destination never followed the new generation: %q", destOf(resp))
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Fail static: with the control plane gone, routing continues.
	h.fake.Stop()
	st, err = h.client.Process(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(headersReq(":path", "/kv/k1")); err != nil {
		t.Fatal(err)
	}
	if resp, err := st.Recv(); err != nil || destOf(resp) != "10.0.0.7:80" {
		t.Fatalf("with the control plane down: %v, %v; want the last assignment's owner", resp, err)
	}
}

// TestProcessFullDuplexStreamedBody drives a stream the way Istio's
// InferencePool configures Envoy: request and response bodies in
// FULL_DUPLEX_STREAMED mode, announced in the first message's
// protocol_config. Envoy forwards only the body chunks the processor streams
// back, so each chunk must come back intact with its end_of_stream; an empty
// BodyResponse is a protocol error there (a 500 at the proxy).
func TestProcessFullDuplexStreamedBody(t *testing.T) {
	h := newHarness(t)
	h.fake.Publish(ipAssignment(1, "10.0.0.1:80"))
	h.waitReady(t)
	ctx := testCtx(t)

	st, err := h.client.Process(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first := headersReq(":path", "/kv/k1", ":method", "POST")
	first.GetRequestHeaders().EndOfStream = false
	first.ProtocolConfig = &extprocv3.ProtocolConfiguration{
		RequestBodyMode:  extprocfilterv3.ProcessingMode_FULL_DUPLEX_STREAMED,
		ResponseBodyMode: extprocfilterv3.ProcessingMode_FULL_DUPLEX_STREAMED,
	}
	if err := st.Send(first); err != nil {
		t.Fatal(err)
	}
	resp, err := st.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if d := destOf(resp); d != "10.0.0.1:80" {
		t.Fatalf("destination = %q, want 10.0.0.1:80", d)
	}
	streamed := func(resp *extprocv3.ProcessingResponse) *extprocv3.StreamedBodyResponse {
		b := resp.GetRequestBody()
		if b == nil {
			b = resp.GetResponseBody()
		}
		return b.GetResponse().GetBodyMutation().GetStreamedResponse()
	}
	for _, step := range []struct {
		req  *extprocv3.ProcessingRequest
		body string
		eos  bool
	}{
		{&extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestBody{RequestBody: &extprocv3.HttpBody{Body: []byte(`{"prompt":`)}}}, `{"prompt":`, false},
		{&extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestBody{RequestBody: &extprocv3.HttpBody{Body: []byte(`"hi"}`), EndOfStream: true}}}, `"hi"}`, true},
		{&extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_ResponseHeaders{ResponseHeaders: &extprocv3.HttpHeaders{}}}, "", false},
		{&extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_ResponseBody{ResponseBody: &extprocv3.HttpBody{Body: []byte("out"), EndOfStream: true}}}, "out", true},
	} {
		if err := st.Send(step.req); err != nil {
			t.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil {
			t.Fatalf("%T: %v", step.req.GetRequest(), err)
		}
		if _, isHeaders := step.req.GetRequest().(*extprocv3.ProcessingRequest_ResponseHeaders); isHeaders {
			if resp.GetResponseHeaders() == nil {
				t.Fatalf("response headers answered with %v", resp)
			}
			continue
		}
		sr := streamed(resp)
		if sr == nil || string(sr.GetBody()) != step.body || sr.GetEndOfStream() != step.eos {
			t.Fatalf("%T answered with %v, want the chunk %q (end_of_stream %v) streamed back", step.req.GetRequest(), resp, step.body, step.eos)
		}
	}
	_ = st.CloseSend()

	// Without protocol_config (an older Envoy, or a buffered mode) a body is
	// acknowledged with an empty response: "continue unchanged".
	st, err = h.client.Process(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(headersReq(":path", "/kv/k1")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Recv(); err != nil {
		t.Fatal(err)
	}
	if err := st.Send(&extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestBody{RequestBody: &extprocv3.HttpBody{Body: []byte("x"), EndOfStream: true}}}); err != nil {
		t.Fatal(err)
	}
	if resp, err := st.Recv(); err != nil || resp.GetRequestBody() == nil || resp.GetRequestBody().GetResponse() != nil {
		t.Fatalf("buffered body answered with %v, %v; want an empty BodyResponse", resp, err)
	}
	_ = st.CloseSend()
}

// TestFullDuplexBodyEndedByTrailers: when trailers end the body, the last
// chunk arrives without end_of_stream and the trailers follow; each is
// answered in kind (the chunk echoed as it came, the trailers acknowledged).
func TestFullDuplexBodyEndedByTrailers(t *testing.T) {
	h := newHarness(t)
	h.fake.Publish(ipAssignment(1, "10.0.0.1:80"))
	h.waitReady(t)
	st, err := h.client.Process(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	first := headersReq(":path", "/kv/k1", ":method", "POST", "content-type", "application/grpc")
	first.GetRequestHeaders().EndOfStream = false
	first.ProtocolConfig = &extprocv3.ProtocolConfiguration{RequestBodyMode: extprocfilterv3.ProcessingMode_FULL_DUPLEX_STREAMED}
	for _, req := range []*extprocv3.ProcessingRequest{
		first,
		{Request: &extprocv3.ProcessingRequest_RequestBody{RequestBody: &extprocv3.HttpBody{Body: []byte("frame")}}},
		{Request: &extprocv3.ProcessingRequest_RequestTrailers{RequestTrailers: &extprocv3.HttpTrailers{}}},
	} {
		if err := st.Send(req); err != nil {
			t.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil {
			t.Fatalf("%T: %v", req.GetRequest(), err)
		}
		switch req.GetRequest().(type) {
		case *extprocv3.ProcessingRequest_RequestBody:
			sr := resp.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse()
			if sr == nil || string(sr.GetBody()) != "frame" || sr.GetEndOfStream() {
				t.Fatalf("chunk answered with %v, want it echoed without end_of_stream", resp)
			}
		case *extprocv3.ProcessingRequest_RequestTrailers:
			if resp.GetRequestTrailers() == nil {
				t.Fatalf("trailers answered with %v", resp)
			}
		}
	}
	_ = st.CloseSend()
}

// TestOneDecisionPerStream: Envoy sends one request_headers per stream. A
// second is refused before it is decided, so a direct caller cannot record
// load for many requests over one stream.
func TestOneDecisionPerStream(t *testing.T) {
	h := newHarness(t)
	h.fake.Publish(ipAssignment(1, "10.0.0.1:80"))
	h.waitReady(t)
	st, err := h.client.Process(testCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(headersReq(":path", "/kv/k1")); err != nil {
		t.Fatal(err)
	}
	if resp, err := st.Recv(); err != nil || destOf(resp) == "" {
		t.Fatalf("first request_headers: %v, %v", resp, err)
	}
	if err := st.Send(headersReq(":path", "/kv/k2")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("second request_headers on one stream: %v, want InvalidArgument", err)
	}
}

const boundRoutes = `
jobs: [{name: test/job}]
routes:
  - name: bound
    job: test/job
    key: [{path_segment: 1}]
    allowed_callers: {namespaces: [shop], principals: [cluster.local/ns/istio-system/sa/ingress]}
  - name: open
    job: test/job
    match: {path_prefix: /open/}
    key: [{path_segment: 1}]
`

// TestRouteCallerBinding drives streams the way Istio's sidecars do, with
// the caller in x-forwarded-client-cert: a caller the route does not admit
// gets PermissionDenied, whatever header it forges.
func TestRouteCallerBinding(t *testing.T) {
	h := newHarnessIdentity(t, boundRoutes, CallerIdentityForwardedClientCert)
	h.fake.Publish(ipAssignment(1, "10.0.0.1:80"))
	h.waitReady(t)
	xfcc := func(uri string) string {
		return "By=spiffe://cluster.local/ns/ranger/sa/extproc;Hash=1;Subject=\"\";URI=" + uri
	}
	for _, tc := range []struct {
		name, route, path string
		xfcc              []string
		want              codes.Code
	}{
		{"admitted namespace", "bound", "/kv/k1", []string{xfcc("spiffe://cluster.local/ns/shop/sa/client")}, codes.OK},
		{"admitted principal", "bound", "/kv/k1", []string{xfcc("spiffe://cluster.local/ns/istio-system/sa/ingress")}, codes.OK},
		{"other principal in its namespace", "bound", "/kv/k1", []string{xfcc("spiffe://cluster.local/ns/istio-system/sa/other")}, codes.PermissionDenied},
		{"other namespace", "bound", "/kv/k1", []string{xfcc("spiffe://cluster.local/ns/other/sa/default")}, codes.PermissionDenied},
		// APPEND_FORWARD after a forged header: two elements, refused.
		{"forged then appended", "bound", "/kv/k1", []string{"URI=spiffe://cluster.local/ns/shop/sa/client," + xfcc("spiffe://cluster.local/ns/other/sa/default")}, codes.PermissionDenied},
		{"no identity", "bound", "/kv/k1", nil, codes.PermissionDenied},
		{"selected by match, still bound", "", "/kv/k1", []string{xfcc("spiffe://cluster.local/ns/other/sa/default")}, codes.PermissionDenied},
		{"unbound route admits anyone", "open", "/open/k1", nil, codes.OK},
		// Review H1: not through the sidecar (here: not loopback), a valid
		// header is the caller's own claim.
		{"valid header from a non-loopback peer", "bound", "/kv/k1", []string{xfcc("spiffe://cluster.local/ns/shop/sa/client")}, codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testCtx(t)
			if tc.route != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, RouteMetadata, tc.route)
			}
			for _, v := range tc.xfcc {
				ctx = metadata.AppendToOutgoingContext(ctx, ForwardedClientCertHeader, v)
			}
			client := h.loopClient
			if strings.Contains(tc.name, "non-loopback") {
				client = h.client
			}
			st, err := client.Process(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Send(headersReq(":path", tc.path)); err != nil {
				t.Fatal(err)
			}
			resp, err := st.Recv()
			if status.Code(err) != tc.want {
				t.Fatalf("got %v, %v; want %v", resp, err, tc.want)
			}
			if tc.want == codes.OK && destOf(resp) != "10.0.0.1:80" {
				t.Fatalf("admitted caller not routed: %v", resp)
			}
		})
	}
}

// TestBoundRoutesNeedAnIdentitySource: allowed_callers that nothing can
// enforce fail startup instead of admitting everyone.
func TestBoundRoutesNeedAnIdentitySource(t *testing.T) {
	f, err := ParseFile([]byte(boundRoutes))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(Options{Routes: f}); err == nil || !strings.Contains(err.Error(), "allowed_callers") {
		t.Fatalf("New = %v, want a refusal naming allowed_callers", err)
	}
}

// TestReadyGate: under forwarded-client-cert the server is unready while
// its gate (by default: the Istio sidecar answers) fails, and says why.
func TestReadyGate(t *testing.T) {
	f, err := ParseFile([]byte(boundRoutes))
	if err != nil {
		t.Fatal(err)
	}
	fake := rangertest.New(t)
	var open atomic.Bool
	srv, err := New(Options{
		Routes: f, Ranger: fake.Config(), Logger: slog.New(slog.DiscardHandler), ResolveInterval: time.Hour,
		CheckJob:       func(context.Context, string, string) error { return nil },
		CallerIdentity: CallerIdentityForwardedClientCert,
		ReadyGate: func(context.Context) error {
			if open.Load() {
				return nil
			}
			return errors.New("no Istio sidecar answers")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	fake.Publish(ipAssignment(1, "10.0.0.1:80"))
	admin := httptest.NewServer(srv.adminHandler(nil, false))
	t.Cleanup(admin.Close)
	readyz := func() (int, string) {
		resp, err := http.Get(admin.URL + "/readyz") //nolint:noctx // test
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		code, body := readyz()
		if code != http.StatusServiceUnavailable {
			t.Fatalf("readyz = %d %q while the gate fails", code, body)
		}
		if strings.Contains(body, "no Istio sidecar answers") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("readyz never named the gate: %q", body)
		}
		time.Sleep(20 * time.Millisecond)
	}
	open.Store(true)
	rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
	defer rcancel()
	if err := srv.Ready(rctx); err != nil {
		t.Fatalf("not ready once the gate passed: %v", err)
	}
}

func TestAdminHandler(t *testing.T) {
	h := newHarness(t)
	ts := httptest.NewServer(h.srv.adminHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "metrics\n")
	}), false))
	defer ts.Close()
	get := func(path string) (int, string) {
		resp, err := http.Get(ts.URL + path) //nolint:noctx // test
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := get("/readyz"); code != 503 || body != "waiting for an assignment: test/job\n" {
		t.Fatalf("/readyz before an assignment = %d %q", code, body)
	}
	if code, _ := get("/healthz"); code != 200 {
		t.Fatalf("/healthz = %d", code)
	}
	h.fake.Publish(ipAssignment(1, "10.0.0.1:80"))
	h.waitReady(t)
	if code, _ := get("/readyz"); code != 200 {
		t.Fatalf("/readyz after an assignment = %d", code)
	}
	if code, body := get("/metrics"); code != 200 || body != "metrics\n" {
		t.Fatalf("/metrics = %d %q", code, body)
	}
	if code, _ := get("/debug/pprof/"); code != 404 {
		t.Fatalf("/debug/pprof/ without the pprof option = %d, want 404", code)
	}
	withPprof := httptest.NewServer(h.srv.adminHandler(nil, true))
	defer withPprof.Close()
	resp, err := http.Get(withPprof.URL + "/debug/pprof/") //nolint:noctx // test
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("/debug/pprof/ with the pprof option = %d", resp.StatusCode)
	}
}

// stuckRouter never gets an assignment, like a job whose tasks never come.
type stuckRouter struct{}

func (stuckRouter) RouteKey(keyspace.Key) (routing.Route, bool) { return routing.Route{}, false }
func (stuckRouter) Start(context.Context) error                 { return nil }
func (stuckRouter) Ready(ctx context.Context) error             { <-ctx.Done(); return ctx.Err() }
func (stuckRouter) Close()                                      {}
func (stuckRouter) OnChange(func(old, cur *keyspace.Assignment)) func() {
	return func() {}
}

func TestStartRefusesUnusableJob(t *testing.T) {
	f, err := ParseFile([]byte(`
jobs: [{name: test/job}, {name: test/missing}]
routes: [{name: kv, job: test/job, key: [{header: x-k}]}, {name: m, job: test/missing, key: [{header: x-k}]}]`))
	if err != nil {
		t.Fatal(err)
	}
	fake := rangertest.New(t)
	srv, err := New(Options{Routes: f, Ranger: fake.Config(), Logger: slog.New(slog.DiscardHandler),
		CheckJob: func(_ context.Context, _, name string) error {
			if name == "missing" {
				return fmt.Errorf("%w: not_found: job not found", ErrJobUnusable)
			}
			return errors.New("connection refused") // transient: logged, not fatal
		}})
	if err != nil {
		t.Fatal(err)
	}
	err = srv.Start(testCtx(t))
	if !errors.Is(err, ErrJobUnusable) || !strings.Contains(err.Error(), "test/missing") || strings.Contains(err.Error(), "test/job:") {
		t.Fatalf("Start = %v, want ErrJobUnusable naming only test/missing", err)
	}
}

func TestReadyDespiteOneStuckJob(t *testing.T) {
	f, err := ParseFile([]byte(`
jobs: [{name: test/job}, {name: test/stuck}]
routes:
  - {name: kv, job: test/job, match: {path_prefix: /kv/}, key: [{path_segment: 1}]}
  - {name: st, job: test/stuck, match: {path_prefix: /st/}, key: [{path_segment: 1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	fake := rangertest.New(t)
	srv, err := New(Options{
		Routes: f, Ranger: fake.Config(), Logger: slog.New(slog.DiscardHandler), ReadyTimeout: 200 * time.Millisecond,
		CheckJob: func(context.Context, string, string) error { return nil },
		NewRouter: func(cfg routing.Config) (Router, error) {
			if cfg.Job.Name == "stuck" {
				return stuckRouter{}, nil
			}
			cfg.Picker = rendezvousPicker
			return routing.New(cfg)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	fake.Publish(ipAssignment(1, "10.0.0.1:80"))
	if err := srv.Ready(testCtx(t)); err != nil {
		t.Fatalf("one stuck job kept the server unready: %v", err)
	}
	if w := srv.waiting(); len(w) != 1 || w[0] != "test/stuck" {
		t.Fatalf("waiting = %v, want [test/stuck]", w)
	}
	if d := srv.proc.decide("", hdrs(":path", "/kv/k1"), nil, caller{}, false); d.outcome != outcomeRouted || d.dest != "10.0.0.1:80" {
		t.Fatalf("healthy job's route = %+v, want routed", d)
	}
	if d := srv.proc.decide("", hdrs(":path", "/st/k1"), nil, caller{}, false); d.outcome != outcomeFallback || d.reason != reasonNoAssignment {
		t.Fatalf("stuck job's route = %+v, want a fallback", d)
	}
	ts := httptest.NewServer(srv.adminHandler(nil, false))
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/readyz") //nolint:noctx // test
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b), "degraded") {
		t.Fatalf("/readyz = %d %q, want 200 naming the degraded job", resp.StatusCode, b)
	}
}

func TestJobChecker(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "k" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"code":"unauthenticated","message":"bad key"}`)
			return
		}
		b, _ := io.ReadAll(r.Body)
		switch {
		case strings.Contains(string(b), `"missing"`):
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"not_found","message":"job not found"}`)
		case strings.Contains(string(b), `"busy"`):
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"code":"unavailable","message":"later"}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	defer ts.Close()
	check := newJobChecker(rangerclient.Config{Target: ts.URL, APIKey: "k"})
	ctx := testCtx(t)
	if err := check(ctx, "default", "kv"); err != nil {
		t.Errorf("existing job: %v", err)
	}
	if err := check(ctx, "default", "missing"); !errors.Is(err, ErrJobUnusable) {
		t.Errorf("missing job: %v, want ErrJobUnusable", err)
	}
	if err := check(ctx, "default", "busy"); err == nil || errors.Is(err, ErrJobUnusable) {
		t.Errorf("unavailable control plane: %v, want a transient error", err)
	}
	bad := newJobChecker(rangerclient.Config{Target: ts.URL, APIKey: "wrong"})
	if err := bad(ctx, "default", "kv"); !errors.Is(err, ErrJobUnusable) {
		t.Errorf("bad key: %v, want ErrJobUnusable", err)
	}
}

func TestServerReportsLoad(t *testing.T) {
	h := newHarness(t)
	ctx := testCtx(t)
	h.fake.Publish(ipAssignment(1, "10.0.0.1:80", "10.0.0.2:80"))
	h.waitReady(t)
	for range 10 {
		st, err := h.client.Process(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(headersReq(":path", "/kv/hot")); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Recv(); err != nil {
			t.Fatal(err)
		}
		_ = st.CloseSend()
	}
	// The kv route records load (the default); the job's Router reports it.
	err := h.fake.WaitFor(ctx, func() bool {
		var total float64
		for _, r := range h.fake.LoadReports() {
			for _, rg := range r.Request.GetLoad().GetRanges() {
				total += rg.GetLoad()
			}
		}
		return total >= 10
	})
	if err != nil {
		t.Fatalf("10 routed requests never showed up as reported load: %v (reports: %d)", err, len(h.fake.LoadReports()))
	}
}

// barrierRouter's Close returns only once every Router of the server is
// closing at the same time, so a server that closed them one by one would
// never get past the first.
type barrierRouter struct {
	stuckRouter
	started *atomic.Int32
	all     chan struct{}
	n       int32
}

func (b barrierRouter) Close() {
	if b.started.Add(1) == b.n {
		close(b.all)
	}
	<-b.all
}

func TestCloseIsConcurrent(t *testing.T) {
	f, err := ParseFile([]byte(`
jobs: [{name: a}, {name: b}, {name: c}, {name: d}]
routes: [{name: r, job: a, key: [{header: x}]}]`))
	if err != nil {
		t.Fatal(err)
	}
	var started atomic.Int32
	all := make(chan struct{})
	srv, err := New(Options{Routes: f, Ranger: rangerclient.Config{Target: "http://127.0.0.1:1"}, Logger: slog.New(slog.DiscardHandler),
		NewRouter: func(routing.Config) (Router, error) { return barrierRouter{started: &started, all: all, n: 4}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	srv.Close()
	srv.Close() // idempotent
	select {
	case <-all:
	default:
		t.Fatalf("only %d of 4 routers were closing at once; Close must close them concurrently", started.Load())
	}
}

func TestReadyWaitsForFirstResolve(t *testing.T) {
	fake := rangertest.New(t)
	f, err := ParseFile([]byte(serverRoutes))
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	srv, err := New(Options{
		Routes: f, Ranger: fake.Config(), Logger: slog.New(slog.DiscardHandler), ResolveInterval: time.Hour,
		CheckJob: func(context.Context, string, string) error { return nil },
		Lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []netip.Addr{netip.MustParseAddr("10.9.0.1")}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	a := rangertest.Even(1, 1, "kv-0")
	tk := a.Tasks["kv-0"]
	tk.Address = "kv-0.kv:9000" // a host name: needs a resolution pass
	a.Tasks["kv-0"] = tk
	fake.Publish(a)

	early, cancelEarly := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelEarly()
	if err := srv.Ready(early); err == nil {
		t.Fatal("ready before the task's host name was resolved")
	}
	close(release)
	if err := srv.Ready(testCtx(t)); err != nil {
		t.Fatalf("never ready after the resolution pass: %v", err)
	}
	if d := srv.proc.decide("", hdrs(":path", "/kv/k1"), nil, caller{}, false); d.dest != "10.9.0.1:9000" {
		t.Fatalf("first decision after ready = %+v, want the resolved address", d)
	}
}

// destinationsFor sends n requests for one key through the server and returns
// how often each destination was chosen.
func destinationsFor(t *testing.T, h *harness, n int) map[string]int {
	t.Helper()
	ctx := testCtx(t)
	got := map[string]int{}
	for range n {
		st, err := h.client.Process(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(headersReq(":path", "/kv/hot-key")); err != nil {
			t.Fatal(err)
		}
		resp, err := st.Recv()
		if err != nil {
			t.Fatal(err)
		}
		got[destOf(resp)]++
		_ = st.CloseSend()
	}
	return got
}

// A load-replicated range's requests for one key spread over its replicas by
// default and stay on one with hot_picker: rendezvous; a range at the job's
// min_replicas (or of an assignment that carries none) keeps the key on one
// replica either way.
func TestHotPicker(t *testing.T) {
	read := hotRoutesReader(t)
	const jobs = `
jobs: [{name: test/job%s}]
routes:
  - name: kv
    job: test/job
    match: {path_prefix: /kv/}
    key: [{path_segment: 1}]
`
	for _, tc := range []struct {
		name   string
		cfg    string
		min    int
		spread bool
		hot    bool // counted by ranger_extproc_hot_routes: the range is load-replicated
	}{
		{"default hot picker spreads", "", 1, true, true},
		{"explicit random spreads", ", hot_picker: random", 1, true, true},
		{"rendezvous keeps affinity", ", hot_picker: rendezvous", 1, false, true},
		{"at min_replicas", "", 2, false, false},
		{"min_replicas unknown", "", 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarnessWith(t, fmt.Sprintf(jobs, tc.cfg))
			a := ipAssignment(1, "10.0.0.1:80")
			a.Ranges[0].Replicas = append(a.Ranges[0].Replicas, keyspace.Replica{Task: "b", Since: 1})
			a.Tasks["b"] = keyspace.Task{ID: "b", Address: "10.0.0.2:80"}
			a.MinReplicas = tc.min
			h.fake.Publish(a)
			h.waitReady(t)
			before := read()
			got := destinationsFor(t, h, 200)
			if hot, want := read()-before, int64(0); tc.hot {
				if want = 200; hot != want {
					t.Errorf("ranger_extproc_hot_routes{job=test/job} rose by %d, want %d", hot, want)
				}
			} else if hot != want {
				t.Errorf("ranger_extproc_hot_routes{job=test/job} rose by %d, want 0 for a range that is not load-replicated", hot)
			}
			if tc.spread && (len(got) != 2 || got["10.0.0.1:80"] < 60 || got["10.0.0.2:80"] < 60) {
				t.Errorf("hot key destinations %v, want both replicas near half each", got)
			}
			if !tc.spread && len(got) != 1 {
				t.Errorf("hot key destinations %v, want one replica", got)
			}
		})
	}
}

// hotRoutesReader installs (once per process) a reader on the global meter
// provider, which the metrics package's instruments delegate to, and returns
// a func reading the sum of ranger_extproc_hot_routes{job="test/job"}.
func hotRoutesReader(t *testing.T) func() int64 {
	t.Helper()
	extprocMetricsOnce.Do(func() {
		extprocReader = sdkmetric.NewManualReader()
		otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(extprocReader)))
	})
	return func() int64 {
		var rm metricdata.ResourceMetrics
		if err := extprocReader.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		var sum int64
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if d, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "ranger_extproc_hot_routes" {
					for _, dp := range d.DataPoints {
						if v, _ := dp.Attributes.Value("job"); v.AsString() == "test/job" {
							sum += dp.Value
						}
					}
				}
			}
		}
		return sum
	}
}

var (
	extprocMetricsOnce sync.Once
	extprocReader      *sdkmetric.ManualReader
)

// New logs each job's effective pickers, in words.
func TestHotPickerStartupLog(t *testing.T) {
	for _, tc := range []struct{ cfg, hot, effect string }{
		{"", "random", "load-replicated ranges are spread per request; others keep key affinity"},
		{", hot_picker: rendezvous", "rendezvous", "every range uses rendezvous routing"},
	} {
		var buf bytes.Buffer
		f, err := ParseFile([]byte("jobs: [{name: test/job" + tc.cfg + "}]\nroutes: [{name: kv, job: test/job, key: [{header: k}]}]\n"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = New(Options{Routes: f, Ranger: rangertest.New(t).Config(), Logger: slog.New(slog.NewTextHandler(&buf, nil)),
			NewRouter: func(routing.Config) (Router, error) { return nil, errors.New("stop") }})
		if err == nil {
			t.Fatal("New succeeded")
		}
		out := buf.String()
		for _, want := range []string{"job=test/job", "picker=rendezvous", "hot_picker=" + tc.hot, tc.effect} {
			if !strings.Contains(out, want) {
				t.Errorf("startup log for %q lacks %q:\n%s", tc.cfg, want, out)
			}
		}
	}
}
