//go:build e2e

// Command probe calls `ranger extproc` directly, the way an application
// container in the mesh could (through its own sidecar), and prints what it
// got: "routed <endpoints>", "passthrough", "fallback", or "error <gRPC
// code>". scripts/test-istio-k3d.sh copies it into pods to check that the
// picker refuses callers a route does not admit, even with a forged
// x-forwarded-client-cert, and that a stream gets one decision.
//
//	probe --addr ranger-extproc.shop:9002 --route cart --path /kv/user-1 \
//	  [--xfcc 'URI=spiffe://cluster.local/ns/shop/sa/default'] [--twice]
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	addr := flag.String("addr", "", "extproc's host:port")
	route := flag.String("route", "", "x-ranger-route to name")
	path := flag.String("path", "/", ":path of the request")
	xfcc := flag.String("xfcc", "", "an x-forwarded-client-cert to send (a forgery)")
	twice := flag.Bool("twice", false, "send a second request_headers on the stream and report what it got")
	flag.Parse()
	fmt.Println(probe(*addr, *route, *path, *xfcc, *twice))
}

func probe(addr, route, path, xfcc string, twice bool) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Plaintext: the pod's sidecar (if any) adds mTLS, as for any app.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "error " + err.Error()
	}
	defer func() { _ = conn.Close() }()
	if route != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-ranger-route", route)
	}
	if xfcc != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-forwarded-client-cert", xfcc)
	}
	st, err := extprocv3.NewExternalProcessorClient(conn).Process(ctx)
	if err != nil {
		return "error " + status.Code(err).String()
	}
	req := &extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestHeaders{RequestHeaders: &extprocv3.HttpHeaders{
		Headers: &corev3.HeaderMap{Headers: []*corev3.HeaderValue{
			{Key: ":path", RawValue: []byte(path)}, {Key: ":method", RawValue: []byte("GET")}, {Key: ":authority", RawValue: []byte("cart")},
		}},
		EndOfStream: true,
	}}}
	n := 1
	if twice {
		n = 2
	}
	var out string
	for range n {
		if err := st.Send(req); err != nil {
			return "error send " + err.Error()
		}
		resp, err := st.Recv()
		if err != nil {
			return "error " + status.Code(err).String()
		}
		out = describe(resp)
	}
	return out
}

func describe(resp *extprocv3.ProcessingResponse) string {
	if resp.GetImmediateResponse() != nil {
		return "rejected"
	}
	for _, h := range resp.GetRequestHeaders().GetResponse().GetHeaderMutation().GetSetHeaders() {
		if h.GetHeader().GetKey() == "x-gateway-destination-endpoint" {
			return "routed " + string(h.GetHeader().GetRawValue())
		}
	}
	if len(resp.GetRequestHeaders().GetResponse().GetHeaderMutation().GetRemoveHeaders()) > 0 {
		return "passthrough"
	}
	fmt.Fprintf(os.Stderr, "unexpected response %v\n", resp)
	return "unexpected"
}
