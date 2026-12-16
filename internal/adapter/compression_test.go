package adapter_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/reliant-labs/forge/pkg/testkit"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/gen/ranger/adapter/v1/adapterv1connect"
)

// fixedRouter answers every Route with the same response, about the size of
// a real one (the size grpcio saw corrupted: a 74-byte message).
type fixedRouter struct {
	adapterv1connect.UnimplementedRouterServiceHandler
}

func (fixedRouter) Route(_ context.Context, req *adapterv1.RouteRequest) (*adapterv1.RouteResponse, error) {
	return &adapterv1.RouteResponse{Route: &adapterv1.Route{
		SliceKey: 0x5c1fea7da8d2d1c2, TaskId: "backend-b", Address: "172.18.0.7:8000", Generation: 42,
		Replicas: []*adapterv1.Replica{{TaskId: "backend-b", Address: "172.18.0.7:8000", Since: 40, State: adapterv1.ReplicaState_REPLICA_STATE_ACTIVE}},
	}}, nil
}

// TestConnectGzipFramingUnderLoad settles where the gzip corruption grpcio
// clients saw comes from (docs/design/adapter.md, "Responses are never
// compressed"). It serves a connect-go handler with its DEFAULT compression
// (gzip for every message, as the adapter did before it turned compression
// off) over h2c, and hammers it with raw gRPC requests that advertise gzip
// exactly as grpcio does, many streams at once on one HTTP/2 connection.
// Every response frame must be consistent: the envelope's compressed flag is
// set if and only if the payload is a gzip stream, and the payload decodes as
// the response message. A failure here is a connect-go server bug; a pass
// means the server frames correctly and the corruption is on the client.
//
// The default is 10,000 calls, which fits the race-enabled unit tier;
// RANGER_GZIP_HAMMER_CALLS=1000000 is the run docs/design/adapter.md cites.
func TestConnectGzipFramingUnderLoad(t *testing.T) {
	testkit.Slow(t, "hammers a connect-go handler with tens of thousands of gRPC calls")
	calls := 10_000
	if v := os.Getenv("RANGER_GZIP_HAMMER_CALLS"); v != "" {
		var err error
		if calls, err = strconv.Atoi(v); err != nil {
			t.Fatal(err)
		}
	}
	srv := connect.NewServer()
	adapterv1connect.RegisterRouterServiceHandler(srv, fixedRouter{})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv) // defaults: gzip, no minimum size
	sock := shortDir(t) + "/g.sock"
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	hs := &http.Server{Handler: mux, Protocols: &p}
	go func() { _ = hs.Serve(l) }()
	t.Cleanup(func() { _ = hs.Close() })

	client := unixClient(sock)
	reqMsg, err := proto.Marshal(&adapterv1.RouteRequest{Key: text("user:42")})
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 5+len(reqMsg))
	binary.BigEndian.PutUint32(body[1:5], uint32(len(reqMsg)))
	copy(body[5:], reqMsg)

	var (
		next, compressed, plain atomic.Int64
		mu                      sync.Mutex
		failures                []string
	)
	fail := func(f string, a ...any) {
		mu.Lock()
		defer mu.Unlock()
		if len(failures) < 10 {
			failures = append(failures, fmt.Sprintf(f, a...))
		}
	}
	call := func() {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://adapter/ranger.adapter.v1.RouterService/Route", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("Te", "trailers")
		req.Header.Set("Grpc-Accept-Encoding", "identity, deflate, gzip") // what grpcio sends
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := client.Do(req)
		if err != nil {
			fail("transport: %v", err)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			fail("read: %v", err)
			return
		}
		if len(data) < 5 {
			fail("short response (%d bytes), grpc-status %q", len(data), resp.Trailer.Get("Grpc-Status"))
			return
		}
		flag, n := data[0], binary.BigEndian.Uint32(data[1:5])
		payload := data[5:]
		if int(n) != len(payload) {
			fail("frame length %d, payload %d", n, len(payload))
			return
		}
		isGzip := len(payload) >= 2 && payload[0] == 0x1f && payload[1] == 0x8b
		if (flag&1 == 1) != isGzip {
			fail("compressed flag %d but payload gzip=%v (grpc-encoding %q): % x", flag, isGzip, resp.Header.Get("Grpc-Encoding"), payload[:min(16, len(payload))])
			return
		}
		if flag&1 == 1 {
			if resp.Header.Get("Grpc-Encoding") != "gzip" {
				fail("compressed frame without grpc-encoding: gzip (%q)", resp.Header.Get("Grpc-Encoding"))
			}
			compressed.Add(1)
			return
		}
		var out adapterv1.RouteResponse
		if err := proto.Unmarshal(payload, &out); err != nil {
			fail("uncompressed payload does not decode: %v", err)
		}
		plain.Add(1)
	}
	const workers = 16
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= int64(calls) {
				call()
			}
		}()
	}
	wg.Wait()
	t.Logf("%d calls: %d gzip frames, %d plain frames", calls, compressed.Load(), plain.Load())
	if len(failures) > 0 {
		t.Fatalf("inconsistent frames (first %d):\n%v", len(failures), failures)
	}
	if compressed.Load() != int64(calls) {
		t.Fatalf("%d of %d responses were compressed; the default handler should compress all of them", compressed.Load(), calls)
	}
}
