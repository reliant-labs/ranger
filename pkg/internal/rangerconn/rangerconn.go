// Package rangerconn is the private plumbing under Ranger's public client
// libraries (pkg/rangerclient, pkg/routing, pkg/rangelet): it builds the
// generated Connect clients and keeps them, and every generated type, out of
// the public API.
package rangerconn

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"time"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/reliant-labs/ranger/gen/services/assignments/v1/assignmentsv1connect"
	"github.com/reliant-labs/ranger/gen/services/load/v1/loadv1connect"
	"github.com/reliant-labs/ranger/gen/services/tasks/v1/tasksv1connect"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// APIKeyHeader is the HTTP header that carries the API key.
const APIKeyHeader = "X-API-Key"

// DefaultReadMaxBytes bounds one received message when the caller sets no
// limit. Connect's own default is 4 MiB, which a large job's assignment can
// exceed; 64 MiB is far past any real assignment yet still finite.
const DefaultReadMaxBytes = 64 << 20

// Settings are the connection settings a Conn is built from; they mirror
// rangerclient.Config.
type Settings struct {
	Target     string
	APIKey     string
	HTTPClient *http.Client // nil: a client with no overall timeout that never follows redirects
	// ReadMaxBytes 0 means DefaultReadMaxBytes; negative means unlimited.
	ReadMaxBytes int
	Namespace    string
	Name         string
	Logger       *slog.Logger // nil: slog.Default()
	Prehashed    bool
	// Backoff returns the delay before retry number attempt (0-based).
	Backoff func(attempt int) time.Duration
}

// Conn is a Ranger server connection: generated clients plus the job's
// identity, logger and retry schedule. It is safe for concurrent use.
type Conn struct {
	Assignments assignmentsv1connect.AssignmentsServiceClient
	Tasks       tasksv1connect.TasksServiceClient
	Load        loadv1connect.LoadServiceClient

	// Ref is the wire form of the job name. Do not modify.
	Ref       *sharedv1.JobRef
	Label     string // "namespace/name"
	Logger    *slog.Logger
	Prehashed bool
	Backoff   func(attempt int) time.Duration
}

// New builds a Conn. It does not touch the network. Responses may be
// gzip-compressed: Connect clients advertise gzip by default.
func New(o Settings) *Conn {
	hc := o.HTTPClient
	if hc == nil {
		// forge:lint-disable-next-line forge-tracing-raw-http-client: a public SDK must not impose forge's observe/OpenTelemetry stack; applications that want traces pass their own HTTPClient
		// It never follows a redirect: the API key is a request header, and a
		// 307/308 (or a 301/302 on the same domain) would carry it to
		// wherever the response points. Ranger's server never redirects an
		// RPC, so a redirect is a misconfigured or hostile path, and the
		// 3xx response surfaces as the call's error.
		hc = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	label := JobLabel(o.Namespace, o.Name)
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	log = log.With("job", label)
	var interceptors []connect.ClientInterceptor
	if o.APIKey != "" {
		interceptors = append(interceptors, apiKeyInterceptor(o.APIKey))
	}
	client := connect.NewClient(connecthttp.NewTransport(hc, o.Target, connecthttp.WithReadMaxBytes(ReadMaxBytes(o.ReadMaxBytes))), interceptors...)
	backoff := o.Backoff
	if backoff == nil {
		backoff = func(int) time.Duration { return time.Second }
	}
	return &Conn{
		Assignments: assignmentsv1connect.NewAssignmentsServiceClient(client),
		Tasks:       tasksv1connect.NewTasksServiceClient(client),
		Load:        loadv1connect.NewLoadServiceClient(client),
		Ref:         &sharedv1.JobRef{Namespace: o.Namespace, Name: o.Name},
		Label:       label,
		Logger:      log,
		Prehashed:   o.Prehashed,
		Backoff:     backoff,
	}
}

// JobLabel formats a job as "namespace/name" ("default/name" for an empty
// namespace).
func JobLabel(namespace, name string) string {
	if namespace == "" {
		namespace = "default"
	}
	return namespace + "/" + name
}

// ReadMaxBytes resolves a Config.ReadMaxBytes value to connect's convention
// (0 = unlimited).
func ReadMaxBytes(n int) int {
	switch {
	case n == 0:
		return DefaultReadMaxBytes
	case n < 0:
		return 0
	}
	return n
}

// WarnIfInsecureKey logs a warning when an API key would travel over plain
// http to a host that is not the local machine.
func WarnIfInsecureKey(log *slog.Logger, target, apiKey string) {
	if apiKey == "" {
		return
	}
	u, err := url.Parse(target)
	if err != nil || u.Scheme != "http" {
		return
	}
	host := u.Hostname()
	if host == "localhost" {
		return
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return
	}
	log.Warn("sending the API key over plain http to a non-loopback host; use an https:// Target", "target", target)
}

// Hash maps raw key bytes to a range key. It panics for a prehashed job,
// where raw keys are a programming error.
func Hash(prehashed bool, key []byte) keyspace.Key {
	if prehashed {
		panic("ranger: raw key bytes used with a Prehashed job; pass a keyspace.Key via the *Key methods")
	}
	return keyspace.Hash(key)
}

// HashString is Hash over a string, without copying.
func HashString(prehashed bool, key string) keyspace.Key {
	if prehashed {
		panic("ranger: raw key string used with a Prehashed job; pass a keyspace.Key via the *Key methods")
	}
	return keyspace.HashString(key)
}

func apiKeyInterceptor(key string) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			if info, ok := connect.CallInfoForClientContext(ctx); ok {
				info.RequestHeader().Set(APIKeyHeader, key)
			}
			return next(ctx, spec)
		}
	}
}
