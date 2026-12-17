package rangerclient

import (
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"time"

	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
)

// APIKeyHeader is the HTTP header that carries Config.APIKey.
const APIKeyHeader = rangerconn.APIKeyHeader

// DefaultReadMaxBytes is the largest single message a client accepts from
// the server unless Config.ReadMaxBytes says otherwise. It is far above any
// realistic assignment but still finite, so a misbehaving server cannot make
// a client buffer without bound.
const DefaultReadMaxBytes = rangerconn.DefaultReadMaxBytes

// Job names the sharded application a client talks about. A job is unique by
// (Namespace, Name); an empty Namespace means "default".
type Job struct {
	Namespace string
	Name      string
}

// String formats j as "namespace/name" ("default/name" for an empty namespace).
func (j Job) String() string {
	return rangerconn.JobLabel(j.Namespace, j.Name)
}

// Backoff is a jittered exponential retry schedule.
type Backoff struct {
	// Initial is the nominal delay before the first retry. Default 500ms.
	Initial time.Duration
	// Max caps the nominal delay. Default 30s.
	Max time.Duration
}

// Delay returns how long to wait before retry number attempt (0-based): the
// nominal delay Initial·2^attempt, capped at Max, with "equal jitter" — a
// uniformly random value in [nominal/2, nominal] — so that many clients
// whose stream ended together (a server restart) do not redial in lockstep.
// A zero Backoff uses the defaults.
func (b Backoff) Delay(attempt int) time.Duration {
	b = b.withDefaults()
	d := b.Initial
	for i := 0; i < attempt && d < b.Max; i++ {
		d *= 2
	}
	d = min(d, b.Max)
	half := d / 2
	return half + time.Duration(rand.Int64N(int64(d-half)+1))
}

func (b Backoff) withDefaults() Backoff {
	if b.Initial <= 0 {
		b.Initial = 500 * time.Millisecond
	}
	if b.Max <= 0 {
		b.Max = 30 * time.Second
	}
	b.Max = max(b.Max, b.Initial)
	return b
}

// Config is the connection configuration shared by every Ranger client
// library (routing, rangelet). The zero value is not usable: Target and
// Job.Name are required.
type Config struct {
	// Target is the base URL of a Ranger server, e.g.
	// "https://ranger.example.com:8443". The scheme (http or https) is required.
	Target string
	// APIKey authenticates the client; it is sent as the X-API-Key header on
	// every call. Empty sends no header. Use an https:// Target: a key sent
	// over plain http to a host that is not loopback is logged as a warning.
	APIKey string
	// HTTPClient carries every call. Nil uses a client with no overall
	// timeout (assignment watches are long-lived streams), so bound unary
	// calls with contexts, not with http.Client.Timeout. The default client
	// never follows a redirect, so the API key cannot be sent to wherever a
	// 3xx points. Supply one to set TLS, proxies or HTTP/2 keepalives; its
	// redirect policy is then yours.
	HTTPClient *http.Client
	// Job is the sharded application to watch or serve.
	Job Job
	// Logger receives operational logs. Nil uses slog.Default().
	Logger *slog.Logger
	// Backoff schedules reconnects and retries. The zero value is sensible.
	Backoff Backoff
	// Prehashed declares that the job's hash is PREHASHED: applications pass
	// ready-made keyspace.Keys (the *Key methods) and never raw key bytes.
	// Leave false for the default XXH64_63 hash.
	Prehashed bool
	// ReadMaxBytes bounds one message received from the server. Zero means
	// DefaultReadMaxBytes (64 MiB); a negative value removes the limit.
	// Responses may be gzip-compressed; the limit applies to the
	// decompressed size.
	ReadMaxBytes int
	// DisableDeltas makes the assignment watch ask for full assignments
	// only. By default it asks for deltas — the changes since the
	// assignment it holds, verified against the server's digest of the
	// result — and uses them when the server sends them, falling back to a
	// full assignment whenever one cannot be verified. Servers that predate
	// deltas send full assignments either way.
	DisableDeltas bool
}

// Validate reports whether c is usable: a Target with an http or https
// scheme and a host, and a Job name. It does not touch the network.
func (c Config) Validate() error {
	u, err := url.Parse(c.Target)
	switch {
	case c.Target == "":
		return errors.New("rangerclient: Config.Target is required")
	case err != nil:
		return fmt.Errorf("rangerclient: Config.Target %q: %w", c.Target, err)
	case u.Scheme != "http" && u.Scheme != "https":
		return fmt.Errorf("rangerclient: Config.Target %q needs an http:// or https:// scheme", c.Target)
	case u.Host == "":
		return fmt.Errorf("rangerclient: Config.Target %q has no host", c.Target)
	case c.Job.Name == "":
		return errors.New("rangerclient: Config.Job.Name is required")
	}
	return nil
}

func (c Config) settings() rangerconn.Settings {
	return rangerconn.Settings{
		Target:       c.Target,
		APIKey:       c.APIKey,
		HTTPClient:   c.HTTPClient,
		ReadMaxBytes: c.ReadMaxBytes,
		Namespace:    c.Job.Namespace,
		Name:         c.Job.Name,
		Logger:       c.Logger,
		Prehashed:    c.Prehashed,
		Backoff:      c.Backoff.Delay,
	}
}
