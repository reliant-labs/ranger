package extproc

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	"sigs.k8s.io/yaml"
)

// Limits on the route table. A route table is operator-written, but it is
// still parsed into per-request work, so every list is bounded.
const (
	// DefaultMaxJobs bounds how many jobs one extproc process follows when
	// the file does not say; MaxJobsLimit is the most it may say. Each job is
	// one assignment watch and one in-memory copy of its assignment.
	DefaultMaxJobs = 64
	MaxJobsLimit   = 1024

	maxRoutes          = 256
	maxKeySources      = 8
	maxRegexLen        = 1024
	maxNameLen         = 253
	maxEndpointsLimit  = 16
	maxPathSegmentSpec = 64
	maxCallers         = 64
)

// Policy is what a route does when it cannot name a destination.
type Policy string

const (
	// PolicyFallback sends no destination, so Envoy's own load balancer
	// (OverrideHost's fallback_policy) picks a host. The default.
	PolicyFallback Policy = "fallback"
	// PolicyReject answers the request with 503 from Envoy.
	PolicyReject Policy = "reject"
)

// File is the route table `ranger extproc --routes` reads (YAML or JSON).
// docs/envoy.md documents it for users; docs/design/envoy.md ("Decision 3")
// records why it has this shape.
type File struct {
	// Jobs are the jobs to follow. Every job is watched from startup, so
	// readiness means "every job has an assignment" and the set is bounded
	// by configuration, never by what requests name.
	Jobs []JobConfig `json:"jobs"`
	// Routes say, per kind of request, which job routes it and how its key
	// is found.
	Routes []RouteConfig `json:"routes"`
	// MaxJobs caps len(Jobs); 0 means DefaultMaxJobs.
	MaxJobs int `json:"max_jobs,omitempty"`
}

// JobConfig names one job.
type JobConfig struct {
	// Name is "namespace/name", or "name" in the default namespace.
	Name string `json:"name"`
	// Prehashed declares the job's hash PREHASHED: extracted keys are then
	// 63-bit integers (decimal, or hex with 0x) rather than bytes to hash.
	Prehashed bool `json:"prehashed,omitempty"`
	// HotPicker chooses among the replicas of a load-replicated range, one
	// Ranger replicated because it was hot: HotPickerRandom (the default)
	// spreads even a single hot key's requests over every replica;
	// HotPickerRendezvous keeps each key on one replica, for jobs where
	// per-key affinity (a KV cache) beats spreading. Every other range
	// always uses rendezvous.
	HotPicker string `json:"hot_picker,omitempty"`
}

// Hot pickers a JobConfig may name.
const (
	HotPickerRandom     = "random"
	HotPickerRendezvous = "rendezvous"
)

// RouteConfig is one route.
type RouteConfig struct {
	// Name selects the route from Envoy: gRPC initial metadata
	// x-ranger-route on the ext_proc stream (ExtProcPerRoute.overrides.
	// grpc_initial_metadata), which clients cannot set. Required, unique.
	Name string `json:"name"`
	// Job is the JobConfig.Name that routes this route's requests.
	Job string `json:"job"`
	// Match selects the route when Envoy names none (routes are tried in
	// order; a route without Match matches every request), and must also
	// hold when Envoy names the route: a request it does not match is not
	// this route's (passthrough), so a route enabled on a wildcard Envoy
	// virtual host still only routes its own authority.
	Match *MatchConfig `json:"match,omitempty"`
	// Key lists where the key may be found, tried in order; the first
	// source that yields a non-empty value wins.
	Key []KeySource `json:"key"`
	// MaxEndpoints is how many endpoints the destination lists: the key's
	// owner first, then the range's other replicas as retry fallbacks.
	// Default 1, which ORIGINAL_DST clusters require (they take one address).
	MaxEndpoints int `json:"max_endpoints,omitempty"`
	// OnMissingKey is the policy when no key source yields a value.
	OnMissingKey Policy `json:"on_missing_key,omitempty"`
	// OnUnroutable is the policy when the job has no assignment yet, or no
	// replica of the key's range has a resolvable address.
	OnUnroutable Policy `json:"on_unroutable,omitempty"`
	// RecordLoad counts one unit of load per routed request toward the
	// job's `router` load source. Default true; it only takes effect when
	// the process reports load (a proxy-role key).
	RecordLoad *bool `json:"record_load,omitempty"`
	// ClearRouteCache asks Envoy to re-run route matching after the
	// destination header is set. Needed only when an Envoy route matches on
	// that header; it is off by default because both supported cluster
	// kinds read the header at host selection, after ext_proc.
	ClearRouteCache bool `json:"clear_route_cache,omitempty"`
	// AllowedCallers restricts which callers may use the route; nil admits
	// any caller that reaches extproc. Enforcing it needs a caller identity
	// source (Options.CallerIdentity, --caller-identity); a route table
	// with it and no source is refused at startup.
	AllowedCallers *CallersConfig `json:"allowed_callers,omitempty"`
}

// CallersConfig lists the identities admitted to a route: a caller whose
// SPIFFE namespace is in Namespaces, or whose principal is in Principals,
// may use it.
type CallersConfig struct {
	// Namespaces are Kubernetes namespaces (the ns of spiffe://td/ns/…/sa/…).
	Namespaces []string `json:"namespaces,omitempty"`
	// Principals are "<trust domain>/ns/<ns>/sa/<sa>", as in Istio's
	// AuthorizationPolicy; a "spiffe://" prefix is accepted and dropped.
	Principals []string `json:"principals,omitempty"`
}

// MatchConfig selects a route by request properties; every set condition
// must hold.
type MatchConfig struct {
	// Authority matches the request's :authority (Host), case-insensitively,
	// with or without its port.
	Authority string `json:"authority,omitempty"`
	// PathPrefix matches the start of :path.
	PathPrefix string `json:"path_prefix,omitempty"`
	// Header matches a request header's exact value.
	Header *HeaderMatch `json:"header,omitempty"`
}

// HeaderMatch is a header name and exact value.
type HeaderMatch struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// KeySource is one place a key may be found. Exactly one field is set.
type KeySource struct {
	// Header names a request header. gRPC metadata are HTTP/2 headers, so a
	// metadata key is named the same way.
	Header string `json:"header,omitempty"`
	// PathRegex is a regular expression over :path (query string included)
	// whose first capture group is the key.
	PathRegex string `json:"path_regex,omitempty"`
	// PathSegment is the 0-based index of a "/"-separated segment of the
	// path (query string excluded): segment 1 of /kv/user:42 is "user:42".
	PathSegment *int `json:"path_segment,omitempty"`
	// Query names a query-string parameter.
	Query string `json:"query,omitempty"`
}

// LoadFile reads and validates a route table.
func LoadFile(path string) (*File, error) {
	b, err := os.ReadFile(path) //nolint:gosec // the operator names the route table
	if err != nil {
		return nil, fmt.Errorf("extproc: read routes: %w", err)
	}
	f, err := ParseFile(b)
	if err != nil {
		return nil, fmt.Errorf("extproc: %s: %w", path, err)
	}
	return f, nil
}

// ParseFile parses and validates a route table. Unknown fields are errors, so
// a typo fails at startup instead of silently routing nothing.
func ParseFile(b []byte) (*File, error) {
	var f File
	if err := yaml.UnmarshalStrict(b, &f); err != nil {
		return nil, fmt.Errorf("parse routes: %w", err)
	}
	if err := f.Validate(); err != nil {
		return nil, err
	}
	return &f, nil
}

// Validate checks the route table and fills in defaults.
func (f *File) Validate() error {
	maxJobs := f.MaxJobs
	switch {
	case maxJobs == 0:
		maxJobs = DefaultMaxJobs
	case maxJobs < 0 || maxJobs > MaxJobsLimit:
		return fmt.Errorf("max_jobs %d must be between 1 and %d", maxJobs, MaxJobsLimit)
	}
	if len(f.Jobs) == 0 {
		return errors.New("at least one job is required")
	}
	if len(f.Jobs) > maxJobs {
		return fmt.Errorf("%d jobs exceeds max_jobs %d", len(f.Jobs), maxJobs)
	}
	jobs := map[string]bool{}
	for i := range f.Jobs {
		j := &f.Jobs[i]
		ns, name, err := parseJobName(j.Name)
		if err != nil {
			return fmt.Errorf("jobs[%d]: %w", i, err)
		}
		j.Name = ns + "/" + name
		switch j.HotPicker {
		case "":
			j.HotPicker = HotPickerRandom
		case HotPickerRandom, HotPickerRendezvous:
		default:
			return fmt.Errorf("jobs[%d]: hot_picker %q: want %q or %q", i, j.HotPicker, HotPickerRandom, HotPickerRendezvous)
		}
		if jobs[j.Name] {
			return fmt.Errorf("jobs[%d]: job %q listed twice", i, j.Name)
		}
		jobs[j.Name] = true
	}

	if len(f.Routes) == 0 {
		return errors.New("at least one route is required")
	}
	if len(f.Routes) > maxRoutes {
		return fmt.Errorf("%d routes exceeds the limit of %d", len(f.Routes), maxRoutes)
	}
	names := map[string]bool{}
	for i := range f.Routes {
		r := &f.Routes[i]
		if err := r.validate(jobs); err != nil {
			return fmt.Errorf("routes[%d] (%s): %w", i, r.Name, err)
		}
		if names[r.Name] {
			return fmt.Errorf("routes[%d]: route name %q used twice", i, r.Name)
		}
		names[r.Name] = true
	}
	return nil
}

func (r *RouteConfig) validate(jobs map[string]bool) error {
	if r.Name == "" || len(r.Name) > maxNameLen {
		return fmt.Errorf("name is required (at most %d bytes)", maxNameLen)
	}
	ns, name, err := parseJobName(r.Job)
	if err != nil {
		return fmt.Errorf("job: %w", err)
	}
	r.Job = ns + "/" + name
	if !jobs[r.Job] {
		return fmt.Errorf("job %q is not in jobs", r.Job)
	}
	if r.Match != nil {
		if h := r.Match.Header; h != nil {
			if h.Name == "" {
				return errors.New("match.header.name is required")
			}
			h.Name = strings.ToLower(h.Name)
		}
	}
	if a := r.AllowedCallers; a != nil {
		if len(a.Namespaces)+len(a.Principals) == 0 {
			return errors.New("allowed_callers admits no one: list namespaces or principals, or remove it")
		}
		if len(a.Namespaces) > maxCallers || len(a.Principals) > maxCallers {
			return fmt.Errorf("allowed_callers lists more than %d namespaces or principals", maxCallers)
		}
		for _, ns := range a.Namespaces {
			if ns == "" || len(ns) > maxNameLen || strings.Contains(ns, "/") {
				return fmt.Errorf("allowed_callers.namespaces: %q is not a namespace", ns)
			}
		}
		for i, p := range a.Principals {
			p = strings.TrimPrefix(p, "spiffe://")
			if _, ok := parseSPIFFE("spiffe://" + p); !ok {
				return fmt.Errorf("allowed_callers.principals: %q must be <trust domain>/ns/<namespace>/sa/<service account>", a.Principals[i])
			}
			a.Principals[i] = p
		}
	}
	if len(r.Key) == 0 {
		return errors.New("at least one key source is required")
	}
	if len(r.Key) > maxKeySources {
		return fmt.Errorf("%d key sources exceeds the limit of %d", len(r.Key), maxKeySources)
	}
	for i := range r.Key {
		if err := r.Key[i].validate(); err != nil {
			return fmt.Errorf("key[%d]: %w", i, err)
		}
	}
	switch {
	case r.MaxEndpoints == 0:
		r.MaxEndpoints = 1
	case r.MaxEndpoints < 0 || r.MaxEndpoints > maxEndpointsLimit:
		return fmt.Errorf("max_endpoints %d must be between 1 and %d", r.MaxEndpoints, maxEndpointsLimit)
	}
	for _, p := range []*Policy{&r.OnMissingKey, &r.OnUnroutable} {
		switch *p {
		case "":
			*p = PolicyFallback
		case PolicyFallback, PolicyReject:
		default:
			return fmt.Errorf("policy %q must be %q or %q", *p, PolicyFallback, PolicyReject)
		}
	}
	return nil
}

func (k *KeySource) validate() error {
	set := 0
	if k.Header != "" {
		set++
		k.Header = strings.ToLower(k.Header)
	}
	if k.PathRegex != "" {
		set++
		if len(k.PathRegex) > maxRegexLen {
			return fmt.Errorf("path_regex is longer than %d bytes", maxRegexLen)
		}
		re, err := regexp.Compile(k.PathRegex)
		if err != nil {
			return fmt.Errorf("path_regex: %w", err)
		}
		if re.NumSubexp() < 1 {
			return errors.New("path_regex needs a capture group: its first group is the key")
		}
	}
	if k.PathSegment != nil {
		set++
		if *k.PathSegment < 0 || *k.PathSegment >= maxPathSegmentSpec {
			return fmt.Errorf("path_segment %d must be between 0 and %d", *k.PathSegment, maxPathSegmentSpec-1)
		}
	}
	if k.Query != "" {
		set++
	}
	if set != 1 {
		return errors.New("exactly one of header, path_regex, path_segment, query must be set")
	}
	return nil
}

// parseJobName splits "namespace/name" ("name" means the default namespace).
func parseJobName(s string) (namespace, name string, err error) {
	if s == "" {
		return "", "", errors.New("job name is required")
	}
	namespace, name = "default", s
	if i := strings.IndexByte(s, '/'); i >= 0 {
		namespace, name = s[:i], s[i+1:]
	}
	if namespace == "" || name == "" || strings.Contains(name, "/") || len(namespace) > maxNameLen || len(name) > maxNameLen {
		return "", "", fmt.Errorf("job %q must be \"namespace/name\" or \"name\"", s)
	}
	return namespace, name, nil
}
