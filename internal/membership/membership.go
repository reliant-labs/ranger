package membership

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
)

// Sources.
const (
	// Heartbeat: a task is a member while it heartbeats within task_ttl.
	Heartbeat = "heartbeat"
	// Kubernetes: the ready endpoints of a Kubernetes Service.
	Kubernetes = "kubernetes"
)

// Known lists every membership source, for error messages.
var Known = []string{Heartbeat, Kubernetes}

// Kubernetes parameter names.
const (
	ParamNamespace   = "namespace"
	ParamService     = "service"
	ParamPort        = "port"
	ParamAddressType = "address_type"
	ParamManagedBy   = "managed_by"
)

// Slice managers (the endpointslice.kubernetes.io/managed-by label).
const (
	// DefaultManagedBy is Kubernetes' own endpoint-slice controller: by
	// default only its slices are read, so whoever may create an
	// EndpointSlice in the namespace cannot inject members by naming the
	// Service alone.
	DefaultManagedBy = "endpointslice-controller.k8s.io"
	// AnyManager reads slices whatever manages them.
	AnyManager = "*"
)

// Address types (discovery.k8s.io/v1 AddressType values Ranger reads).
const (
	AddressIPv4 = "IPv4"
	AddressIPv6 = "IPv6"
)

// KubernetesParams are a kubernetes job's validated parameters.
type KubernetesParams struct {
	// Namespace and Service name the Service whose EndpointSlices are the
	// job's members.
	Namespace string
	Service   string
	// Port is the name of the Service port whose endpoint port becomes the
	// task address; "" means the Service's only port.
	Port string
	// AddressType is AddressIPv4 or AddressIPv6.
	AddressType string
	// ManagedBy is the managed-by label a slice must carry: DefaultManagedBy
	// unless the spec names another controller, or AnyManager.
	ManagedBy string
}

// Key is what a watch is shared by: the Service and the slice manager (part
// of the server-side selector).
func (p KubernetesParams) Key() string { return p.Namespace + "/" + p.Service + "@" + p.ManagedBy }

// dns1123Label is a Kubernetes namespace (and Service port) name.
var dns1123Label = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// dns1035Label is a Kubernetes Service name.
var dns1035Label = regexp.MustCompile(`^[a-z]([-a-z0-9]*[a-z0-9])?$`)

// labelValue is a Kubernetes label value (non-empty).
var labelValue = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_./]*[A-Za-z0-9])?$`)

const maxLabelLen = 63

// Selects reports whether an EndpointSlice with labels belongs to p: the
// Service's name, and the managed-by label unless p accepts any manager.
func (p KubernetesParams) Selects(labels map[string]string) bool {
	return labels["kubernetes.io/service-name"] == p.Service &&
		(p.ManagedBy == AnyManager || labels["endpointslice.kubernetes.io/managed-by"] == p.ManagedBy)
}

// ParseKubernetes validates a kubernetes job's membership_source_params (as
// structpb.Struct.AsMap returns them). Unknown parameters are refused, so a
// typo is caught when the spec is written.
func ParseKubernetes(params map[string]any) (KubernetesParams, error) {
	var errs []error
	known := map[string]bool{ParamNamespace: true, ParamService: true, ParamPort: true, ParamAddressType: true, ParamManagedBy: true}
	var unknown []string
	for k := range params {
		if !known[k] {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		errs = append(errs, fmt.Errorf("unknown parameter(s) %s (known: %s, %s, %s, %s, %s)",
			strings.Join(unknown, ", "), ParamNamespace, ParamService, ParamPort, ParamAddressType, ParamManagedBy))
	}
	str := func(name string) string {
		v, ok := params[name]
		if !ok {
			return ""
		}
		s, ok := v.(string)
		if !ok {
			errs = append(errs, fmt.Errorf("parameter %q must be a string", name))
		}
		return s
	}
	p := KubernetesParams{
		Namespace:   str(ParamNamespace),
		Service:     str(ParamService),
		Port:        str(ParamPort),
		AddressType: str(ParamAddressType),
		ManagedBy:   str(ParamManagedBy),
	}
	switch {
	case p.Namespace == "":
		errs = append(errs, fmt.Errorf("parameter %q is required", ParamNamespace))
	case len(p.Namespace) > maxLabelLen || !dns1123Label.MatchString(p.Namespace):
		errs = append(errs, fmt.Errorf("parameter %q: %q is not a valid namespace name (a DNS-1123 label)", ParamNamespace, p.Namespace))
	}
	switch {
	case p.Service == "":
		errs = append(errs, fmt.Errorf("parameter %q is required", ParamService))
	case len(p.Service) > maxLabelLen || !dns1035Label.MatchString(p.Service):
		errs = append(errs, fmt.Errorf("parameter %q: %q is not a valid Service name (a DNS-1035 label)", ParamService, p.Service))
	}
	if p.Port != "" && (len(p.Port) > maxLabelLen || !dns1123Label.MatchString(p.Port)) {
		errs = append(errs, fmt.Errorf("parameter %q: %q is not a valid Service port name (a DNS-1123 label)", ParamPort, p.Port))
	}
	switch p.AddressType {
	case "":
		p.AddressType = AddressIPv4
	case AddressIPv4, AddressIPv6:
	default:
		errs = append(errs, fmt.Errorf("parameter %q: %q must be %q or %q", ParamAddressType, p.AddressType, AddressIPv4, AddressIPv6))
	}
	switch {
	case p.ManagedBy == "":
		p.ManagedBy = DefaultManagedBy
	case p.ManagedBy == AnyManager:
	case len(p.ManagedBy) > maxLabelLen || !labelValue.MatchString(p.ManagedBy):
		errs = append(errs, fmt.Errorf("parameter %q: %q is not a valid label value (or %q for any manager)", ParamManagedBy, p.ManagedBy, AnyManager))
	}
	if err := errors.Join(errs...); err != nil {
		return KubernetesParams{}, fmt.Errorf("membership source %q: %w", Kubernetes, err)
	}
	return p, nil
}

// Allowlist is the set of namespaces a server lets jobs watch
// (ranger.kubernetes_namespaces). The zero value allows nothing: the
// kubernetes source is disabled.
type Allowlist struct {
	all bool
	set map[string]bool
}

// ParseAllowlist parses ranger.kubernetes_namespaces: comma-separated
// namespaces, or "*" for every namespace. Blank entries are ignored.
func ParseAllowlist(s string) (Allowlist, error) {
	var a Allowlist
	for _, ns := range strings.Split(s, ",") {
		ns = strings.TrimSpace(ns)
		switch {
		case ns == "":
			continue
		case ns == "*":
			a.all = true
		case len(ns) > maxLabelLen || !dns1123Label.MatchString(ns):
			return Allowlist{}, fmt.Errorf("ranger.kubernetes_namespaces: %q is not a valid namespace name", ns)
		default:
			if a.set == nil {
				a.set = map[string]bool{}
			}
			a.set[ns] = true
		}
	}
	return a, nil
}

// Enabled reports whether any namespace is allowed.
func (a Allowlist) Enabled() bool { return a.all || len(a.set) > 0 }

// Allows reports whether jobs may watch Services in namespace.
func (a Allowlist) Allows(namespace string) bool { return a.all || a.set[namespace] }

// Cluster reports whether every namespace is allowed (one cluster-wide
// grant rather than one per namespace).
func (a Allowlist) Cluster() bool { return a.all }

// Namespaces returns the allowed namespaces, sorted (nil when Cluster).
func (a Allowlist) Namespaces() []string {
	if a.all {
		return nil
	}
	out := make([]string, 0, len(a.set))
	for ns := range a.set {
		out = append(out, ns)
	}
	sort.Strings(out)
	return out
}

// Skipped counts what a source left out of a membership and why, so an
// operator can tell an empty job from a misconfigured one.
type Skipped struct {
	// NoPort: EndpointSlices with no port of the requested name (or, with
	// no name requested, more than one port).
	NoPort int
	// NoPod: endpoints whose targetRef is not a Pod with a name and a UID.
	NoPod int
	// NoAddress: endpoints with no address.
	NoAddress int
	// NotServing: endpoints that are not ready, or terminating and no
	// longer serving.
	NotServing int
}

// Status is what a subscription knows about its watch.
type Status struct {
	// Synced: the source has read the Service at least once. Before that
	// there is no membership to report (fail static).
	Synced bool
	// LastHeard is when the API server last answered the watch: a list, a
	// watch opening, or any event, bookmarks included. Zero before the
	// first.
	LastHeard time.Time
	// Err is the most recent list or watch failure since the watch last
	// succeeded (nil when healthy). The source keeps its cache and retries
	// with backoff, so members are still reported.
	Err error
	// Skipped is what the last Members call left out.
	Skipped Skipped
	// Terminating names the pods whose endpoint is terminating (serving or
	// not) now, or was in any update the source received in the last few
	// minutes. A pod that leaves after being reported here left through
	// Kubernetes' shutdown path — drained, not lost — even if no read ever
	// saw it DRAINING (an app exiting on SIGTERM can go from ready to gone
	// between two reads). The mass-eviction guard never counts it.
	Terminating map[string]bool
}

// Subscription is one job leader's interest in a Service's members.
type Subscription interface {
	// Members derives the Service's members from the source's cache,
	// sorted by task id. Before the first sync it returns no members and
	// Status.Synced false: never take that for an empty Service.
	Members() ([]store.Member, Status, error)
	// Close ends the subscription. Idempotent.
	Close()
}
