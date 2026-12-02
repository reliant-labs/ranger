package k8s

import (
	"net"
	"sort"
	"strconv"

	discoveryv1 "k8s.io/api/discovery/v1"

	"github.com/reliant-labs/ranger/internal/membership"
	"github.com/reliant-labs/ranger/internal/store"
)

// Derive maps the EndpointSlices of one Service to the job's members
// (docs/design/kubernetes-membership.md, Decision 1):
//
//   - task id = targetRef.name of a Pod, incarnation = its UID (a pod
//     deleted and recreated under the same name is a restart);
//   - address = addresses[0] and the port named p.Port (the slice's only
//     port when p.Port is empty), as host:port with IPv6 bracketed;
//   - zone = the endpoint's zone;
//   - serving and not terminating: ACTIVE; terminating and still serving:
//     DRAINING (its ranges move away while it serves); anything else is not
//     a member. Unset conditions read as the API documents: ready = true,
//     serving = ready, terminating = false. ACTIVE follows serving rather
//     than ready because a publishNotReadyAddresses Service reports every
//     endpoint ready.
//
// Slices of another address family are ignored. A pod listed twice (in two
// slices while the controller moves endpoints between them) is one member:
// ACTIVE before DRAINING, then the lowest address, so the result does not
// depend on the order slices are listed. Members are sorted by task id.
func Derive(slices []*discoveryv1.EndpointSlice, p membership.KubernetesParams) ([]store.Member, membership.Skipped) {
	var skipped membership.Skipped
	byID := map[string]store.Member{}
	for _, s := range slices {
		if s == nil || string(s.AddressType) != p.AddressType {
			continue
		}
		port, ok := selectPort(s.Ports, p.Port)
		if !ok {
			skipped.NoPort++
			continue
		}
		for i := range s.Endpoints {
			m, why := member(&s.Endpoints[i], port)
			switch why {
			case skipNone:
			case skipNoPod:
				skipped.NoPod++
				continue
			case skipNoAddress:
				skipped.NoAddress++
				continue
			case skipNotServing:
				skipped.NotServing++
				continue
			}
			if old, dup := byID[m.TaskID]; dup && !better(m, old) {
				continue
			}
			byID[m.TaskID] = m
		}
	}
	out := make([]store.Member, 0, len(byID))
	for _, m := range byID {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TaskID < out[j].TaskID })
	return out, skipped
}

// Terminating returns the pods with a terminating endpoint (serving or not)
// in any of slices, whatever their address family or ports: such a pod is
// shutting down by Kubernetes' own hand.
func Terminating(slices []*discoveryv1.EndpointSlice) []string {
	var out []string
	for _, s := range slices {
		if s == nil {
			continue
		}
		for i := range s.Endpoints {
			ep := &s.Endpoints[i]
			if ref := ep.TargetRef; boolOr(ep.Conditions.Terminating, false) && ref != nil && ref.Kind == "Pod" && ref.Name != "" {
				out = append(out, ref.Name)
			}
		}
	}
	return out
}

type skipReason int

const (
	skipNone skipReason = iota
	skipNoPod
	skipNoAddress
	skipNotServing
)

func member(ep *discoveryv1.Endpoint, port int32) (store.Member, skipReason) {
	ref := ep.TargetRef
	if ref == nil || ref.Kind != "Pod" || ref.Name == "" || ref.UID == "" {
		return store.Member{}, skipNoPod
	}
	if len(ep.Addresses) == 0 || ep.Addresses[0] == "" {
		return store.Member{}, skipNoAddress
	}
	ready := boolOr(ep.Conditions.Ready, true)
	serving := boolOr(ep.Conditions.Serving, ready)
	terminating := boolOr(ep.Conditions.Terminating, false)
	var state store.TaskState
	switch {
	case terminating && serving:
		state = store.TaskStateDraining
	case !terminating && serving:
		// serving, not ready: with publishNotReadyAddresses the
		// controller reports every endpoint ready, and only serving
		// follows the pod's Ready condition (it equals ready otherwise).
		state = store.TaskStateActive
	default:
		return store.Member{}, skipNotServing
	}
	m := store.Member{
		TaskID:      ref.Name,
		Incarnation: string(ref.UID),
		Address:     net.JoinHostPort(ep.Addresses[0], strconv.Itoa(int(port))),
		State:       state,
	}
	if ep.Zone != nil {
		m.Zone = *ep.Zone
	}
	return m, skipNone
}

// selectPort finds the port named name among a slice's ports, or the only
// port when name is empty. A nil port number means "all ports" (a Service
// without ports) and cannot become an address.
func selectPort(ports []discoveryv1.EndpointPort, name string) (int32, bool) {
	if name == "" {
		if len(ports) != 1 || ports[0].Port == nil {
			return 0, false
		}
		return *ports[0].Port, true
	}
	for _, pt := range ports {
		if pt.Name != nil && *pt.Name == name && pt.Port != nil {
			return *pt.Port, true
		}
	}
	return 0, false
}

// better reports whether a should replace b as the one member of a pod
// listed twice.
func better(a, b store.Member) bool {
	if (a.State == store.TaskStateActive) != (b.State == store.TaskStateActive) {
		return a.State == store.TaskStateActive
	}
	return a.Address < b.Address
}

func boolOr(b *bool, def bool) bool {
	if b == nil {
		return def
	}
	return *b
}
