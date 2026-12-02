package k8s

import "github.com/reliant-labs/ranger/internal/membership"

// Service is the kubernetes membership source as the assigner uses it: a
// job's leader subscribes to the Service its job names and reads the
// members from a shared EndpointSlice informer.
//
// forge:outbound-io
type Service interface {
	// Subscribe starts (or joins) the watch of p's Service. onChange is
	// called, without blocking and from the informer's goroutine, whenever
	// the Service's slices change and once when the watch first syncs. A
	// namespace outside ranger.kubernetes_namespaces is ErrNotAllowed.
	Subscribe(p membership.KubernetesParams, onChange func()) (membership.Subscription, error)
	// Watching returns how many Services this replica watches.
	Watching() int
	// Allows reports whether this replica may watch Services in namespace
	// (ranger.kubernetes_namespaces). A replica that may not must not lead
	// a job that names one.
	Allows(namespace string) bool
}
