// Package membership names a job's membership sources and parses their
// parameters. It has no Kubernetes dependency: the jobs handler validates
// specs with it, and only internal/membership/k8s (linked into the server
// binary, never into pkg/...) talks to a cluster.
//
// See docs/design/kubernetes-membership.md.
//
//forge:exclude-contract: data vocabulary — the membership sources' names, a strict decode and validate of their parameters, the namespace allowlist and the Subscription seam the k8s source implements; no I/O, time or state
package membership
