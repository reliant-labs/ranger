// Package extproc is `ranger extproc`: an Envoy external processor
// (envoy.service.ext_proc.v3) that routes each request to the task owning
// its key, so an unmodified service gets Ranger's key affinity by putting
// Envoy in front of it. docs/design/envoy.md is the design; docs/envoy.md the
// user guide.
//
// Per request Envoy streams the request headers here. The server selects a
// route (named by Envoy through the stream's x-ranger-route metadata, or by
// matching), extracts the key (a header, a path regex or segment, a query
// parameter), looks it up in a local routing.Router — no network on the
// request path; the Router follows the job's assignment in the background
// and fails static — and answers with the destination in the
// x-gateway-destination-endpoint header and the envoy.lb dynamic metadata,
// the Gateway API Inference Extension endpoint-picker protocol (v1.0.0).
// Envoy routes on it with the OverrideHost load-balancing policy (or an
// ORIGINAL_DST cluster). When it cannot route, a route either names no
// destination (Envoy's fallback balancer picks) or answers 503.
//
// This package is the only one that depends on Envoy's generated API and
// grpc-go; the SDK packages stay free of both.
//
//forge:not-a-component: built only by the `ranger extproc` command, never by the server root
package extproc
