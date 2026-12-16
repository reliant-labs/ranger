# Istio integration

Status: accepted, implemented on `feat/istio`.
Builds on [envoy.md](envoy.md) (the `ranger extproc` endpoint picker) and
[kubernetes-membership.md](kubernetes-membership.md) (members from a
Service's EndpointSlices).

## Goal

An application in an Istio mesh gets Ranger key-affinity routing **with no
application code and no Ranger container in its pods**: requests from mesh
clients to the application's Service go to the pod that owns the request's
key, chosen by `ranger extproc` inside Istio's own Envoy proxies, with the
pods behind the Service as the job's members. Concretely, an operator adds
to an existing mesh:

- a Ranger job with `membership_source: kubernetes` naming the Service;
- the Helm chart's `extproc` and `istio` values naming that Service;

and nothing else. The app's Deployment, Service and clients are unchanged.

## Verified external facts

Verified in December 2026 against primary sources: the `1.32.1` tags of
istio/istio, istio/api and istio/proxy, the Envoy commit istio/proxy pins,
istio.io's `release-1.32` branch, and kubernetes-sigs/gateway-api-inference-extension
`v1.5.0` (the version Istio 1.32 vendors). Then confirmed on a k3d cluster
running Istio 1.32.1 (the e2e below). Nobody needs to re-derive these.

**Target: Istio 1.32.1** (released 2026-12-02; 1.32 is supported until about
June 2027), **the only release tested**. Releases before it are unsupported:
OverrideHost needs Envoy ≥ 1.35, so nothing before Istio 1.27 can work, and
1.27–1.32.0 may work for the EnvoyFilter paths but are untested. The
InferencePool path is claimed for **1.32.1 and later** only: 1.32.1 fixed the
gateway sending the cluster name (`outbound|9002||…`) as the picker call's
`:authority`, which "Endpoint pickers that validate `:authority` per RFC 9113
... rejected every request with `PROTOCOL_ERROR`"
([1.32.1 release notes](https://github.com/istio/istio.io/blob/release-1.32/content/en/news/releases/1.32.x/announcing-1.32.1/index.md),
line 78). Rejected: a CI matrix over 1.27/1.28 — each Istio install adds
minutes per run, and those releases are out of support before most users
adopt this; the claim is narrowed instead.

- **The proxy.** istio/proxy 1.32.1 pins Envoy `ff15c477` (1.40.3-dev) and
  compiles in both extensions Ranger needs:
  `envoy.filters.http.ext_proc` and
  `envoy.load_balancing_policies.override_host` (still `status: alpha`), with
  `round_robin` for the fallback
  ([extensions_build_config.bzl](https://github.com/istio/proxy/blob/1.32.1/bazel/extension_config/extensions_build_config.bzl)).
- **No first-class Istio API inserts an ext_proc filter.** istio/api 1.32.1
  has no ext_proc anywhere: MeshConfig `extensionProviders` cover ext_authz,
  tracing, access logs, metrics and SDS; the new `TrafficExtension`
  (supersedes `WasmPlugin`) carries only Wasm or Lua
  ([traffic_extension.proto](https://github.com/istio/api/blob/1.32.1/extensions/v1alpha1/traffic_extension.proto)).
  The one ext_proc Istio emits itself is for Gateway API `InferencePool`
  (below).
- **EnvoyFilter** (`networking.istio.io/v1alpha3`) is not deprecated and
  still gains features in 1.32. Contexts `SIDECAR_OUTBOUND` and `GATEWAY`;
  `workloadSelector` (or `targetRefs`, mutually exclusive); a cluster is
  matched by `{service: <fqdn>, portNumber: <service port>}`, a virtual host
  by name, and **virtual hosts are named `<host>:<port>`**
  ([envoy_filter.proto](https://github.com/istio/api/blob/1.32.1/networking/v1alpha3/envoy_filter.proto),
  `util.DomainName` in
  [httproute.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/networking/core/httproute.go)).
  An EnvoyFilter in the root namespace with no selector applies to every
  proxy in the mesh; in any other namespace, to that namespace's proxies.
  Istio warns the embedded Envoy config must be re-checked across upgrades.
- **A sidecar's outbound HTTP port is one listener and one route
  configuration shared by every HTTP service on that port** (`0.0.0.0_80`,
  RDS `80`). An HTTP filter inserted there runs for all of them unless it is
  off per route or virtual host
  ([listener.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/networking/core/listener.go)).
  Gateways use `http.<port>` with one virtual host per Gateway host
  (`cart.example.com:80`, or `*:80` for a Gateway API listener without a
  hostname); the listener port is the gateway pod's (8080 for the default
  `istio-ingressgateway`), not the Service's.
- **`disabled: true` plus a per-virtual-host config enables a filter for one
  virtual host.** Any `typed_per_filter_config` entry for the filter on a
  route or virtual host enables it ("legitimate route-specific
  configuration ... is valid way to enable the filter for the route",
  [http_filters.rst](https://github.com/envoyproxy/envoy/blob/ff15c47777cf84374435b5631b1c1937a7e206f7/docs/root/intro/arch_overview/http/http_filters.rst);
  `per_filter_config.cc`).
- **`load_balancing_policy` supersedes `lb_policy`**
  ([cluster.proto](https://github.com/envoyproxy/envoy/blob/ff15c47777cf84374435b5631b1c1937a7e206f7/api/envoy/config/cluster/v3/cluster.proto):
  "it will supersede the value of lb_policy"; `upstream_impl.cc` ignores
  `lb_policy` when it is set). So a CLUSTER `MERGE` adding it to Istio's EDS
  cluster `outbound|80||cart.shop.svc.cluster.local` replaces Istio's default
  `LEAST_REQUEST`. Envoy **rejects** the cluster when the policy is combined
  with `lb_subset_config` or with `common_lb_config.zone_aware_lb_config`,
  `locality_weighted_lb_config` or `consistent_hashing_lb_config`: what a
  DestinationRule with `consistentHash`, locality `distribute`/`failover`
  weights, or the `ENABLE_LOCALITY_WEIGHTED_LB_CONFIG` flag adds. Outlier
  detection alone and the default `healthy_panic_threshold` are fine
  (confirmed on the cluster).
- **Istio's outbound cluster for an HTTP/2 port speaks HTTP/2 and mTLS.** The
  ext_proc filter can name Istio's own cluster for the `ranger extproc`
  Service, `outbound|9002||<svc>.<ns>.svc.cluster.local`, as Istio's
  rate-limit task does from an EnvoyFilter
  ([rate-limit task](https://github.com/istio/istio.io/blob/release-1.32/content/en/docs/tasks/policy-enforcement/rate-limit/index.md)).
  `appProtocol: kubernetes.io/h2c` maps to HTTP2
  ([conversion.go](https://github.com/istio/istio/blob/1.32.1/pkg/config/kube/conversion.go)),
  and auto-mTLS makes the cluster `ISTIO_MUTUAL` when the extproc pods have a
  sidecar. The `authority` must be set: 1.32.1 fixed Istio sending the
  cluster name (with `|`) as `:authority`, which strict HTTP/2 servers
  reject. The cluster exists only for services in the client's `Sidecar`
  egress scope.
- **Headless Services break OverrideHost in sidecars**: a sidecar builds an
  `ORIGINAL_DST` cluster for them, with no endpoint list for OverrideHost to
  choose from (unless `PILOT_ENABLE_EDS_FOR_HEADLESS_SERVICES`). The target
  must be a ClusterIP Service.
- **Ambient waypoints do not support EnvoyFilter**: "not currently supported
  for any existing Istio version with waypoint proxies ... actively
  discouraged"; they are "silently ignored after migration"
  ([l7-features](https://github.com/istio/istio.io/blob/release-1.32/content/en/docs/ambient/usage/l7-features/index.md),
  [migrate-policies](https://github.com/istio/istio.io/blob/release-1.32/content/en/docs/ambient/migrate/migrate-policies/index.md)).
  ztunnel is not Envoy.
- **InferencePool.** Added in Istio 1.27, `inference.networking.k8s.io/v1`
  only since 1.28, beta since 1.29, still beta in 1.32; behind the pilot
  environment variable `ENABLE_GATEWAY_API_INFERENCE_EXTENSION` (default
  false), on **Gateway API gateways only**
  ([features/experimental.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/features/experimental.go)).
  For an HTTPRoute backend of kind `InferencePool` Istio itself programs
  exactly Ranger's pattern
  ([route.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/networking/core/route/route.go),
  [filters.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/xds/filters/filters.go),
  [cluster_builder.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/networking/core/cluster_builder.go)):
  an ext_proc filter whose per-route override targets
  `outbound|<port>||<endpointPickerRef>.<pool ns>.svc.<domain>`, receiving
  `envoy.lb` metadata, `failure_mode_allow` from the pool's `failureMode`
  (default `FailClose`); request and response **bodies in
  `FULL_DUPLEX_STREAMED` mode**; and an EDS cluster over the pool's pods
  with OverrideHost reading only the `envoy.lb` →
  `x-gateway-destination-endpoint` metadata, round robin as fallback. It
  sends no subset hint and no route metadata. `endpointPickerRef` names a
  Service **in the pool's namespace** (no namespace field). Istio forces no
  TLS to the picker: its guide's `SIMPLE` + `insecureSkipVerify`
  DestinationRule only exists because the reference picker serves a
  self-signed certificate.

Confirmed on the cluster, not in any document: an `ExternalName` Service in
the pool's namespace pointing at a picker elsewhere does **not** work
(Istio builds no cluster for it; Envoy logs `Cluster not available`), and
`ranger extproc` before this change failed every request of an
InferencePool with a 500 (`Spurious response message`), because it answered
streamed body chunks with an empty body response.

## Decision 1 — mechanism: EnvoyFilter for sidecars and gateways, InferencePool natively

Three paths, one picker. In every one, `ranger extproc` answers with the
destination in the `envoy.lb` metadata and the cluster's OverrideHost policy
routes on it, exactly as with plain Envoy.

| Path                               | Who calls `ranger extproc`         | How Istio is configured                           | v1       |
| ---------------------------------- | ---------------------------------- | ------------------------------------------------- | -------- |
| (a) mesh clients in sidecar mode   | the **client's** sidecar, outbound | EnvoyFilter, context `SIDECAR_OUTBOUND`           | yes      |
| (b) Istio gateways (ingress)       | the gateway's Envoy                | EnvoyFilter, context `GATEWAY`                    | yes      |
| (c) Gateway API + `InferencePool`  | the Gateway API gateway's Envoy    | Istio's own InferencePool support, no EnvoyFilter | yes      |
| (d) ambient mode, waypoint proxies | —                                  | —                                                 | deferred |

**(a) and (b): one EnvoyFilter per target Service per place**, three patches:

1. `HTTP_FILTER`, `INSERT_BEFORE envoy.filters.http.router`: an ext_proc
   filter named `ranger.ext_proc.<release>.<target>` with **`disabled:
true`**, `grpc_service` naming Istio's cluster for the `ranger extproc`
   Service with its `authority`, `failure_mode_allow`, header-only
   processing and `envoy.lb` as a receiving namespace. Sidecars: on the
   listener of the Service's port; gateways: on every listener (the filter
   is disabled, so this costs nothing).
2. `VIRTUAL_HOST` `MERGE` on `<service fqdn>:<port>` (sidecars) or the
   gateway's virtual host names: `typed_per_filter_config` enabling the
   filter with an `ExtProcPerRoute` that sets `x-ranger-route` (clients cannot
   forge it), and `request_headers_to_remove: [x-gateway-destination-endpoint]`.
3. `CLUSTER` `MERGE_AND_REPLACE_LIST` on `{service: <fqdn>, portNumber:
<port>}`: `load_balancing_policy` = OverrideHost reading only the
   metadata, round robin as fallback. Istio's EDS cluster already lists
   every ready pod as `podIP:targetPort`, which is exactly the task address
   the `kubernetes` membership source registers, so OverrideHost always
   finds the owner in the cluster.

The filter is enabled per virtual host because the sidecar's port-80 route
configuration is shared by every HTTP service on port 80 in the mesh:
enabling it per listener would send every request to every port-80 service
through `ranger extproc`. A per-target filter name keeps two targets on one
port independent.

**The cluster patch replaces the policy list** (review finding M5). EnvoyFilter
`MERGE` is proto merge, which _appends_ to repeated fields: had Istio (or
another EnvoyFilter) already set `load_balancing_policy`, OverrideHost would
land second, and Envoy uses the first policy in the list it supports. Istio
1.32 does not set the field on ordinary Service clusters (it does for its own
InferencePool clusters, which are not targets), but the patch must not depend
on that, so it uses `MERGE_AND_REPLACE_LIST` ("when merging list fields, this
operation replaces the entire existing list", added in Istio 1.32,
[change notes](https://github.com/istio/istio.io/blob/release-1.32/content/en/news/releases/1.32.x/announcing-1.32/change-notes/index.md)).
`istio.clusterPatchOperation: MERGE` restores the append behavior for older,
untested Istio releases. The e2e reads the client's cluster back from the
proxy and requires OverrideHost to be the first and only policy.

**A rejected cluster is worse than an unbalanced one** (M5). If the target's
DestinationRule adds settings Envoy refuses beside `load_balancing_policy`
(`consistentHash`, locality weights), the proxy NACKs the cluster update:
running proxies keep their last good cluster, but a proxy that starts or
restarts afterwards never receives the cluster at all, and requests to the
target fail with 503 (`NC`, no cluster). Ranger cannot repair that from the
patch (MERGE cannot delete fields), so the guide documents it with its
symptoms (`istioctl proxy-status` showing the proxy's CDS out of sync, the
`pilot_total_xds_rejects` metric, `NC` in access logs) and the chart's values
say which DestinationRule settings conflict.

**Wildcard virtual hosts need an authority condition** (M2). A gateway
virtual host such as `*:80` (a Gateway API listener with no hostname, or an
Istio `Gateway` with `hosts: ["*"]`) serves every host on the port, so
enabling the filter there sends unrelated services' requests through
extproc, and records their load against the target's job. The chart
refuses a virtual host containing `*` unless the target's route has a
`match.authority`, and extproc now applies a route's `match` even when Envoy
names the route: a named route whose `match` does not hold is passthrough
(`reason="no_route"`), records no load and names no destination. Before,
`match` was only consulted when Envoy named no route; a route table that
relied on a named route ignoring its own `match` changes behavior (noted in
the CHANGELOG). Rejected: patching individual routes (`HTTP_ROUTE` matched
by a VirtualService route name), which needs every user to name their routes
and does not exist for Gateway API routes in a stable form.

Alternatives, and why not:

- **A first-class Istio API.** There is none for ext_proc (above); a feature
  request upstream is the way to retire the EnvoyFilter, and the chart is
  where the swap would happen.
- **`TrafficExtension` / `WasmPlugin` running the router in Wasm.** Same
  reasons as envoy.md Decision 1 (a second hash implementation, a watch per
  VM); it would also still need an EnvoyFilter for the cluster's LB policy,
  which no other API sets.
- **A DestinationRule.** DestinationRule `loadBalancer` offers simple
  policies and `consistentHash` (ring hash / Maglev over a header): the very
  thing Ranger replaces, and it cannot read dynamic metadata. Not usable,
  and it must not set `consistentHash` or locality weights on the target
  (they conflict with `load_balancing_policy`, above).
- **`ORIGINAL_DST` / `PASSTHROUGH`.** Istio's cluster is already EDS with
  every pod in it, so OverrideHost needs no cluster change beyond its policy,
  keeps mTLS (the endpoint's transport socket is Istio's), and falls back to
  a balanced pick. `ORIGINAL_DST` would bypass Istio's endpoint TLS
  settings and fail closed.
- **Server-side (inbound) routing.** The server's sidecar receives a request
  already sent to one pod; rerouting it is a second hop. Routing happens in
  the client's sidecar, where the pod is chosen.
- **`targetRefs` instead of `workloadSelector`.** `targetRefs` reaches
  Gateway API gateways and waypoints, but not the classic
  `istio-ingressgateway` or sidecars; `workloadSelector` covers all of (a)
  and (b) with one shape. Gateway API gateways are selected by their
  `gateway.networking.k8s.io/gateway-name` label.

**(c): InferencePool uses Istio's own support**, nothing Ranger-specific in
Istio's config: the pool's `endpointPickerRef` names the `ranger extproc`
Service. Two changes make Ranger fit:

- **`ranger extproc` echoes `FULL_DUPLEX_STREAMED` bodies.** In that mode
  Envoy forwards only the body chunks the processor streams back; an empty
  `BodyResponse` is a spurious message and a local 500, regardless of
  `failure_mode_allow`. The processor reads the body modes from the
  `protocol_config` Envoy sends on the stream's first message and answers
  each chunk with a `streamed_response` carrying the same bytes and
  `end_of_stream`, unbuffered. Rejected: buffering the body to read a key
  from it (a later, opt-in feature; envoy.md roadmap) and asking users to
  change Istio's processing mode (Istio owns that config).
- **`ranger extproc` can run in another namespace** (`extproc.namespace`):
  the picker's Service must be in the pool's namespace, and an
  `ExternalName` alias does not work (above). Istio sends no
  `x-ranger-route`, so the request's route is the first whose `match` holds
  (a route without one matches everything), and since there is no target,
  its `allowed_callers` are written by hand (the gateway's identity).

The pool's `selector` and `targetPorts` and the job's Service must select the
same pods and port, so Ranger's members are the pool's endpoints. Ranger
ignores the `InferencePool` object itself (the protocol allows that); the
job names an ordinary Service over the same pods. Istio's own shadow Service
for the pool (`<pool>-ip-<hash>`) would work too but its name is a hash.

**(d) ambient is deferred.** Waypoints are Envoy, but Istio supports no
EnvoyFilter on them and has no other API to add an ext_proc filter or set a
cluster's LB policy; building on the unsupported plumbing would break
silently on upgrade. ztunnel (L4) cannot route by key. Ambient meshes can
still use path (b) or (c): ingress gateways are ordinary Envoy deployments.
Revisit when Istio ships an ext_proc API for waypoints (or `TrafficExtension`
grows one).

## Decision 2 — security

Revised after review of PR #25 (finding M1): the first version said the
AuthorizationPolicy admits "only the proxies"; it admits **workloads**. A
pod's application container and its sidecar share one SPIFFE identity, so
any container in an admitted namespace can open ext_proc streams to extproc
directly, through its own sidecar. What such a direct caller could do, and
what bounds it now:

| A direct caller in an admitted namespace could…               | Now                                                                                                                                        |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| name any route with `x-ranger-route`                          | only routes whose `allowed_callers` admit its identity (below); any other is refused with `PermissionDenied`                               |
| learn which pod owns a key (`x-gateway-destination-endpoint`) | still, for routes it may use: it may already send those requests through its sidecar and read which pod answered. Not a secret by design.  |
| add load to the `router` load source without a real request   | at most one unit per stream (one `request_headers` per stream, as Envoy sends); the rate is bounded by its stream rate, as real traffic is |
| steer a request to a pod of its choice                        | never: OverrideHost reads only the `envoy.lb` metadata the proxy's own ext_proc call returns                                               |

- **Mesh mTLS replaces extproc's own TLS.** With `istio.extprocSidecar`
  (default on) the chart labels the extproc pods
  `sidecar.istio.io/inject: "true"`, so every ext_proc stream is Istio mTLS
  with SPIFFE identities on both sides. Inside the pod, the sidecar hands
  the stream to extproc in plaintext over the pod's loopback interface, so
  nothing outside the pod sees it. `extproc.tls` is refused whenever
  `istio.enabled` has targets (finding M3): the rendered filters call
  extproc through Istio's cluster, which for an `appProtocol: https` port
  is opaque TCP that Envoy's gRPC client cannot speak HTTP/2 over. Making it
  work would need a DestinationRule with `SIMPLE` TLS per caller namespace;
  refusing is simpler and loses nothing (mesh mTLS is stronger).
- **A PeerAuthentication makes the ext_proc port mTLS-only** (`STRICT` on
  9002, `PERMISSIVE` on the admin port 9003 so a non-mesh Prometheus can
  still scrape). Rendered whenever the sidecar is, independent of the
  AuthorizationPolicy, because the caller identity below is only meaningful
  on a connection that has one. Reversed from v1, which left `STRICT` to
  the mesh operator: an AuthorizationPolicy disabled (or a `from` with no
  identity) in a `PERMISSIVE` mesh re-opened the port to plaintext callers
  (finding L2).
- **An AuthorizationPolicy admits workloads in the listed namespaces**
  (`istio.authorizationPolicy`, on by default): ALLOW on 9002 from the
  namespaces of the targets' clients, and from each gateway's `principals`
  when the gateway entry lists them (recommended: the ingress gateway's
  service account, not all of `istio-system`), else its namespace; plus
  `namespaces`/`from`. Coarse by design: it keeps everyone else out at the
  sidecar. The fine-grained check is per route, in extproc.
- **Routes are bound to caller identities** (`allowed_callers` on a route:
  `namespaces` and/or `principals`). extproc learns the caller from a
  configurable identity source (`--caller-identity`):

  - `forwarded-client-cert`, behind its own Istio sidecar. The chart sets
    the extproc pods' `proxy.istio.io/config` to
    `proxyHeaders.forwardedClientCert: SANITIZE_SET`, so the sidecar
    **replaces** any `x-forwarded-client-cert` a caller sent with exactly
    one element describing the mTLS peer it verified, and removes it on a
    non-mTLS connection (Envoy `applyForwardClientCertConfig`: "When
    Sanitize is set, or the connection is not mutual TLS, remove the XFCC
    header"). Istio's default for inbound sidecars is `APPEND_FORWARD`
    ([proxy_headers.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/networking/util/proxy_headers.go),
    overridable per pod), which would append the peer to whatever the
    caller sent. extproc therefore accepts only a header with **exactly one
    element** in Envoy's text format and reads its `URI=` SPIFFE ID
    (`spiffe://<trust domain>/ns/<ns>/sa/<sa>`); anything else (several
    elements, JSON, no URI, not SPIFFE) is "no identity". So a forged
    header is either replaced (SANITIZE_SET) or makes a second element and
    is refused (APPEND_FORWARD); only an operator who overrides the pod's
    proxy config to `FORWARD_ONLY`/`ALWAYS_FORWARD_ONLY` could defeat it,
    which the chart's annotation prevents and the docs warn about.
    Combined with `STRICT` on the port, every caller extproc sees has an
    identity its sidecar verified.

    **But only if the sidecar is there** (follow-up review, H1). The chart
    _requests_ injection with a pod label; a namespace labelled
    `istio-injection=disabled`, a revision-only install whose webhook does
    not match the label, or a webhook that is down with
    `failurePolicy: Ignore` leaves extproc without a sidecar. Then 9002 is
    plain h2c reachable by any pod, the PeerAuthentication and
    AuthorizationPolicy have no proxy to enforce them, and a client-written
    single-element header would be believed: worse than no binding. So
    extproc trusts the header **only on a connection from a loopback
    address**. In Istio's default `REDIRECT` interception the sidecar
    connects to the application from `127.0.0.6`
    (`InboundPassthroughBindIpv4`, the inbound cluster's
    `UpstreamBindConfig` in
    [cluster_builder.go](https://github.com/istio/istio/blob/1.32.1/pilot/pkg/networking/core/cluster_builder.go)),
    while a remote pod cannot use a
    loopback source address (the kernel drops it as martian); any other
    peer is "no identity" (`reason="non_loopback_peer"` on
    `ranger_extproc_caller_identity_refused`, logged once). The only
    loopback peers are processes in extproc's own pod: extproc and its
    sidecar. In addition, readiness waits for the sidecar's own readiness
    endpoint (`127.0.0.1:15021/healthz/ready`), so an extproc whose sidecar
    never arrived stays unready (`/readyz` says why), its Service has no
    endpoints, and the proxies fail open to their own balancer instead of
    sending streams it would refuse. **`TPROXY` interception**
    (`sidecar.istio.io/interceptionMode: TPROXY`) keeps the caller's source
    address on the sidecar's connection to the app, so no stream passes
    the loopback check: every route with `allowed_callers` refuses every
    caller and the proxies fail open (round robin, no affinity), visibly in
    the metric and log. Not supported for `forwarded-client-cert`; leave
    the extproc pods in `REDIRECT` mode (the chart sets nothing else).
    Rejected: trusting the header whenever it is present (the H1 hole);
    trusting a pod-IP peer when the sidecar answers on 15021 (a sidecar
    that does not intercept the port, `excludeInboundPorts`, would let
    direct callers through); reading the peer certificate ourselves (the
    sidecar terminates mTLS, extproc never sees it). `--tls-cert` with
    `forwarded-client-cert` is refused at startup (review M-a): extproc
    serving TLS itself means it is not behind a sidecar that terminates
    mTLS for it.

  - `tls-client-cert`, for plain Envoy with extproc's own mutual TLS: the
    verified client certificate's URI SAN. Requires `--tls-client-ca`. A
    certificate with more than one URI SAN identifies no one (a SPIFFE
    X.509-SVID has exactly one; picking among several would be a guess).
  - `none` (default): routes with `allowed_callers` are a startup error,
    since they cannot be enforced.

  A route without `allowed_callers` admits any caller that reaches it (the
  behavior before). `namespaces` matches the namespace segment of the
  caller's SPIFFE ID in any trust domain, as Istio's own
  `source.namespaces` does; to pin the trust domain, list `principals`. The chart renders `allowed_callers` for each target's
  route from the same client list that feeds the EnvoyFilters (sidecar
  namespaces, gateway principals or namespaces); a target whose clients are
  the root namespace (the whole mesh) is left unbound. A caller refused for
  a route gets the stream ended with `PermissionDenied` and counts as
  `reason="forbidden"`; with `failOpen` the proxy then balances the request
  normally, so a misconfigured binding costs affinity, never availability.
  Rejected: an API key or shared secret in `grpc_initial_metadata` (static
  in every EnvoyFilter, readable by anyone who can read EnvoyFilters, and
  no better than the mesh identity); distinguishing a sidecar from its own
  application container (impossible: one identity).

- **One decision per stream** — protocol hygiene, not a load control.
  Envoy sends exactly one `request_headers` per ext_proc stream (one stream
  per HTTP request); extproc refuses a second with `InvalidArgument`, so a
  stream means one request. It does not cap anything: a caller may open
  as many streams as it likes (`--max-concurrent-streams` bounds them per
  connection, not in total), so **`allowed_callers` is the control** over
  who can add load to a route, and a caller it admits can add as much as
  it could by sending real requests. Rejected: a per-caller load rate
  limit — any threshold that a busy gateway never hits lets a direct
  caller add that much load anyway, and real requests through the sidecar
  add the same load with no extproc involvement at all.
- **Forged destinations steer nothing**, exactly as with plain Envoy: the
  cluster reads only the `envoy.lb` metadata, which clients cannot set; a
  client's `x-gateway-destination-endpoint` is overwritten or removed by
  ext_proc and stripped from the route by the virtual host's
  `request_headers_to_remove`, also when ext_proc is down (the e2e covers
  both). `x-ranger-route` is gRPC metadata on the ext_proc stream, set by
  the virtual host's per-filter config.
- `ranger extproc` keeps its single `proxy` key; nothing in the
  application's pods holds a Ranger credential.

## Decision 3 — packaging: values of the main chart

`istio.enabled` in `charts/ranger` renders, per entry of `istio.targets`:
an EnvoyFilter in each client namespace (or the root namespace for the whole
mesh), one in each listed gateway's namespace, and one AuthorizationPolicy
for extproc.

```yaml
istio:
  enabled: true
  targets:
    - name: cart # route name in extproc.routes, and part of resource names
      service: cart # the app's Service (ClusterIP, HTTP port)
      namespace: shop
      port: 80
      sidecars: { namespaces: [shop] } # where the mesh clients run
      gateways:
        - namespace: istio-system
          selector: { istio: ingressgateway }
          virtualHosts: ["cart.example.com:80"] # the gateway's Envoy virtual host names
          principals:
            [
              cluster.local/ns/istio-system/sa/istio-ingressgateway-service-account,
            ]
```

Alternatives, and why not:

- **A separate chart (or kustomize base) per application.** It is the more
  "app-owned" shape, but every EnvoyFilter embeds the extproc Service's name,
  namespace and port and must agree with the route table; a second release
  has to be kept consistent with the first by hand. The main chart already
  owns both. A plain-YAML rendering is in [docs/istio.md](../istio.md) for
  anyone who manages Istio config elsewhere.
- **The operator generating EnvoyFilters from a `RangerJob`.** Attractive
  later (one object per app), but gives the operator write access to Istio
  config in every app namespace; deferred until the chart shape is proven.
- **No EnvoyFilter templating, documentation only.** Hand-written EnvoyFilters
  are the most fragile part of the integration (names, the `authority`, the
  per-target filter name); rendering and testing them is the value.

The chart refuses what cannot work: `istio.enabled` without
`extproc.enabled`, a target without `service`/`namespace`/`port`, a target
whose `route` is not in `extproc.routes`, `extproc.tls` together with any
target (M3), a wildcard virtual host without a route `match.authority` (M2),
two targets whose resource names collide after truncation (L6), and an
AuthorizationPolicy with no derivable source.

**extproc's objects carry a `namespace:` only when `extproc.namespace` moves
them** (M6). Writing the release namespace explicitly broke
`helm template | kubectl apply -n <ns>`; a render test compares the extproc
objects against the release before this change.

**The route table is the user's, with `allowed_callers` added.** When there
are targets, the chart reads `extproc.routes` (a map, or a string parsed with
`fromYaml`), checks each target's route exists (and M2's `match.authority`),
adds `allowed_callers` to each target's route unless the route sets its own,
and renders the table with `toYaml`; without targets a string is used
verbatim, as before.

## Testing

- Render tests (`charts/ranger/tests`): the EnvoyFilters' three patches
  decoded into Envoy's protos (the cluster patch's operation and OverrideHost
  as the only policy), names, namespaces, the extproc cluster and
  `authority`, gateway selection, the AuthorizationPolicy's derived and
  explicit sources (gateway principals), the PeerAuthentication, the sidecar
  label and proxy config, the rendered `allowed_callers`, `extproc.namespace`,
  equivalence with the previous release's extproc objects, and every refusal.
- Unit: `FULL_DUPLEX_STREAMED` chunks are echoed with their `end_of_stream`
  (also when trailers end the body), other modes get an empty response; XFCC
  parsing (one element only, SPIFFE URI, quoting, forged and multi-element
  headers); route binding by namespace and principal for both identity
  sources; a second `request_headers` on a stream is refused; a named route's
  `match` applies.
- e2e (`scripts/test-istio-k3d.sh`, k3d + Istio 1.32.1 + Gateway API +
  inference CRDs): an unmodified backend with sidecars behind a ClusterIP
  Service, a mesh client, the classic ingress gateway and a Gateway API
  gateway with an InferencePool. Asserts every key lands on its owner on all
  three paths (owners read from Ranger's assignment), a request body
  survives the InferencePool's streamed mode, OverrideHost is the client
  cluster's only policy, deleting a pod moves its keys, a forged destination
  is ignored; a mesh workload outside the admitted namespaces is refused by
  the AuthorizationPolicy, a pod outside the mesh is refused by `STRICT`, and
  a workload admitted by the AuthorizationPolicy but not a caller of the
  route is refused by extproc even with a forged `x-forwarded-client-cert`;
  and with `ranger extproc` scaled to zero requests still succeed (fail
  open) without a forged header pinning them.

## Not in v1

- Ambient waypoints (Decision 1 (d)).
- Headless target Services in sidecar mode.
- Targets whose DestinationRule sets `consistentHash`, locality weights or
  subsets with their own LB settings (rejected by Envoy, above).
- Generating `Sidecar` egress scopes: clients whose `Sidecar` resource
  restricts egress must include the extproc Service.
