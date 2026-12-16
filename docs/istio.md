# Ranger in an Istio mesh

An application in an Istio mesh gets Ranger's key affinity **with no code in the
application and no Ranger container in its pods**. A request from a mesh client
to the app's Service goes to the pod that owns the request's key, chosen by
[`ranger extproc`](envoy.md) from inside Istio's own Envoy proxies; keys are
spread by measured load, and when pods come and go or load shifts, few keys
move. The pods behind the Service are the job's members, read from the
Service's EndpointSlices ([Kubernetes membership](kubernetes.md#kubernetes-membership)).
The app's Deployment, Service and clients are unchanged.

This guide builds on [Ranger behind Envoy](envoy.md): Istio's proxies are
Envoys, so the picker, the route table and the failure behavior are the ones
described there. What is new is how Istio is told to call the picker. The
design, with the alternatives considered and the facts it rests on, is
[docs/design/istio.md](design/istio.md).

## Which path to use

Istio has no API that inserts an ext_proc filter, so there are three ways in,
one per kind of proxy that makes the routing decision:

| Path                                  | Who calls `ranger extproc`      | How Istio is configured                                                | Status   |
| ------------------------------------- | ------------------------------- | ---------------------------------------------------------------------- | -------- |
| Mesh clients in sidecar mode          | the client's sidecar            | `EnvoyFilter`, rendered by the chart (`istio.targets[].sidecars`)      | v1       |
| Istio gateways (ingress)              | the gateway's Envoy             | `EnvoyFilter`, rendered by the chart (`istio.targets[].gateways`)      | v1       |
| Gateway API gateway + `InferencePool` | the Gateway API gateway's Envoy | Istio's own `InferencePool` support: `endpointPickerRef` names extproc | v1       |
| Ambient mode, waypoint proxies        | none                            | Istio supports no `EnvoyFilter` on waypoints                           | deferred |

The first two share one chart mechanism and are covered by the main example
below. The `InferencePool` path needs no Ranger-specific Istio configuration at
all and has its own [section](#gateway-api-inferencepool). An ambient mesh is
supported at its edge: ingress gateways in an ambient mesh are ordinary Envoy
deployments, so the gateway and `InferencePool` paths should work there, but
they are untested. East-west traffic between ambient workloads, which goes
through ztunnel and waypoints, cannot be routed by key until Istio offers an
ext_proc API for waypoints.

## Requirements

**Istio 1.32.1 is the only release the integration is tested on.** The routing
needs Envoy's OverrideHost load-balancing policy (Envoy 1.35), so nothing before
Istio 1.27 can work. Releases from 1.27 up to 1.32.0 may work for the sidecar and
gateway paths but are untested, and one chart default needs 1.32: the cluster
patch uses the `MERGE_AND_REPLACE_LIST` operation, which Istio added in 1.32 (on
an older release set `istio.clusterPatchOperation: MERGE`, also untested). The
`InferencePool` path is claimed for Istio **1.32.1 and later** only: 1.32.1 fixed
the gateway sending the cluster name as the `:authority` of the call to the
picker, which strict HTTP/2 servers reject. It needs Istio's pilot flag
`ENABLE_GATEWAY_API_INFERENCE_EXTENSION=true`:

```bash
istioctl install --set values.pilot.env.ENABLE_GATEWAY_API_INFERENCE_EXTENSION=true
```

The target must be a **ClusterIP** Service. A sidecar builds an
`ORIGINAL_DST` cluster for a headless Service, which has no endpoint list for
OverrideHost to choose from. Ranger itself needs the chart's
[`kubernetesMembership`](kubernetes.md#kubernetes-membership) values, so the server
may watch the app's namespace, and `extproc.enabled`.

## Example: a `cart` service in the `shop` namespace

The application is an ordinary Deployment and ClusterIP Service in a namespace
with sidecar injection. Nothing in it mentions Ranger. Name the Service port
(`http` here) because the job refers to it by name.

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: shop
  labels: { istio-injection: enabled }
---
apiVersion: apps/v1
kind: Deployment
metadata: { name: cart, namespace: shop }
spec:
  replicas: 3
  selector: { matchLabels: { app: cart } }
  template:
    metadata: { labels: { app: cart } }
    spec:
      containers:
        - name: app
          image: registry.example.com/cart:1.0 # nothing Ranger-specific
          ports: [{ name: http, containerPort: 8000 }]
          readinessProbe: { httpGet: { path: /healthz, port: http } }
---
apiVersion: v1
kind: Service
metadata: { name: cart, namespace: shop }
spec:
  selector: { app: cart }
  ports: [{ name: http, port: 80, targetPort: http }]
```

Clients call `http://cart/kv/<key>`, and the key is the second path segment.
The rest of the setup is a job, a key, and chart values.

### 1. The job and the picker's key

The job takes its members from the `cart` Service and balances on the load
`ranger extproc` measures at the proxy (one unit per routed request), exactly
as in [On Kubernetes: no sidecar](envoy.md#on-kubernetes-no-sidecar):

```bash
curl -sS -X POST "$RANGER_URL/services.jobs.v1.JobsService/CreateJob" \
  -H "Content-Type: application/json" -H "X-API-Key: $ADMIN_KEY" \
  -d '{"name": "cart", "spec": {
        "membershipSource": "kubernetes",
        "membershipSourceParams": {"namespace": "shop", "service": "cart", "port": "http"},
        "loadSource": "router"}}'
```

`ranger extproc` needs a `proxy` key scoped to that job, delivered as a Secret
in **the namespace extproc runs in** (`ranger` below). The key is the only
Ranger credential in the picture; the app's pods hold none. Mint it from a
running Ranger server, so install the chart first
([Install Ranger on Kubernetes](kubernetes.md#install)) and enable extproc and
Istio with step 2.

```bash
KEY=$(kubectl -n ranger exec deploy/ranger-ranger -- \
  /app/ranger apikey create --name cart-extproc --role proxy --job default/cart)
kubectl -n ranger create secret generic cart-extproc-key --from-literal=RANGER_API_KEY="$KEY"
```

The [RangerJob operator](kubernetes.md#the-operator-rangerjob) can declare the
job and mint this Secret instead, with `membershipSource: kubernetes` and a
`proxy` credential.

### 2. The chart values

The chart runs `ranger extproc` and renders the Istio resources. Put the route
table and the Istio targets in one values file:

```yaml
# values-istio.yaml
database: { existingSecret: ranger-db }

kubernetesMembership:
  enabled: true
  namespaces: [shop] # the server may watch Services here

extproc:
  enabled: true
  apiKey: { existingSecret: cart-extproc-key }
  routes:
    jobs:
      - name: default/cart
    routes:
      - name: cart # no `match`: this route serves every request that names it
        job: default/cart
        key: [{ path_segment: 1 }] # /kv/{key}

istio:
  enabled: true
  targets:
    - name: cart # the route above, and part of the resource names
      service: cart
      namespace: shop
      port: 80 # the Service port, not the container port
      sidecars: { namespaces: [shop] } # where the mesh clients run
      gateways: # optional: Istio gateways that route by key too
        - namespace: istio-system
          selector: { istio: ingressgateway }
          virtualHosts: ["cart.example.com:80"]
          # the gateway's identity, instead of all of istio-system (recommended)
          principals:
            - cluster.local/ns/istio-system/sa/istio-ingressgateway-service-account
```

```bash
helm upgrade --install ranger ./charts/ranger -n ranger --create-namespace \
  -f values-istio.yaml
```

A target's `route` defaults to its `name`; name another route to share one
route table entry between targets. `principals` names the gateway's SPIFFE
identity (`<trust domain>/ns/<namespace>/sa/<service account>`); without it the
chart admits the gateway's whole namespace. The chart refuses a configuration
that cannot work (see [the design](design/istio.md#decision-3--packaging-values-of-the-main-chart)
for the list): `istio.enabled` without `extproc.enabled`, a target missing its
`service`, `namespace` or `port`, a target whose route is not in `extproc.routes`,
two targets whose resource names collide, `extproc.tls` together with any
target (Istio's cluster for the extproc Service is opaque TCP for a TLS port;
use the mesh's mTLS instead), and a wildcard gateway virtual host without a
`match.authority` on the route (see [Gateways](#gateways)).

### 3. What gets rendered

Per target, the chart renders an `EnvoyFilter` in each client namespace (or in
`istio.rootNamespace` for the whole mesh) and one in each listed gateway's
namespace, plus, for extproc itself, an `AuthorizationPolicy` and a
`PeerAuthentication`. The extproc pods get the label
`sidecar.istio.io/inject: "true"`, so they run with a sidecar, and a
`proxy.istio.io/config` annotation that makes that sidecar overwrite the
`x-forwarded-client-cert` header with the identity of the peer it verified (see
[Security](#security)). The route table in the ConfigMap gains `allowed_callers`
on each target's route (the client namespaces and gateway principals), and
extproc runs with `--caller-identity forwarded-client-cert` to enforce it.

Each `EnvoyFilter` has three patches. The first inserts an ext_proc HTTP
filter before the router, **disabled**, calling extproc through Istio's own
cluster for its Service (HTTP/2 and mesh mTLS, with the `authority` set). The
second enables it for the target's virtual host only, names the route in the
`x-ranger-route` initial metadata (clients cannot forge it), and strips any
client-sent `x-gateway-destination-endpoint`. The third sets the target's
Istio cluster to balance with OverrideHost on the `envoy.lb` metadata the
picker returns, with round robin as the fallback; it uses `MERGE_AND_REPLACE_LIST`
so that OverrideHost replaces any policy list already on the cluster and is the
one Envoy uses. Abbreviated, for the
sidecars in `shop` (the gateway's differs in `context: GATEWAY`, no listener
port, and its own virtual host names):

```yaml
apiVersion: networking.istio.io/v1alpha3
kind: EnvoyFilter
metadata: { name: ranger-ranger-cart, namespace: shop }
spec:
  configPatches:
    - applyTo: HTTP_FILTER
      match:
        context: SIDECAR_OUTBOUND
        listener:
          portNumber: 80
          filterChain:
            filter: { name: envoy.filters.network.http_connection_manager }
            # subFilter: envoy.filters.http.router
      patch:
        operation: INSERT_BEFORE
        value:
          name: ranger.ext_proc.ranger.cart
          disabled: true # on only where patch 2 says so
          typed_config:
            "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExternalProcessor
            grpc_service:
              envoy_grpc:
                cluster_name: "outbound|9002||ranger-ranger-extproc.ranger.svc.cluster.local"
                authority: ranger-ranger-extproc.ranger.svc.cluster.local
              timeout: 1s
            failure_mode_allow: true
            message_timeout: 0.2s
            processing_mode:
              { request_header_mode: SEND, request_body_mode: NONE, ... }
            metadata_options: { receiving_namespaces: { untyped: [envoy.lb] } }
    - applyTo: VIRTUAL_HOST
      match:
        context: SIDECAR_OUTBOUND
        routeConfiguration:
          { vhost: { name: "cart.shop.svc.cluster.local:80" } }
      patch:
        operation: MERGE
        value:
          request_headers_to_remove: [x-gateway-destination-endpoint]
          typed_per_filter_config:
            ranger.ext_proc.ranger.cart:
              "@type": type.googleapis.com/envoy.extensions.filters.http.ext_proc.v3.ExtProcPerRoute
              overrides:
                grpc_initial_metadata: [{ key: x-ranger-route, value: "cart" }]
    - applyTo: CLUSTER
      match:
        context: SIDECAR_OUTBOUND
        cluster: { service: cart.shop.svc.cluster.local, portNumber: 80 }
      patch:
        operation: MERGE_AND_REPLACE_LIST # istio.clusterPatchOperation
        value:
          load_balancing_policy:
            policies:
              - typed_extension_config:
                  name: envoy.load_balancing_policies.override_host
                  # override_host_sources: the envoy.lb metadata only;
                  # fallback_policy: round_robin
```

The filter is enabled per virtual host, not per listener, because a sidecar's
outbound route configuration for port 80 is shared by **every** HTTP service on
port 80 in the mesh: enabling it on the listener would send all of their
requests through `ranger extproc`. Istio's own EDS cluster for the Service
already lists every ready pod as `podIP:targetPort`, which is the address the
`kubernetes` membership source registers, so OverrideHost always finds the
owner among the cluster's endpoints, and the connection to it keeps Istio's
mTLS.

**Managing Istio configuration elsewhere.** The `EnvoyFilter` is plain Istio
YAML. To keep it in your own GitOps repository instead of the Ranger release,
render it once and commit the output:

```bash
helm template ranger ./charts/ranger -n ranger -f values-istio.yaml \
  --show-only templates/istio.yaml > ranger-istio.yaml
```

### 4. Check that it works

From a mesh client in `shop`, repeated requests for one key reach one pod. The
example backend of the [Envoy demo](../examples/envoy/) names itself in an
`X-Served-By` response header; for any other app, compare the pod logs.

```bash
# from any injected pod in shop, here a test pod named client
kubectl -n shop exec client -- sh -c \
  'for i in 1 2 3 4 5; do wget -qS -O /dev/null http://cart/kv/user-42 2>&1 | grep -i x-served-by; done'
```

The picker counts what it decides: `ranger_extproc_requests{job="default/cart",outcome="routed"}`
rises on its admin port (`:9003/metrics`), and a rising `outcome="fallback"`
means Istio is balancing instead (see [Observability](envoy.md#observability)).
If requests succeed but are not sticky, look at what Istio actually programmed
in the client's proxy:

```bash
istioctl proxy-config listeners  <client-pod>.shop --port 80 -o json | grep ranger.ext_proc
istioctl proxy-config routes     <client-pod>.shop --name 80 -o json | grep -B2 -A6 x-ranger-route
istioctl proxy-config clusters   <client-pod>.shop --fqdn cart.shop.svc.cluster.local -o json | grep override_host
istioctl proxy-config clusters   <client-pod>.shop --fqdn ranger-ranger-extproc.ranger.svc.cluster.local --port 9002
istioctl analyze -n shop
```

`istioctl proxy-status` should show every proxy `SYNCED` for CDS; a cluster
Envoy rejected is described under [Troubleshooting](#troubleshooting). The
virtual host names (`VHOST NAME`) come from `istioctl proxy-config routes
<pod>.<ns>`, which is also how to find a gateway's, below.

## Gateways

A classic Istio ingress gateway routes by key through a second `EnvoyFilter`,
selected with `istio.targets[].gateways`. Each entry names the gateway's
namespace, the pod labels that select it, and the names of its Envoy
**virtual hosts**, which are `<host>:<port>` pairs. For a `Gateway` with host
`cart.example.com` on port 80, and a `VirtualService` that routes it to
`cart.shop.svc.cluster.local:80`:

```bash
istioctl proxy-config routes deploy/istio-ingressgateway.istio-system
# NAME        VHOST NAME            DOMAINS            MATCH  VIRTUAL SERVICE
# http.8080   cart.example.com:80   cart.example.com   /*     cart.shop
```

The `VHOST NAME` is what goes in `virtualHosts`, port 80 included: the name
carries the port of the `Gateway` server, not the gateway pod's listener port
(8080), which is why the chart matches no listener port for gateways. A
Gateway API listener with no hostname has the virtual host `*:80`. The filter
selects the gateway pods with `workloadSelector`, so `selector` must match
their labels: `istio: ingressgateway` for the default gateway, or
`gateway.networking.k8s.io/gateway-name: <name>` for a Gateway API gateway.
The `VirtualService` must route to the target's Service
(`cart.shop.svc.cluster.local`, port 80), since the cluster patch matches that
Service and port.

**Wildcard virtual hosts.** A Gateway API listener with no hostname, or an Istio
`Gateway` with `hosts: ["*"]`, has the virtual host `*:80`, which serves every
host on the port. Enabling the filter there would send other services' requests
through extproc and count their load against this job, so the chart refuses a
virtual host containing `*` unless the target's route has a non-wildcard
`match.authority`. extproc applies that condition itself: a request whose
authority does not match is passed through untouched (`no_route`), with no load
recorded.

```yaml
routes:
  - name: cart
    job: default/cart
    match: { authority: cart.example.com }
    key: [{ path_segment: 1 }]
```

**Who may call extproc.** The gateway is admitted to extproc by the
`AuthorizationPolicy`, and bound to the route by `allowed_callers`, using its
`principals` when given. Listing the ingress gateway's service account is
tighter than admitting all of `istio-system`, whose other workloads would
otherwise be admitted too. Without `principals` the gateway's namespace is used
for both.

## Gateway API `InferencePool`

Istio programs the whole pattern itself for a Gateway API gateway whose
`HTTPRoute` has an `InferencePool` backend: an ext_proc filter that calls the
pool's `endpointPickerRef`, and an OverrideHost cluster over the pool's pods.
So `ranger extproc` is a drop-in endpoint picker for the pool, and the chart
needs no `istio.targets` entry for it. Two things differ from the paths above.

**extproc must live in the pool's namespace.** `endpointPickerRef` names a
Service with no namespace field, so it is resolved in the pool's own
namespace. An `ExternalName` alias to a picker elsewhere does not work (Istio
builds no cluster for it and Envoy logs `Cluster not available`). Run extproc
there with `extproc.namespace`, and create its key Secret in that namespace.
Because the pool's gateway proxy calls extproc, add the gateway's namespace to
the `AuthorizationPolicy`, and, with the sidecar identity check (the default),
bind the route to the gateway so that it is the only caller admitted
(`principals` is the gateway pod's service account: check it with
`kubectl -n shop get pod -l gateway.networking.k8s.io/gateway-name=cart -o jsonpath='{.items[0].spec.serviceAccountName}'`):

```yaml
extproc:
  enabled: true
  namespace: shop # the InferencePool's namespace
  apiKey: { existingSecret: cart-extproc-key } # in shop
  routes:
    jobs: [{ name: default/cart }]
    routes:
      - name: cart # no `match`: Istio sends no x-ranger-route
        job: default/cart
        key: [{ header: x-session-id }]
        allowed_callers: # set by hand, see below
          principals: [cluster.local/ns/shop/sa/cart-istio]
istio:
  enabled: true
  authorizationPolicy:
    namespaces: [shop] # the gateway's namespace
```

One extproc release serves every path, so if you also use the sidecar and
gateway paths, run it in `shop` for all of them; those paths work from any
namespace.

**Bind the route to the gateway yourself.** The chart derives `allowed_callers`
only from `istio.targets`, and an `InferencePool` has no target, so its route
gets none: without the lines above, any workload the `AuthorizationPolicy`
admits (everything in `shop`, as configured here) may use the route. Name the
gateway's service account as a principal. For a Gateway API gateway that Istio
manages, the service account is `<gateway name>-istio`, so the gateway `cart` in
`shop` is `cluster.local/ns/shop/sa/cart-istio`; confirm it with
`kubectl -n shop get pod -l gateway.networking.k8s.io/gateway-name=cart -o jsonpath='{.items[0].spec.serviceAccountName}'`.
The same holds for a target whose `sidecars.namespaces` includes the root
namespace (`istio.rootNamespace`, every sidecar in the mesh): the chart leaves
its route unbound, because it cannot name the clients, so list the real callers
on the route yourself (`allowed_callers: { namespaces: [shop, checkout] }`, or
`principals` for particular service accounts).

**The route table needs a route without `match`.** Istio sends no
`x-ranger-route`, so Ranger selects the route by its `match` conditions, and a
route with none matches every request. A route with no `allowed_callers` admits
every caller the `AuthorizationPolicy` lets through.

The pool, the `Gateway` and the route are standard Gateway API objects. The
pool's `selector` and `targetPorts` must select the same pods and port as the
job's Service, so Ranger's members are the pool's endpoints (Ranger ignores the
`InferencePool` object itself and watches the Service):

```yaml
apiVersion: inference.networking.k8s.io/v1
kind: InferencePool
metadata: { name: cart, namespace: shop }
spec:
  selector: { matchLabels: { app: cart } }
  targetPorts: [{ number: 8000 }] # the container port
  endpointPickerRef:
    name: ranger-ranger-extproc
    port: { number: 9002 }
    failureMode: FailOpen # the default is FailClose
---
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata: { name: cart, namespace: shop }
spec:
  gatewayClassName: istio
  listeners: [{ name: http, port: 80, protocol: HTTP }]
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata: { name: cart, namespace: shop }
spec:
  parentRefs: [{ name: cart }]
  rules:
    - backendRefs:
        - group: inference.networking.k8s.io
          kind: InferencePool
          name: cart
```

Istio streams request and response bodies to the picker in Envoy's
`FULL_DUPLEX_STREAMED` mode, in which Envoy forwards only the body chunks the
processor sends back. `ranger extproc` echoes each chunk unchanged as it
arrives, never buffering it (older releases answered with an empty body
response, which Envoy treats as a spurious message and turns into an HTTP 500
for every request). Bodies of any size pass through; Ranger still routes on
headers only.

Create the pool with its final `endpointPickerRef`. In Istio 1.32.1, changing
an existing pool's picker was not picked up by the gateway's routes until
istiod restarted. This path needs Istio 1.32.1 or later (see
[Requirements](#requirements)).

## Security

**Mesh mTLS replaces extproc's own TLS.** With `istio.extprocSidecar` (the
default), the chart labels the extproc pods for sidecar injection, so every
proxy's ext_proc stream to the picker is Istio mTLS with SPIFFE identities on
both sides. Inside the pod, the sidecar forwards the stream to extproc over the
pod's loopback interface, unencrypted; it never leaves the pod. Leave
`extproc.tls` off: TLS on top of the mesh's would make Istio treat the port as
opaque TCP and break the HTTP/2 cluster, so the chart refuses the combination
with any target.

**The ext_proc port is mTLS-only.** The chart renders a `PeerAuthentication`
that sets `STRICT` on port 9002 and `PERMISSIVE` on the admin port 9003, so a
Prometheus outside the mesh can still scrape metrics. It does not depend on the
`AuthorizationPolicy`: disabling that policy in a `PERMISSIVE` mesh no longer
opens the port to plaintext callers. Without the sidecar
(`istio.extprocSidecar: false`) the chart renders neither, so restrict the port
with `extproc.networkPolicy`.

**An `AuthorizationPolicy` admits workloads, not just proxies.** The chart
renders an ALLOW policy on the extproc pods: port 9002 from the namespaces of the
configured clients, from each gateway's `principals` (or its namespace when it
lists none), and from `istio.authorizationPolicy.namespaces`;
`istio.authorizationPolicy.from` replaces these derived sources with your own
`from` entries. The admin port 9003 is open to whoever `adminFrom` names, by
default everyone. A namespace or principal source needs an mTLS identity, so
plaintext callers are refused as well, and a mesh workload in a namespace that is
not listed gets `403 Forbidden`.

It admits whole workloads because a pod's application container and its sidecar
share one SPIFFE identity: **any container in an admitted namespace can open
ext_proc streams to extproc directly.** The policy therefore keeps everyone else
out and extproc decides the rest, per route. A direct caller can:

| A direct caller in an admitted namespace…                            | What happens                                                                                                                                               |
| -------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| names a route with `x-ranger-route`                                  | it may use only routes whose `allowed_callers` admit its identity; for any other, extproc ends the stream with `PermissionDenied` (`reason="forbidden"`)   |
| learns which pod owns a key                                          | yes, for the routes it may use. That is not a secret: it could send the request through its own sidecar and read which pod answered                        |
| adds load to the `router` load source without sending a real request | yes, on the routes it may use: as much as it could by sending real requests. `allowed_callers` is the control over who may do this; nothing else limits it |
| steers a request to a pod of its choice                              | never: OverrideHost reads only the `envoy.lb` metadata that the proxy's own ext_proc call returns                                                          |

**Routes are bound to callers.** A route may carry `allowed_callers` (`namespaces`
and/or `principals`; see [Ranger behind Envoy](envoy.md#3-run-ranger-extproc)).
`namespaces` matches the namespace of the caller's SPIFFE ID in **any** trust
domain, as Istio's own `source.namespaces` does; list `principals`
(`<trust domain>/ns/<ns>/sa/<sa>`) to pin the trust domain or a service account.
extproc learns the caller from the identity source `--caller-identity`, which the
chart sets to `forwarded-client-cert`: extproc reads the `x-forwarded-client-cert`
header that **its own sidecar** adds, and trusts it only on a connection from a
loopback address. The chart sets the pod annotation
`proxy.istio.io/config: '{"proxyHeaders":{"forwardedClientCert":"SANITIZE_SET"}}'`
so the sidecar replaces any value a caller sent with exactly one element
describing the peer it verified. extproc accepts a header with exactly one
element and a SPIFFE URI, and treats anything else as no identity, so a forged
header is replaced, or makes a second element and is refused. Do not use this
identity source without that sidecar and annotation, and do not override the
annotation (`FORWARD_ONLY` and `ALWAYS_FORWARD_ONLY` let a caller's header
through).

**That holds only if the sidecar is there.** The chart requests injection with a
pod label, but a namespace labelled `istio-injection=disabled`, a revision-only
Istio install whose webhook does not match the label, or a webhook that is down
with `failurePolicy: Ignore` leaves extproc without a sidecar. Then port 9002 is
plain h2c that any pod can reach, and neither the `PeerAuthentication` nor the
`AuthorizationPolicy` has a proxy to enforce it, so a header written by a client
would be believed. extproc therefore trusts `x-forwarded-client-cert` only on a
connection from a loopback address. With Istio's default `REDIRECT`
interception, the sidecar connects to the application from `127.0.0.6`, and a
pod elsewhere cannot send from a loopback address (the kernel drops it). Any
other peer has no identity, and a route with `allowed_callers` refuses it with
`PermissionDenied`. Each refusal is counted in
`ranger_extproc_caller_identity_refused{reason}` (`no_header`, `invalid_header`,
`non_loopback_peer`, `invalid_certificate`) and logged once per reason.

In this mode extproc's readiness also waits for the sidecar's own readiness
endpoint, `127.0.0.1:15021/healthz/ready`. A pod whose sidecar never arrived
stays unready (`/readyz` says `waiting: no Istio sidecar answers ...`), so its
Service has no endpoints and the proxies fail open to their own balancer instead
of calling an extproc that would refuse them. Keep the extproc pods in
`REDIRECT` interception: `TPROXY` (`sidecar.istio.io/interceptionMode: TPROXY`)
preserves the caller's source address on the sidecar's connection to the
application, so no stream passes the loopback check, every route with
`allowed_callers` refuses every caller, and the proxies fail open (round robin,
no affinity, visible in the metric and log). It is not supported with
`forwarded-client-cert`. `--tls-cert` together with
`--caller-identity forwarded-client-cert` is a startup error: an extproc that
terminates TLS itself is not behind a sidecar that terminates mTLS for it.

For each target the chart binds the route to its sidecar namespaces and
its gateways' principals (or namespaces), unless the route sets its own
`allowed_callers`. A target whose sidecars are in the root namespace, meaning
every sidecar in the mesh, is left unbound. With `istio.failOpen` a caller that is
refused a route is balanced by Istio like any request, so a wrong binding costs
affinity, not availability.

**A client cannot choose its backend**, as with plain Envoy. The cluster reads
only the `envoy.lb` metadata, which clients cannot set; a client's
`x-gateway-destination-endpoint` is overwritten or removed by ext_proc and
stripped by the virtual host's `request_headers_to_remove`, also when extproc is
down. `x-ranger-route` is initial metadata on the ext_proc stream, set by the
virtual host, not a request header.

**Credentials.** `ranger extproc` holds one `proxy` key scoped to the job; the
application's pods hold no Ranger credential. See
[SECURITY.md](../SECURITY.md#istio-integration).

Whoever may create `EnvoyFilter`s in a namespace can already change how that
namespace's proxies route traffic; the integration adds no new power, but it
does not remove that one. An `EnvoyFilter` in `istio.rootNamespace` applies to
every sidecar in the mesh.

## Failure behavior

The behavior is [Envoy's](envoy.md#failure-behavior), with Istio's own cluster
as the fallback balancer. With `istio.failOpen: true` (the default), a request
proceeds when extproc is down, slow (`istio.messageTimeout`, 0.2s) or has no
assignment for the job, and Istio's endpoint list picks a pod round robin;
affinity pauses, requests succeed. With `failOpen: false`, such requests
fail with 500 or 504. A caller that extproc refuses for a route
(`PermissionDenied`) is handled like extproc being unavailable: with `failOpen`
the proxy balances the request normally. A request with no key follows the route's `on_missing_key`. If the Ranger server is unreachable, extproc keeps routing on
its last assignment. In a gateway-API pool the same choice is the pool's
`failureMode` (`FailOpen` or the default `FailClose`).

Run two or more extproc replicas (the chart's default); a rolling update of
extproc is invisible to the proxies, which reconnect to another replica.

## Limitations

- **Ambient waypoints are not supported.** Istio supports no `EnvoyFilter` on
  waypoints and offers no other API to add an ext_proc filter or set a cluster's
  load-balancing policy. Paths through ingress gateways are the supported edge
  of an ambient mesh.
- **Headless Services** cannot be targets in sidecar mode, as above.
- **A `DestinationRule` on the target must not set `consistentHash` or locality
  load-balancing weights** (`distribute`, `failover`) or define subsets with
  their own load-balancer settings: Envoy rejects a cluster that combines them
  with the OverrideHost policy. The rejection is worse than losing affinity:
  proxies that are already running keep their last good cluster, but a proxy
  that starts or restarts afterwards never receives the target's cluster, so its
  requests to the Service fail with 503 (response flag `NC`, no cluster). See
  [Troubleshooting](#troubleshooting) to detect it. Outlier detection and
  connection-pool settings are fine, and no `DestinationRule` is needed for
  Ranger.
- **Istio 1.32.1 is the only tested release**, and the `MERGE_AND_REPLACE_LIST`
  cluster patch needs 1.32 ([Requirements](#requirements)).
- **A client's `Sidecar` resource must include the extproc Service** in its
  egress hosts if it restricts egress (for example `ranger/*`): Istio builds the
  cluster for extproc only for services in the sidecar's egress scope. Ranger
  does not generate `Sidecar` resources.
- **`EnvoyFilter` is `networking.istio.io/v1alpha3`.** It is not deprecated and
  still gains features, but Istio warns that the embedded Envoy configuration must
  be re-checked across upgrades. The chart is the single place that would change
  if Istio ships an ext_proc API.
- **Consistency is eventual**, as with every Envoy-fronted deployment. A
  LEASED job is refused for Kubernetes membership.

## Troubleshooting

| Symptom                                                                                                                       | Likely cause                                                                                                                                                                                                                                                                                                                               |
| ----------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| No stickiness; `fallback` outcomes or none counted                                                                            | The virtual host name in the filter is not the one the proxy has. `istioctl proxy-config routes <pod>.<ns>` shows `VHOST NAME`; for sidecars it is `<service>.<ns>.svc.<domain>:<port>` (`istio.clusterDomain`), for gateways `<host>:<port>`.                                                                                             |
| `Cluster not available` in the gateway or sidecar log                                                                         | The extproc Service is not in the proxy's scope: a `Sidecar` resource restricts egress, or (InferencePool) extproc is not in the pool's namespace.                                                                                                                                                                                         |
| `403 Forbidden` or RBAC denials on the ext_proc stream                                                                        | The caller's namespace is not in the `AuthorizationPolicy`: add the gateway's namespace to `istio.authorizationPolicy.namespaces`, or list the clients' namespaces in `sidecars.namespaces`.                                                                                                                                               |
| Every InferencePool request is a 500                                                                                          | `ranger extproc` older than the version that echoes `FULL_DUPLEX_STREAMED` bodies (`Spurious response message` in the gateway log); upgrade the image.                                                                                                                                                                                     |
| `no_route` or `unknown_route` outcomes                                                                                        | The route table has no route for the request. Istio sends no `x-ranger-route` on an InferencePool; the table needs a route without `match`.                                                                                                                                                                                                |
| `PermissionDenied`, or `reason="forbidden"` in `ranger_extproc_requests`                                                      | The caller is not in the route's `allowed_callers`: add its namespace to the target's `sidecars.namespaces`, or its principal to the gateway's `principals` (or the route's own `allowed_callers`). With `failOpen` the request still succeeds, unrouted.                                                                                  |
| extproc stays unready; `/readyz` says `waiting: no Istio sidecar answers ...`                                                 | The extproc pods have no sidecar: the namespace has `istio-injection=disabled`, the label does not match the revision-only webhook, or the webhook was down (`failurePolicy: Ignore`). Fix injection and restart the pods; until then the proxies balance on their own.                                                                    |
| `ranger_extproc_caller_identity_refused{reason="non_loopback_peer"}` rises, and routes with `allowed_callers` refuse everyone | Streams are not arriving through extproc's own sidecar: the sidecar is missing, interception is `TPROXY`, or `traffic.sidecar.istio.io/excludeInboundPorts` excludes 9002. Use `REDIRECT` and do not exclude the port. Other reasons: `no_header`, `invalid_header` (not exactly one element with a SPIFFE URI) and `invalid_certificate`. |
| Requests to the target fail with 503 and response flag `NC`, after a `DestinationRule` change                                 | Envoy rejected the target's cluster (the `DestinationRule` sets `consistentHash`, locality weights or subsets) and a proxy that started since never received it; see below.                                                                                                                                                                |
| The chart refuses a wildcard virtual host                                                                                     | A virtual host with `*` (such as `*:80`) serves other hosts too: give the target's route a `match.authority` (see [Gateways](#gateways)).                                                                                                                                                                                                  |

**A rejected target cluster.** Running proxies keep their last good cluster, so
the first sign is often a restarted pod or a new gateway replica that cannot
reach the Service. Find it with:

- `istioctl proxy-status`: the affected proxy's `CDS` column shows `STALE` or not
  synced;
- istiod's `pilot_total_xds_rejects{type="cds"}` metric, and its log line
  `ADS:CDS: ACK ERROR`, which names the cluster and Envoy's reason;
- access logs with response flag `NC` (`%RESPONSE_FLAGS%`).

Fix it by removing `consistentHash`, locality weights and subset load-balancer
settings for the target from its `DestinationRule`; the proxies recover on the
next push.

extproc's sidecar reaches a Ranger server that has no sidecar of its own over
plain HTTP/2, so the server needs no change to join this setup.

## Tests

`scripts/test-istio-k3d.sh` is the end-to-end test: a disposable k3d cluster
with Istio 1.32.1, the Gateway API and inference CRDs, an unmodified backend
with sidecars, a mesh client, the classic ingress gateway and a Gateway API
gateway with an `InferencePool`. It checks that every key lands on its owner on
all three paths, that a request body survives the pool's streamed mode, that
deleting a pod moves its keys, that a forged destination is ignored, that a
workload outside the admitted namespaces is refused by the
`AuthorizationPolicy`, that a pod outside the mesh is refused by `STRICT`, that a
workload the policy admits but the route does not is refused by extproc even
with a forged `x-forwarded-client-cert`, that OverrideHost is the only policy on
the client's cluster, and that requests still succeed with extproc scaled to
zero. Run it with `scripts/test-istio-k3d.sh`, or
`RANGER_E2E_K3D=1 go test -tags e2e -run Istio ./e2e/kubernetes/`.

## Related

- [Ranger behind Envoy](envoy.md): the picker, the route table, key sources and
  the Envoy configuration this guide builds on.
- [Kubernetes membership](kubernetes.md#kubernetes-membership): the job's members
  from a Service's EndpointSlices.
- [Istio integration design](design/istio.md): verified facts, decisions and
  rejected alternatives.
- [Security](../SECURITY.md#istio-integration)
