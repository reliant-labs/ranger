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

Istio **1.27 or newer**, because the routing needs Envoy's OverrideHost
load-balancing policy (Envoy 1.35). Istio 1.32.1 is the release the integration
is tested against. The `InferencePool` path needs Istio 1.28 or newer
(`inference.networking.k8s.io/v1`) and Istio's pilot flag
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
```

```bash
helm upgrade --install ranger ./charts/ranger -n ranger --create-namespace \
  -f values-istio.yaml
```

A target's `route` defaults to its `name`; name another route to share one
route table entry between targets. The chart refuses a configuration that
cannot work (see [the design](design/istio.md#decision-3--packaging-values-of-the-main-chart)
for the list): `istio.enabled` without `extproc.enabled`, a target missing its
`service`, `namespace` or `port`, a target whose route is not in `extproc.routes`,
and `istio.extprocSidecar` together with `extproc.tls`.

### 3. What gets rendered

Per target, the chart renders an `EnvoyFilter` in each client namespace (or in
`istio.rootNamespace` for the whole mesh) and one in each listed gateway's
namespace, plus one `AuthorizationPolicy` for extproc. The extproc pods get the
label `sidecar.istio.io/inject: "true"`, so they run with a sidecar.

Each `EnvoyFilter` has three patches. The first inserts an ext_proc HTTP
filter before the router, **disabled**, calling extproc through Istio's own
cluster for its Service (HTTP/2 and mesh mTLS, with the `authority` set). The
second enables it for the target's virtual host only, names the route in the
`x-ranger-route` initial metadata (clients cannot forge it), and strips any
client-sent `x-gateway-destination-endpoint`. The third sets the target's
Istio cluster to balance with OverrideHost on the `envoy.lb` metadata the
picker returns, with round robin as the fallback. Abbreviated, for the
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
        operation: MERGE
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

The route table lists the virtual host names (`VHOST NAME`) with
`istioctl proxy-config routes <pod>.<ns>`, which is also how to find a
gateway's, below.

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

The gateway's namespace is added to the `AuthorizationPolicy` automatically.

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
the `AuthorizationPolicy`:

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
istio:
  enabled: true
  authorizationPolicy:
    namespaces: [shop] # the gateway's namespace
```

One extproc release serves every path, so if you also use the sidecar and
gateway paths, run it in `shop` for all of them; those paths work from any
namespace.

**The route table needs a route without `match`.** Istio sends no
`x-ranger-route`, so Ranger selects the route by its `match` conditions, and a
route with none matches every request.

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
istiod restarted.

## Security

**Mesh mTLS replaces extproc's own TLS.** With `istio.extprocSidecar` (the
default), the chart labels the extproc pods for sidecar injection, so every
proxy's ext_proc stream to the picker is Istio mTLS with SPIFFE identities on
both sides. The sidecar terminates mTLS and hands the stream to the process in
plaintext on the pod's loopback, so leave `extproc.tls` off: TLS on top of the
mesh's would make Istio treat the port as opaque TLS and break the HTTP/2
cluster, and the chart refuses the combination.

**An `AuthorizationPolicy` admits only the proxies that need it.** The chart
renders an ALLOW policy on the extproc pods: port 9002 from the namespaces of
the configured clients and gateways (derived from `istio.targets`;
`istio.authorizationPolicy.namespaces` adds more, such as an `InferencePool`
gateway's, and `istio.authorizationPolicy.from` replaces the derived sources with
your own `from` entries), and the admin port 9003 from whoever `adminFrom`
names, which by default is everyone, as before. A namespace source needs an
mTLS identity, so plaintext callers from outside the mesh are refused as well.
A target whose sidecars are in the root namespace means every sidecar in the
mesh, and then any mesh workload may call the picker. An injected pod in
another namespace gets `403 Forbidden`.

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
fail with 500 or 504. A request with no key follows the route's
`on_missing_key`. If the Ranger server is unreachable, extproc keeps routing on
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
  with the OverrideHost policy, and the cluster is then not updated. Outlier
  detection and connection-pool settings are fine. No `DestinationRule` is
  needed for Ranger.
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

| Symptom                                                | Likely cause                                                                                                                                                                                                                                   |
| ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| No stickiness; `fallback` outcomes or none counted     | The virtual host name in the filter is not the one the proxy has. `istioctl proxy-config routes <pod>.<ns>` shows `VHOST NAME`; for sidecars it is `<service>.<ns>.svc.<domain>:<port>` (`istio.clusterDomain`), for gateways `<host>:<port>`. |
| `Cluster not available` in the gateway or sidecar log  | The extproc Service is not in the proxy's scope: a `Sidecar` resource restricts egress, or (InferencePool) extproc is not in the pool's namespace.                                                                                             |
| `403 Forbidden` or RBAC denials on the ext_proc stream | The caller's namespace is not in the `AuthorizationPolicy`: add the gateway's namespace to `istio.authorizationPolicy.namespaces`, or list the clients' namespaces in `sidecars.namespaces`.                                                   |
| Every InferencePool request is a 500                   | `ranger extproc` older than the version that echoes `FULL_DUPLEX_STREAMED` bodies (`Spurious response message` in the gateway log); upgrade the image.                                                                                         |
| `no_route` or `unknown_route` outcomes                 | The route table has no route for the request. Istio sends no `x-ranger-route` on an InferencePool; the table needs a route without `match`.                                                                                                    |
| Envoy rejects the target's cluster after a config push | A `DestinationRule` with `consistentHash`, locality weights or subsets on the target (above). `istioctl proxy-config` and the `istiod` logs show the rejection.                                                                                |

extproc's sidecar reaches a Ranger server that has no sidecar of its own over
plain HTTP/2, so the server needs no change to join this setup.

## Tests

`scripts/test-istio-k3d.sh` is the end-to-end test: a disposable k3d cluster
with Istio 1.32.1, the Gateway API and inference CRDs, an unmodified backend
with sidecars, a mesh client, the classic ingress gateway and a Gateway API
gateway with an `InferencePool`. It checks that every key lands on its owner on
all three paths, that a request body survives the pool's streamed mode, that
deleting a pod moves its keys, that a forged destination is ignored, that a
workload outside the allowed namespaces is refused by the
`AuthorizationPolicy`, and that requests still succeed with extproc scaled to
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
