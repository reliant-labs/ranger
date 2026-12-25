# Ranger

<p align="center">
  <img src="docs/assets/ranger-mascot.png" alt="Ranger mascot: a blue gopher dressed as a park ranger" width="300" />
</p>

Ranger is an open-source auto-sharder: it splits an application's key space
into **ranges**, assigns the ranges to the application's server tasks, and keeps
that assignment balanced against measured load while bounding how many keys
move. Clients route each key to the task that owns it; servers know which keys
they own. It is a from-scratch reimplementation of Google's
[Slicer](https://www.usenix.org/conference/osdi16/technical-sessions/presentation/adya)
(Adya et al., OSDI 2016), as a Go service plus client/server SDKs, with
Postgres as its only dependency. Apache-2.0.

**Status: experimental.** Ranger balances range assignments, not application data. It does not replicate data or guarantee exclusive ownership during failover. See [Security](SECURITY.md) for the task credential trust boundary.

## Why not consistent hashing?

Slicer's authors ran load-aware consistent hashing in production for 18
months before replacing it (paper §8.3). What they found, and what Ranger does
about it:

- **It balanced poorly with few keys.** With tens to hundreds of keys per task a
  ring is lumpy and needed ~1000 virtual nodes per task, which produced large,
  fragmented assignments. Ranger assigns contiguous ranges and splits and merges
  them by load, so a job has tens to a couple of hundred ranges per task.
- **It moved displaced load randomly instead of to a cold task.** Ranger's
  balancer moves load to the coldest eligible task.
- **Its statelessness was a false benefit.** Good rebalancing needs the
  previous assignment. Ranger's balancer takes it as input and works under a
  **churn budget**: by default a rebalance spends at most 9% of the key space on
  load moves and 1% on merging cold ranges. (Repairs forced by a task leaving
  are free.)

And the reason to shard at all: **affinity.** Sending a key to the same task
every time turns per-task memory into a high-hit-rate cache and lets a task
keep per-key state (sessions, counters, buffers) local, while a good balancer
keeps one hot key range from overloading its owner.

## How it works

```
                 ┌───────────────────────── ranger server (N replicas) ──────────────────────┐
  admin/CLI ───► │ JobsService        job CRUD: JobSpec                                       │
                 │ TasksService       Heartbeat: membership + per-range load reports          │
  Rangelet ────► │ AssignmentsService GetAssignment, WatchAssignment (server stream)          │
  Router ───────► │                                                                            │
                 │ Distributor  every replica: latest assignment per job in memory, fed by    │
                 │              Postgres LISTEN/NOTIFY + poll; fans out to watchers           │
                 │ Assigner     per-job leader (Postgres lease, fencing epoch): gathers       │
                 │              membership + load, runs the job's Balancer, publishes gen+1   │
                 └───────────────────────────────┬────────────────────────────────────────────┘
                                                 ▼
                                             Postgres

   your service                                                         your clients
  ┌──────────────────────┐                                         ┌────────────────────────┐
  │ Rangelet             │  heartbeat + load report  ────────────► │ Router                  │
  │  Owns(key)?          │  ◄──────────── assignment stream        │  Route(key) → task addr│
  │  RecordLoad(key, 1)  │                                         │  (local, no network)   │
  └──────────────────────┘                                         └────────────────────────┘
```

Key space is `[0, 2^63)`; a key's position is the low 63 bits of its XXH64
hash. An **assignment** (one per job per **generation**) partitions it into
ranges and maps each to a task. Rangelets heartbeat and report per-range load;
the per-job **Assigner** leader runs a pluggable **Balancer**, by default the
paper's weighted-move algorithm, and publishes a new generation; **Distributors**
fan it out to watchers; **Routers** and **Rangelets** keep the newest assignment
locally and answer from it. Both fail static: if Ranger is down, the
application keeps running on the last assignment it received. See
[docs/concepts.md](docs/concepts.md) for the details and
[docs/design/architecture.md](docs/design/architecture.md) for the design.

## Quickstart

A sharded key-value cache on your laptop, in a few minutes:
**[docs/getting-started.md](docs/getting-started.md)**. It brings up the control
plane with `reliant forge env up dev`, creates a job and API keys, starts three
`kvcache` servers and a load generator, and shows the load rebalancing.
`task demo` (`scripts/demo.sh`) runs the same walkthrough unattended.

For a cluster, see [Deploy Ranger with Helm](docs/kubernetes.md).

## The SDK

Servers embed a **Rangelet**:

```go
sl, err := rangelet.New(rangelet.Config{
	Config: rangerclient.Config{
		Target: "https://ranger.example.com",
		APIKey: os.Getenv("RANGER_API_KEY"),
		Job:    rangerclient.Job{Namespace: "prod", Name: "kvcache"},
	},
	TaskID:  os.Getenv("POD_NAME"),
	Address: os.Getenv("POD_IP") + ":9000",
})
sl.OnChange(func(acquired, released []keyspace.Range) { /* drop state for released */ })
err = sl.Start(ctx) // a ctx that lives until Close, not your SIGTERM context
defer sl.Close(shutdownCtx)
// <-sl.Done() fires if a newer process took over this TaskID: exit then.

// per request:
if !sl.OwnsString(key) { /* misrouted: bounce with a 421, or forward */ }
h := sl.HandleString(key)
result := compute(key)
if !h.Continuous() { /* ownership was lost meanwhile: do not externalize */ }
sl.RecordLoadString(key, 1)
```

Clients use a **Router**:

```go
ck, err := routing.New(routing.Config{Config: cfg})
err = ck.Start(ctx) // a ctx that lives until Close
defer ck.Close()
err = ck.Ready(ctx)                 // first assignment received

route, ok := ck.RouteString("user:42")
// send the request to route.Address (route.Replicas lists every replica)
```

[docs/sdk-go.md](docs/sdk-go.md) covers the lifecycle (`Drain`/`Close`),
handles, load reporting and testing with `rangertest`, an in-process fake
control plane. The working example is [`examples/kvcache`](examples/README.md).

**Using a pre-release build?** The [range rename upgrade notes](docs/range-rename.md)
list the Go, JSON, configuration, and metrics changes. RPC paths and stored
protobuf payloads are unchanged.

## Features

**v0.1:**

- Slicer's weighted-move balancer (merge, weighted moves under a churn budget,
  hot-range splits) and a `uniform` baseline; deterministic and unit-tested in a
  simulator (`pkg/balancer/sim`, `ranger sim`) that measures rounds to
  equilibrium for any load skew ([docs/simulation.md](docs/simulation.md))
- Eventual consistency, as Slicer's production default
- Fail-static Router and Rangelet; heartbeat membership; graceful drain
- Load reporting from servers (any unit you choose), per range
- Replica lists per range on the wire (`min_replicas`/`max_replicas`)
- `since`-generation continuity handles for safe externalization
- Go SDK; Postgres store; API-key auth; per-job leader election with fencing
- Connect/gRPC API: any language can call it; Go has an SDK, every other
  language uses `ranger adapter` (below)

**v0.2 — leased consistency** ([concepts](docs/concepts.md#consistency-mode), [design](docs/design/leased-consistency.md)):

- `CONSISTENCY_MODE_LEASED` per job: at most `max_replicas` tasks serve a key at
  any instant, through per-task leases renewed by heartbeats and two-phase
  moves (`PENDING` → `ACTIVE`, `ACTIVE` → `REVOKING`); no lock service and no
  per-key leases
- `Rangelet.WaitOwns`, lease-aware `Owns`/`Handle`, and fencing tokens
  (`Handle.Token`) for side effects that must be exclusive across a process pause
- Routers send a range's traffic to its `ACTIVE` replicas, or to the incoming
  `PENDING` one during a handoff, never to a `REVOKING` one
- Checked by a lease simulator (`internal/leasesim`) and a real-binary e2e
  test of crash, stall and rolling-restart handoffs
- Needs the app to check `Owns`: an app behind `ranger sidecar` cannot, so the
  sidecar refuses LEASED jobs and Envoy-only deployments get eventual affinity

**v0.2 — Ranger behind Envoy, with no code in the app** ([docs/envoy.md](docs/envoy.md)):

- `ranger extproc`: an Envoy ext_proc endpoint picker that routes each request
  to its key's owner (key from a header, gRPC metadata, path or query), a
  drop-in replacement for `RING_HASH`/`MAGLEV` that balances by measured load
- Gateway API Inference Extension endpoint-picker protocol (v1.0.0), for
  LLM session / KV-cache affinity behind an inference gateway
- Load measured at the proxy: the `router` load source and a least-privilege
  `proxy` key role, so an unmodified app reports nothing
- `ranger sidecar`: membership, readiness gating and graceful drain for an
  app that links no SDK
- Helm option (`extproc.enabled`), a docker compose demo
  ([examples/envoy](examples/envoy/)) and an e2e test against a real Envoy

**v0.4 — Kubernetes membership** ([concepts](docs/concepts.md#membership-sources), [design](docs/design/kubernetes-membership.md)):

- `membership_source: kubernetes`: a job's tasks are the pods behind a
  Service, read from its EndpointSlices; no Rangelet or sidecar in the pod
- A deleted, evicted or terminating pod is drained at once and leaves within
  about a second, not after `task_ttl`
- With `ranger extproc` and the `router` load source, Envoy-only affinity
  needs nothing but an unmodified Deployment, a Service, a job spec and Envoy
  ([docs/envoy.md](docs/envoy.md#on-kubernetes-no-sidecar))
- Fail static: an unreachable API server, an emptied Service or a fleet-wide
  readiness failure never empties the assignment
- Helm option (`kubernetesMembership.enabled`) with RBAC to read EndpointSlices
  and nothing else; EVENTUAL jobs only (LEASED is refused)

**Unreleased — a Kubernetes operator** ([docs/kubernetes.md](docs/kubernetes.md#the-operator-rangerjob), [design](docs/design/operator.md)):

- `RangerJob` (`ranger.reliantlabs.io/v1alpha1`): declare a job next to the
  app, in its Helm chart or GitOps repository; `ranger operator` creates it
  and keeps it equal to the spec (changes made through the API are reverted)
- Job-scoped `dataplane`, `routing` and `proxy` keys minted per workload and
  delivered as Secrets an app takes with `envFrom`: no CLI, no copied keys;
  re-minted when deleted or revoked, rotated by an annotation
- Deleting the resource deletes the job (or keeps it, `deletionPolicy:
Retain`) and revokes its keys; an existing job is never taken over without
  consent on both sides (an annotation, and a Ranger admin's
  `ranger job allow-adoption`); several operator instances never fight over
  one resource, and a policy bounds what a namespace may ask for
- A client of the public API (an admin key, no database access), with
  namespace-scoped RBAC, leader election, and no controller-runtime: about
  3 MB on the binary; Helm option `operator.enabled`
- `APIKeysService`: mint, list and revoke scoped keys over the API (admin
  only; admin keys are never minted through it), and `Job.labels`

**Unreleased — Ranger from any language: `ranger adapter`** ([docs/adapter.md](docs/adapter.md), [design](docs/design/adapter.md)):

- A local process beside the app (a sidecar container or a host daemon) that
  runs the Go Router and Rangelet and serves them over gRPC on a unix socket
  (`ranger.adapter.v1`), so any language gets Ranger from generated stubs, with
  no per-language SDK
- Routing (`Route`, `RouteBatch`), the routing table as a stream for routing
  in process, ownership (`Owns`, continuity handles, ownership-change stream),
  load, drain, and LEASED jobs (`WaitOwns`, fencing tokens)
- Raw keys hashed in the adapter, or pre-hashed by the client; the replica
  choice (rendezvous) is specified, so local routing equals the adapter's
- A thin Python client ([clients/python](clients/python)) with in-process
  routing, a Python key-value example ([examples/python-kvcache](examples/python-kvcache))
  and an e2e test of Python servers and clients against a real control plane
- The socket's file permissions are the access control; TCP is opt-in and
  loopback-only by default

**Unreleased — delta-encoded watches** ([design](docs/design/delta-watch.md)):

- Watchers receive only what changed since the assignment they hold: for a
  1,000-task × 150-range job, a generation that changes 1% of the ranges
  costs 7 KB on the wire instead of 1.4 MB (gzip)
- Every delta names the exact assignment it applies to and the digest of the
  result; a client that cannot verify one keeps its assignment and fetches
  the full one, so it never holds an assignment the server did not publish
- On by default in the Go SDK and the server; older clients and servers keep
  exchanging full assignments

**Unreleased — Istio** ([docs/istio.md](docs/istio.md), [design](docs/design/istio.md)):

- Key-affinity routing for an app in an Istio mesh with no code or Ranger
  container in its pods: the mesh clients' sidecars and Istio gateways call
  `ranger extproc` to pick each request's pod, and the job's members are the
  pods behind the app's Service (`membership_source: kubernetes`)
- Helm values (`istio.enabled`, `istio.targets`) render the `EnvoyFilter`s,
  an `AuthorizationPolicy` and a `PeerAuthentication`; mesh mTLS replaces
  extproc's own TLS, only workloads in the clients' and gateways' namespaces may
  call the picker, and each route is bound to its callers (`allowed_callers`)
- Gateway API `InferencePool` gateways work with `ranger extproc` as the
  `endpointPickerRef` (`extproc.namespace` runs it in the pool's namespace);
  extproc now streams `FULL_DUPLEX_STREAMED` bodies back unchanged
- Tested only on Istio 1.32.1 (nothing before 1.27 can work; the `InferencePool`
  path needs 1.32.1 or later); ambient waypoints are not supported

**Unreleased — hot-range replication** ([concepts](docs/concepts.md#hot-range-replication), [design](docs/design/hot-range-replication.md)):

- Slicer's asymmetric key redundancy: with `max_replicas > min_replicas`, a
  range hotter than any task can hold (one hot key no split can divide) gets
  more replicas, up to `max_replicas`, and loses them when it cools; a 2×
  hysteresis band and the churn budget keep it from flapping
- Only hot ranges are replicated (`replicate_above`, `unreplicate_below`):
  a splittable hot spot ends with no replicated range instead of thousands
- Routers spread a load-replicated range's requests uniformly over its
  replicas, keeping rendezvous affinity everywhere else (`HotPicker`,
  `hot_picker`, `--hot-picker`)
- In the simulator, a key carrying 30% of 100 tasks' load: 30× the mean with
  one replica, 3.75× (its bound) with eight; `ranger sim` reports replica
  counts and has a `hotkey-cooling` scenario

**Roadmap:**

- Zone-aware placement of hot-range replicas
- Envoy: key extraction from JSON request bodies; a WASM/native router once a second hash implementation exists
- ~~Routing and Rangelet SDKs in other languages~~: via `ranger adapter` and generated stubs ([docs/adapter.md](docs/adapter.md)); the Python client is on PyPI as `ranger-adapter`; more thin clients (TypeScript, Java) next
- ~~Delta-encoded watch streams~~ ([design](docs/design/delta-watch.md)); hierarchical distributors for very large fan-out
- Hosted, multi-tenant Ranger (namespaces are already in the schema)

## Pluggable by design

| Seam                          | Built in                                                                                                                                                                             | Add your own                                                                                 |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| **Balancer** (`pkg/balancer`) | `weighted-move` (default), `uniform`                                                                                                                                                 | implement `balancer.Balancer`, `balancer.Register` from `init`; select by `JobSpec.balancer` |
| **Load source**               | `rangelet` (reported by servers; default). `router` (reported by routers and proxies). `prometheus` (per-task utilization, coarser) and `none` are named in `JobSpec` and the design | per job: `JobSpec.load_source`                                                               |
| **Membership source**         | `heartbeat` (default); `kubernetes` (the pods behind a Service, from its EndpointSlices)                                                                                             | per job: `JobSpec.membership_source`                                                         |
| **Store**                     | Postgres, behind `internal/store`                                                                                                                                                    | the interface is the seam for etcd or Kubernetes objects                                     |

`uniform` is a baseline that never rebalances: a task that joins after the job's
first assignment gets nothing until another leaves. See
[the balancers](docs/concepts.md#the-weighted-move-balancer).

## Built with Reliant Forge

Ranger is a [Reliant Forge](https://github.com/reliant-labs/forge) project:
protobuf is the API, SQL migrations are the schema, and Forge generates the
Connect handlers, ORM and wiring (`gen/` and `*_gen.go` are generated; edit the
inputs). The dev loop:

```bash
reliant forge generate              # regenerate after a proto or migration change
task test                           # the tests (task test:short -- ./pkg/... while iterating)
reliant forge lint                  # lint (add --scope <dir> to check one area)
reliant forge env up dev            # the whole stack locally, with logs under .forge/logs/dev/
```

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Documentation

- [Getting started](docs/getting-started.md): run it end to end
- [Concepts](docs/concepts.md): jobs, ranges, hashing spec, generations, balancing
- [Go SDK](docs/sdk-go.md): routing, rangelet, rangertest
- [Ranger behind Envoy](docs/envoy.md): `ranger extproc`, `ranger sidecar`, the endpoint-picker protocol
- [Ranger from any language](docs/adapter.md): `ranger adapter`, the gRPC adapter, and the Python client
- [Install on Kubernetes](docs/kubernetes.md): the Helm chart, Kubernetes membership, the `RangerJob` operator
- [Simulation](docs/simulation.md): rounds to equilibrium under any load skew, the scenario matrix, tuning
- [Architecture](docs/design/architecture.md): the design and its rejected alternatives ([Envoy design](docs/design/envoy.md), [operator design](docs/design/operator.md), [adapter design](docs/design/adapter.md))
- [The Slicer paper, digested](docs/research/slicer-paper.md)

## License

[Apache-2.0](LICENSE). Ranger is an independent implementation inspired by
Slicer; see [NOTICE](NOTICE).
