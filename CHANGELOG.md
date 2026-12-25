# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- The kvcache example's client counted an error when a key's new owner had not
  heard of the move yet and answered `421` too. It now retries until
  `-retry-wait` is over.

- `rangertest`: `Server.Stop` (and so `Close`) could block while a client was
  redialing: a watch the server accepted after `Stop` had closed the open
  connections kept it waiting until the client gave up.

## [0.9.0] - 2026-12-25

**Before you upgrade:** apply `charts/ranger/crds` by hand (`helm upgrade`
never updates CRDs). If you turn on the new bootstrap admin key, read what it
grants first (under Added). Do not set `min_tasks` until every server runs
v0.9.0, and unset it before rolling back to v0.8.0
([the first assignment](docs/concepts.md#the-first-assignment)).

### Added

- **arm64 images.** `ghcr.io/reliant-labs/ranger` is published for
  `linux/arm64` as well as `linux/amd64`, under the same tags.

- **A published Helm chart.** Each release publishes the chart, with the
  `RangerJob` CRD, to `oci://ghcr.io/reliant-labs/charts/ranger`, signed like
  the image.

- **A first install needs no `kubectl exec`.** The server registers an admin key
  you make beforehand with the new `ranger apikey generate`
  (`RANGER_BOOTSTRAP_ADMIN_KEY`, the chart's `bootstrapAdminKey`). It is off
  unless you set it. **With it, whoever can write that Secret, or the server's
  Deployment, becomes a Ranger admin at the next server restart.** The server
  only adds the key: **removing the setting or the Secret does not revoke it**;
  run `ranger apikey revoke`. New metric `ranger_bootstrap_admin_key_unusable`
  counts starts whose key is revoked or expired. See
  [SECURITY.md](SECURITY.md#the-bootstrap-admin-key).

- **`min_tasks` and `min_tasks_timeout`** (`JobSpec` fields 15 and 16;
  `spec.minTasks` and `spec.minTasksTimeout` on a `RangerJob`): hold a job's
  first assignment until that many tasks are eligible, so that tasks starting
  a moment apart share it. Off by default. The wait is at most
  `min_tasks_timeout` (default 30s, at most 10m) and never applies to a job
  that already has an assignment. `GetJobStatus` shows it as
  `leader_status.awaiting_tasks`, and
  `ranger_assigner_min_tasks_timeouts{job}` counts the waits that ran out.
  Upgrade: a database migration adds two columns to `job_leases`, and the
  `RangerJob` CRD gains the two fields (`helm upgrade` does not update CRDs:
  apply `charts/ranger/crds` first). **Do not set `min_tasks` until every
  server runs this release.** Rolling back to v0.8.0 needs nothing unless a job
  set it; then unset it first, at its `RangerJob` if it has one. See
  [the first assignment](docs/concepts.md#the-first-assignment).

### Changed

- The generated code in `gen/` is part of the root module; import paths are
  unchanged. `github.com/reliant-labs/ranger/gen` ends with `v0.8.1`, which
  holds no packages; `v0.8.0` stays as it is. If you require `gen` directly,
  upgrade with `go get github.com/reliant-labs/ranger@v0.9.0`, or run
  `go mod tidy` after bumping `gen`.

### Fixed

- Python client: `on_change`'s first call has `initial=True` again when the
  ownership stream failed before sending anything, which is usual for a task
  that starts beside its adapter. It arrived with `initial=False`, or not at
  all when the task owned nothing.

- `weighted-move`: a task joining soon after ranges were split could be given
  nearly every key, most of which moved back over the following rounds. The
  load window still held reports on the wide, pre-split ranges, which were read
  as uniform over them. That load is now divided over the current ranges the
  way newer reports measured it.

- A first migration on Postgres 14 or older no longer fails because `PUBLIC`
  may create in schema `public`. The check concerns the `forge_dash` role the
  migrator creates `NOLOGIN` and Ranger grants nothing, so it is now a warning,
  with what to type, while that role cannot log in; it still fails the run once
  the role can.

- `go install github.com/reliant-labs/ranger/...@<version>` works again. It
  refused the module because `go.mod` had a `replace` directive.

- **The image reports its version.** `ranger version` in a published image
  printed `dev`/`none`; it now prints the tag and commit it was built from.

### Documentation

- The `uniform` balancer never rebalances: a task that joins after a job's
  first assignment gets nothing until another leaves. Said where the balancer
  is chosen (`JobSpec.balancer`, the `RangerJob` CRD, the concepts guide),
  which no longer suggests it for load that cannot be measured.

## [0.8.0] - 2026-12-17

### Added

- **Delta-encoded assignment watches.** A `WatchAssignment` caller that sets
  `accept_deltas` (field 4) gets each full assignment with its digest
  (`WatchAssignmentResponse.assignment_digest`, field 4) and later
  generations as `shared.v1.AssignmentDelta` (the `delta` event, field 3):
  the task table's changes by task id plus range edits that replace runs of
  consecutive ranges, column-wise. A delta names its base by digest
  (SHA-256 of a canonical encoding of the whole assignment, so a restored
  history's reused generation number or a LEASED republish under another
  `publish_id` can never be mistaken for the base) and carries the digest of
  the result, which the client checks. The distributor computes the delta
  from the previous generation once per publish and keeps up to 8, so a
  watcher a few generations behind is sent the path of small deltas to the
  newest (all but the last marked `more_follows`, response field 5) and
  installs only its end; it sends the full assignment when the watcher's
  base is unknown, the deltas would exceed half its size, and after 64
  deltas, counted across the watcher's streams. A redial sends the digest
  held (`known_digest`, field 5) and the deltas applied since the last full
  assignment (`deltas_since_full`, field 6). Only the cache entry keeps a
  decoded assignment (about 5.9× its encoding), never a version a slow stream
  is still sending. For a 1,000-task × 150-range job, a generation
  changing 1% / 3% / 9% of the ranges is 7 KB / 20 KB / 59 KB on the wire
  instead of 1.4 MB (gzip). Design: `docs/design/delta-watch.md`.
- Go SDK: watchers (`Router`, `Rangelet`, `rangerclient.Watcher`) ask for
  deltas by default and verify every one; one that fails verification is
  discarded, the held assignment keeps being served and the watcher redials
  for the full assignment, backing off while deltas keep being rejected
  (three verification failures in a row, three rejected-delta streams in a
  row, or a full assignment whose digest differs from its own turn deltas
  off; `Watcher.AcceptsDeltas` reports it). A watcher several generations
  behind installs once, so hooks and subscribers see one change; it buffers
  at most 16 deltas of a path, within the read limit in total, and a path
  the server breaks off counts as a verification failure.
  `rangerclient.Config.DisableDeltas` opts out. `rangertest` sends deltas
  like the real server; `rangertest.WithoutDeltas`, `Server.CorruptDeltas`,
  `Server.CorruptAssignmentDigests`, `Server.SendBaselessDeltas` and
  `Server.AssignmentsSent` test the fallback.
- `pkg/keyspace`: `Assignment.Digest`, `NewDelta`, `ApplyDelta`,
  `ApplyDeltaPath` (`ErrDeltaBase`, `ErrDeltaDigest`, `MaxDeltaPath`).
- `ranger.disable_watch_deltas` (`RANGER_DISABLE_WATCH_DELTAS`) makes the
  server send full assignments only, like a server that predates deltas.
- Metrics: `ranger_watch_sent_bytes{kind=full|delta}`,
  `ranger_watch_delta_ratio`, `ranger_watch_delta_fallbacks{reason}`.
- **Why a job stops publishing is now visible** (#31). Each step of a job
  leader's loop ends with an outcome: published, unchanged, or why it
  decided nothing (quarantined, handoff_pending, lease_deadline,
  load_source_error, ...).
  - New metrics: `ranger_assigner_steps_skipped{job,reason}`,
    `ranger_assigner_progress_age{job}` (seconds since the leader last
    decided), `ranger_assigner_stalled{job}` (the leader's stall verdict),
    `ranger_assigner_lease_losses{job,reason}` (renewal_timeout, taken,
    fenced, epoch_changed), `ranger_assigner_recent_lease_losses{job}`
    (what the flapping warning counts) and
    `ranger_assigner_lease_renewal_duration`.
  - LEASED jobs also get `ranger_assigner_quarantine_entries{job,reason}`
    (takeover, regression, start_over, tombstone),
    `ranger_assigner_quarantined{job}` and
    `ranger_assigner_quarantine_age{job}`.
  - The leader logs each quarantine entry and exit with its reason, epoch
    and duration. It warns when a job's leadership flaps (two lease losses
    within ten `lease_ttl`), and when a led job goes without a decision for
    a while.
  - `GetJobStatus` returns a new `leader_status`: the leader's epoch and
    lease time, `quarantined_until` and its reason, the last step's
    outcome and time, and `last_progress_at`. The leader stores it with
    each lease renewal, so any replica answers.
  - docs/runbook.md says what each signal means, gives example Prometheus
    alerts, and says what to do (CPU, `ranger.lease_ttl`).
  - Migration `20261220000000_ranger_leader_report` adds nullable columns
    to `job_leases`.
  - During a rolling upgrade, a leader still on an older release does not
    report. Its job's `leader_status` stays unset, or keeps the last report
    of a newer leader, whose `reported_at` shows its age. It is accurate
    once every replica runs this release.

### Fixed

- `keyspace.FromProto` refuses a replica task index at or above 2^31 on
  32-bit platforms instead of panicking.
- LEASED jobs no longer freeze when the control plane keeps losing a job's
  lease for a moment, as happens with a starved database (#31). Before, a
  replica that took the lease back under the same epoch, meaning no other
  replica had led, restarted a full lease of quarantine at every re-take.
  It now resumes the quarantine it already had.
- A LEASED start-over publish (after a history regression) whose outcome
  is unknown, because it failed but may have committed, now restarts the
  leader's quarantine at the next reload, as a successful one does. If the
  leader loses its lease first, the quarantine it hands to its successor
  on the same replica runs from when it stopped. Before, the reload cleared
  the regression, and the quarantine could end one lease after detection
  rather than one lease after the commit.
- One failed read of a deleted job's lease tombstone quarantined a LEASED
  leader for about an hour. It now stays quarantined only until a read
  succeeds.
- A runner counted its lease from when the acquire returned, not when it
  started. After a slow acquire its first step could be fenced with a log
  saying another replica led.
- After a publish whose outcome is unknown, the leader reloads the latest
  generation. Before, a publish that committed but lost its acknowledgement
  was taken for a history regression when tasks applied it, which forced a
  quarantine and a start-over.

## [0.7.0] - 2026-12-17

### Added

- **Hot-range replication (asymmetric key redundancy).** For a job with
  `max_replicas > min_replicas`, weighted-move gives a range that no single
  task can hold (its load per replica above `replicate_above` × the largest
  task's fair load: typically one hot key) more replicas: a replicate step
  raises it to the count that makes it not hot, up to `max_replicas`, on every
  load-driven round, and phase 4 then sheds the new replicas' tasks of their
  other ranges. A cooling step removes them once its load per replica after a
  removal would be at most `unreplicate_below` × that load. Defaults 1.0 and
  0.5: a 2× hysteresis band, so replica counts do not flap. Replica additions
  and removals are budgeted from `move_churn` (cooling first); neither step
  runs on membership-only rounds or without measured load (fail static); with
  sample counts a replica is added on the lower end of the range's measured
  load and removed on the upper end. `AssignmentStats.reason` counts the
  replicas added and removed. Design: `docs/design/hot-range-replication.md`.
- Published assignments carry the job's `min_replicas` (`Assignment.min_replicas`,
  field 12; adapter `RoutingTable.min_replicas`, field 7). A range with more
  routable replicas than that is **load-replicated** (`routing.LoadReplicated`),
  and routers pick among its replicas with a **hot picker**, uniform random by
  default: Go `routing.Config.HotPicker` (and `Route.LoadReplicated`; a nil
  `HotPicker` follows `Picker`, so the default Router spreads and a Router
  configured with `Picker: Rendezvous` keeps affinity unless it also sets
  `HotPicker: routing.UniformRandom`),
  extproc per-job `hot_picker: random | rendezvous`, adapter `--hot-picker`
  (`RANGER_ADAPTER_HOT_PICKER`, reported as `GetStatus.hot_picker`, field 10),
  Python `LocalRouter(hot_picker=...)`. The Go/Python conformance vectors carry
  `min_replicas` and the expected `load_replicated` of every case.
- `ranger sim`: `replicated` and `peak_replicas` columns (and per-round
  `replicated_ranges`, `extra_replicas`, `max_range_replicas` in `--trace`),
  the `hotkey-cooling` scenario (30% of load on one key until round 30), the
  `hotkey-30` and `hotkey-cooling` scenarios with eight replicas, and
  `--cool-at` for a custom hot key that cools. `sim.CoolingHotKey`,
  `sim.CountReplicas`, `Trace.PeakReplicas`, `Result.FinalReplicas` and
  `Result.PeakReplicas` in the Go API.
- **Measured imbalance.** The leader measures, on every load-driven round,
  max/mean of the load each task reported serving (over its capacity): the
  gauge `ranger_measured_imbalance{job}` and `AssignmentStats.measured_imbalance`
  (field 8, returned by `GetJobStatus`). Where `imbalance` is the balancer's
  projection, which assumes a replicated range's load splits equally, this is
  what tasks actually got: persistently above it means routers are not
  spreading replicated ranges (an older router, `hot_picker: rendezvous`, a
  custom picker). Load sources attribute load to tasks through the new
  `keyspace.RangeLoad.Task`; the `rangelet` and `prometheus` sources do, the
  `router` source cannot (the measure is then absent).
- `ranger_extproc_hot_routes{job}` and `ranger_adapter_hot_routes` count the
  requests and keys routed by the hot picker; `ranger extproc` (per job) and
  `ranger adapter` log their effective `picker` and `hot_picker` at startup.

### Changed

- weighted-move adds a replica only to a hot range and removes replicas
  from cooled ones. Before, with `max_replicas > 1`, phase 4 replicated
  whichever range halving was convenient for and never removed a replica
  from a range that cooled (a moving hot spot left 2,203 ranges replicated in
  the simulator; now 0). Jobs with `max_replicas = 1` are unaffected; set
  `replicate_above: 0` and `unreplicate_below: 0` for the old behavior.
- With no hot picker configured, `ranger extproc`, `ranger adapter` and the
  Python `LocalRouter` now spread a load-replicated range's requests over its
  replicas instead of keeping each key on one by rendezvous hashing. Ranges at
  `min_replicas`, and assignments from an older control plane
  (`min_replicas` 0), route exactly as before. Set `hot_picker: rendezvous`
  (or keep `max_replicas = 1`) where key affinity matters more than spreading,
  e.g. an LLM session's KV cache.
- The Python `RoutingTable.route(slice_key, picker="rendezvous",
hot_picker="random")` defaults match the adapter's defaults; a caller routing
  for an adapter run with other pickers must pass them (`LocalRouter` does).

### Upgrade notes

- **Jobs already running with `max_replicas > 1`** have replicas the old
  balancer added for convenience. They count as load-replicated, so routers
  spread their requests with `hot_picker: random` until the new balancer's
  cooling step removes them, a few rebalances at `move_churn` per round.
  Where key affinity matters, set `hot_picker: rendezvous` (extproc) or
  `--hot-picker rendezvous` (adapter) before upgrading. Lowering a job's
  `min_replicas` with `max_replicas` unchanged has the same transient.

## [0.6.0] - 2026-12-16

### Added

- **Ranger from any language: `ranger adapter`.** A local process beside an
  application (a sidecar container, or a daemon on the same host) runs the Go
  Router and/or Rangelet and serves them over a local gRPC API,
  `ranger.adapter.v1` (`proto/ranger/adapter/v1`, generated Go in the `gen`
  module). Any language uses stubs generated from the proto; no per-language
  SDK. `--mode router` serves `RouterService`: `Route`, `RouteBatch`,
  `WatchAssignment` (the routing table as a stream, for routing in process),
  `RecordLoad` (the `router` load source, with `--report-load` and a `proxy`
  key) and `GetStatus`. `--mode rangelet` makes the application a task of the
  job and also serves `RangeletService`: `Start`, `Owns`,
  `AcquireHandle`/`CheckHandle`/`ReleaseHandles` (continuity handles held in
  the adapter, bounded by `--max-handles` and `--handle-ttl`),
  `OwnedRanges`, `WatchOwnership`, `RecordLoad` and `Drain`. LEASED jobs are
  supported: lease-aware ownership, `AcquireHandle{wait}` (`WaitOwns`) and
  fencing tokens. Keys may be raw bytes or text (hashed in the adapter) or
  pre-hashed slice keys; a PREHASHED job, read from the job at startup,
  refuses raw keys. The API is served by connect-go (gRPC, gRPC-Web and
  Connect, so `curl` with JSON works too) on a unix socket whose file
  permissions are the access control (`--socket`, `--socket-mode 0660`);
  `--listen-tcp` adds a loopback-only TCP listener. The socket is created in
  a private directory and moved into place, so a permissive umask never
  exposes it, and a socket directory others may write without the sticky
  bit is refused unless `--allow-shared-socket-dir` (a Kubernetes
  `emptyDir`). The loopback TCP listener refuses a `Host` that is not a
  loopback name or address (DNS rebinding). SIGTERM drains (ranges
  move away while the app keeps serving), lingers and deregisters, sharing
  the sequence with `ranger sidecar`. `/healthz`, `/readyz` and `/metrics`
  (`ranger_adapter_*`) on `--admin-addr`. See `docs/adapter.md` and
  `docs/design/adapter.md`.
- **A thin Python client, `clients/python` (`ranger-adapter`, import
  `ranger_adapter`).** Generated stubs plus `RouterClient`, `LocalRouter`
  (routes in process from the streamed table, failing static) and
  `RangeletClient` (ownership calls raise when the adapter is unreachable,
  never answer "owned"; handles as context managers; buffered load). Depends
  only on `grpcio` and `protobuf` (`[fast]` adds `xxhash`). Not on PyPI yet.
  Tested in CI (`python-client.yml`), including conformance vectors
  generated from the Go adapter.
- **`examples/python-kvcache`**: a Python cache server and client on the
  adapter, with a docker compose stack; **`e2e/adapter`**: three Python
  backends behind adapters and a Python client against a real control plane.
- **`rangelet.OnChangeAt`**: `OnChange` with the generation each ownership
  change was computed against (reading `Generation` in an `OnChange`
  callback may already see a newer assignment).
- **`routing.Rendezvous` and `routing.RendezvousScore`**: the rendezvous
  picker `ranger extproc` used, now public and specified with test vectors so
  routers in other languages choose the same replica, and
  `routing.RoutableReplicas`, the Router's per-range replica filter.
- **Istio integration: key-affinity routing for an app in an Istio mesh, with
  no code in the app and no Ranger container in its pods.** Mesh clients (in
  sidecar mode) and Istio gateways call `ranger extproc` from inside their own
  Envoy proxies, which send each request to the pod that owns its key; the
  pods behind the app's ClusterIP Service are the job's members
  (`membership_source: kubernetes`). The Helm chart renders it: `istio.enabled`
  and `istio.targets` (a Service, its port, the client namespaces and the
  gateways' selectors, virtual host names and `principals`) produce, per target,
  an `EnvoyFilter` (`networking.istio.io/v1alpha3`) with three patches (a
  disabled ext_proc filter, enabled on the target's virtual host only, and an
  OverrideHost load-balancing policy that replaces the Service's cluster policy
  list, `istio.clusterPatchOperation`), plus an `AuthorizationPolicy` that admits
  workloads in the clients' namespaces and the gateways' principals to extproc.
  With `istio.extprocSidecar` (default) the extproc pods get an Istio sidecar, so
  the ext_proc stream is mesh mTLS instead of `extproc.tls` (which is refused with
  any target), and a `PeerAuthentication` makes port 9002 mTLS-only;
  `istio.failOpen` and `istio.messageTimeout` set the proxies' failure behavior.
  A pod's app container shares its sidecar's identity, so the policy admits
  workloads, not just proxies: routes are bound to their callers
  (`allowed_callers` in the route table, `--caller-identity`; the chart derives it
  from the targets' clients and reads the identity from extproc's own sidecar,
  configured with `SANITIZE_SET`), and extproc accepts one `request_headers` per
  stream (protocol hygiene), and a direct caller can never steer a request;
  `allowed_callers` is what controls who may add load to a route. A wildcard gateway virtual host (`*:80`) is refused
  unless the route has a `match.authority`. Gateway API `InferencePool` gateways
  use `ranger extproc` as their `endpointPickerRef` with no Ranger-specific Istio
  configuration. **Tested only on Istio 1.32.1.** Nothing before 1.27 can work
  (Envoy 1.35's OverrideHost); the default cluster patch needs Istio 1.32
  (`MERGE_AND_REPLACE_LIST`; `istio.clusterPatchOperation: MERGE` for older,
  untested releases); the `InferencePool` path needs 1.32.1 or later and
  `ENABLE_GATEWAY_API_INFERENCE_EXTENSION`. Ambient waypoints and headless target
  Services are not supported. A `DestinationRule` with `consistentHash` or
  locality weights on a target makes Envoy reject its cluster, and proxies that
  start afterwards then fail requests to it with 503 (`NC`); the guide says how to
  detect it. See [docs/istio.md](docs/istio.md) and
  [docs/design/istio.md](docs/design/istio.md). Tested end to end on k3d
  (`scripts/test-istio-k3d.sh`).
- **`allowed_callers` and `--caller-identity` for `ranger extproc`.** A route can
  list the namespaces and SPIFFE principals that may use it; any other caller's
  stream ends with `PermissionDenied` (metric reason `forbidden`). The caller
  comes from `--caller-identity` (`RANGER_EXTPROC_CALLER_IDENTITY`):
  `forwarded-client-cert` (behind an Istio sidecar of extproc's own that sanitizes
  the header) or `tls-client-cert` (the URI SAN of a client certificate verified
  with `--tls-client-ca`, for plain Envoy); the default `none` makes a route
  table with `allowed_callers` fail at startup. `namespaces` matches the
  namespace of the SPIFFE ID in any trust domain, as Istio's `source.namespaces`
  does (list `principals` to pin it); a `tls-client-cert` certificate with more
  than one URI SAN identifies no one. `forwarded-client-cert` trusts the header
  only on a connection from a loopback address (Istio's `REDIRECT` interception
  connects from `127.0.0.6`), so an extproc without its sidecar cannot be spoofed:
  other callers have no identity and are refused on routes with `allowed_callers`,
  counted in the new `ranger_extproc_caller_identity_refused{reason}` metric
  (`no_header`, `invalid_header`, `non_loopback_peer`, `invalid_certificate`) and
  logged once per reason. In that mode readiness also waits for the sidecar's
  `127.0.0.1:15021/healthz/ready`, so a pod whose sidecar was never injected
  stays unready and the proxies fail open; `TPROXY` interception is not
  supported with it, and `--tls-cert` with it is refused at startup. The chart
  derives no `allowed_callers` for an `InferencePool` route or a root-namespace
  target: set them by hand.
- **Helm: `extproc.namespace` and `extproc.podLabels`.** `ranger extproc` can
  run in a namespace other than the release's (an `InferencePool`'s
  `endpointPickerRef` names a Service in the pool's own namespace); its Secrets
  must exist there, and it reaches the server by its namespace-qualified name.
  The extproc objects carry no `namespace:` unless it is set, so
  `helm template | kubectl apply -n <ns>` still works. `podLabels` adds labels to
  the extproc pods.

### Changed

- **Breaking: `ranger extproc` applies a route's `match` also when Envoy names
  the route.** Before, `match` was consulted only when Envoy sent no `x-ranger-route`; a named
  route ignored its own `match`. Now a request that a named route's `match` does
  not hold for is passed through (reason `no_route`), records no load and names no
  destination. This lets a route enabled on a shared Envoy virtual host, such as a
  gateway's wildcard host, serve only its own authority. A route table that relied
  on a named route ignoring its `match` must remove the `match` or make it hold.
  extproc logs a startup warning naming the routes that carry a `match`.
- **`ranger extproc` accepts one `request_headers` message per ext_proc stream**,
  as Envoy sends; a second ends the stream with `InvalidArgument`. This is
  protocol hygiene, not a load limit: `allowed_callers` controls who may add load.
- `ranger sidecar` and `ranger adapter` share the drain sequence
  (`internal/drain`) and the job read (`internal/jobinfo`); the sidecar's
  behavior is unchanged.

### Fixed

- **`ranger extproc` answered `FULL_DUPLEX_STREAMED` body chunks with an empty
  response, so Envoy and Istio `InferencePool` gateways returned HTTP 500 for
  every request.** In that mode Envoy forwards only the body chunks the
  processor sends back and treats an empty response as a spurious message,
  whatever `failure_mode_allow` says. extproc now reads the body modes from the
  stream's `protocol_config` and streams each chunk back unchanged, with its
  `end_of_stream`, without buffering; other processing modes are unchanged.

## [0.5.0] - 2026-12-15

### Added

- **Kubernetes operator: `ranger operator` and the `RangerJob` custom
  resource (`ranger.reliantlabs.io/v1alpha1`).** A platform team declares a
  job next to the app, in its Helm chart or GitOps repository, and gets its
  credentials as Secrets: no `ranger` CLI, no hand-copied keys. The spec
  mirrors `JobSpec` (Kubernetes conventions: camelCase, durations as strings);
  the Ranger job is the resource's namespace and name by default, and a
  `kubernetes` membership source always watches a Service in the resource's
  own namespace. `credentials` lists `{role: dataplane|routing|proxy,
secretName}`: the operator mints a key scoped to the job for each and writes
  `RANGER_API_KEY`, `RANGER_URL`, `RANGER_NAMESPACE` and `RANGER_JOB` to the
  Secret, so a container takes it with `envFrom`. A deleted Secret or a key
  revoked outside is re-minted; bumping the `ranger.reliantlabs.io/rotate`
  annotation rotates every key (`credentialRotationGrace` keeps the old one
  valid for a restart window). The resource is the source of truth: a change
  made to the job through the API is reverted at the next resync (default
  30s) with a `DriftReverted` event. Fields Ranger fixes at creation
  (`consistency`, `leaseDuration`, `hash`) and the job identity are immutable
  (CEL validation). Jobs it creates are labelled with the resource's UID; an
  existing job is adopted only with the `ranger.reliantlabs.io/adopt: "true"`
  annotation and a Ranger admin's `ranger job allow-adoption`, and one
  owned by another resource is never touched. Deleting the
  resource deletes the job (`deletionPolicy: Delete`, the default) or releases
  it (`Retain`), and revokes its keys either way. Status reports `Ready` and
  `Synced` conditions, the job id, its generation, live tasks and imbalance.
  Each operator is an instance (`--instance`; Helm `operator.instance`,
  default the release name): a `RangerJob` names one in
  `spec.operatorInstance` or is claimed by the first, so two operators never
  fight. An operator policy (`operator.policy.*`) bounds what a `RangerJob`
  may ask for: load sources (`prometheus` off by default), replicas, and
  minimum rebalance interval and task TTL.
  The operator calls the public API with an admin key (never the database),
  elects a leader with a Lease, and is built on client-go's dynamic client
  without controller-runtime. See [docs/kubernetes.md](docs/kubernetes.md#the-operator-rangerjob)
  and the [design](docs/design/operator.md).
  - Helm: `operator.enabled` deploys it with namespace-scoped RBAC
    (`operator.namespaces`, or `operator.clusterWide`); the CRD ships in
    `charts/ranger/crds/`, which Helm installs but **never upgrades**: after a
    chart upgrade that changes it, run
    `kubectl apply --server-side -f charts/ranger/crds/`.
- **`APIKeysService`** (`CreateAPIKey`, `ListAPIKeys`, `RevokeAPIKey`): mint,
  list and revoke `dataplane`, `routing` and `proxy` keys over the API, admin
  only. The `admin` role is refused: admin keys are still minted only with
  `ranger apikey create`, which needs database access. Keys record who minted
  them (`created_by`; `ranger apikey list` shows it in a new `CREATED BY`
  column). `ListAPIKeys` filters by name prefix and is paginated
  (`page_size`, `page_token`). `CreateAPIKey` scopes a key by job name or by
  `job_id`; `RevokeAPIKey` can revoke at a future time (`at`).
- **`Job.labels`**: key/value metadata on jobs (Kubernetes label syntax, at
  most 32), written by `CreateJob` and by `UpdateJob` with the update-mask
  path `labels` (a nested path such as `labels.team` is refused; a full
  replace without a mask keeps them). Keys follow Kubernetes' qualified-name
  rules exactly. `GetJobStatus` returns them to admins only. `UpdateJob` and
  `DeleteJob` take `expected_labels`, a precondition checked in the same
  transaction as the write.
- **`ranger job allow-adoption <namespace>/<name> --rangerjob-uid <uid>`**:
  lets one `RangerJob` adopt an existing job (both the resource's annotation
  and this label are required). Migration `20261215000000_ranger_operator` adds
  `jobs.labels` and `api_keys.created_by`.

## [0.4.0] - 2026-12-02

### Added

- **Kubernetes membership source (`membership_source: "kubernetes"`).** A job
  can take its tasks from the EndpointSlices of a Service instead of from
  heartbeats (`membership_source_params`: `namespace`, `service`, optional
  `port` name, `address_type` and `managed_by`). Each pod endpoint is a task (id = pod name,
  incarnation = pod UID, address = endpoint `IP:port`, zone from the
  endpoint, capacity 1): ready is ACTIVE, terminating but still serving is
  DRAINING, so a deleted, evicted or scaled-down pod's ranges move within
  about a second instead of after `task_ttl`. No Rangelet or `ranger sidecar`
  is needed: with `ranger extproc` and the `router` load source an unmodified
  Deployment behind a Service is routed by key as is. The job's leader
  watches the Service and mirrors the members into `tasks`, fenced on its job
  lease, so `GetJobStatus` shows them. It fails static: no balancing before
  the first sync, the cache kept through watch errors (and balancing paused
  once the watch has been failing and silent for `task_ttl`), an emptied Service
  leaves the assignment standing, and when more than half of the members leave
  without draining within one `task_ttl` they are held for one `task_ttl`. Heartbeats on such
  a job record only load reports and applied generations; `Deregister` is a
  no-op. `consistency: LEASED` with it is refused (InvalidArgument). No wire
  change: `JobSpec.membership_source` (8) and `membership_source_params` (9)
  already existed; a `heartbeat` spec that carries `membership_source_params`
  (which were ignored) is now refused when written. See [concepts](docs/concepts.md#membership-sources),
  [docs/kubernetes.md](docs/kubernetes.md#kubernetes-membership),
  [docs/envoy.md](docs/envoy.md#on-kubernetes-no-sidecar) and the
  [design](docs/design/kubernetes-membership.md).
  - Server config: `ranger.kubernetes_namespaces`
    (`RANGER_KUBERNETES_NAMESPACES`, `--ranger-kubernetes-namespaces`), the
    comma-separated namespaces jobs may watch, `*` for any; empty disables
    the source, and specs naming it are refused. `ranger.kubeconfig`
    (`RANGER_KUBECONFIG`, `--ranger-kubeconfig`) for development; in-cluster
    configuration otherwise. The server's ServiceAccount needs only `list`
    and `watch` on `discovery.k8s.io` `endpointslices`.
  - Helm: `kubernetesMembership.enabled` creates a ServiceAccount for the
    server (whose token is mounted only then) and a Role and RoleBinding in
    each of `kubernetesMembership.namespaces` (default: the release
    namespace), or, with `kubernetesMembership.clusterWide`, a ClusterRole
    and ClusterRoleBinding and the allowlist `*`.
  - Metrics: `ranger_membership_source_errors{source}`,
    `ranger_membership_source_last_sync_age{job}`,
    `ranger_membership_guard_holds`.
  - Adds client-go to the server binary: +8.1 MB (+17%) built with the
    release flags, through a REST client that registers only
    `discovery/v1`; client-go's typed clients would have cost three times
    as much (+33.7 MB against +11.4 MB, unstripped). The
    public SDK packages (`pkg/...`) do not import it, which a test enforces.

### Fixed

- **Secret settings are environment-only, and say so.** `DATABASE_URL`,
  `JWT_SECRET` and `JWT_JWKS_SNAPSHOT` no longer declare command-line flags
  (`--database-url`, `--jwt-secret`, `--jwt-jwks-snapshot`). No command ever
  registered them, because a secret on a command line leaks through `ps` and
  shell history, so nothing that worked changes; `ranger db migrate` no longer
  mentions `--database-url` in its error. Set them through the environment
  (the Helm chart already does).

## [0.3.0] - 2026-12-01

The first public release. It drops server plumbing and configuration Ranger
never used; the Go SDK (`pkg/keyspace`, `pkg/balancer`, `pkg/lease`,
`pkg/routing`, `pkg/rangelet`, `pkg/rangerclient`) and the wire protocol are
unchanged from 0.2.0.

### Changed

- **The generated config and middleware packages moved to `internal/`**:
  `github.com/reliant-labs/ranger/pkg/config` is now `internal/config` and
  `pkg/middleware` is now `internal/middleware`. They were forge's generated
  server plumbing (the typed config loader, the auth interceptor and procedure
  tables), never meant as public API, and other modules can no longer import
  them. The public library (`pkg/keyspace`, `pkg/balancer`, `pkg/lease`,
  `pkg/routing`, `pkg/rangelet`, `pkg/rangerclient`) never depended on them
  and is unchanged.
- Built with forge v1.21.0 (was v1.18.1).

### Removed

Forge scaffolding Ranger never used. Ranger is backend-only (API keys and
admin JWTs) and is deployed with its Helm chart.

- **Browser sign-in.** The login broker (`/auth/*` routes), the server-side
  session store and its cleanup loop. The server no longer reads a session
  cookie as a credential: only the `Authorization` and `X-API-Key` headers.
  JWT validation no longer looks up a token's email at the issuer's userinfo
  endpoint (nothing read it).
- **Config and flags** of `ranger server` that only sign-in used:
  `--cors-origins`, `--cors-allow-credentials`, `--cors-allow-headers`,
  `--cors-expose-headers`, `--oidc-client-id`, `--oidc-redirect-uri`,
  `--oidc-scopes`, `--idp-login-uri`, `--idp-base`, `--idp-host`,
  `--idp-broker-token-file`, `--trusted-proxy-hops`, `--auth-self-signup`,
  `--handoff-redirects`, and the env-only `IDP_BROKER_TOKEN` and
  `IDP_LOGIN_POLICY`. Their field numbers are reserved. Ranger sends no CORS
  headers in any environment (it has no browser clients), including
  `ENVIRONMENT=development`, which used to reflect any origin. Remove these
  settings from your deployment: an unknown environment variable is ignored,
  an unknown flag is an error.
- **`auth_sessions` and `auth_handoffs` tables**, dropped by migration
  `20261201000000_drop_auth_sessions`. They were always empty.
- **Forge's hosted `staging` and `prod` environments** (`deploy/kcl/staging`,
  `deploy/kcl/prod`, `deploy/kcl/base`), the manual Reliant hosting workflow
  (`release.yml` and its `forge-deploy` action) and the PGO refresh workflow
  that read hosted prod's profiles. `dev` is the only forge environment;
  `build-images.yml` still publishes the image.
- The dev IdP configuration (`idp-steps.yaml`) and the `minio` and `mailpit`
  services in `docker-compose.yml`.
- The k6 healthz smoke test and stub healthz benchmark (`benchmarks/`), an
  empty contract test, `pkg/app/CONVENTIONS.md`, and the Taskfile's frontend
  lanes.

## [0.2.0] - 2026-11-30

The first public release. v0.1 (the Slicer-style balancer, fail-static Router
and Rangelet, heartbeat membership, Postgres store, API-key auth, Helm chart)
shipped as a private preview; this release adds the following.

### Added

- **LEASED consistency (`CONSISTENCY_MODE_LEASED`).** At most `max_replicas`
  tasks serve a key at any instant, via per-task leases granted by heartbeats
  and two-phase moves (`ACTIVE`/`PENDING`/`REVOKING` replica states). See
  [concepts](docs/concepts.md#consistency-mode) and
  [design](docs/design/leased-consistency.md).
  - Wire: `JobSpec.lease_duration` (14; default ⅔ of `task_ttl`, at least twice
    the heartbeat interval, at most `task_ttl` − 500ms; LEASED only), fixed at
    creation along with `consistency`. `HeartbeatRequest.lease_aware` (12) and
    `HeartbeatResponse.lease` (5, `Lease{valid_for, min_generation, job_id}`).
    LEASED assignments always carry `RangeTable.replica_states` and encode
    active replicas as the new `REPLICA_STATE_LEASED_ACTIVE` (4) and a random
    `Assignment.publish_id` (11), which tasks echo in
    `HeartbeatRequest.applied_publish_id` (13): a lease is granted only for
    the stored assignment of the reported generation. EVENTUAL is
    unchanged on the wire except that assignments now carry incarnation
    digests (below).
  - Control plane: `handoff` publish reason; leader quarantine of one lease
    after taking a LEASED job, and until a deleted LEASED job of the same name
    has lost its leases (`job_tombstones`); only in-flight ranges are pinned
    during a handoff; crash-looping tasks are ineligible while flapping.
    Migrations `20261130000000`–`20261130000004` add `assignments.publish_id`, `tasks.lease_fence`,
    `fence_heartbeat_at`, `predecessor_heartbeat_at`, `active_incarnation`,
    the `job_tombstones` table and triggers (tombstones on LEASED job
    deletion; a guard refusing non-lease-aware deletes of LEASED task rows).
    Upgrade every control-plane replica before creating LEASED jobs.
  - Go SDK: `Rangelet.WaitOwns`/`WaitOwnsString`/`WaitOwnsKey`, `Handle.Token`,
    `LeaseExpiry`, `LeaseRenewalFailures`, `Leased`, `Owner.State`;
    `routing.Replica.State`; `rangertest.WithLeases`, `SetLeaseFence`,
    `WithholdLeases`, `Leased`, `RepState`; public `pkg/lease`.
  - Metrics: `ranger_handoffs_in_flight`, `ranger_handoff_duration`
    (`released_by`), `ranger_lease_publish_stale`.
- `ranger extproc`: an Envoy external processor (envoy.service.ext_proc.v3)
  that routes each request to the task owning its key — route selection by
  Envoy (`x-ranger-route`) or matching, key extraction from headers, gRPC
  metadata, path regex/segment and query, rendezvous replica choice,
  fail-static routing and address resolution, fallback/reject policies, and
  the Gateway API Inference Extension endpoint-picker protocol v1.0.0
  (`x-gateway-destination-endpoint` + `envoy.lb` metadata, subset hints).
  Metrics `ranger_extproc_requests`, `ranger_extproc_decision_duration`,
  `ranger_extproc_streams`. ([docs/envoy.md](docs/envoy.md))
- `ranger extproc` with LEASED jobs: the rendezvous picker is replica-state
  aware (never a REVOKING replica while another exists; ACTIVE before PENDING;
  hashing within the preferred class so affinity holds), and the endpoint list
  names ACTIVE, then PENDING replicas, never REVOKING. A LEASED job may use the
  `router` load source; in-flight ranges stay pinned during handoffs.
- `LoadService.ReportLoad`, the `proxy` API key role, table
  `router_load_reports` (`ranger.max_load_reporters`) and the `router` load
  source: load measured by routers and proxies, summed across reporters.
  Both `router_load_reports` and `task_load_reports` keep only the newest
  `min(ceil(load_report_max_age / 1s), 600)` windows (300 by default) per
  reporter incarnation and per task respectively, so a reporter sending
  non-overlapping windows cannot grow either table for the whole retention.
- `routing.Config.ReportLoad` and `Router.RecordLoad`/`RecordLoadString`/
  `RecordLoadKey`/`FlushLoad`: any Go Router can feed the `router` load source.
- `ranger sidecar`: a heartbeat-only Rangelet for an unmodified app, with
  readiness gating (`--app-ready-url`) and drain-on-SIGTERM.
  It refuses LEASED jobs: before registering it reads the job's consistency
  (`JobsService.GetJobStatus`) and exits non-zero with `ErrLeasedJob`, since an
  unmodified app cannot check `Owns` and would hold leases it ignores; an
  unreadable job is retried with backoff and never registered blind, and a
  sidecar whose job turns LEASED later deregisters and exits without draining.
  Envoy-only deployments (`ranger extproc` + `ranger sidecar`) get EVENTUAL
  affinity; `ranger extproc` still routes LEASED jobs whose backends embed the
  Rangelet.
- Helm: `extproc.enabled` deploys `ranger extproc`; `deploy/kcl` declares the
  `extproc` workload.
- `examples/envoy`: Envoy v1.40.2, extproc, three unmodified backends with
  sidecars and a load generator in docker compose; `e2e/envoy` runs the same
  against a real Envoy container.

### Changed

- In a LEASED job `Owns`/`Handle` are true only for an `ACTIVE` replica of the
  task's own incarnation under a covering lease, `Handle.Continuous` is false
  across a lease lapse, `OnChange` follows `ACTIVE` plus lease, and `Close`
  drops the lease before `Deregister`. A LEASED Rangelet stops serving when it
  cannot renew (servers are not fail static in this mode; routers are). LEASED
  jobs need v0.2 SDKs for Routers and Rangelets: their assignments use the new
  `REPLICA_STATE_LEASED_ACTIVE`, which v0.1 readers refuse.
- The Router routes to a range's `ACTIVE` replicas, or its `PENDING` ones when
  none is `ACTIVE`, and never to `REVOKING`, in LEASED jobs only.
- Assignments carry `keyspace.IncarnationDigest` of each task's incarnation
  instead of the incarnation, so no reader of an assignment can `Deregister` a
  task. EVENTUAL jobs see every task's `Since` reset once on upgrade.
- A `Watcher` never re-adopts a job id it has left, nor an older one.
- Task garbage collection judges age by the database's clock, under the job
  lease.
- `Rangelet.Flush` (and the Router's `FlushLoad`) wait out a load window
  shorter than the server's 100ms floor so everything recorded before the call
  is reported. The Rangelet waits before taking its heartbeat slot, so a
  LEASED task's immediate acknowledgement heartbeat never queues behind a
  Flush; `Drain` does not wait at all (DRAINING starts a handoff), and a window
  too short to report is kept for the next heartbeat.

### Fixed

- `ranger sidecar`: a shutdown before the first assignment arrived no longer
  lingers as though every range had moved away.

[Unreleased]: https://github.com/reliant-labs/ranger/compare/v0.9.0...HEAD
[0.9.0]: https://github.com/reliant-labs/ranger/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/reliant-labs/ranger/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/reliant-labs/ranger/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/reliant-labs/ranger/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/reliant-labs/ranger/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/reliant-labs/ranger/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/reliant-labs/ranger/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/reliant-labs/ranger/releases/tag/v0.2.0
