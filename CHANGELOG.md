# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

### Changed

- `ranger sidecar` and `ranger adapter` share the drain sequence
  (`internal/drain`) and the job read (`internal/jobinfo`); the sidecar's
  behavior is unchanged.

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

[Unreleased]: https://github.com/reliant-labs/ranger/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/reliant-labs/ranger/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/reliant-labs/ranger/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/reliant-labs/ranger/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/reliant-labs/ranger/releases/tag/v0.2.0
