# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

[Unreleased]: https://github.com/reliant-labs/ranger/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/reliant-labs/ranger/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/reliant-labs/ranger/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/reliant-labs/ranger/releases/tag/v0.2.0
