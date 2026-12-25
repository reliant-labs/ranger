# Security Policy

Thanks for taking the time to help keep ranger secure. This document
describes how to report vulnerabilities and what you can expect in
return.

## Supported versions

We patch security issues in the following releases:

| Version       | Supported          |
| ------------- | ------------------ |
| `main`        | :white_check_mark: |
| latest tagged | :white_check_mark: |
| older         | :x:                |

If you need a fix backported to an older release, include that in the
report and we'll discuss feasibility.

## Reporting a vulnerability

**Do not open a public GitHub issue for suspected vulnerabilities.**
Instead, email us privately:

- **Contact:** [security@reliantlabs.io](mailto:security@reliantlabs.io)

Please include:

1. A description of the issue and the affected component.
2. A minimal reproduction (command, proto, or request payload).
3. Your assessment of impact (confidentiality / integrity / availability).
4. Any mitigations or workarounds you've identified.

## What to expect

- **Acknowledgement** within 3 business days of the initial report.
- **Triage** (severity + affected versions) within 10 business days.
- **Fix or mitigation** within 90 days of acknowledgement, per the
  industry-standard coordinated-disclosure window. We may request a
  brief extension for complex issues; if so we'll communicate a new
  target date.
- **Public disclosure** after a fix ships, with credit to the reporter
  unless you ask to remain anonymous.

## Trust boundary

Every Ranger RPC requires a credential: an API key (`ranger apikey create`)
or an admin token (a JWT with the `admin` role from the issuer the server is
configured with: `jwt_issuer` / `jwt_jwks_url`, or a `jwt_secret`). Keys are
**bearer tokens**: anyone who holds one is that key. **Serve Ranger over TLS**
(terminate it at the server or a proxy you trust) and keep keys out of logs,
images and version control.

A credential is only ever read from the `Authorization` or `X-API-Key`
header. Ranger has no browser sign-in: it sets no cookies, never reads one as a
credential, and sends no CORS headers, so a browser refuses cross-origin calls
to it.

### Roles

| Role        | May call                                                                                                                                                                                                                                               | Scope                           |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------- |
| `admin`     | everything: job CRUD (`CreateJob`, `UpdateJob`, `DeleteJob`, `GetJob`, `ListJobs`), `RequestRebalance`, minting, listing and revoking `dataplane`, `routing` and `proxy` keys (`APIKeysService`), and every call below, with task incarnations visible | every job                       |
| `dataplane` | `Heartbeat` and `Deregister` (act as a task of the job), plus the read calls below                                                                                                                                                                     | one job (`--job`), or every job |
| `routing`   | read-only: `GetAssignment`, `WatchAssignment`, `ListGenerations`, `GetJobStatus`                                                                                                                                                                       | one job (`--job`), or every job |
| `proxy`     | the `routing` calls plus `ReportLoad` (the load a router sent, for jobs on the `router` load source); never `Heartbeat` or `Deregister`                                                                                                                | one job (`--job`), or every job |

Give each process the least role it needs: a client that only routes keys
(a router) gets a `routing` key, or a `proxy` key when it also reports the load
it routes (`ranger extproc`, `routing.Config.ReportLoad`); a server process that joins a job gets a
`dataplane` key scoped to that job; `admin` keys belong to operators and
automation that manage jobs.

**Admin keys are never minted through the API.** `APIKeysService`
(`CreateAPIKey`, `ListAPIKeys`, `RevokeAPIKey`) lets an admin mint
`dataplane`, `routing` and `proxy` keys over the API and refuses the `admin`
role, so an admin credential cannot create another: revoking a leaked admin
key (`ranger apikey revoke`) ends its holder's admin access. There are two
ways to make one: `ranger apikey create --role admin`, which needs
`DATABASE_URL`, and the server's bootstrap admin key below. Every key records
who minted it (`created_by`: `cli`, `bootstrap`, or
`apikey:<name>/<prefix>` / `jwt:<subject>` for the API), shown by `ranger
apikey list` and `ListAPIKeys`, so after a credential leaks everything it
minted can be found and revoked.

### The bootstrap admin key

With `RANGER_BOOTSTRAP_ADMIN_KEY` set (the chart's `bootstrapAdminKey`), the
server registers that key as an admin key when it starts.

- **Whoever can write that variable, or the Secret it comes from, becomes a
  Ranger admin at the next server restart**, without ever reading
  `DATABASE_URL`. Restrict writes to that Secret, and to the server's
  Deployment, as you would the database credential. Whoever can read it is an
  admin already.
- **The server only adds.** It never changes a stored key, so a restart does
  not un-revoke one, and it refuses to start on a key stored with another role.
- **Removing the setting or the Secret revokes nothing.** To rotate: put a new
  key in the Secret, restart the server (and the operator, if it reads the same
  Secret), then `ranger apikey revoke` the old prefix.
- The key must come from `ranger apikey generate`. Malformed, repeated and
  sequential values are refused; that catches typing mistakes, not every weak
  value.
- Only the lookup prefix is ever logged.

### What a key cannot protect against

- **A `proxy` key may skew the load of its jobs.** It reports per-range load
  that the `router` load source sums into what the balancer sees, so a
  compromised router can make ranges look hot or cold. Reports are bounded
  (finite, non-negative loads, a capped number of ranges, at most
  `ranger.max_load_reporters` reporter incarnations per job) and a `proxy`
  key cannot change membership or touch other jobs; a router is in the data
  path anyway, where it can misroute traffic directly.

- **A `dataplane` key may register, impersonate or evict any task of the jobs
  it is scoped to.** `Heartbeat` and `Deregister` identify a task by
  `(task_id, incarnation)` and nothing else, so a holder can heartbeat as
  another task (pointing clients at its own address), or deregister a task
  and have its ranges reassigned at once. Treat every process holding a
  job's `dataplane` key as trusted by every other task of that job. A
  `routing` key can do neither. Since v0.2 no non-admin reader learns another
  task's incarnation, the value `Deregister` needs: `GetJobStatus` hides
  incarnations from everyone but admins, and assignments (`WatchAssignment`,
  `GetAssignment`) carry only a digest of each (a truncated SHA-256 of job,
  task id and incarnation, which a task compares with the digest of its own).
  In v0.1 assignments carried the real incarnation, so any reader of a job's
  assignment could deregister its tasks. **Durable per-incarnation task credentials
  (a secret issued at registration and required on later calls) are
  deferred**; until then, scope data-plane keys to one job each and revoke
  one the moment its holder is suspect.
- **Ordering of incarnations uses the task's own clock.** A restarted task
  supersedes the previous incarnation of its `task_id` only if its
  `started_at` is later (or the old one has been silent for the job's
  `task_ttl`); a `started_at` more than five minutes ahead of the server is
  refused. A key holder can still claim any task id it likes.
- **A scoped key outlives its deleted job.** Deleting a job does not revoke
  the keys scoped to it. Such a key authorizes nothing (not even a recreated
  job of the same name, which has a new id) but stays valid until revoked:
  `ranger apikey list` shows it as `<job id> (deleted)`; revoke it with
  `ranger apikey revoke <prefix>`.
- **Each credential has a watch cap.** Concurrent `WatchAssignment` streams
  are limited per credential, per control-plane replica
  (`ranger.max_watches_per_principal`, default 4096), so one leaking key
  cannot exhaust the server's streams; a refused watch fails with
  `ResourceExhausted` and is counted in `ranger_watches_refused`.
- **The Prometheus load source only queries configured hosts.** A job's
  `load_source: prometheus` may name its own URL, but the host must be the
  server's `prometheus_url` host or one of `prometheus_allowed_hosts`;
  anything else is refused when the job is written. Admins choose load
  sources, so an admin key can still make the server issue queries to the
  allowed hosts.
- **Reports from tasks are validated, not trusted.** Load reports with
  non-finite or negative loads, empty windows or more ranges than the job
  has are refused at the RPC boundary; labels, zone, address and ids are
  length-limited.
- **Keys are looked up by prefix and compared by hash**; `apikey list`
  shows prefix, role, scope, expiry and last use (to within about a minute),
  never the secret. Set `--expires` on keys that do not need to live forever.

### LEASED consistency trust model

A job created with `CONSISTENCY_MODE_LEASED` promises that at most
`max_replicas` tasks serve a key at any instant
([design](docs/design/leased-consistency.md)). That promise holds only while
these hold, and several are about who may call what:

- **The database is the arbiter.** It must never lose a committed write.
  Restoring it to an earlier point while LEASED tasks hold leases can void the
  guarantee for up to `lease_duration`: the restored rows have forgotten fences
  raised after the snapshot, so a task holding a generation inside the restored
  history can be granted a lease covering a range that another task, holding a
  newer generation, still serves under its pre-restore lease. Ranger refuses
  leases to tasks reporting generations above the stored history and, once it
  sees the regression, republishes everything `PENDING` with every fence raised
  and waits out a lease, but it cannot see that first window. **After a
  restore, restart every control-plane replica and keep the control plane
  unreachable to tasks for at least `lease_duration + 500ms` from when it last
  served before the restore, or stop the LEASED jobs' tasks first.** (A replica
  that kept serving a pre-restore assignment cannot break exclusivity — its
  `publish_id` matches nothing stored, so tasks holding it get no lease — but
  it can keep them idle.) Anyone who can write the database can grant
  ownership; protect it as you do the control plane.
- **Clock rates are bounded, offsets are not trusted.** Leases are measured on
  each task's monotonic clock and expiry on the database's clock; a task or
  database whose clock rate is off by more than 1% over a lease (or whose
  database clock jumps) breaks the argument. Task wall clocks are never used.
- **An `admin` key is powerful.** It is the only non-task credential that sees
  task incarnations (`GetJobStatus`), and so can call `Deregister` for a live
  task, which asserts "this task stopped serving" and lets its ranges move at
  once while the task may still be serving. Treat an admin key as you would the
  task's own credential, and keep admin keys out of anything that runs next to
  tasks.
- **A `dataplane` key can impersonate tasks of its job.** A holder can
  heartbeat as another task id under a new incarnation and a later
  `started_at`, superseding the real process. That does not break exclusivity:
  the replacement stays `PENDING` until the superseded process's last lease has
  run out, and the superseded process stops serving at its next heartbeat. It
  is still an availability attack, and the holder is granted ranges in the
  task's place: scope one key per job and treat every holder as trusted. A
  data-plane key cannot `Deregister` a task it does not run, because
  assignments carry incarnation digests, not incarnations.
- **Upgrade every control-plane replica before creating LEASED jobs.** A v0.1
  replica cannot act on a LEASED job (it rejects the spec), and the database
  refuses its `Deregister`/garbage-collection deletes of a LEASED job's task
  rows, but a mixed fleet makes LEASED jobs stall whenever a v0.1 replica leads
  them.
- **Exclusive side effects need fencing tokens.** A lease bounds when a task
  _believes_ it owns a key; it cannot stop a process paused (GC, VM freeze)
  between checking `Handle.Continuous()` and writing from acting after its lease
  ended. Pass `Handle.Token()` to the storage you write and have it reject lower
  tokens ([sdk-go](docs/sdk-go.md#fencing-tokens)). Without it the guarantee is
  about ownership as Ranger sees it, not about your external side effects.
- **A LEASED job fails closed.** If the control plane is unreachable its
  servers stop serving when their leases run out. That is availability traded
  for safety; a denial of service against the control plane (or an admin key
  that deletes the job) therefore also silences the job's servers.

### Envoy integration (`ranger extproc`, `ranger sidecar`)

- **The ext_proc listener authenticates nobody by default.** Anyone who can
  reach port 9002 can open ext_proc streams (and learn which endpoint owns a
  key). Restrict it: the Helm chart's `extproc.networkPolicy` admits only the
  Envoy pods you list, and `--tls-cert`/`--tls-key`/`--tls-client-ca` (Helm
  `extproc.tls`) make it mutual TLS, so only Envoys holding a client
  certificate from your CA can connect. With `--caller-identity tls-client-cert`
  a route's `allowed_callers` then limits which of those Envoys may use it,
  matching the SPIFFE ID in the certificate's URI SAN (a certificate with more
  than one URI SAN identifies no one). Each connection may hold at most
  `--max-concurrent-streams` (default 1024) streams.
- **The admin port serves probes and metrics; pprof is off** unless
  `--admin-pprof` is set, because profiles reveal memory contents and the
  admin port is reachable on the pod IP. Keep it inside the pod network.
- **A client cannot choose its backend.** `ranger extproc` overwrites or
  removes any client-sent `x-gateway-destination-endpoint`, and the
  documented Envoy configuration makes OverrideHost read only the `envoy.lb`
  dynamic metadata, which clients cannot set, and strips the header in the
  route configuration. A client therefore cannot pin a backend even when
  ext_proc is disabled on a route, down or timed out (`failure_mode_allow:
true`). Do not add the header as an OverrideHost source.
- **Router load reports are bounded and only kept where they are read.**
  `ReportLoad` stores reports only for jobs whose `load_source` is `router`;
  for any other job the report is validated and acknowledged but not stored
  (counted as `source="ignored"`). Each reporter incarnation keeps at most
  its newest 300 windows; windows shorter than 100ms and a `window_end` more
  than 5 minutes ahead of the server's clock are refused (the same rules
  apply to task heartbeats: `task_load_reports` also keeps at most its newest
  300 windows per task, sized from `load_report_max_age`).
- **`ranger sidecar` never registers for a LEASED job or one it cannot
  read.** An app behind the sidecar does not check `Owns`, so it cannot
  provide the exclusive ownership a LEASED job promises; the sidecar checks
  the job's consistency with `GetJobStatus` (its `dataplane` key may) and
  exits on LEASED, or at once on a 401/403, so a misconfigured sidecar cannot
  claim ownership it cannot honor.
- **`ranger sidecar`'s `/drain` only answers loopback or the pod's own IP** by default
  (`--drain-allow-remote` opens it, e.g. for a kubelet `httpGet` hook; then
  restrict the port with a NetworkPolicy), since anyone who can call it can
  drain the task.

### The language-neutral adapter (`ranger adapter`)

The adapter ([design](docs/design/adapter.md)) serves Ranger's router and
rangelet to an application beside it over a local gRPC API.

- **The socket's file permissions are the access control.** The API has no
  authentication of its own: whoever can open the unix socket (default
  `/run/ranger/adapter.sock`, mode `0660`) can route, read ownership, record
  load and drain the task — the same trust as a library linked into the app.
  Keep the socket in a directory only the pod's containers mount (an
  `emptyDir`). Nothing else is reachable through it: the adapter exposes no
  job, key or assignment writes.
- **TCP is opt-in and loopback-only.** `--listen-tcp` refuses a non-loopback
  address unless `--listen-tcp-allow-remote` is set; then restrict the port
  with a NetworkPolicy, since any peer could drain the task.
- **The adapter holds the job-scoped key; the app never sees it.** It comes
  from `RANGER_API_KEY` only (no flag). Use a `dataplane` key for
  `--mode rangelet`, a `routing` key for `--mode router`, and a `proxy` key
  only with `--report-load`. A key that cannot read the job stops the
  adapter at startup.
- **Bounded.** Requests are capped at 4 MiB and 10,000 keys or samples;
  handles (`--max-handles`, `--handle-ttl`) and streams (`--max-watchers`)
  are bounded, and a forgotten handle is never reported continuous.
- **LEASED jobs:** the adapter's lease is the application's. An application
  that cannot reach its adapter must treat itself as owning nothing (the
  Python client raises rather than answer "owned"), and side effects that
  must be exclusive need the fencing token, as with the Go SDK.

### Istio integration

The chart's Istio values ([guide](docs/istio.md), [design](docs/design/istio.md))
put `ranger extproc` behind Istio's own proxies. The Envoy section above still
applies; these are the differences.

- **Mesh mTLS replaces extproc's TLS, and the port is mTLS-only.** With
  `istio.extprocSidecar` (default) the extproc pods are injected with a sidecar,
  so every ext_proc stream is Istio mTLS with a SPIFFE identity on both sides.
  Inside the pod, the sidecar forwards the stream to extproc over the pod's
  loopback interface, unencrypted; it never leaves the pod. The chart also
  renders a `PeerAuthentication` that sets `STRICT` on port 9002 (and
  `PERMISSIVE` on the admin port 9003, for scrapers outside the mesh), whether or
  not the `AuthorizationPolicy` is enabled, so a `PERMISSIVE` mesh never leaves
  the port open to plaintext callers. `extproc.tls` stays off: the chart refuses
  it with any target. Without the sidecar (`istio.extprocSidecar: false`) none of
  this is rendered; restrict the port with `extproc.networkPolicy`.
- **The `AuthorizationPolicy` admits workloads, not just proxies.** Port 9002 is
  open to the namespaces of the configured mesh clients, to each gateway's
  `principals` (or its namespace when it lists none) and to
  `istio.authorizationPolicy.namespaces`, or to the sources in
  `istio.authorizationPolicy.from`; a namespace or principal source needs an mTLS
  identity. The admin port 9003 stays open to everyone unless `adminFrom` narrows
  it. A pod's application container shares its sidecar's SPIFFE identity, so **any
  container in an admitted namespace can open ext_proc streams directly**, and a
  target whose clients are the root namespace admits every mesh workload. List the
  gateway's `principals` rather than all of `istio-system`.
- **What a direct caller can do is bounded per route.** extproc binds routes to
  caller identities (`allowed_callers`, with `--caller-identity`; the chart sets
  both). A caller may use only routes that admit its namespace or principal; for
  any other route its stream ends with `PermissionDenied` (metric reason
  `forbidden`). `namespaces` matches the namespace of the caller's SPIFFE ID in
  any trust domain, as Istio's `source.namespaces` does; list `principals` to pin
  the trust domain or a service account. On a route it may use, it can learn which pod owns a key, which is
  not a secret: it could send the request and see which pod answered. It can
  add load to the `router` load source on those routes, about as much as sending
  real requests would, and `allowed_callers` is the control over who may.
  (extproc accepts one `request_headers` message per stream and refuses a
  second, but that is protocol hygiene, not a limit: a caller can open as many
  streams as it likes, up to `--max-concurrent-streams` per connection.) It can
  never steer a request: OverrideHost reads only the
  `envoy.lb` metadata that the proxy's own ext_proc call returns.
- **The caller's identity comes from extproc's own sidecar.** With
  `forwarded-client-cert`, extproc trusts the `x-forwarded-client-cert` header,
  which the chart makes safe by setting the extproc pods' `proxy.istio.io/config`
  to `proxyHeaders.forwardedClientCert: SANITIZE_SET`: the sidecar replaces any
  value a caller sent with one element describing the mTLS peer it verified, and
  extproc accepts only a header with exactly one element and a SPIFFE URI. **Never
  use `--caller-identity forwarded-client-cert` without that sidecar and
  annotation, and do not override the annotation** (`FORWARD_ONLY` and
  `ALWAYS_FORWARD_ONLY` pass a caller's header through unchanged). extproc also
  trusts the header **only on a connection from a loopback address**: with Istio's
  default `REDIRECT` interception the sidecar connects from `127.0.0.6`, and a pod
  elsewhere cannot use a loopback source. If the sidecar is missing
  (`istio-injection=disabled`, a revision-only webhook that does not match the
  label, a down webhook with `failurePolicy: Ignore`), port 9002 is plain h2c any
  pod can reach, and a header a client wrote is not believed: every such caller
  has no identity and is refused on routes with `allowed_callers`
  (`ranger_extproc_caller_identity_refused{reason="non_loopback_peer"}`, logged
  once per reason). Readiness in this mode also waits for the sidecar's
  `127.0.0.1:15021/healthz/ready`, so such a pod stays unready and the proxies
  fail open to their own balancer. `TPROXY` interception keeps the caller's source
  address, so it is not supported: every stream is refused (visible in the
  metric), and the proxies fail open. `--tls-cert` with this mode is a startup
  error. A route with no `allowed_callers`, an `InferencePool` route and a target
  whose clients are the whole mesh get no derived binding and admit every caller
  that reaches extproc: set `allowed_callers` on them by hand.
- **Wildcard gateway hosts need an authority.** A gateway virtual host such as
  `*:80` serves every host on the port. The chart refuses it unless the target's
  route has a non-wildcard `match.authority`; extproc applies a route's `match`
  also when Envoy names the route, so other hosts' requests are passed through and
  their load is not recorded against the job.
- **Forged headers are still harmless.** The EnvoyFilter's cluster reads only
  the `envoy.lb` metadata, never a client header, and the virtual host strips a
  client's `x-gateway-destination-endpoint`, also when extproc is down;
  `x-ranger-route` is set by the virtual host as stream metadata, which clients
  cannot reach.
- **extproc holds one `proxy` key scoped to the job**; the application's pods
  hold no Ranger credential, and members come from EndpointSlices
  ([Kubernetes membership](docs/kubernetes.md#kubernetes-membership) has the
  trust note on who may create them).
- **Who may write `EnvoyFilter`s controls routing.** An `EnvoyFilter` in
  `istio.rootNamespace` applies to every sidecar in the mesh, and in any other
  namespace to that namespace's proxies. Whoever may create them there can
  already redirect or mirror that traffic; this integration adds an ext_proc
  filter to the same set of powers, but not a new one. Restrict `EnvoyFilter`,
  `AuthorizationPolicy` and `PeerAuthentication` writes in the extproc, client and
  gateway namespaces with RBAC.
- **Fail open is a routing choice, not an authorization one.** With
  `istio.failOpen` a request that extproc cannot decide (or refuses to a
  caller) is balanced by Istio and still goes through the mesh's own
  authorization, so it reaches only what the client could reach anyway.

### Kubernetes operator (`ranger operator`)

The operator ([design](docs/design/operator.md)) turns `RangerJob` resources
into Ranger jobs and job-scoped keys delivered as Secrets.

- **It holds an admin key.** It calls the public API with an admin key from a
  Secret (`RANGER_API_KEY`, environment only), never the database. Whoever can
  read that Secret, exec into the operator's pods or change its Deployment is
  a Ranger admin. Keep the operator in its own namespace, and its key out of
  every namespace it watches.
- **Who may create `RangerJob`s administers that namespace's jobs.** Anyone
  with `create` on `rangerjobs` in a watched namespace can create, change and
  delete the Ranger jobs of the Ranger namespace of the same name, and obtain
  `dataplane`, `routing` and `proxy` keys scoped to them. That is a Ranger
  privilege, not a Kubernetes one: it is more than `create` on Secrets (which
  grants nothing in Ranger), and it is granted to whoever holds `create` on
  `rangerjobs`, so give that verb only to the people you would give those
  jobs' keys. The Kubernetes namespace is the tenancy boundary: a `RangerJob`
  manages only the Ranger job of its own namespace (`spec.jobNamespace` is
  honored only with `--allow-job-namespace-override`), its `kubernetes`
  membership can only name a Service in its own namespace, and it cannot mint
  `admin` keys.
- **Mind the `default` namespace.** Jobs created with the CLI or the API
  without a namespace live in Ranger's `default` namespace, which maps to the
  Kubernetes `default` namespace. If the operator watches it, everyone who may
  create `RangerJob`s there can create jobs next to those. They cannot take
  the existing ones over (below), but prefer not to watch `default`, and keep
  `create` on `rangerjobs` there to administrators.
- **It never takes over a job without both sides' consent.** A job it did not
  create is adopted only when the `RangerJob` carries
  `ranger.reliantlabs.io/adopt: "true"` **and** a Ranger admin has labelled the
  job `ranger.reliantlabs.io/adoptable-by: <that RangerJob's UID>` (`ranger job
allow-adoption <namespace>/<name> --rangerjob-uid <uid>`). The UID names one
  resource that already exists, so the consent cannot be claimed by a later
  resource of the same name. A job another `RangerJob` owns
  (`ranger.reliantlabs.io/owner-uid`) is never touched: every job write the
  operator makes is conditional on that label (`expected_labels`), checked in
  the same transaction as the write. A `RangerJob` that loses ownership of its
  job has the keys it minted for it revoked.
- **The operator bounds what a `RangerJob` may ask for.** Its policy
  (`operator.policy.*`) limits the load sources a job may use (`prometheus`,
  which sends a free-form PromQL query from the server to a shared
  Prometheus, is off unless listed), the replicas per key, and the shortest
  rebalance interval and task TTL; a spec outside it is refused
  (`PolicyViolation`). The server's own limits apply on top.
- **Minted keys live only in their Secret.** The operator never logs a key or
  puts one in an event or status (only its public prefix). It writes keys only
  to Secrets it creates (with a controller owner reference to the
  `RangerJob`), refuses to overwrite a Secret it did not create, and revokes a
  key when its Secret is deleted, its credential leaves the spec, the
  `RangerJob` is deleted, or on rotation (`ranger.reliantlabs.io/rotate`;
  `credentialRotationGrace` keeps the old key valid for a restart window,
  default none, enforced by Ranger as the old key's expiry). A key whose
  Secret cannot be written is revoked at once, and keys no Secret holds are
  swept, so a failing write never accumulates valid keys.
- **Several operators.** Each operator has an instance name; a `RangerJob` is
  reconciled by the instance it names (`spec.operatorInstance`) or, when it
  names none, by the first instance that claims it with its finalizer. Two
  operators never act on one resource.
- **Labels are visible to admins only.** `GetJobStatus` returns a job's
  labels (which carry the owning resource's namespace and UID) to admin
  callers only. The operator's HTTP client, and the Go SDK's default one,
  refuse redirects, so an API key is never sent on to another host.
- **RBAC.** Namespace-scoped by default: in each watched namespace, `rangerjobs`
  (and `/status`, `/finalizers`), `secrets` (get, list, watch, create, update,
  delete) and `events`; a Lease in its own namespace. Kubernetes cannot narrow
  Secret access by label, so the operator can read every Secret in the
  namespaces it watches; cluster-wide (`operator.clusterWide`) means every
  Secret in the cluster and is opt-in.

## Scope

This policy applies to the code in this repository. Issues in
third-party dependencies should be reported upstream; we're happy to
coordinate if the patched version needs to propagate here.

## Non-security issues

For bug reports, feature requests, or general contribution questions,
see [CONTRIBUTING.md](CONTRIBUTING.md).
