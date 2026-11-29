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
or an admin token. Keys are **bearer tokens**: anyone who holds one is that
key. **Serve Ranger over TLS** (terminate it at the server or a proxy you
trust) and keep keys out of logs, images and version control.

### Roles

| Role        | May call                                                                                                                                                     | Scope                           |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------- |
| `admin`     | everything: job CRUD (`CreateJob`, `UpdateJob`, `DeleteJob`, `GetJob`, `ListJobs`), `RequestRebalance`, and every call below, with task incarnations visible | every job                       |
| `dataplane` | `Heartbeat` and `Deregister` (act as a task of the job), plus the read calls below                                                                           | one job (`--job`), or every job |
| `routing`   | read-only: `GetAssignment`, `WatchAssignment`, `ListGenerations`, `GetJobStatus`                                                                             | one job (`--job`), or every job |
| `proxy`     | the `routing` calls plus `ReportLoad` (the load a router sent, for jobs on the `router` load source); never `Heartbeat` or `Deregister`                      | one job (`--job`), or every job |

Give each process the least role it needs: a client that only routes keys
(a router) gets a `routing` key, or a `proxy` key when it also reports the load
it routes (`ranger extproc`, `routing.Config.ReportLoad`); a server process that joins a job gets a
`dataplane` key scoped to that job; `admin` keys belong to operators and
automation that manage jobs.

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
  `routing` key can do neither, and `GetJobStatus` hides task incarnations
  from everyone but admins, so a routing or data-plane key cannot learn the
  value `Deregister` needs. **Durable per-incarnation task credentials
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

### Envoy integration (`ranger extproc`, `ranger sidecar`)

- **The ext_proc listener authenticates nobody by default.** Anyone who can
  reach port 9002 can open ext_proc streams (and learn which endpoint owns a
  key). Restrict it: the Helm chart's `extproc.networkPolicy` admits only the
  Envoy pods you list, and `--tls-cert`/`--tls-key`/`--tls-client-ca` (Helm
  `extproc.tls`) make it mutual TLS, so only Envoys holding a client
  certificate from your CA can connect. Each connection may hold at most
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
  apply to task heartbeats).
- **`ranger sidecar`'s `/drain` only answers loopback or the pod's own IP** by default
  (`--drain-allow-remote` opens it, e.g. for a kubelet `httpGet` hook; then
  restrict the port with a NetworkPolicy), since anyone who can call it can
  drain the task.

## Scope

This policy applies to the code in this repository. Issues in
third-party dependencies should be reported upstream; we're happy to
coordinate if the patched version needs to propagate here.

## Non-security issues

For bug reports, feature requests, or general contribution questions,
see [CONTRIBUTING.md](CONTRIBUTING.md).
