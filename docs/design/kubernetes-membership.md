# Kubernetes membership source (`membership_source: "kubernetes"`)

Status: accepted, implemented on `feat/kubernetes-membership`.
Builds on [architecture.md](architecture.md) (Membership sources), the sidecar
of [envoy.md](envoy.md) (Decision 7) and the lease safety argument of
[leased-consistency.md](leased-consistency.md).

## Goal

A job whose tasks run on Kubernetes takes its task set **from Kubernetes**
instead of from heartbeats:

- an application needs **no Rangelet and no sidecar** to be a member. With
  `ranger extproc` routing and the `router` load source, a fully code-free
  Envoy deployment is: an unmodified Deployment, a Service, a job spec, and
  Envoy;
- a pod that is deleted, evicted or terminating leaves the job **at once**
  (milliseconds after the EndpointSlice changes), not `task_ttl` after its
  last heartbeat;
- nothing about the heartbeat source changes; the two coexist per job.

### Not goals (v1)

- LEASED jobs (Decision 4).
- Capacity from pod annotations, or any other per-pod metadata beyond what an
  EndpointSlice carries (Decision 1).
- An operator or a `RangerJob` CRD: jobs are still created through the API.
  That stays on the roadmap.
- Membership from anything but Services (raw label selectors over Pods, other
  controllers' custom resources).

## The spec

```json
{
  "membershipSource": "kubernetes",
  "membershipSourceParams": {
    "namespace": "shop",
    "service": "cart",
    "port": "http",
    "address_type": "IPv4"
  },
  "loadSource": "router"
}
```

| Parameter      | Required | Meaning                                                                                                                                                                                  |
| -------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `namespace`    | yes      | Namespace of the Service (a DNS-1123 label). Must be one the server is allowed to watch (`ranger.kubernetes_namespaces`).                                                                |
| `service`      | yes      | Name of the Service (a DNS-1035 label). Its EndpointSlices are the job's members.                                                                                                        |
| `port`         | no       | Name of the Service port whose endpoint port becomes the task address. May be omitted when the Service has exactly one port; an EndpointSlice with several ports and no name is skipped. |
| `address_type` | no       | `IPv4` (default) or `IPv6`: which family of EndpointSlices to read on a dual-stack Service.                                                                                              |

Any other parameter is refused when the spec is written, as for load sources.

## Decision 1 — what to watch: the EndpointSlices of a named Service

**Chosen:** the `discovery.k8s.io/v1` EndpointSlices labelled
`kubernetes.io/service-name=<service>` in `<namespace>`.

An EndpointSlice endpoint already is a task description: an address, a
per-port number by name, a zone, a `targetRef` naming the pod **with its
UID**, and the three conditions that the kubelet and the endpoint-slice
controller compute from readiness probes and pod deletion — `ready`,
`serving`, `terminating`. The mapping:

| Endpoint                                            | Task                                                                                  |
| --------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `targetRef.name` (kind `Pod`)                       | task id                                                                               |
| `targetRef.uid`                                     | incarnation                                                                           |
| `addresses[0]` + the selected port                  | address (`IP:port`, IPv6 bracketed)                                                   |
| `zone`                                              | zone                                                                                  |
| —                                                   | capacity 1                                                                            |
| `ready` (nil = true), not terminating               | **ACTIVE**: eligible for ranges                                                       |
| `terminating` and `serving` (nil = true when ready) | **DRAINING**: still serves; its ranges move away now, before it stops serving         |
| anything else                                       | not a member (not ready yet, failing readiness, or terminating and no longer serving) |

Why the pod UID as the incarnation: a StatefulSet pod deleted and recreated
keeps its name and gets a new UID. To the assigner that is a restart (the
incarnation changed), exactly as a Rangelet restart is, so the new process is
never mistaken for the old one by anything keyed on the incarnation.

Endpoints without a `targetRef` of kind `Pod` (a hand-written EndpointSlice
pointing at external addresses) are skipped and counted: without a pod there
is no stable task id or incarnation. A pod present in two slices of the same
address family (transient, while the controller rebalances slices) is one
task; the ACTIVE copy wins, then the lowest address, so the choice is
deterministic.

Rejected: **Pods by label selector.** It needs a second source of truth for
readiness (re-deriving what the endpoint-slice controller already computed,
including `publishNotReadyAddresses` and terminating-endpoint semantics), a
port number instead of a port name, and `pods` RBAC, which reads every pod's
spec — env vars included. EndpointSlices are the API Kubernetes itself built
for "which backends serve this Service", and what kube-proxy, Envoy's EDS
bridges and every mesh read. The cost is that capacity cannot come from a pod
annotation; the alternative (also watching Pods) doubles the RBAC and the
watch for a knob nobody has asked for. Every task gets capacity 1, which is
what an unmodified homogeneous Deployment is.

Rejected: **the legacy `v1/Endpoints`.** Deprecated since Kubernetes 1.33, no
`serving`/`terminating`, truncated at 1000 addresses.

Not-ready pods are not members rather than DRAINING ones: a pod that is
starting has nothing to drain, and one failing its readiness probe is, by its
own account, not serving; Kubernetes has already removed it from the Service.
Readiness flapping therefore costs churn, as it costs every load balancer in
front of the Service; the remedy is the same (a sane probe), and the
mass-eviction guard (Decision 5) bounds the damage of a fleet-wide flap.

## Decision 2 — where the watch runs, and how it reaches the assigner

**Chosen:** the job's leader runs the watch; it mirrors the derived membership
into the job's `tasks` rows, fenced on its job lease; the assigner then reads
the rows exactly as for heartbeat jobs.

### Who watches

Leadership is per job already (`job_leases`), so the replica that leads a job
is the one that watches its Service. A replica keeps one shared informer per
(namespace, service), reference-counted, so several jobs over one Service on
one replica cost one watch. On losing the lease, the runner closes its
subscription and the informer stops with the last reference.

Rejected: **every replica watches every job's Service.** N replicas times M
Services watches for one consumer each; the API server pays for all of them,
and the non-leaders have nothing to do with what they see.

Rejected: **a dedicated "membership controller" leader** (one lease for the
whole source). One more leadership protocol, a second failover path, and a
hop between the watcher and the job's leader that the per-job lease already
avoids.

### How it reaches the assigner: task rows, not a side channel

The leader writes the members to `tasks` with one statement-batch per sync
(`store.SyncMembers`): upsert every member (`last_heartbeat_at = now()`),
delete every row of the job that is not a member, in one transaction that
first locks the job's lease row at the leader's epoch — a deposed leader's
sync is `ErrFenced` and writes nothing. Then the runner runs its normal step,
which reads `ListTasks`, classifies (live within `task_ttl`, ACTIVE vs
DRAINING), fingerprints, balances and publishes exactly as for a heartbeat
job.

A sync runs:

- on every informer event, coalesced by the runner's existing membership
  debounce (200 ms), so a rolling restart of 50 pods is a handful of syncs;
- every heartbeat interval the job's tasks would be told (a third of
  `task_ttl` at most), which keeps `last_heartbeat_at` fresh. That refresh is
  what makes "live within `task_ttl`" mean, for a Kubernetes job, "the leader
  has confirmed membership recently".

Why rows and not an in-memory membership handed straight to the balancer:

- **Every reader keeps working unchanged.** `GetJobStatus` (on any replica)
  shows the tasks, their liveness, draining state and range counts; the
  `rangelet` load source joins load reports to live tasks by task id;
  task garbage collection, `MaxAppliedGeneration` and the history-regression
  check read the rows. An in-memory membership would make all of those
  Kubernetes-aware, or blind.
- **Takeover is the same as for heartbeat jobs.** A new leader reads the rows
  its predecessor wrote, applies the takeover grace, and its first sync
  replaces them with what its own informer sees.
- **Postgres cost is lower than heartbeats.** One transaction per job per
  heartbeat interval (an upsert of N rows from arrays, and a delete) instead
  of N transactions per interval, one per heartbeating task.

Rejected: **synthetic heartbeats** (call `store.Heartbeat` once per pod per
interval). N transactions per interval for no benefit, and a heartbeat's
supersede-by-`started_at` logic is meaningless for a pod.

Rejected: **write only on change, and treat rows of Kubernetes jobs as always
live.** Fewer writes, but "live" would then need a second definition in every
reader (`GetJobStatus`, garbage collection, the takeover grace), and a leader
that silently stopped syncing would leave stale rows looking live forever.

### Heartbeats on a Kubernetes job (Decision 3, in short)

Rows of a Kubernetes job have exactly one writer of membership: its leader.
`Heartbeat` from a Rangelet (or a `ranger sidecar`) is accepted, but only its
`applied_generation` and load report are recorded, and only for a task id the
leader has made a member; it never inserts a row or changes an address,
zone, state or incarnation. `Deregister` succeeds and does nothing.

## Decision 3 — load sources

- **`router`** (proxy reports from `ranger extproc`) is the natural pairing:
  no code in the app at all. It does not consult membership, so nothing
  changes.
- **`rangelet`** still works when the app also embeds a Rangelet — for
  example to call `Owns` itself or to record load per key — provided the
  Rangelet's task id is the pod name (`TASK_ID` from the downward API's
  `metadata.name`). Its heartbeats carry load reports and applied
  generations; Kubernetes stays the only membership authority, so the
  Rangelet's own drain and deregister calls are no-ops (the endpoint's
  `terminating` condition does the drain). A heartbeat for a task id that is
  not a member is answered normally and records nothing: the load of a pod
  Kubernetes does not consider a backend cannot be balanced anyway.
- **`prometheus`** and **`none`** are unaffected.

Rejected: **refusing heartbeats** on a Kubernetes job. A Rangelet treats a
failed heartbeat as an outage and backs off; it would never deliver load,
and embedding a Rangelet for `Owns` plus per-key load is a reasonable
deployment. Rejected: **a hybrid** where heartbeats can add members
Kubernetes does not list. Two authorities for one fact; the whole point of
the source is that Kubernetes decides.

## Decision 4 — LEASED jobs are refused

`membership_source: "kubernetes"` with `consistency: LEASED` is
InvalidArgument: _"membership_source kubernetes cannot be used with
consistency LEASED: a LEASED task's leases are granted and renewed by its
heartbeats"_.

The LEASED safety argument ([leased-consistency.md](leased-consistency.md),
"Safety argument") rests on per-task leases that the task's own heartbeat
obtains and that lapse when it stops; the fences, `fence_heartbeat_at`,
`predecessor_heartbeat_at` and the registration lock are all heartbeat facts.
A pod an EndpointSlice still lists may have lost its network to Ranger; a pod
that vanished from one may still be serving (the endpoint-slice controller
lags the kubelet, and `--force` deletion lies outright). Membership from
Kubernetes says nothing about what a process is still allowed to serve.
Combining them properly means the Rangelet still heartbeats for its lease and
Kubernetes only accelerates removal of a task already known dead — which is
the heartbeat source with a faster eviction signal, and the dead/drained
decision must still wait out the lease gap. That is a design of its own;
nobody needs it yet, and a weakened LEASED would be worse than none.

## Decision 5 — failure behavior: fail static, bounded

- **Never synced** (a new leader whose API server is unreachable, RBAC
  missing, the namespace not allowed on this replica): the runner does not
  sync and does not balance. The rows its predecessor wrote age out; the
  assignment stands. Logged once per state change, counted in
  `ranger_membership_source_errors{source="kubernetes"}`.
- **Synced, then the watch fails**: client-go's reflector keeps its cache and
  relists with backoff. The leader keeps syncing **from the cache**, so the
  last known membership stands (never "everyone is gone because the API
  server is"). `ranger_membership_source_last_sync_age{job}` (seconds since
  the informer last heard from the API server: a list, a watch start, any
  event, bookmarks included; the API server sends bookmarks about once a
  minute and ends every watch within ten, so a healthy quiet watch stays
  within a few minutes) is the
  alert. Each failure counts in `ranger_membership_source_errors`.
- **An empty Service.** The assigner already refuses to publish an assignment
  with no eligible task ("no eligible tasks; the last assignment stands"),
  so a selector typo that empties the Service does not empty the job's
  assignment.
- **A mass disappearance — the guard.** If, in one sync, more than half of
  the job's ACTIVE members (and at least two) vanish _without having been
  DRAINING first_, the vanished ones are **held**: kept as members (as they
  were) for one `task_ttl`, with a warning and
  `ranger_membership_guard_holds` incremented. If they are still gone after
  that, they are removed. Normal operations never trip it: scale-down,
  rollouts and `kubectl delete pod` pass through `terminating` (DRAINING)
  first. What trips it is the signature of a mistake — a Service selector
  edited to match nothing, a readiness probe that fails fleet-wide, the
  endpoint-slice controller misbehaving — and the cost of a hold is that a
  genuine mass failure is handled at heartbeat speed (`task_ttl`), never
  worse. Rejected: making the threshold a spec parameter (a knob whose right
  value nobody knows); rejected: holding forever (a real outage of half the
  fleet must eventually move its ranges).
- **Bounds.** At most 10,000 members per Service (more is an error: fail
  static, counted); the informer's relist uses client-go's backoff (capped);
  the refresh sync runs every heartbeat interval, never faster than one per
  100 ms.

## Decision 6 — authentication and RBAC

- The server builds one Kubernetes client at startup when
  `ranger.kubernetes_namespaces` is set: in-cluster configuration by default;
  `ranger.kubeconfig` (`RANGER_KUBECONFIG`) for development. `$KUBECONFIG`
  is deliberately ignored: a server must not pick up whatever cluster its
  shell happens to point at.
  Neither available is a startup error, so a misconfiguration is loud.
- `ranger.kubernetes_namespaces` (`RANGER_KUBERNETES_NAMESPACES`) is the
  allowlist: comma-separated namespaces a job may name, or `*` for any. Empty
  disables the source, and a spec naming it is refused at write time
  ("this server has no Kubernetes membership configured"). The allowlist is
  checked again when the watch starts, so a namespace removed later stops
  being watched (fail static) rather than being read with RBAC the operator
  meant to withdraw.
- The ServiceAccount needs `get`, `list`, `watch` on
  `discovery.k8s.io/endpointslices` in those namespaces — nothing else (no
  pods, no secrets).
- **Helm**: `kubernetesMembership.enabled` creates a ServiceAccount for the
  server (and only then mounts its token: the default stays
  `automountServiceAccountToken: false`), plus a Role and RoleBinding in each
  of `kubernetesMembership.namespaces` (default: the release namespace).
  `kubernetesMembership.clusterWide: true` instead creates a ClusterRole and
  ClusterRoleBinding and sets the allowlist to `*`. Cluster-wide is opt-in.

## Decision 7 — dependency weight

client-go is heavy; it enters only `internal/membership/k8s` and, through
`internal/app`, the `ranger` binary. Never `pkg/...`: the public SDK packages
(`pkg/rangelet`, `pkg/routing`, `pkg/rangerclient`, `pkg/keyspace`) do not
import it, which a test asserts (`go list -deps`).

Within client-go, the package uses `rest`, `tools/cache` and
`tools/clientcmd`, and reads EndpointSlices through a **REST client whose
scheme registers `discovery/v1` alone** (`internal/membership/k8s/client.go`,
about 40 lines). The informer is client-go's own (`cache.NewSharedIndexInformer`
over a `cache.ListWatch`), so the reflector — resource versions, `410 Gone`
relists, bookmarks, backoff, credential refresh — is not re-implemented.

Rejected: **the typed `discovery/v1` client.** It looks narrow, but every
typed client registers into `k8s.io/client-go/kubernetes/scheme`, which
imports all 56 built-in API groups. Measured on this tree (`go build`,
unstripped): typed client +33.7 MB (68.1 → 101.8 MB), narrow client
+11.4 MB (→ 79.6 MB); release flags (`-trimpath -ldflags='-s -w'`):
46.8 → 54.9 MB, +8.1 MB (+17%). `deps_test.go` fails the build if
`k8s.io/client-go/kubernetes/...` or `informers` ever creeps back in. The
fake Clientset appears only in tests, behind a three-line adapter.

Rejected: **a hand-written reflector over plain HTTP** (no client-go at all).
Smaller still, but it re-implements the reflector (resource versions, `410 Gone` relists,
bookmarks, backoff, token rotation, TLS, exec credential plugins) in a
security-relevant path of a public project; client-go is what every
Kubernetes controller trusts.

## Decision 8 — validation and wire

`JobSpec.membership_source` and `membership_source_params` already exist on
the wire (fields 8 and 9); this changes only their documentation. Write-time
validation (`jobspec.Validate`) checks the parameters (names and syntax), the
server allowlist and the LEASED exclusion; `jobspec.Resolve` (run on every
heartbeat) checks only what depends on the spec alone, so a server config
change can never make a stored spec stop resolving. The source and its
parameters may be changed by `UpdateJob`: the leader resubscribes at its next
step, and a switch back to `heartbeat` leaves rows that the first heartbeats
replace and that otherwise age out. A switch from `heartbeat` to `kubernetes`
replaces the heartbeat tasks with the pods at the first sync; if the
heartbeat tasks were most of the job (and their ids are not the pod names),
that looks like a mass disappearance, and the guard keeps them for one
`task_ttl` while the pods join — conservative, and over by itself.

## Testing

- `internal/membership`: parameter parsing and validation.
- `internal/membership/k8s` with client-go's fake Clientset: ready / serving /
  terminating mapping, a recreated pod is a new incarnation, zone, port
  selection by name and the single-port default, dual-stack selection,
  duplicate endpoints across slices, list errors before sync (never synced)
  and after (cache kept), informer sharing and release.
- `internal/assigner`: the guard (pure function), and runner behavior with a
  fake subscription — members become an assignment, a deletion reassigns
  without waiting for `task_ttl`, unsynced sources and fenced syncs change
  nothing.
- `internal/store`: `SyncMembers` against real Postgres (testkit): upsert,
  incarnation change, delete of non-members, lease fencing; heartbeats on a
  Kubernetes job record load only.
- `internal/app` integration: a Kubernetes job wired through the whole
  control plane (real composition graph, Postgres and API), configured with a
  kubeconfig that points at a fake API server speaking the REST LIST/WATCH
  protocol: allowlist and LEASED refusals at CreateJob, pods become tasks in
  `GetJobStatus`, a terminating pod drains and a deleted one leaves well
  under `task_ttl`, a new pod joins with ranges.
- End to end on k3d (`scripts/test-k8s-membership-k3d.sh`; Go wrapper
  `e2e/kubernetes`, which runs only with `RANGER_E2E_K3D=1`): Ranger from the
  Helm chart with `kubernetesMembership.enabled`, the unmodified
  `examples/envoy` backend as a Deployment behind a Service: every pod becomes
  a task, `kubectl delete pod` evicts within seconds, scaling up adds a task,
  and a terminating pod is DRAINING before it leaves.
