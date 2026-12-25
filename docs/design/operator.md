# Kubernetes operator (`ranger operator`, `RangerJob`)

Status: accepted, implemented on `feat/rangerjob-operator`.
Builds on [architecture.md](architecture.md), the narrow-client discipline of
[kubernetes-membership.md](kubernetes-membership.md) (Decision 7) and the
roles of [SECURITY.md](../../SECURITY.md).

## Goal

A platform team declares a Ranger job **next to the application**, in the
app's Helm chart or GitOps repository, and gets its credentials delivered as
Kubernetes Secrets:

```yaml
apiVersion: ranger.reliantlabs.io/v1alpha1
kind: RangerJob
metadata:
  name: cart
  namespace: shop
spec:
  membershipSource: kubernetes # the pods of Service shop/cart are the tasks
  loadSource: router
  credentials:
    - role: proxy
      secretName: cart-ranger-proxy # envFrom it in the ranger extproc pod
```

No `ranger` CLI, no admin key on a laptop, no key pasted into a values file.
The CR is the source of truth: changes made to the job through the API are
reverted, and deleting the CR deletes the job and revokes its keys.

### Not goals (v1alpha1)

- Deploying Ranger itself (the Helm chart does that) or the application's
  workloads. The operator manages **Ranger objects** (jobs, API keys) and the
  Secrets that carry keys, nothing that runs.
- Admin keys. The operator never mints one (Decision 5).
- Automatic, time-based key rotation. Rotation is an explicit annotation bump
  (Decision 5); a schedule can be layered on later without a schema change.
- More than one Ranger control plane per operator. One operator talks to one
  Ranger; a second Ranger gets a second operator release watching other
  namespaces.

## Decision 1 — where it runs: `ranger operator`, a client of the public API

**Chosen:** a `ranger operator` subcommand of the one binary and image (like
`ranger extproc` and `ranger sidecar`), deployed by the Helm chart behind
`operator.enabled`. It talks to the Ranger server **over the public Connect
API** with an admin API key read from a Secret (`RANGER_API_KEY`, environment
only), and to the Kubernetes API with its own ServiceAccount. It needs no
database credentials and no code path inside the server.

Why a separate process speaking the public API:

- **Least privilege on both sides.** The server's ServiceAccount stays
  read-only (EndpointSlices, and only when Kubernetes membership is enabled);
  writing Secrets is a privilege the operator alone holds. Conversely the
  operator holds an admin key, never `DATABASE_URL`.
- **Every write goes through the same validation and authorization** as a
  human admin's: `jobspec.Validate`, the fixed-field checks of `UpdateJob`,
  the role rules of key minting. The operator cannot do anything an admin
  could not do with `curl`, and there is one implementation of each rule.
- **Independent lifecycle.** Ranger runs on VMs or outside the cluster too; an
  operator in each cluster can manage that cluster's jobs against a shared
  control plane. A server rollout does not restart the controller, and an
  operator crash loop cannot take the control plane down.
- **The server stays Kubernetes-optional.** Nothing in `ranger server` learns
  about CRDs.

Rejected: **embedding the controller in `ranger server`** (one process; the
server already has a Kubernetes client for membership). Every server replica
would need Secret write access in every app namespace, and leader election
across N server replicas on a second protocol (Kubernetes Leases) beside the
Postgres job leases; the controller would bypass the API and call the store
directly, duplicating validation and auth, or loop back through its own API
anyway. It also couples the control plane's availability to the API server's
(a CRD watch error is not a reason to restart a control plane).

Rejected: **forge's `scaffold operator` / `scaffold crd`.** Probed on this
tree: it emits an operator that **joins the `ranger server` composition
graph** (the rejected embedding, above) and is built on controller-runtime
with client-go's full `kubernetes/scheme` registered. Measured with release
flags (`-trimpath -ldflags='-s -w'`), before any CRD: 55.1 MB → 74.6 MB
(+19.5 MB, +35%); unstripped 79.6 → 107.5 MB. This is exactly the dependency
weight kubernetes-membership.md Decision 7 refused for one resource type, and
the scaffold's CRD shapes (state machine, config, composite) assume a CRD that
owns Kubernetes sub-resources, whereas a `RangerJob` mostly projects onto an
external API. The operator here is built the way the membership source was:
client-go's `rest`/`dynamic`/`tools/cache`/`util/workqueue` and nothing that
registers the built-in scheme (Decision 8).

## Decision 2 — the CRD

`rangerjobs.ranger.reliantlabs.io`, version `v1alpha1`, kind `RangerJob`,
namespaced, short name `rj`, category `ranger`. The group is the project's
domain, so it can never collide with another vendor's. `v1alpha1` because the
shape will change with use; a later `v1beta1` adds a conversion webhook or a
storage-version migration, as usual.

### Spec

The spec mirrors `JobSpec` field by field, with Kubernetes conventions
(camelCase, durations as strings, enums as words):

| Field                     | JobSpec                    | Notes                                                                                                                                             |
| ------------------------- | -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `jobName`                 | `Job.name`                 | Default `metadata.name`. Immutable. Needed when the CR's name is not a valid Ranger name (dots, longer than 63).                                  |
| `jobNamespace`            | `Job.namespace`            | Default `metadata.namespace`. Immutable. Honored only when the operator runs with `--allow-job-namespace-override` (Decision 3).                  |
| `description`             | `Job.description`          |                                                                                                                                                   |
| `balancer`                | `balancer`                 |                                                                                                                                                   |
| `balancerParams`          | `balancer_params`          | Free-form object.                                                                                                                                 |
| `hash`                    | `hash`                     | `XXH64_63` or `PREHASHED`. Immutable: changing it re-homes every key.                                                                             |
| `minReplicas`             | `min_replicas`             | 1–255.                                                                                                                                            |
| `maxReplicas`             | `max_replicas`             | 1–255.                                                                                                                                            |
| `rebalanceInterval`       | `rebalance_interval`       | Duration (`30s`).                                                                                                                                 |
| `taskTTL`                 | `task_ttl`                 | Duration.                                                                                                                                         |
| `membershipSource`        | `membership_source`        | `heartbeat` or `kubernetes`.                                                                                                                      |
| `membershipSourceParams`  | `membership_source_params` | Typed: `service` (default `metadata.name`), `port`, `addressType`, `managedBy`. **No `namespace`**: it is always the CR's namespace (Decision 3). |
| `loadSource`              | `load_source`              |                                                                                                                                                   |
| `loadSourceParams`        | `load_source_params`       | Free-form object.                                                                                                                                 |
| `consistency`             | `consistency`              | `EVENTUAL` or `LEASED`. Immutable.                                                                                                                |
| `leaseDuration`           | `lease_duration`           | Duration. Immutable.                                                                                                                              |
| `historyLimit`            | `history_limit`            |                                                                                                                                                   |
| `minTasks`                | `min_tasks`                | 0 or more. Holds only the job's first assignment.                                                                                                 |
| `minTasksTimeout`         | `min_tasks_timeout`        | Duration, at most `10m`. Needs `minTasks`.                                                                                                        |
| `deletionPolicy`          | —                          | `Delete` (default) or `Retain` (Decision 4).                                                                                                      |
| `credentials`             | —                          | Up to 8 of `{role: dataplane\|routing\|proxy, secretName}`, unique by `secretName` (Decision 5).                                                  |
| `credentialRotationGrace` | —                          | Duration, default `0s`: how long a replaced key stays valid (Decision 5).                                                                         |

Unset fields stay unset in the `JobSpec`, so the server's defaults apply
exactly as for a job created through the API. Free-form parameters stay
free-form because their keys belong to the balancer or load source; the server
validates them when the spec is written and the operator surfaces the refusal
(Decision 6). Membership parameters are typed because the operator fills two
of them in.

Rejected: **one free-form `spec` object passed through verbatim.** No
`kubectl explain`, no admission-time validation, and the snake_case keys of the
JSON API would leak into Kubernetes manifests.

### Validation at admission (CEL), and at reconcile

The fields Ranger fixes when a job is created — `consistency`,
`leaseDuration`, `hash` — and the job identity (`jobName`, `jobNamespace`) are
immutable through `x-kubernetes-validations` transition rules on the spec:
`has(self.f) == has(oldSelf.f) && (!has(self.f) || self.f == oldSelf.f)`
(adding or removing the field is a change too). The CRD needs Kubernetes 1.25+
(the chart's floor), where CEL validation is on by default; the rules use only
`has()` and comparisons, not CEL's optional types (1.29+). Durations are
checked with CEL `duration()`, enums with `enum`, ranges with
`minimum`/`maximum`, and `metadata.name` must be a valid Ranger name unless
`jobName` is set.

`hash` is fixed by the CRD only: the API still accepts a hash change through
`UpdateJob` (an admin may want it, knowing every key moves), but a declarative
spec should not do it as a side effect of an edit.

The operator validates everything again (a CRD installed without its
validations, an older CRD after an upgrade, a server-side refusal) and
reports what it refuses as `Synced=False` (`InvalidSpec`, `Rejected`,
`FixedFieldConflict`) rather than retrying it: a refusal only goes away when
the spec changes. If a fixed field differs between the CR and the stored job
(an adoption, or an out-of-band recreation), the operator does not try to
change it — `UpdateJob` would refuse — and reports `FixedFieldConflict` naming
the field.

### Status

```yaml
status:
  observedGeneration: 3
  conditions:
    - { type: Ready, status: "True", reason: Live }
    - { type: Synced, status: "True", reason: Synced }
  job: { id: 01J..., namespace: shop, name: cart }
  generation: 42 # Ranger's current assignment generation
  leader: ranger-7d9c-x2 # the server replica holding the job's lease
  tasks: 3
  liveTasks: 3
  imbalance: 1.04
  credentials:
    - {
        role: proxy,
        secretName: cart-ranger-proxy,
        keyPrefix: AbC12xYz,
        mintedAt: ...,
      }
  retiringKeys: [] # replaced keys still valid until revokeAfter
  observedRotation: "2026-12-01"
  lastError: ""
```

- **Synced**: the Ranger job matches the spec and every credential Secret
  holds a valid key. Reasons when False: `RangerUnavailable`, `InvalidSpec`,
  `Rejected` (the server refused the spec), `FixedFieldConflict`,
  `AdoptionRefused`, `OwnedElsewhere`, `CredentialConflict` (a Secret of that
  name exists and is not this CR's).
- **Ready**: Synced, and the job has a published assignment and at least one
  live task. Reasons when False: `NotSynced`, `NoAssignment`, `NoLiveTasks`.

Status is written only when it changes (no heartbeat timestamp), so a
thousand quiet CRs cost the API server nothing between edits. Printer columns:
Job (Ranger name), Ready, Synced, Generation, Live, Imbalance, Age.

### Delivery: `charts/ranger/crds/`

The CRD ships in the chart's `crds/` directory, so `helm install` creates it
before anything that uses it, and `helm uninstall` **never deletes it** —
deleting a CRD deletes every `RangerJob`, which (with the default deletion
policy) deletes every Ranger job. The cost is Helm's rule that `crds/` is never
upgraded: a chart upgrade that changes the CRD needs
`kubectl apply --server-side -f charts/ranger/crds/` first, which
[docs/kubernetes.md](../kubernetes.md) documents, and the CHANGELOG flags any
release that changes it.

Rejected: **the CRD in `templates/` behind a flag.** Helm would upgrade it, but
also delete it on uninstall or on a values change that turns the flag off,
cascading into every job. A GitOps tool that wants CRD upgrades applies
`crds/` itself (Argo CD and Flux both do).

### The schema: hand-maintained YAML, kept in sync by a test

The CRD YAML (`charts/ranger/crds/rangerjobs.ranger.reliantlabs.io.yaml`) is
written by hand — it is the public contract, its descriptions are what
`kubectl explain` prints, and its CEL rules are reviewed as code. The Go types
(`internal/operator/v1alpha1`) are what the operator decodes into. A test
walks both, by reflection and by parsing the YAML, and fails on any field
missing from either side, any type mismatch (string, integer, number,
boolean, object, array), any enum that differs from the Go constants, or any
required field that is optional in Go.

Rejected: **controller-gen from Go types.** The ecosystem's usual tool, but it
adds controller-tools (and its module graph) as a build tool, wants
`+kubebuilder` markers and generated DeepCopy for a type that never needs
them here (the operator decodes from unstructured, Decision 8), and still
needs a CI check that the output is current. A reflection test is one file and
checks the direction that matters: that what the operator reads is what the
API server validates.

## Decision 3 — job identity, ownership and adoption

**Identity.** The Ranger job is `jobNamespace/jobName`, default
`metadata.namespace/metadata.name`. Both are immutable (CEL). Mapping the
Kubernetes namespace to the Ranger namespace is the tenancy boundary: a team
that may create `RangerJob`s in namespace `shop` manages Ranger jobs in Ranger
namespace `shop`, and nothing else. `jobNamespace` is honored only when the
operator runs with `--allow-job-namespace-override` (a cluster run by one
team); otherwise a CR naming another namespace is `InvalidSpec`. For the same
reason `membershipSourceParams` has no `namespace`: a CR can only make Ranger
watch a Service in its own namespace.

**Ownership marker: job labels.** Jobs gain a `labels` map (API change,
below). A job the operator created carries

```
ranger.reliantlabs.io/managed-by: ranger-operator
ranger.reliantlabs.io/owner-uid: <the RangerJob's metadata.uid>
ranger.reliantlabs.io/owner-namespace: shop
ranger.reliantlabs.io/operator-instance: <instance>   # (revised, M4; owner-name dropped, H2)
```

and the operator treats a job as its own **only if `owner-uid` is the CR's
UID**. UIDs are unique across clusters and across delete/recreate, so two
clusters sharing one Ranger, or a CR deleted with `Retain` and recreated, are
told apart.

| The Ranger job…        | The operator…                                                                                                                                                                                                                        |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| does not exist         | creates it, labelled.                                                                                                                                                                                                                |
| carries this CR's UID  | manages it.                                                                                                                                                                                                                          |
| carries no owner label | refuses (`AdoptionRefused`) unless the CR is annotated `ranger.reliantlabs.io/adopt: "true"` **and** a Ranger admin labelled the job `ranger.reliantlabs.io/adoptable-by: <CR uid>` (revised, M1); then labels it and takes it over. |
| carries another UID    | refuses (`OwnedElsewhere`), even with the annotation; the other owner must release it first.                                                                                                                                         |

No silent takeover: a job created with the CLI, possibly serving production,
is never rewritten because a CR of the same name appeared. The adoption
annotation is the explicit act, and adopting a job then reverts it to the CR's
spec at once. A job owned by another CR (another cluster, another namespace
mapping onto the same Ranger name through an override) is never fought over:
two operators reverting each other's writes would flap forever.

Rejected: **an owner marker in `description`.** Description is a human field;
parsing it is fragile and an admin editing it would silently orphan the job.
Rejected: **a field in `JobSpec`.** The spec says how a job is sharded;
ownership is metadata, and labels are useful beyond the operator (any
automation can mark the jobs it manages).

### API change: `Job.labels`

`Job.labels` (`map<string,string>`, proto field 9; `CreateJobRequest.labels`
field 5; column `jobs.labels JSONB`) with Kubernetes label syntax and limits:
at most 32 labels, keys an optional DNS-subdomain prefix and a name of at
most 63 characters, values at most 63 characters. `UpdateJob` writes them with
the update-mask path `labels` (whole map, like `spec`). Existing jobs get
`{}`.

## Decision 4 — deletion: finalizer, `deletionPolicy`, owner references

The operator adds its finalizer `ranger.reliantlabs.io/finalizer.<instance>` (revised, M4) before it
creates anything in Ranger. When the CR is deleted:

1. **The job** — only if it carries this CR's UID (a job whose adoption was
   refused is never touched):
   - `deletionPolicy: Delete` (default): `DeleteJob`. NotFound counts as done.
   - `deletionPolicy: Retain`: the operator removes its four labels with
     `UpdateJob` and leaves the job running; a later CR must adopt it
     explicitly.
2. **The keys.** Every key the operator minted for this CR is revoked, found
   by name in Ranger (below), not from status — status may be stale or lost.
   Keys are revoked under both policies: their Secrets are garbage-collected
   with the CR, so a key that survived would be a credential nobody can see.
3. The finalizer is removed. Secrets go with the CR through their owner
   reference (`controller: true`, `blockOwnerDeletion: true`).

If Ranger is unreachable, the finalizer stays and the CR waits in
`Terminating`, retried with backoff: removing it early would leak the job and
valid keys. The escape hatch (Ranger gone for good) is to remove the finalizer
by hand and revoke the CR's keys with `ranger apikey list`/`revoke`; the
runbook says so.

**Why `Delete` is the default.** A `RangerJob` declared next to an app has the
app's lifecycle: `helm uninstall` or a GitOps prune removing the app should
remove its job, and a stale job would otherwise block a reinstall (it no longer
carries the new CR's UID, so it needs an explicit adoption). Deleting a job
resets its generations and drops its assignments, but a job's state is
derived, not stored: membership comes back with the next heartbeats or the
next EndpointSlice sync, and a fresh assignment is computed within seconds.
Routers whose job disappears keep their last assignment (fail static) until
the recreated job's first generation, which they accept because its job id
differs. `Retain` is for jobs whose name is referenced outside the cluster
(keys minted by hand, routers elsewhere) and must outlive the CR. Rejected:
`Retain` as the default — leaked jobs and a reinstall that fails with
`AdoptionRefused` are worse surprises than a job recreated in seconds, and
the dangerous mass deletion (removing the CRD) is already prevented by
shipping it in `crds/` (Decision 2).

## Decision 5 — credentials

`spec.credentials` lists `{role, secretName}`. For each, the operator mints a
key **scoped to the job** with that role and writes a Secret in the CR's
namespace:

```yaml
apiVersion: v1
kind: Secret
type: Opaque
metadata:
  name: cart-ranger-proxy
  labels:
    app.kubernetes.io/managed-by: ranger-operator
    ranger.reliantlabs.io/rangerjob-uid: <CR uid> # revised (H2)
    ranger.reliantlabs.io/operator-instance: <instance> # revised (M4)
  annotations:
    ranger.reliantlabs.io/key-prefix: AbC12xYz
  ownerReferences:
    [
      {
        kind: RangerJob,
        name: cart,
        controller: true,
        blockOwnerDeletion: true,
      },
    ]
data:
  RANGER_API_KEY: ... # the key
  RANGER_URL: ... # the control plane URL apps should use (--advertise-url)
  RANGER_NAMESPACE: shop # the Ranger job's namespace
  RANGER_JOB: cart # the Ranger job's name
```

The data keys are the environment variables `ranger sidecar`, `ranger
extproc`, the examples and the SDK documentation already read, so a container
takes the whole Secret with `envFrom` and needs no mapping.

**Roles.** `dataplane`, `routing` and `proxy`; never `admin`, which the
operator cannot mint (the API refuses it, below). Each key is scoped to the
job's id, so it authorizes nothing else and nothing after the job is deleted.

### Mint once; Ranger's key name is the ledger

The minted key is named in Ranger `rangerjob/<instance>/<CR uid>/<secretName>`
(revised, M4). The operator finds its keys with
`ListAPIKeys(name_prefix: "rangerjob/<instance>/<uid>/")`, every page (H1)
— one call per reconcile — so the ledger of what it minted lives where the keys
live, not in CR status that can be lost or stale. Status (`credentials`,
`retiringKeys`) is a report.

Per credential, each reconcile:

1. **Secret missing** (never created, or deleted by someone): mint, create the
   Secret. A previous key for that Secret becomes _retiring_ (below).
2. **Secret exists but is not this CR's** (no controller owner reference with
   this CR's UID): `CredentialConflict`. The operator never overwrites a
   Secret it did not create.
3. **Secret is this CR's**: the key is valid if the Secret's key has the
   prefix of its annotation, and that prefix is in the list as unrevoked,
   unexpired, scoped to the current job id, with the requested role. If not —
   revoked or deleted out of band, the job recreated (new id), the role changed
   in the spec, the Secret's data edited — mint a new key, update the Secret
   (conditional on its `resourceVersion`), retire the old key.
4. **Rotation**: when the annotation `ranger.reliantlabs.io/rotate` differs
   from `status.observedRotation`, every credential is re-minted and the old
   keys retire; then `observedRotation` is recorded. Bump it with
   `kubectl annotate rangerjob cart ranger.reliantlabs.io/rotate=$(date +%s) --overwrite`.

**Retiring keys.** A replaced key that is still valid is revoked
`credentialRotationGrace` after it was replaced (default `0s`: at once). Pods
read `envFrom` only at start, so a routine rotation sets a grace and restarts
the workload within it (`kubectl rollout restart`); a leaked key is rotated
with the default and is dead immediately. A key that is already invalid
(revoked, wrong job) is not waited for.

**Orphans.** Minting and writing the Secret are two steps; a crash or a lost
`AlreadyExists` race between them leaves a key that no Secret holds. Every
reconcile revokes this CR's keys that are neither in one of its Secrets nor
retiring, once they are two minutes old (so a concurrent mint is never
revoked between its two steps). A Secret creation that fails `AlreadyExists`
revokes the key it was about to store at once.

**Never logged.** The key is only in the Secret's data and the mint
response; events and logs name the prefix. The operator's own admin key comes
from the environment only.

Rejected: **one Secret per CR with every role's key.** Least privilege is per
workload: the Envoy that holds a `proxy` key should not also hold the
`dataplane` key of the servers. Rejected: **status as the ledger.** Status is
overwritten by any writer with `update` on `rangerjobs/status`, and a restore
of etcd from backup would make the operator forget keys that are still valid.

### API change: `APIKeysService`

`ranger apikey create` writes to the database directly (it is the bootstrap
path and stays so). The operator needs the same over the API, so a new
service, admin only:

- `CreateAPIKey(name, role, job, expires_at) → (api_key, key)`. The plaintext
  is returned once. **`admin` is refused**: an admin key can mint only scoped
  data-plane, routing and proxy keys, so revoking a leaked admin key ends its
  holder's admin access (admin keys are made only with database access,
  through `ranger apikey create`, or given to the server as its bootstrap
  admin key; see SECURITY.md). The name is at most 253 characters.
- `ListAPIKeys(name_prefix, include_revoked) → api_keys`. Never secrets.
- `RevokeAPIKey(prefix)`. Idempotent.

Each key records `created_by` (the minting principal: an API key's name and
prefix, or the JWT subject; `ranger apikey create` records `cli`), shown by
`ranger apikey list`, so everything a credential minted can be found and
revoked after it leaks.

## Decision 6 — reconcile semantics

Level-based and idempotent: every reconcile reads the CR (from the informer
cache), the Ranger job (`GetJobStatus`, which returns the stored spec and the
live status in one call) and its keys (`ListAPIKeys`), and moves Ranger and the
Secrets toward the CR. It never acts on what an event said changed.

1. Validate the spec into a `JobSpec` (`InvalidSpec` stops here).
2. Ensure the finalizer.
3. Resolve the job (create, own, adopt or refuse; Decision 3).
4. **Drift.** Compare the stored spec, description and the operator's labels
   with the desired ones (`proto.Equal`). For a `LEASED` job the server writes
   the resolved `lease_duration` and `task_ttl` into the stored spec at
   creation; a CR that leaves them unset takes the stored values, as
   `UpdateJob` itself does, so they are not drift. Any difference is written
   back with `UpdateJob` and the update mask `spec`, `description`, `labels`
   (labels merged: the operator's four keys over whatever else the job
   carries). When the CR's generation has not changed since the last sync, the
   difference came from outside: the operator emits a `DriftReverted` warning
   event and counts it (`ranger_operator_drift_reverted`). The CR is the
   source of truth.
5. Credentials (Decision 5).
6. Status from the `GetJobStatus` response; write it if it changed.
7. Requeue after the resync interval (`--resync-interval`, default 30s, with
   ±10% jitter), which is how out-of-band changes to the job are noticed: Ranger
   has no watch for job specs.

**Watches.** `RangerJob`s in the watched namespaces, and Secrets carrying
`app.kubernetes.io/managed-by=ranger-operator` (a label-selected informer, so
the operator never caches anyone else's Secrets), each mapped to its owning
CR. Deleting a credential Secret re-mints it within a second.

**Failures.** A Ranger call that fails `Unavailable`, `DeadlineExceeded`,
`Internal` or `Unknown` is `Synced=False, RangerUnavailable` (and `Ready`
False); nothing is deleted, and the CR is retried. Retries never stop — a
level-based controller that gives up leaves the CR wrong forever — but are
bounded in rate: per CR, exponential from 1 s to 5 min; overall, a token
bucket of 10 per second (burst 100). Every Ranger call has a 10 s timeout. A
refusal (`InvalidArgument`, `FailedPrecondition`, `AlreadyExists` on an
unowned job) is a condition, not a retry: it is re-evaluated on the next spec
change or resync. A Kubernetes write conflict (stale `resourceVersion`)
requeues at once.

## Decision 7 — RBAC and high availability

Namespace-scoped by default, like `kubernetesMembership`:

| Resource                           | Verbs                                    | Where                                                         |
| ---------------------------------- | ---------------------------------------- | ------------------------------------------------------------- |
| `rangerjobs.ranger.reliantlabs.io` | get, list, watch, update, patch          | each watched namespace                                        |
| `rangerjobs/status`                | get, update, patch                       | each watched namespace                                        |
| `rangerjobs/finalizers`            | update                                   | each watched namespace (owner refs with `blockOwnerDeletion`) |
| `secrets`                          | get, list, watch, create, update, delete | each watched namespace                                        |
| `events`                           | create, patch                            | each watched namespace                                        |
| `leases.coordination.k8s.io`       | get, create, update                      | the operator's own namespace                                  |

`operator.namespaces` (default: the release namespace) creates a Role and
RoleBinding per namespace; `operator.clusterWide: true` a ClusterRole and
ClusterRoleBinding instead (and the operator watches every namespace).
Cluster-wide is opt-in because `secrets` write access in every namespace is a
lot. Kubernetes RBAC cannot narrow Secret access by label: the operator can
read every Secret in a namespace it watches, even though its informer only
selects its own. `delete` on secrets is for a credential removed from the spec.

**Leader election.** One replica works at a time, holding a
`coordination.k8s.io/v1` Lease in its own namespace (lease 15 s, renew
deadline 10 s, retry 2 s, as client-go's defaults). A replica that loses the
lease exits, and Kubernetes restarts it as a follower. client-go's
`tools/leaderelection` is not used: its lock types import the typed
Clientset and with it the whole built-in scheme (Decision 8). The elector is
the same algorithm — read the Lease, take it if it is free or expired as
observed on the local clock, renew with an update conditional on
`resourceVersion` — in about 150 lines over the dynamic client.

(Revised, M2: the next paragraph overstated it; see "What the Lease now
guarantees" below.) Correctness never depends on the lease. Every Ranger write is idempotent or
conditional (create-if-absent by name, labels checked before writes), every
Secret write is conditional on `resourceVersion`, and the orphan sweep revokes
any key a racing replica minted and lost. Two replicas briefly both leading
(a paused leader) cost duplicate work, never a wrong state. Leader election is
there to avoid that work and the API-server load.

## Decision 8 — dependency weight

As kubernetes-membership.md Decision 7: client-go enters only
`internal/operator/...` (and the `ranger` binary through `cmd/ranger/cmd`),
never `pkg/...`, and no package of the operator imports
`k8s.io/client-go/kubernetes/...`, `informers`, `tools/leaderelection`,
`tools/events`, `dynamic/dynamicinformer` or `sigs.k8s.io/controller-runtime`
— each drags in the full built-in scheme. A test (`deps_test.go`, as for
membership) fails the build if one creeps in.

What it uses: the `dynamic` client (unstructured objects, no scheme) for
`RangerJob`s, Secrets, Events and Leases, converted to and from Go types
(`k8s.io/api/core/v1`, already linked by the membership source,
`coordination/v1`) with `runtime.DefaultUnstructuredConverter`;
`tools/cache` informers over `cache.ListWatch`; `util/workqueue`'s typed
rate-limited queue; `tools/record` for events.

Rejected: **controller-runtime.** It provides the manager, cache, leader
election, metrics and probes in one; it also registers client-go's scheme,
adds ~20 MB (measured above) and a framework whose abstractions (a cache per
GVK, a client that reads from the cache) a single-resource controller does not
need. Rejected: **a typed client with a hand-registered scheme for
`RangerJob`.** It needs generated DeepCopy for the CRD types (a code generator
in the build) for no gain over decoding unstructured objects.

## Configuration (`ranger operator`)

| Flag / env                                              | Default           | Meaning                                                                                                      |
| ------------------------------------------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------ |
| `--ranger` / `RANGER_URL`                               | required          | Control plane URL the operator calls.                                                                        |
| `RANGER_API_KEY`                                        | required          | Admin key. Environment only.                                                                                 |
| `--advertise-url` / `RANGER_OPERATOR_ADVERTISE_URL`     | `--ranger`        | URL written into Secrets as `RANGER_URL` (apps may reach Ranger through a different name than the operator). |
| `--namespaces` / `RANGER_OPERATOR_NAMESPACES`           | own namespace     | Comma-separated namespaces to watch, or `*`.                                                                 |
| `--leader-elect` / `RANGER_OPERATOR_LEADER_ELECT`       | `true`            | Take a Lease before working.                                                                                 |
| `--lease-name` / `RANGER_OPERATOR_LEASE_NAME`           | `ranger-operator` | The Lease's name.                                                                                            |
| `--lease-namespace` / `POD_NAMESPACE`                   | required          | The operator's own namespace (the Lease; the default watch).                                                 |
| `--resync-interval` / `RANGER_OPERATOR_RESYNC_INTERVAL` | `30s`             | How often each CR is compared with Ranger.                                                                   |
| `--workers` / `RANGER_OPERATOR_WORKERS`                 | `4`               | Concurrent reconciles (never two for one CR).                                                                |
| `--allow-job-namespace-override`                        | `false`           | Honor `spec.jobNamespace` (Decision 3).                                                                      |
| `--admin-addr` / `RANGER_OPERATOR_ADMIN_ADDR`           | `:9005`           | `/healthz`, `/readyz` (informers synced, leading or standing by), `/metrics`.                                |
| `--kubeconfig` / `RANGER_KUBECONFIG`                    | in-cluster        | Development only; `$KUBECONFIG` is ignored, as for the server.                                               |

## Testing

- `internal/operator/v1alpha1`: the CRD YAML and the Go types agree
  (reflection test); spec → `JobSpec` mapping, defaulting and validation
  (table tests).
- `internal/operator`: the reconciler against an in-memory fake Ranger API
  (jobs and keys, with injectable failures) and client-go's fake dynamic
  client: create, adopt / refuse / owned elsewhere, drift reverted and
  reported, fixed-field conflict, Ranger unavailable (no deletion, condition),
  finalizer with both deletion policies, key minting, Secret deleted →
  re-mint, key revoked outside → re-mint, job recreated → re-mint, role
  change, rotation with and without grace, orphan sweep, foreign Secret
  refused; leader election (acquire, renew, steal an expired lease, lose it);
  the controller (informer events enqueue the right CR, a Secret event maps to
  its owner).
- `internal/handlers/apikeys` and `internal/store`: minting, listing and
  revoking through the API, admin refusal, role and scope checks, `created_by`
  (real Postgres).
- Integration (`-tags integration`): the reconciler against the real control
  plane (composition graph, Postgres, API keys) and a fake Kubernetes: a CR
  becomes a job, its keys authenticate with exactly their roles, an
  out-of-band `UpdateJob` is reverted, deletion deletes and revokes.
- End to end on k3d (`scripts/test-operator-k3d.sh`, Go wrapper
  `e2e/kubernetes`, `RANGER_E2E_K3D=1`; CI in `build-images.yml` beside the
  membership test): the chart with `operator.enabled` and
  `kubernetesMembership.enabled`; a `RangerJob` with `membershipSource:
kubernetes` over the `examples/envoy` backend and credentials for `routing`
  and `proxy`; asserts the job exists with the spec, the Secrets exist and
  their keys authenticate (`GetAssignment`), status goes Ready with live tasks,
  an out-of-band `UpdateJob` is reverted, a spec edit propagates, an immutable
  field edit is refused at admission, rotation re-mints, and deleting the CR
  deletes the job and revokes the keys (the old key is rejected).

## Implementation notes

Decisions refined while building it; each is reflected in the code and its
tests.

- **Refusals while deleting are retried.** A refusal (for example a server
  error classified `InvalidArgument`) during finalization keeps the finalizer
  and backs off: a deleted `RangerJob` has no spec edit to wait for.
- **Conflicts retry at once.** A stale `resourceVersion`, an object that
  vanished mid-reconcile, or a `CreateJob` that finds the job created
  concurrently (`AlreadyExists`, then re-read and judged by the ownership
  rules) requeue after 200 ms without backoff.
- **Rotation is recorded once every credential was examined.** A credential
  that is refused (a foreign Secret) does not make the others re-mint on every
  resync; while any credential is refused, the orphan sweep and the cleanup of
  removed credentials are skipped, since they would judge keys by Secrets that
  reconcile could not fully read.
- **A Secret missing from the cache is read from the API server before
  minting**, so the informer's lag behind the operator's own writes never costs
  a key.
- **Lost status degrades safely.** Status is a report, not the ledger. If it
  is lost (an etcd restore, a hand edit), retiring keys lose their grace and
  are revoked by the orphan sweep, and a set rotate annotation rotates once
  more: both err toward fewer valid keys.
- **Leadership loss exits the process** (`ranger operator` returns an error
  and Kubernetes restarts it as a follower); a graceful stop releases the
  Lease so the other replica takes over at once. The chart refuses more than
  one replica without leader election.
- **`GetJobStatus` returns `Job.labels`.** It reads the job through the
  store, not the generated CRUD path, and dropped them at first; the k3d
  end-to-end test caught it (the second reconcile saw an unowned job).
- **Measured weight** (release flags, `-trimpath -ldflags='-s -w'`):
  55.1 MB → 58.0 MB, +2.9 MB (+5.3%) for the operator, its dynamic client,
  informers, work queue and leader election, against +19.5 MB for forge's
  controller-runtime scaffold before any CRD.

## Revisions after review (PR #22)

An independent review found ways to leak keys without bound, names the
labels could not carry, an adoption path that needed no consent from Ranger's
side, writes that relied on there being one leader, and two operators able to
fight over one resource. Each item below changes a decision above; where they
disagree, this section wins. Every H and M item has a test that fails on the
first version.

### H1 — a failed Secret write never leaks keys without bound

The first version minted a key, then wrote its Secret; when the write failed
with anything but `AlreadyExists` (a ResourceQuota, an admission policy, an
invalid label), the key stayed valid, the reconcile returned before the orphan
sweep, and every retry minted another. Past `ListAPIKeys`' 10,000-row cap the
finalizer could no longer list the keys, and the `RangerJob` stayed
`Terminating` forever.

- A key whose Secret write fails is **revoked at once**, best effort; what
  that misses, the sweep collects.
- The orphan **sweep runs on every reconcile that got as far as listing the
  keys**, also when a credential failed or was refused (it runs in a `defer`).
  Its two-minute grace protects mints in flight; it reads the Secrets live
  (M2b), so a failed credential no longer makes its view unreliable.
- `ListAPIKeys` is **paginated** (`page_size`, at most 1,000, and an opaque
  `page_token`; keyset order by `created_at`, `prefix`, so revoking keys
  between pages skips none) and has **no total cap**. The operator and the
  finalizer walk every page; finalization revokes page by page, so no number
  of keys can block it.

Bound: with these, a credential whose Secret can never be written holds at
most one live key per retry within the sweep's grace — with the controller's
backoff (1 s doubling to 5 min) about 8 keys at the start, then at most one
per backoff period, each revoked at once or swept two minutes later.

### H2 — names of any length

Kubernetes allows 253-character resource names; label values hold 63. The
first version put the `RangerJob`'s name in a job label (`owner-name`) and in
a Secret label (`ranger.reliantlabs.io/rangerjob`), so a long name — exactly
the case `spec.jobName` exists for — failed every write.

- Jobs carry `ranger.reliantlabs.io/managed-by`, `owner-uid`,
  `owner-namespace` (a namespace is at most 63) and `operator-instance` (M4);
  **`owner-name` is dropped**. The UID is the marker; messages name the owner
  by namespace and UID.
- Secrets are labelled `ranger.reliantlabs.io/rangerjob-uid: <uid>` (36
  characters) instead of the name; the controller maps a Secret to its
  `RangerJob` through its controller owner reference.
- Key names are `rangerjob/<instance>/<uid>/<secretName>`, up to 364
  characters, so `CreateAPIKeyRequest.name` allows 512.
- Every label and annotation the operator writes is checked with
  apimachinery's validation functions in tests, and the test Ranger enforces
  the API's own protovalidate rules.

### M1 — adoption needs consent from Ranger's side

Adoption needed only `create` on `rangerjobs` in a matching namespace. With the
Kubernetes `default` namespace watched, every job created with the CLI in
Ranger's `default` namespace could be adopted, and its keys minted.

Adoption now needs **both**:

- the `RangerJob` annotation `ranger.reliantlabs.io/adopt: "true"` (the
  Kubernetes side asks), and
- the job label `ranger.reliantlabs.io/adoptable-by: <the RangerJob's UID>`,
  set by a Ranger admin (the Ranger side consents, to that one resource):
  `ranger job allow-adoption <namespace>/<name> --rangerjob-uid <uid>`. The
  `AdoptionRefused` message prints the command with the UID filled in.

The UID makes the consent unforgeable and specific: it names one resource
that already exists, not anyone who can create one with a given name later.
The adoption write is conditional on both labels (M2a) and removes
`adoptable-by`. Rejected: consent by namespace or name (`adoptable-by:
shop.cart`) — any later resource of that name would inherit it, and names do
not fit in a label value (H2).

### M2 — what depends on a single leader, precisely

The first version said correctness never depends on the Lease. It did: the
ownership check and the write that followed were two calls, and the orphan
sweep read Secrets from a cache. Now:

- **(a) Conditional job writes.** `UpdateJobRequest` and `DeleteJobRequest`
  gain `expected_labels`: the write applies only if, when it is made, every
  listed label has the given value (`""`: the label is absent); otherwise
  `FailedPrecondition`. It is checked and written in one transaction, under
  the row lock. Every operator write names `owner-uid` (adoption: `owner-uid`
  absent and `adoptable-by` = this UID). Rejected: a revision or etag on
  `Job` — it serializes every writer of the job, including the drift the
  operator exists to revert, while the precondition the operator needs is
  exactly "still mine".
  A `RangerJob` that finds its job owned by someone else, or unowned, while
  holding keys scoped to that job's id **revokes them**: a key must not
  outlive the ownership it was minted under.
- **(b) The sweep reads Secrets live.** Right before sweeping, the operator
  lists the `RangerJob`'s Secrets from the API server (by its UID label), not
  the cache, and abandons the sweep if more than half the grace has passed
  since that list.
- **(c) The old leader stops first.** Each renewal attempt's deadline is the
  last successful renewal plus the renew deadline (10 s), as client-go does,
  not a fresh timeout per attempt; a leader that cannot renew by then stops
  reconciling and exits. Another replica takes the Lease only once it has
  observed it unchanged for the lease duration (15 s) on its own clock, so the
  old leader has stopped by then unless its clock runs more than 1.5× slow or
  it is paused.

What the Lease now guarantees, and what does not depend on it:

| Without a single leader (a paused or partitioned old leader acting late) | Outcome                                                                                                                                                                                |
| ------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Take over, change or delete a job another `RangerJob` owns               | **Impossible**: every job write is conditional on `owner-uid` (M2a).                                                                                                                   |
| Overwrite a Secret another writer changed                                | **Impossible**: Secret writes are conditional on `resourceVersion`.                                                                                                                    |
| Two `RangerJob` reconciles mint for one credential                       | Possible; the loser's key is revoked (H1) or swept. Bounded.                                                                                                                           |
| Revoke a key a newer leader just stored                                  | Only if the old leader pauses for more than half the sweep's grace (one minute) between listing Secrets and revoking: the sweep checks the time before each revocation. Not prevented. |
| Two leaders revert drift                                                 | Both write the same desired state; idempotent.                                                                                                                                         |

So the Lease is for efficiency and for the last row; the rest holds without
it.

### M3 — keys are minted for a job id, not a name

`CreateAPIKeyRequest` scopes a key by `job` (a name) **or** `job_id` (a
`oneof`); the operator passes the id it read, and the server refuses an id
that does not exist (NotFound). A job deleted and recreated between the
operator's read and the mint can no longer receive a key meant for its
predecessor.

### M4 — operator instances

Two operators over one namespace (two releases, or a cluster-wide and a
namespaced one) reconciled the same resource with one finalizer and fought
forever.

- Each operator has an **instance** name (`--instance`,
  `RANGER_OPERATOR_INSTANCE`; Helm `operator.instance`, default the release
  name; a DNS label of at most 40 characters).
- A `RangerJob` may name one: `spec.operatorInstance` (immutable). Only that
  instance reconciles it.
- A `RangerJob` that names none is **claimed** by the first instance with
  `--claim-unassigned` (default true; Helm `operator.claimUnassigned`) that
  adds its finalizer, `ranger.reliantlabs.io/finalizer.<instance>`; the
  write is conditional on `resourceVersion`, so of two instances racing one
  wins and the other, re-reading, sees the claim and leaves the resource
  alone. The claimant also records the annotation
  `ranger.reliantlabs.io/operator-instance`. Every operator ignores a
  resource carrying another instance's finalizer.
- The instance is part of key names, a label on Secrets (and the operator's
  Secret informer selects on it) and the job label `operator-instance`. The
  operator also filters the Secret watch by that selector itself, events of
  objects only: the bookmark that ends client-go's streaming initial list
  carries no labels, and filtering it out left the informer unsynced on a
  real API server (the k3d test caught it; the fake client does not stream).

### L1–L9

- **L1** Finalization finds the job by `status.job` (id, namespace, name)
  when set, not by the identity recomputed from the operator's current flags.
- **L2** Rotation grace lives in Ranger: `RevokeAPIKeyRequest.at` revokes a
  key at a future time (its `expires_at` becomes the earlier of the two), so a
  replaced key expires server-side even if the status write that reported it
  is lost. The sweep never revokes a key that already has an expiry.
  `status.retiringKeys` is now a report derived from the key list.
- **L3** `Job.labels` keys are checked exactly as Kubernetes' qualified names:
  an optional DNS-subdomain prefix of at most 253 characters, and a name of at
  most 63; a test compares the check with apimachinery's `IsQualifiedName`.
- **L4** `GetJobStatus` returns `Job.labels` to admins only.
- **L5** The operator's HTTP client, and the SDK's default client, refuse
  redirects: the API key header must never follow a 307/308 to another host.
- **L6** The chart uses the `Recreate` strategy when `operator.leaderElect`
  is false, so a rollout never runs two operators.
- **L7** A full-replace `UpdateJob` (no mask, or `*`) keeps the stored labels:
  an old client that does not know `labels` must not erase the operator's
  ownership marker. Name `labels` in the mask to change them.
- **L8** `deps_test.go` guards `./cmd/ranger` too.
- **L9** A namespace user who may create `RangerJob`s gets an admin's control
  over their job's spec. An **operator policy** bounds it:
  `--policy-load-sources` (default `rangelet,router,none`: `prometheus`, which
  sends a free-form PromQL query to a shared Prometheus, must be enabled
  explicitly), `--policy-max-replicas` (default 4),
  `--policy-min-rebalance-interval` (default 10s) and
  `--policy-min-task-ttl` (default 5s). A spec outside it is refused with
  reason `PolicyViolation`. Helm: `operator.policy.*`.
