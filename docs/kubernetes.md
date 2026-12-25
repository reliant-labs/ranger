# Install Ranger on Kubernetes

The chart in [`charts/ranger`](../charts/ranger) runs the Ranger control plane. Your application tasks run separately and register with Ranger through the SDK. The chart does not install Postgres or require Forge on the cluster. This chart is how Ranger is deployed: Forge builds the image and runs the local development environment (`deploy/kcl/dev`), and is not part of the deployment. The published image, `ghcr.io/reliant-labs/ranger`, runs on `linux/amd64` and `linux/arm64`.

## Install

1. Provision a Postgres database and create a namespace. In that namespace, provision a Secret named `ranger-db` with a `DATABASE_URL` key containing the connection string. Use the database's required TLS settings (for example, `sslmode=verify-full` with a trusted CA).
2. Install the chart. Releases after v0.8.0 publish it as an OCI chart, `oci://ghcr.io/reliant-labs/charts/ranger`, versioned like the release without the `v`; each chart installs its own release's image. The chart includes the `RangerJob` CRD, in `crds/`.

   ```sh
   kubectl create namespace ranger
   helm upgrade --install ranger oci://ghcr.io/reliant-labs/charts/ranger --version VERSION \
     -n ranger --wait --timeout 6m \
     --set database.existingSecret=ranger-db
   ```

   The commands below install from a checkout instead. To use the published chart, replace `./charts/ranger` with the OCI reference and `--version`.

   From a checkout, or for an unpublished build, replace `IMAGE_REPO` and `IMAGE_TAG` with an image accessible to the cluster; the default image tag is only available once it is published.

   ```sh
   helm upgrade --install ranger ./charts/ranger -n ranger --wait --timeout 6m \
     --set database.existingSecret=ranger-db \
     --set image.repository=IMAGE_REPO --set image.tag=IMAGE_TAG
   ```

   A pre-install/pre-upgrade Job runs `ranger db migrate up` before the Deployment changes. The server never auto-migrates. For a separate database role with DDL permissions, set `migration.existingSecret` (and `migration.secretKey` if needed). If your own release pipeline runs migrations, disable the hook with `migration.enabled=false`. Helm rollback or uninstall does not reverse migrations or delete Postgres data; use backward-compatible migrations so old pods can serve during a rollout.

   **Postgres 14 and older** let every role create in schema `public`, including the `forge_dash` role the migration creates. While that role cannot log in (its default, and Ranger grants it nothing) the migration only warns. To clear the warning, and before ever letting the role log in, run as the schema's owner or a superuser `REVOKE CREATE ON SCHEMA public FROM PUBLIC;`, then `GRANT CREATE ON SCHEMA public TO <ranger user>;` if Ranger's database user is neither.

3. Get an admin key. Either give the install one of your own, or make one afterwards.

   **In the install itself** (releases after v0.8.0). Before step 2, put a new key in a Secret, and add `--set bootstrapAdminKey.existingSecret=ranger-admin-key` to the install. The server registers it when it starts; nothing has to `exec` into the cluster.

   ```sh
   kubectl -n ranger create secret generic ranger-admin-key \
     --from-literal=RANGER_API_KEY="$(docker run --rm ghcr.io/reliant-labs/ranger:vVERSION apikey generate)"
   ```

   Whoever can write that Secret becomes a Ranger admin at the next server restart; see [the bootstrap admin key](../SECURITY.md#the-bootstrap-admin-key) for that, and for rotating it.

   **Afterwards,** from an authorized terminal. This prints a credential once; store it in your secret manager, not in Helm values or logs.

   ```sh
   kubectl -n ranger exec deploy/ranger-ranger -- \
     /app/ranger apikey create --name bootstrap --role admin
   ```

   Then reach the server:

   ```sh
   kubectl -n ranger port-forward svc/ranger-ranger 8080:8080
   ```

   Follow the job and application steps in [Getting started](getting-started.md). In-cluster clients can use `http://ranger-ranger.ranger.svc.cluster.local:8080` in a trusted network; use TLS for production traffic. Configure any TLS ingress to support long-lived streaming RPCs, including an idle timeout that accommodates Ranger's watch keepalives. Keep administrative clients and keys out of publicly exposed networks.

## Kubernetes membership

By default a job's members are the tasks whose Rangelets heartbeat. A job can instead take its members from a Kubernetes Service: the job's leader watches the Service's EndpointSlices, so a deleted Pod leaves the job in about a second rather than after `task_ttl`, and the application needs no Rangelet to be a member. The design and its failure behavior are in [Kubernetes membership](design/kubernetes-membership.md).

Enable it in the chart. This creates a ServiceAccount for the server, mounts its token into the server Pods (otherwise the token is not mounted), and grants read access in the namespaces you list:

```sh
helm upgrade --install ranger ./charts/ranger -n ranger --reuse-values \
  --set kubernetesMembership.enabled=true \
  --set kubernetesMembership.namespaces={shop}
```

With no `namespaces`, the release namespace is used. The list is also the server's allowlist (`RANGER_KUBERNETES_NAMESPACES`): a job spec naming any other namespace is refused when it is written. Each namespace must exist at install time, and `extraEnv` cannot override the variable.

A job then names the Service to watch:

```json
{
  "membershipSource": "kubernetes",
  "membershipSourceParams": {
    "namespace": "shop",
    "service": "cart",
    "port": "http"
  }
}
```

`namespace` and `service` are required. `port` is the Service port's name and may be omitted when the Service has one port. `address_type` is `IPv4` (default) or `IPv6`. `managed_by` is the controller whose slices are read (below). Members are the Service's ready Pods (task id is the Pod name); a terminating Pod that is still serving moves to DRAINING so its ranges move away at once. Heartbeats from Rangelets on such a job only record load and the applied generation, and `LEASED` consistency is refused, because a lease needs the task itself to renew it.

**RBAC.** The chart grants `list` and `watch` on `discovery.k8s.io` `endpointslices` and nothing else (no `get`, which the watch never issues; no Pods, no Secrets): a Role and RoleBinding in each listed namespace. Setting `kubernetesMembership.clusterWide=true` instead creates a ClusterRole and ClusterRoleBinding and sets the allowlist to `*`, so any job may watch any namespace. It is off by default and cannot be combined with `namespaces`.

**Failure behavior.** Membership fails static. Before the first sync (the API server unreachable, RBAC missing) Ranger keeps the current assignment and does not rebalance; once synced, an unreachable API server leaves the job on its last known members while client-go retries, and if the watch stays failing and silent for longer than `task_ttl` rebalancing pauses (the assignment stands) until it recovers; an empty Service leaves the assignment standing; and if, within one `task_ttl`, more than half of the members leave without draining (a selector typo, a readiness probe failing fleet-wide), they are held for `task_ttl` before eviction. Watch these with `ranger_membership_source_errors{source="kubernetes"}`, `ranger_membership_source_last_sync_age{job}` (seconds since the last word from the API server, watch bookmarks included; it stays within a few minutes on a healthy, quiet Service), and `ranger_membership_guard_holds`.

**Security.** A watched namespace's EndpointSlices decide which addresses a job routes to, so whoever may create EndpointSlices there is inside the trust boundary. Ranger reads only slices labelled `endpointslice.kubernetes.io/managed-by=endpointslice-controller.k8s.io` (Kubernetes' own controller, as kube-proxy does), so a slice that merely names the Service is ignored. Kubernetes' default roles grant `create` on `endpointslices` to no ordinary user; keep it that way in watched namespaces. If another controller (a mesh, a multi-cluster importer) produces the Service's slices, name it in `membership_source_params.managed_by`, or set `"*"` to read slices whatever manages them.

## The operator (`RangerJob`)

Instead of creating jobs and keys with the API, a platform team can declare a job next to the application, in its Helm chart or GitOps repository, as a `RangerJob` resource. `ranger operator` creates the Ranger job, keeps it equal to the resource (a change made through the API is reverted at the next resync), and writes job-scoped API keys to Secrets the application takes with `envFrom`. The design, with the alternatives it rejected, is in [Kubernetes operator](design/operator.md).

**Install.** The operator authenticates to Ranger with an **admin** key (it can mint only scoped `dataplane`, `routing` and `proxy` keys itself, never an admin key). On a first install, point it and the server's `bootstrapAdminKey` at one Secret, and the operator works from the start:

```sh
helm upgrade --install ranger ./charts/ranger -n ranger --wait --timeout 6m \
  --set database.existingSecret=ranger-db \
  --set bootstrapAdminKey.existingSecret=ranger-admin-key \
  --set operator.enabled=true --set operator.apiKey.existingSecret=ranger-admin-key \
  --set kubernetesMembership.enabled=true --set 'kubernetesMembership.namespaces={shop}' \
  --set 'operator.namespaces={shop}'
```

To add the operator to an existing release, it can have a key of its own instead:

```sh
kubectl -n ranger create secret generic ranger-operator-key \
  --from-literal=RANGER_API_KEY="$(kubectl -n ranger exec deploy/ranger-ranger -- \
    /app/ranger apikey create --name operator --role admin)"

helm upgrade --install ranger ./charts/ranger -n ranger --reuse-values \
  --set kubernetesMembership.enabled=true --set 'kubernetesMembership.namespaces={shop}' \
  --set operator.enabled=true --set operator.apiKey.existingSecret=ranger-operator-key \
  --set 'operator.namespaces={shop}'
```

The chart installs the `RangerJob` CRD from `charts/ranger/crds/` and runs two operator replicas, one of which holds a Lease and works. `operator.namespaces` (default: the release namespace) are the namespaces whose `RangerJob`s are reconciled; `operator.clusterWide=true` watches every namespace instead. Other values: `operator.rangerURL` (default: this release's Service), `operator.advertiseURL` (the URL written into Secrets, when applications reach Ranger by another name), `operator.resyncInterval` (default `30s`), `operator.workers`, `operator.allowJobNamespaceOverride`, `operator.leaderElect`.

**Declare a job.** A complete example, routed by Envoy and `ranger extproc` with no code in the application:

```yaml
apiVersion: ranger.reliantlabs.io/v1alpha1
kind: RangerJob
metadata:
  name: cart
  namespace: shop
spec:
  membershipSource: kubernetes # the ready Pods of Service shop/cart are the tasks
  membershipSourceParams:
    port: http
  loadSource: router # load measured by ranger extproc
  rebalanceInterval: 30s
  credentials:
    - role: proxy # for ranger extproc: read assignments, report load
      secretName: cart-ranger-proxy
  # deletionPolicy: Delete (default) deletes the Ranger job with this resource
```

```sh
kubectl -n shop get rangerjob cart
# NAME   JOB    READY   SYNCED   GENERATION   LIVE   IMBALANCE   AGE
# cart   cart   True    True     4            3      1.02        2m
```

The Ranger job is `shop/cart` (the resource's namespace and name; `spec.jobName` overrides the name). The `kubernetes` membership source always watches a Service in the resource's own namespace, named by `membershipSourceParams.service` (default: the resource's name). Every other field mirrors the job spec in camelCase, with durations as strings (`taskTTL: 15s`); unset fields take the server's defaults. `consistency`, `leaseDuration` and `hash` are fixed when the job is created and cannot be changed on the resource.

Each credential's Secret holds `RANGER_API_KEY`, `RANGER_URL`, `RANGER_NAMESPACE` and `RANGER_JOB`, so the extproc container needs only:

```yaml
containers:
  - name: extproc
    image: ghcr.io/reliant-labs/ranger:v0.4.0
    args: [extproc, --routes, /etc/ranger/routes.yaml]
    envFrom:
      - secretRef:
          name: cart-ranger-proxy
```

[examples/kubernetes](../examples/kubernetes) has the full manifests (route table, extproc Deployment and Service, Envoy). In an Istio mesh, the chart's `istio` values wire `ranger extproc` into the sidecars and gateways for you: [Ranger in an Istio mesh](istio.md).

**Credentials.** Roles are `dataplane` (servers that heartbeat: a Rangelet or `ranger sidecar`), `routing` (read-only routers) and `proxy` (routers that report load). Each key is scoped to the job and named `rangerjob/<operator instance>/<resource uid>/<secretName>` in `ranger apikey list`. A deleted Secret, or a key revoked with `ranger apikey revoke`, is re-minted within seconds; a Secret that exists and was not created by this resource is never overwritten (`CredentialConflict`). To rotate every key, change an annotation:

```sh
kubectl -n shop annotate rangerjob cart ranger.reliantlabs.io/rotate="$(date +%s)" --overwrite
```

The old keys are revoked at once, or after `spec.credentialRotationGrace` (for example `10m`, long enough for `kubectl rollout restart`, since Pods read `envFrom` only when they start).

**Ownership and deletion.** Jobs the operator creates carry the label `ranger.reliantlabs.io/owner-uid` (the resource's UID). A job of the same name that already exists and is not owned is refused (`AdoptionRefused`). Adopting it takes both sides' consent: annotate the resource `ranger.reliantlabs.io/adopt: "true"`, and have a Ranger admin label the job with the resource's UID, which the `AdoptionRefused` message prints: `ranger job allow-adoption shop/cart --rangerjob-uid <uid>` (run where `DATABASE_URL` is set, for example `kubectl -n ranger exec deploy/ranger-ranger -- /app/ranger job allow-adoption ...`). The adopted job is rewritten to the resource's spec. A job another resource owns is never touched (`OwnedElsewhere`). Deleting the resource deletes the job (`deletionPolicy: Delete`; its tasks rejoin a recreated job at once, and routers keep their last assignment meanwhile) or releases it, unlabelled and still running (`Retain`), and revokes its keys either way; the Secrets are garbage-collected with the resource. While Ranger is unreachable a deleted resource waits in `Terminating`. If the control plane is gone for good, remove the finalizer (`kubectl patch rangerjob cart --type=merge -p '{"metadata":{"finalizers":null}}'`) and revoke its keys by hand.

**Status.** `Synced` says whether the job and every credential match the spec; when it is `False` its reason says why: `RangerUnavailable`, `Unauthorized` (the operator's key was refused), `InvalidSpec`, `PolicyViolation` (outside the operator's policy, below), `Rejected` (the server refused the spec), `FixedFieldConflict`, `AdoptionRefused`, `OwnedElsewhere`, `CredentialConflict`. `Ready` is `True` once the job is synced, has an assignment and has live tasks. Out-of-band changes reverted are reported as `DriftReverted` events. The operator's admin port (9005) serves `/healthz`, `/readyz` and `/metrics` (`ranger_operator_*`).

**Policy.** Whoever may create a `RangerJob` controls that job's spec, so the operator bounds it: `operator.policy.loadSources` (default `[rangelet, router, none]`; add `prometheus` to allow the Prometheus load source, whose free-form query the server sends to a shared Prometheus), `operator.policy.maxReplicas` (default 4), `operator.policy.minRebalanceInterval` (default `10s`) and `operator.policy.minTaskTTL` (default `5s`). A spec outside it is refused with `PolicyViolation`.

**Several operators.** Each operator release is an instance, named by `operator.instance` (default: the release name). A `RangerJob` may name the instance that reconciles it with `spec.operatorInstance` (immutable); one that names none is claimed by the first instance with `operator.claimUnassigned: true` (the default), which adds its finalizer `ranger.reliantlabs.io/finalizer.<instance>`. Other instances leave a claimed resource alone, so two releases watching one namespace, or a cluster-wide and a namespaced one, never fight. Give a second release `claimUnassigned: false` unless you want unassigned resources split between them.

**Upgrading the CRD.** Helm installs `crds/` on the first install and **never upgrades or deletes it**: deleting the CRD would delete every `RangerJob` and, with the default policy, every job. When a release notes a CRD change, apply it before upgrading the chart:

```sh
kubectl apply --server-side -f charts/ranger/crds/
# or, from the published chart:
helm show crds oci://ghcr.io/reliant-labs/charts/ranger --version VERSION | kubectl apply --server-side -f -
```

**RBAC.** In each watched namespace: `rangerjobs` get, list, watch, update, patch (and `rangerjobs/status`, `rangerjobs/finalizers`), `secrets` get, list, watch, create, update, delete, and `events` create, patch; a Lease in the release namespace. Kubernetes cannot narrow Secret access by label, so the operator can read every Secret in the namespaces it watches; anyone who may create `RangerJob`s there may obtain keys for that namespace's jobs. See [SECURITY.md](../SECURITY.md#kubernetes-operator-ranger-operator).

`scripts/test-operator-k3d.sh` (`RANGER_E2E_K3D=1 go test -tags e2e ./e2e/kubernetes/...`) tests all of this on a disposable k3d cluster.

## Apps in other languages: the adapter sidecar

An application that is not written in Go runs `ranger adapter` as a second
container in its pod. The adapter serves Ranger's router and rangelet over a
unix socket on a shared `emptyDir`, and takes its key from a `RangerJob`
credential Secret through `envFrom`. The full pod spec, with its probes,
drain timing and socket permissions, is in
[adapter.md](adapter.md#kubernetes).

## Availability and upgrades

Two control-plane replicas are the default. They share Postgres, and one holds the assignment lease for each job. Readiness gates traffic; rolling updates keep available pods serving, and a disruption budget allows at most one voluntary eviction at a time. Kubernetes tries to spread replicas across nodes, but a single-node cluster does not test node-level availability. Postgres availability remains your responsibility. Ranger tracks application tasks by heartbeat by default; [Kubernetes membership](#kubernetes-membership) is an opt-in alternative that watches a Service's EndpointSlices instead.

The private pre-release builds that used `slicelet` terminology are an exception to in-place rolling upgrades. Stop those old server replicas before running the rename migration, and update JSON clients and SDKs together. See [Pre-release range rename](range-rename.md).

Applications that have received an assignment can continue routing on it while Ranger is unavailable. This does not make a dead application task reachable or guarantee exclusive ownership. See [SECURITY.md](../SECURITY.md) for credential scope and trust boundaries.

Use `scripts/test-helm-k3d.sh` for a disposable local smoke test with the real production image, Postgres, install, upgrade, and assignment-leader loss. It runs the three example application tasks and load client on the host, outside k3d, so their network addresses do not change when a control-plane pod is replaced. This is not a multi-node or ingress test.

`scripts/test-k8s-membership-k3d.sh` tests Kubernetes membership the same way: the chart with `kubernetesMembership.enabled`, the unmodified `examples/envoy` backend as a three-replica Deployment behind a Service, and assertions that every Pod becomes a task, that `kubectl delete pod` drains the Pod and removes it within seconds of a two-minute `task_ttl`, and that a scale-up joins. `RANGER_E2E_K3D=1 go test -tags e2e ./e2e/kubernetes/...` runs it from Go. Outside a cluster (development), point the server at a cluster with `RANGER_KUBECONFIG` (it does not read `$KUBECONFIG`).

The script requires Docker with `docker image save --platform` support (API 1.48+), k3d, kubectl, Helm, Go, Python 3, jq, curl and OpenSSL. For a Docker host with exhausted automatic subnets, set `K3D_SUBNET` to an unused subnet. Set `RANGER_TEST_PORT_BASE` if the default example-task ports (19381–19383) are in use.
