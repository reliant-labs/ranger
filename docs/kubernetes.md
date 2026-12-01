# Install Ranger on Kubernetes

The chart in [`charts/ranger`](../charts/ranger) runs the Ranger control plane. Your application tasks run separately and register with Ranger through the SDK. The chart does not install Postgres or require Forge on the cluster. This chart is how Ranger is deployed: Forge builds the image and runs the local development environment (`deploy/kcl/dev`), and is not part of the deployment.

## Install

1. Provision a Postgres database and create a namespace. In that namespace, provision a Secret named `ranger-db` with a `DATABASE_URL` key containing the connection string. Use the database's required TLS settings (for example, `sslmode=verify-full` with a trusted CA).
2. Install the chart. For an unpublished build, replace `IMAGE_REPO` and `IMAGE_TAG` with an image accessible to the cluster; the default image tag is only available once it is published.

   ```sh
   kubectl create namespace ranger
   helm upgrade --install ranger ./charts/ranger -n ranger --wait --timeout 6m \
     --set database.existingSecret=ranger-db \
     --set image.repository=IMAGE_REPO --set image.tag=IMAGE_TAG
   ```

   A pre-install/pre-upgrade Job runs `ranger db migrate up` before the Deployment changes. The server never auto-migrates. For a separate database role with DDL permissions, set `migration.existingSecret` (and `migration.secretKey` if needed). If your own release pipeline runs migrations, disable the hook with `migration.enabled=false`. Helm rollback or uninstall does not reverse migrations or delete Postgres data; use backward-compatible migrations so old pods can serve during a rollout.

3. Bootstrap an admin key from an authorized terminal. This prints a credential once; store it in your secret manager, not in Helm values or logs.

   ```sh
   kubectl -n ranger exec deploy/ranger-ranger -- \
     /app/ranger apikey create --name bootstrap --role admin
   kubectl -n ranger port-forward svc/ranger-ranger 8080:8080
   ```

   Follow the job and application steps in [Getting started](getting-started.md). In-cluster clients can use `http://ranger-ranger.ranger.svc.cluster.local:8080` in a trusted network; use TLS for production traffic. Configure any TLS ingress to support long-lived streaming RPCs, including an idle timeout that accommodates Ranger's watch keepalives. Keep administrative clients and keys out of publicly exposed networks.

## Availability and upgrades

Two control-plane replicas are the default. They share Postgres, and one holds the assignment lease for each job. Readiness gates traffic; rolling updates keep available pods serving, and a disruption budget allows at most one voluntary eviction at a time. Kubernetes tries to spread replicas across nodes, but a single-node cluster does not test node-level availability. Postgres availability remains your responsibility. Ranger tracks application tasks by heartbeat, not by watching Kubernetes Pods.

The private pre-release builds that used `slicelet` terminology are an exception to in-place rolling upgrades. Stop those old server replicas before running the rename migration, and update JSON clients and SDKs together. See [Pre-release range rename](range-rename.md).

Applications that have received an assignment can continue routing on it while Ranger is unavailable. This does not make a dead application task reachable or guarantee exclusive ownership. See [SECURITY.md](../SECURITY.md) for credential scope and trust boundaries.

Use `scripts/test-helm-k3d.sh` for a disposable local smoke test with the real production image, Postgres, install, upgrade, and assignment-leader loss. It runs the three example application tasks and load client on the host, outside k3d, so their network addresses do not change when a control-plane pod is replaced. This is not a multi-node or ingress test.

The script requires Docker with `docker image save --platform` support (API 1.48+), k3d, kubectl, Helm, Go, Python 3, jq, curl and OpenSSL. For a Docker host with exhausted automatic subnets, set `K3D_SUBNET` to an unused subnet. Set `RANGER_TEST_PORT_BASE` if the default example-task ports (19381–19383) are in use.
