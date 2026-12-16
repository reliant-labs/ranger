# Kubernetes: a RangerJob and an Envoy + `ranger extproc` Deployment

Declare a Ranger job next to the application and let `ranger operator` create
it, keep it equal to the spec, and write job-scoped API keys to Secrets
([design](../../docs/design/operator.md)). No `ranger` CLI, no admin key on a
laptop, no key pasted into a values file.

| File                                         | What it is                                                                                            |
| -------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| [`rangerjob-cart.yaml`](rangerjob-cart.yaml) | A complete `RangerJob`: Kubernetes membership, two credentials.                                       |
| [`python-adapter.yaml`](python-adapter.yaml) | A Python app with `ranger adapter` beside it in each pod ([guide](../../docs/adapter.md#kubernetes)). |

## 1. Install the operator

The chart ships the `RangerJob` CRD in `crds/` and the operator behind
`operator.enabled`. It needs an **admin** key in a Secret, minted once with
database access (the operator itself can never mint an admin key):

```bash
kubectl -n ranger create secret generic ranger-operator-key \
  --from-literal=RANGER_API_KEY="$(kubectl -n ranger exec deploy/ranger-ranger -- \
    /app/ranger apikey create --name operator --role admin)"

helm upgrade --install ranger ./charts/ranger -n ranger \
  --set database.existingSecret=ranger-db \
  --set kubernetesMembership.enabled=true --set 'kubernetesMembership.namespaces={shop}' \
  --set operator.enabled=true --set operator.apiKey.existingSecret=ranger-operator-key \
  --set 'operator.namespaces={shop}'
```

`kubernetesMembership` lets the server read the Service's EndpointSlices
(membership); `operator.namespaces` is where the operator may read and write
`RangerJob`s and Secrets. Both default to the release namespace.

## 2. Declare the job

```bash
kubectl apply -f examples/kubernetes/rangerjob-cart.yaml
kubectl -n shop get rangerjob cart
kubectl -n shop get secret cart-ranger-proxy cart-ranger-routing
```

Each Secret holds `RANGER_API_KEY`, `RANGER_URL`, `RANGER_NAMESPACE` and
`RANGER_JOB`, the environment variables `ranger extproc`, `ranger sidecar` and
the examples read, so a container takes the whole Secret with `envFrom`.

Everything the operator writes names its instance (`operator.instance`, the Helm
release name by default): the finalizer on the resource
(`ranger.reliantlabs.io/finalizer.<instance>`), the `operator-instance` label on
the Secrets and on the Ranger job, and the key names. Two operators over one
namespace need different instances, and all but one `operator.claimUnassigned:
false`; a resource then names its operator with `spec.operatorInstance`.

## 3. Envoy and `ranger extproc`, with the minted key

The route table is the one of [`examples/envoy`](../envoy) with the job renamed
to the one the operator created (`shop/cart`); Envoy is configured as in
[`examples/envoy/envoy.yaml`](../envoy/envoy.yaml) (its `ranger_extproc`
cluster targets the Service below on port 9002, its `backends` cluster the
headless Service of the application).

```yaml
apiVersion: v1
kind: ConfigMap
metadata: { name: cart-extproc, namespace: shop }
data:
  routes.yaml: |
    jobs:
      - name: shop/cart
    routes:
      - name: kv
        job: shop/cart
        key:
          - header: x-cache-key
          - path_segment: 1
        on_missing_key: fallback
        on_unroutable: fallback
---
apiVersion: apps/v1
kind: Deployment
metadata: { name: cart-extproc, namespace: shop }
spec:
  replicas: 2
  selector: { matchLabels: { app: cart-extproc } }
  template:
    metadata: { labels: { app: cart-extproc } }
    spec:
      containers:
        - name: extproc
          image: ghcr.io/reliant-labs/ranger:v0.4.0 # the chart's appVersion
          args: [extproc, --routes, /etc/ranger/routes.yaml]
          # RANGER_API_KEY (a proxy key scoped to shop/cart), RANGER_URL,
          # RANGER_NAMESPACE and RANGER_JOB, all from the operator's Secret.
          envFrom:
            - secretRef: { name: cart-ranger-proxy }
          ports:
            - { name: grpc, containerPort: 9002 }
            - { name: admin, containerPort: 9003 }
          readinessProbe: { httpGet: { path: /readyz, port: admin } }
          volumeMounts:
            - {
                name: routes,
                mountPath: /etc/ranger/routes.yaml,
                subPath: routes.yaml,
                readOnly: true,
              }
      volumes:
        - name: routes
          configMap: { name: cart-extproc }
---
apiVersion: v1
kind: Service
metadata: { name: cart-extproc, namespace: shop }
spec:
  selector: { app: cart-extproc }
  ports:
    - {
        name: grpc,
        port: 9002,
        targetPort: grpc,
        appProtocol: kubernetes.io/h2c,
      }
```

Alternatively, run extproc from the chart (`extproc.enabled`, in the release
namespace) and read the operator's Secret there: the chart's
`extproc.apiKey.existingSecret` is `cart-ranger-proxy` only if the release
namespace is `shop`, since a Secret is namespaced.

## Rotating a key

```bash
kubectl -n shop annotate rangerjob cart ranger.reliantlabs.io/rotate=$(date +%s) --overwrite
kubectl -n shop rollout restart deployment/cart-extproc
```

The example sets `credentialRotationGrace: 10m`, so the replaced key stays
valid while the Deployment restarts; the default (`0s`) revokes it at once,
which is what you want after a leak.
