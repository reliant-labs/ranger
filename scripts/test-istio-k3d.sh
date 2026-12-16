#!/usr/bin/env bash
# End-to-end test of the Istio integration on a disposable k3d cluster
# (docs/design/istio.md). No default kubeconfig changes.
#
# Istio 1.32.1 is installed with the Gateway API and inference-extension CRDs;
# Ranger from the Helm chart with kubernetesMembership, extproc (in the app's
# namespace) and the istio values; the UNMODIFIED examples/envoy backend runs
# as three pods with Istio sidecars behind a ClusterIP Service. Asserts, with
# each key's owner read from Ranger's assignment:
#   - a mesh client's requests land on the owning pod (sidecar mode);
#   - so do requests through the Istio ingress gateway, and through a Gateway
#     API gateway whose HTTPRoute targets an InferencePool picked by extproc,
#     where a request body also survives Istio's streamed body mode;
#   - a forged x-gateway-destination-endpoint steers nothing;
#   - OverrideHost is the only load-balancing policy of the client's cluster;
#   - extproc's sidecar replaces callers' x-forwarded-client-cert (SANITIZE_SET);
#   - only the admitted namespaces reach extproc (AuthorizationPolicy), a pod
#     outside the mesh is refused (STRICT PeerAuthentication), and a workload
#     admitted by the policy but not a caller of the route is refused by
#     extproc itself, even with a forged x-forwarded-client-cert; a stream
#     gets one decision; and an extproc trusting the header but deployed
#     without its sidecar stays unready and refuses a forged one;
#   - deleting a pod moves its keys to their new owners;
#   - with extproc scaled to zero, requests still succeed (fail open), and a
#     forged destination still pins nothing.
#
# Optional: RANGER_TEST_IMAGE (a registry image of Ranger; otherwise this
# checkout is built), ISTIOCTL (an istioctl 1.32.1 binary; otherwise it is
# downloaded and checksum-verified), K3D_CLUSTER, K3D_SUBNET, POSTGRES_IMAGE,
# KEEP_CLUSTER_ON_FAILURE (leave a failed run's cluster and files in place).
set -euo pipefail
cd "$(dirname "$0")/.."

istio_version=1.32.1
gateway_api_version=v1.7.0
gateway_crds_sha256=4e2602c4cbe1afbc394d86f4ac6522e1a5263b01133bba1e40a6d1a549e753a1 # gitleaks:allow (a checksum)
inference_version=v1.5.0 # the version Istio 1.32 vendors
inference_sha256=48e72a66bcc59f62d83dcd5faaa59a35763a5f7d7ad60071cfa924e41ea41247 # gitleaks:allow (a checksum)
declare -A istioctl_sha256=(
  [amd64]=a658dc3b11cfcf765f4c7511a4be6783330825d19c16c2d518cdba6d7d9575ad # gitleaks:allow (a checksum)
  [arm64]=9c11f8c9a162582ad7c1216949e20e56fb6467e9a7b627e0f36dafbd63f59cd0 # gitleaks:allow (a checksum)
)

cluster=${K3D_CLUSTER:-ranger-istio-$$}
image="ranger:istio-$cluster"
backend_image="ranger-envoy-backend:istio-$cluster"
source_image=${RANGER_TEST_IMAGE:-}
postgres=${POSTGRES_IMAGE:-postgres:16-alpine}
work=$(mktemp -d "${TMPDIR:-/tmp}/ranger-istio.XXXXXX")
pids=()
created=false
built=false
export KUBECONFIG="$work/kubeconfig"
cleanup() {
  local status=$? pid
  trap - EXIT
  set +e
  if ((status != 0)) && [[ -s $KUBECONFIG ]]; then
    kubectl get pods -A -o wide >&2
    kubectl -n shop logs deploy/k8s-ranger-extproc -c extproc --tail=30 >&2
    kubectl -n ranger logs deploy/k8s-ranger --tail=30 >&2
    kubectl -n shop logs deploy/client -c istio-proxy --tail=20 >&2
    kubectl -n shop logs deploy/inference-istio --tail=20 >&2
    [[ -n ${status_json:-} ]] && echo "last job status: $status_json" >&2
  fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null; done
  if ((status != 0)) && [[ -n ${KEEP_CLUSTER_ON_FAILURE:-} ]] && $created; then
    echo "keeping cluster $cluster for debugging: KUBECONFIG=$KUBECONFIG; delete it with k3d cluster delete $cluster" >&2
    exit "$status"
  fi
  if $created; then
    k3d cluster delete "$cluster"
    # On a loaded Docker host k3d can fail to remove its node container;
    # never leave the cluster's containers, network or volume behind.
    # A busy daemon can take a while to kill a node ("did not receive an exit
    # event"), so retry for a minute before giving up on the network and volume.
    for _ in {1..12}; do
      [[ -z $(docker ps -aq --filter "label=k3d.cluster=$cluster") ]] && break
      docker ps -aq --filter "label=k3d.cluster=$cluster" | xargs -r docker rm -f >/dev/null 2>&1
      sleep 5
    done
    docker network rm "k3d-$cluster" >/dev/null 2>&1
    docker volume rm "k3d-$cluster-images" >/dev/null 2>&1
  fi
  if $built; then docker image rm "$image" "$backend_image" >/dev/null 2>&1; fi
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for tool in docker k3d kubectl helm jq curl openssl python3 go; do
  command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 1; }
done
if k3d cluster list -o json | jq -e --arg c "$cluster" 'any(.[]; .name == $c)' >/dev/null; then
  echo "Cluster $cluster already exists" >&2; exit 1
fi

# Pinned downloads, verified before use.
fetch() { # fetch <url> <sha256> <dest>
  curl --retry 3 -fsSL -o "$3" "$1"
  echo "$2  $3" | sha256sum --check --strict --quiet
}
istioctl=${ISTIOCTL:-}
if [[ -z $istioctl ]]; then
  case $(uname -m) in x86_64) arch=amd64 ;; aarch64 | arm64) arch=arm64 ;; *) echo "unsupported arch $(uname -m)" >&2; exit 1 ;; esac
  fetch "https://github.com/istio/istio/releases/download/$istio_version/istioctl-$istio_version-linux-$arch.tar.gz" \
    "${istioctl_sha256[$arch]}" "$work/istioctl.tgz"
  tar -xzf "$work/istioctl.tgz" -C "$work"
  istioctl="$work/istioctl"
fi
[[ $("$istioctl" version --remote=false 2>/dev/null) == "client version: $istio_version" ]] ||
  { echo "$istioctl is not istioctl $istio_version" >&2; exit 1; }
fetch "https://github.com/kubernetes-sigs/gateway-api/releases/download/$gateway_api_version/standard-install.yaml" \
  "$gateway_crds_sha256" "$work/gateway-api.yaml"
fetch "https://github.com/kubernetes-sigs/gateway-api-inference-extension/releases/download/$inference_version/manifests.yaml" \
  "$inference_sha256" "$work/inference.yaml"
# The test's reference router: each key's owner, from Ranger's assignment.
go build -tags e2e -o "$work/owners" ./e2e/istio/owners
# A direct ext_proc caller, copied into pods (static: the pods run Alpine).
CGO_ENABLED=0 GOOS=linux GOARCH=$(docker version --format '{{.Server.Arch}}') go build -tags e2e -o "$work/probe" ./e2e/istio/probe

subnet=()
if [[ -n ${K3D_SUBNET:-} ]]; then subnet=(--subnet "$K3D_SUBNET"); fi
api_port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
created=true
k3d cluster create "$cluster" "${subnet[@]}" --kubeconfig-update-default=false \
  --kubeconfig-switch-context=false --api-port "127.0.0.1:$api_port" --no-lb \
  --k3s-arg '--disable=traefik@server:*' --k3s-arg '--disable=servicelb@server:*' --wait --timeout 180s
k3d kubeconfig get "$cluster" > "$KUBECONFIG"

built=true
if [[ -n $source_image ]]; then
  docker pull "$source_image"
  docker tag "$source_image" "$image"
else
  docker build --provenance=false --target production -t "$image" .
fi
docker build --provenance=false -f examples/envoy/Dockerfile -t "$backend_image" .
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
pulled=("$postgres" "docker.io/istio/pilot:$istio_version" "docker.io/istio/proxyv2:$istio_version")
# Docker Hub rate-limits anonymous pulls: try Google's Docker Hub mirror
# first, then Docker Hub itself, a few times each, and tag what arrived with
# the Docker Hub name Istio's manifests use.
pull() {
  local image=$1 name=${1#docker.io/} attempt src
  [[ $name == */* ]] || name="library/$name"
  for attempt in 1 2 3; do
    for src in "mirror.gcr.io/$name" "docker.io/$name"; do
      if docker pull --platform "$platform" "$src" >/dev/null; then
        [[ $src == "$image" ]] || docker tag "$src" "$image"
        return 0
      fi
    done
    sleep $((attempt * 10))
  done
  echo "could not pull $image" >&2
  return 1
}
for i in "${pulled[@]}"; do
  docker image inspect "$i" >/dev/null 2>&1 || pull "$i"
done
docker image save --platform "$platform" -o "$work/images.tar" "$image" "$backend_image" "${pulled[@]}"
k3d image import --mode direct -c "$cluster" "$work/images.tar"
rm -f "$work/images.tar"

# Istio, after the CRDs so istiod starts with the Gateway API and
# InferencePool controllers on.
kubectl apply --server-side -f "$work/gateway-api.yaml" >/dev/null
kubectl apply --server-side -f "$work/inference.yaml" >/dev/null
"$istioctl" install -y --set profile=default \
  --set values.global.imagePullPolicy=IfNotPresent \
  --set values.gateways.istio-ingressgateway.type=ClusterIP \
  --set values.pilot.env.ENABLE_GATEWAY_API_INFERENCE_EXTENSION=true

# The control plane and its database, outside the mesh.
kubectl create namespace ranger
password=$(openssl rand -hex 24)
kubectl -n ranger create secret generic ranger-db --from-literal=POSTGRES_PASSWORD="$password" \
  --from-literal=DATABASE_URL="postgres://postgres:$password@postgres:5432/postgres?sslmode=disable"
unset password
cat <<EOF | kubectl -n ranger apply -f -
apiVersion: apps/v1
kind: Deployment
metadata: {name: postgres}
spec:
  selector: {matchLabels: {app: postgres}}
  template:
    metadata: {labels: {app: postgres}}
    spec:
      containers:
        - name: postgres
          image: $postgres
          env:
            - name: POSTGRES_PASSWORD
              valueFrom: {secretKeyRef: {name: ranger-db, key: POSTGRES_PASSWORD}}
          readinessProbe:
            exec: {command: [pg_isready, -h, 127.0.0.1, -U, postgres]}
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata: {name: postgres}
spec:
  selector: {app: postgres}
  ports: [{port: 5432}]
EOF

# The application, in the mesh: the unmodified backend behind a ClusterIP
# Service, and a client that does nothing but send requests. "other" is a
# mesh namespace the AuthorizationPolicy does not admit.
kubectl create namespace shop
kubectl label namespace shop istio-injection=enabled
cat <<EOF | kubectl -n shop apply -f -
apiVersion: apps/v1
kind: Deployment
metadata: {name: cart}
spec:
  replicas: 3
  selector: {matchLabels: {app: cart}}
  template:
    metadata: {labels: {app: cart}}
    spec:
      terminationGracePeriodSeconds: 30
      containers:
        - name: backend
          image: $backend_image
          imagePullPolicy: Never
          command: [backend]
          ports: [{name: http, containerPort: 8000}]
          readinessProbe:
            httpGet: {path: /healthz, port: http}
            periodSeconds: 1
          lifecycle:
            preStop:
              exec: {command: [sleep, "8"]}
---
apiVersion: v1
kind: Service
metadata: {name: cart}
spec:
  selector: {app: cart}
  ports: [{name: http, port: 80, targetPort: http}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: client}
spec:
  selector: {matchLabels: {app: client}}
  template:
    metadata: {labels: {app: client}}
    spec:
      containers:
        - name: client
          image: $backend_image
          imagePullPolicy: Never
          command: [sleep, infinity]
EOF
# Three more namespaces, each with an idle pod: "other" is admitted by the
# AuthorizationPolicy but is not a caller of the cart route; "denied" is in
# the mesh but not admitted; "plain" is outside the mesh.
for ns in other denied plain; do
  kubectl create namespace "$ns"
  [[ $ns == plain ]] || kubectl label namespace "$ns" istio-injection=enabled
  kubectl -n "$ns" run outsider --image="$backend_image" --image-pull-policy=Never --command -- sleep infinity
done
kubectl -n ranger rollout status deployment/postgres --timeout=180s
kubectl -n shop rollout status deployment/cart --timeout=180s
kubectl -n shop rollout status deployment/client --timeout=180s

chart=(k8s ./charts/ranger --namespace ranger --wait --timeout 4m
  --set database.existingSecret=ranger-db --set image.repository=ranger
  --set "image.tag=istio-$cluster" --set image.pullPolicy=Never
  --set kubernetesMembership.enabled=true --set 'kubernetesMembership.namespaces={shop}')
helm upgrade --install "${chart[@]}"

: > "$work/port" # exists before the background process opens it
kubectl -n ranger port-forward svc/k8s-ranger :8080 > "$work/port" 2>&1 &
pids+=("$!")
for _ in {1..40}; do
  port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) -> .*/\1/p' "$work/port")
  [[ -n $port ]] && break
  sleep .25
done
[[ -n $port ]] || { cat "$work/port" >&2; exit 1; }
url="http://127.0.0.1:$port"
curl -fsS "$url/readyz" >/dev/null
admin=$(kubectl -n ranger exec deploy/k8s-ranger -- /app/ranger apikey create --name istio-admin --role admin)
rpc() {
  curl --max-time 5 -fsS "$url/services.jobs.v1.JobsService/$1" \
    -H 'Content-Type: application/json' -H "X-API-Key: $admin" --data "$2"
}
status() { status_json=$(rpc GetJobStatus '{"job":{"name":"cart"}}') && printf '%s' "$status_json"; }
poll() { # poll <seconds> <jq filter> <what>: wait until the job status satisfies the filter.
  local deadline=$((SECONDS + $1))
  while ((SECONDS < deadline)); do
    if status 2>/dev/null | jq -e "$2" >/dev/null 2>&1; then return 0; fi
    sleep .5
  done
  echo "timed out after $1s waiting for: $3" >&2
  return 1
}
# Load-driven rebalancing is slowed down so the assignment holds still
# between reading the owners and checking the requests; membership changes
# still publish at once.
rpc CreateJob '{"name":"cart","spec":{"membershipSource":"kubernetes","membershipSourceParams":{"namespace":"shop","service":"cart","port":"http"},"loadSource":"router","rebalanceInterval":"3600s"}}' | jq -e '.job.id' >/dev/null
proxy_key=$(kubectl -n ranger exec deploy/k8s-ranger -- /app/ranger apikey create --name istio-extproc --role proxy --job default/cart)
kubectl -n shop create secret generic cart-extproc --from-literal=RANGER_API_KEY="$proxy_key"
unset proxy_key
poll 60 '[.tasks[] | select(.live and ((.rangeCount // 0) > 0))] | length == 3' "three pods as tasks with ranges"

# extproc in shop (the InferencePool's picker must be in its namespace), the
# EnvoyFilters for shop's sidecars and the ingress gateway, and the
# AuthorizationPolicy. shop is also where the Gateway API gateway runs.
cat > "$work/values.yaml" <<'EOF'
extproc:
  enabled: true
  namespace: shop
  replicaCount: 2
  apiKey: {existingSecret: cart-extproc}
  routes:
    jobs: [{name: default/cart}]
    routes:
      - name: cart
        job: default/cart
        key: [{header: x-cart-key}, {path_segment: 1}]
istio:
  enabled: true
  targets:
    - name: cart
      service: cart
      namespace: shop
      port: 80
      gateways:
        - namespace: istio-system
          selector: {istio: ingressgateway}
          virtualHosts: ["cart.example.com:80"]
          principals: [cluster.local/ns/istio-system/sa/istio-ingressgateway-service-account]
  authorizationPolicy:
    namespaces: [other]
EOF
helm upgrade "${chart[@]}" -f "$work/values.yaml"
kubectl -n shop rollout status deployment/k8s-ranger-extproc --timeout=180s
# Istio injects the proxy as a native sidecar (an init container) or a container.
[[ $(kubectl -n shop get pods -l app.kubernetes.io/component=extproc -o jsonpath='{.items[0].spec.initContainers[*].name} {.items[0].spec.containers[*].name}') == *istio-proxy* ]] ||
  { echo "extproc has no Istio sidecar" >&2; exit 1; }
kubectl -n shop get envoyfilter k8s-ranger-cart >/dev/null
kubectl -n istio-system get envoyfilter k8s-ranger-cart-gw0 >/dev/null

# The two gateways: the classic ingress gateway for cart.example.com, and a
# Gateway API gateway whose route targets an InferencePool picked by extproc.
cat <<'EOF' | kubectl apply -f -
apiVersion: networking.istio.io/v1
kind: Gateway
metadata: {name: cart, namespace: shop}
spec:
  selector: {istio: ingressgateway}
  servers: [{port: {number: 80, name: http, protocol: HTTP}, hosts: [cart.example.com]}]
---
apiVersion: networking.istio.io/v1
kind: VirtualService
metadata: {name: cart, namespace: shop}
spec:
  hosts: [cart.example.com]
  gateways: [cart]
  http: [{route: [{destination: {host: cart.shop.svc.cluster.local, port: {number: 80}}}]}]
---
apiVersion: inference.networking.k8s.io/v1
kind: InferencePool
metadata: {name: cart, namespace: shop}
spec:
  selector: {matchLabels: {app: cart}}
  targetPorts: [{number: 8000}]
  endpointPickerRef: {name: k8s-ranger-extproc, port: {number: 9002}, failureMode: FailOpen}
---
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata: {name: inference, namespace: shop}
spec:
  gatewayClassName: istio
  listeners: [{name: http, port: 80, protocol: HTTP}]
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata: {name: cart-pool, namespace: shop}
spec:
  parentRefs: [{name: inference}]
  rules: [{backendRefs: [{group: inference.networking.k8s.io, kind: InferencePool, name: cart}]}]
EOF
for _ in {1..120}; do
  kubectl -n shop get deployment inference-istio >/dev/null 2>&1 && break
  sleep 1
done
kubectl -n shop rollout status deployment/inference-istio --timeout=180s
forward() { # forward <namespace> <resource> <port>: prints the local port
  local log="$work/fwd-$1-${2//\//-}"
  : > "$log"
  kubectl -n "$1" port-forward "$2" ":$3" > "$log" 2>&1 &
  pids+=("$!")
  for _ in {1..40}; do
    local p
    p=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) -> .*/\1/p' "$log")
    [[ -n $p ]] && { echo "$p"; return; }
    sleep .25
  done
  cat "$log" >&2
  return 1
}
ingress="http://127.0.0.1:$(forward istio-system svc/istio-ingressgateway 80)"
pool="http://127.0.0.1:$(forward shop deployment/inference-istio 80)"

keys=()
for i in $(seq 0 39); do keys+=("user-$i"); done
client=$(kubectl -n shop get pods -l app=client -o jsonpath='{.items[0].metadata.name}')
# Each prints "<key> <pod that served it>" per key. Extra arguments are
# headers added to every request (check passes them on).
# shellcheck disable=SC2120
via_sidecar() {
  local hdr=""
  [[ $# -gt 0 ]] && hdr="--header '$1'"
  kubectl -n shop exec "$client" -c client -- sh -c "
    for k in ${keys[*]}; do
      s=\$(wget -qS -T 5 -O /dev/null $hdr http://cart/kv/\$k 2>&1 | sed -n 's/^ *[Xx]-[Ss]erved-[Bb]y: *//p')
      echo \"\$k \${s:-none}\"
    done"
}
via_curl() { # via_curl <base url> [curl args...]
  local base=$1 k s
  shift
  for k in "${keys[@]}"; do
    s=$(curl -m 5 -sS -o /dev/null -D - "$@" "$base/kv/$k" | tr -d '\r' | sed -n 's/^[Xx]-[Ss]erved-[Bb]y: *//p')
    echo "$k ${s:-none}"
  done
}
# shellcheck disable=SC2120
via_ingress() { via_curl "$ingress" -H 'Host: cart.example.com' "$@"; }
via_pool() { via_curl "$pool" "$@"; }
owners() { RANGER_API_KEY="$admin" "$work/owners" --ranger "$url" --job default/cart "${keys[@]}"; }
# check <what> <command...>: every key served by its owner, under one
# assignment generation (retried while the assignment or the proxies' config
# settles, up to a minute).
check() {
  local what=$1 before after
  shift
  for _ in {1..30}; do
    before=$(owners)
    "$@" > "$work/served"
    after=$(owners)
    if [[ $before == "$after" ]] && diff <(tail -n +2 <<<"$before") "$work/served" > "$work/diff"; then
      echo "$what: all ${#keys[@]} keys on their owners ($(head -1 <<<"$before"), $(cut -d' ' -f2 "$work/served" | sort -u | wc -l) pods)"
      return 0
    fi
    sleep 2
  done
  echo "$what: keys not on their owners (want < > got):" >&2
  cat "$work/diff" >&2
  return 1
}

# 1. Every path routes every key to its owner, and the keys use every pod.
check "sidecar" via_sidecar
(($(cut -d' ' -f2 "$work/served" | sort -u | wc -l) == 3)) || { echo "the keys did not spread over the three pods" >&2; exit 1; }
check "ingress gateway" via_ingress
check "InferencePool" via_pool
# OverrideHost is the client cluster's first and only policy, and extproc's
# sidecar replaces any x-forwarded-client-cert its callers send.
policies=$("$istioctl" proxy-config cluster "$client.shop" --fqdn cart.shop.svc.cluster.local --port 80 -o json |
  jq -c '[.[] | select(.name == "outbound|80||cart.shop.svc.cluster.local") | .loadBalancingPolicy.policies[].typedExtensionConfig.name]')
[[ $policies == '["envoy.load_balancing_policies.override_host"]' ]] ||
  { echo "client cluster load-balancing policies: $policies" >&2; exit 1; }
extproc_pod=$(kubectl -n shop get pods -l app.kubernetes.io/component=extproc -o jsonpath='{.items[0].metadata.name}')
# (Read whole, not through grep -q: an early exit would SIGPIPE istioctl.)
inbound=$("$istioctl" proxy-config listener "$extproc_pod.shop" --port 15006 -o json)
[[ $inbound == *'"forwardClientCertDetails": "SANITIZE_SET"'* && $inbound != *'"forwardClientCertDetails": "APPEND_FORWARD"'* ]] ||
  { echo "extproc's sidecar does not sanitize x-forwarded-client-cert" >&2; exit 1; }
echo "client cluster: OverrideHost only; extproc's sidecar: SANITIZE_SET"
# Istio streams request and response bodies through the picker
# (FULL_DUPLEX_STREAMED); both must arrive intact.
head -c 300000 /dev/urandom | base64 -w0 > "$work/body"
code=$(curl -m 10 -sS -o /dev/null -w '%{http_code}' -X PUT --data-binary "@$work/body" "$pool/kv/big-body")
[[ $code == 204 ]] || { echo "PUT through the InferencePool returned $code" >&2; exit 1; }
curl -m 10 -fsS "$pool/kv/big-body" | cmp - "$work/body"
echo "InferencePool: a 400 KB body round-trips through the streamed picker"

# 2. A forged destination (another pod) changes nothing.
other_ip=$(kubectl -n shop get pods -l app=cart -o jsonpath='{.items[0].status.podIP}')
check "sidecar, forged destination" via_sidecar "x-gateway-destination-endpoint: $other_ip:8000"
check "ingress, forged destination" via_ingress -H "x-gateway-destination-endpoint: $other_ip:8000"

# 3. Who may call extproc. A mesh workload in "denied" is refused by Istio
# (403); a pod outside the mesh ("plain") gets no answer at all (STRICT);
# shop's client reaches the gRPC server (which answers a plain HTTP/1 GET with
# 415). Directly over ext_proc: shop's client may use the cart route (it is
# a caller, and learning a key's owner is not a secret), but gets one
# decision per stream; "other" is admitted by the policy yet refused by
# extproc for the cart route, also with a forged x-forwarded-client-cert
# naming shop.
for ns in other denied plain; do kubectl -n "$ns" wait --for=condition=ready pod/outsider --timeout=120s >/dev/null; done
get9002() { kubectl -n "$1" exec "$2" -c "$3" -- wget -S -T 5 -O /dev/null http://k8s-ranger-extproc.shop:9002/ 2>&1 || true; }
denied=$(get9002 denied outsider outsider)
[[ $denied == *"403 Forbidden"* ]] || { echo "a pod in namespace denied reached extproc: $denied" >&2; exit 1; }
plain=$(get9002 plain outsider outsider)
[[ $plain != *"HTTP/"* ]] || { echo "a pod outside the mesh got an HTTP answer from extproc: $plain" >&2; exit 1; }
allowed=$(get9002 shop "$client" client)
[[ $allowed != *"403"* && $allowed == *"HTTP/"* ]] || { echo "the shop client did not reach extproc: $allowed" >&2; exit 1; }
probe() { # probe <namespace> <pod> <container> [probe flags...]
  local ns=$1 pod=$2 c=$3
  shift 3
  kubectl -n "$ns" exec "$pod" -c "$c" -- /tmp/probe --addr k8s-ranger-extproc.shop:9002 --route cart --path /kv/user-1 "$@"
}
for target in "shop/$client/client" other/outsider/outsider plain/outsider/outsider; do
  IFS=/ read -r ns pod c <<<"$target"
  kubectl -n "$ns" cp "$work/probe" "$pod:/tmp/probe" -c "$c"
done
got=$(probe shop "$client" client)
[[ $got == "routed "* ]] || { echo "shop's client calling extproc directly: $got" >&2; exit 1; }
got=$(probe shop "$client" client --twice)
[[ $got == "error InvalidArgument" ]] || { echo "a second request_headers on one stream: $got" >&2; exit 1; }
got=$(probe other outsider outsider)
[[ $got == "error PermissionDenied" ]] || { echo "namespace other calling the cart route: $got" >&2; exit 1; }
got=$(probe other outsider outsider --xfcc 'By=spiffe://cluster.local/ns/shop/sa/default;Hash=1;Subject="";URI=spiffe://cluster.local/ns/shop/sa/default')
[[ $got == "error PermissionDenied" ]] || { echo "namespace other with a forged x-forwarded-client-cert: $got" >&2; exit 1; }
echo "authorization: denied refused (403), outside the mesh refused, other refused for the cart route even with a forged XFCC, one decision per stream"

# 3b. extproc trusting x-forwarded-client-cert but WITHOUT its sidecar (here:
# in the uninjected namespace "plain", as if injection had not happened):
# anyone can reach it and write the header, so it must identify no one. It
# stays unready (no sidecar answers), and a forged header naming shop, sent
# straight to its pod IP, is refused (review H1).
kubectl -n shop get secret cart-extproc -o json |
  jq '{apiVersion, kind, type, data, metadata: {name: .metadata.name}}' | kubectl -n plain apply -f - >/dev/null
cat <<EOF | kubectl -n plain apply -f - >/dev/null
apiVersion: v1
kind: ConfigMap
metadata: {name: bare-extproc}
data:
  routes.yaml: |
    jobs: [{name: default/cart}]
    routes:
      - name: cart
        job: default/cart
        key: [{path_segment: 1}]
        allowed_callers: {namespaces: [shop]}
---
apiVersion: v1
kind: Pod
metadata: {name: bare-extproc, labels: {app: bare-extproc}}
spec:
  containers:
    - name: extproc
      image: $image
      imagePullPolicy: Never
      args: [extproc]
      env:
        - {name: RANGER_URL, value: "http://k8s-ranger.ranger.svc:8080"}
        - {name: RANGER_EXTPROC_ROUTES, value: /etc/ranger/routes.yaml}
        - {name: RANGER_EXTPROC_CALLER_IDENTITY, value: forwarded-client-cert}
        - name: RANGER_API_KEY
          valueFrom: {secretKeyRef: {name: cart-extproc, key: RANGER_API_KEY}}
      volumeMounts: [{name: routes, mountPath: /etc/ranger}]
  volumes: [{name: routes, configMap: {name: bare-extproc}}]
EOF
bare_ip=""
for _ in {1..120}; do
  bare_ip=$(kubectl -n plain get pod bare-extproc -o jsonpath='{.status.podIP}')
  [[ -n $bare_ip ]] && break
  sleep 1
done
[[ -n $bare_ip ]] || { echo "bare-extproc got no pod IP" >&2; exit 1; }
# Unready (busybox wget shows only the status), and the log says why.
bare_logs=""
for _ in {1..60}; do
  bare_logs=$(kubectl -n plain logs bare-extproc 2>/dev/null || true)
  [[ $bare_logs == *"no Istio sidecar answers"* ]] && break
  sleep 1
done
[[ $bare_logs == *"no Istio sidecar answers"* ]] || { echo "extproc without its sidecar did not report waiting for it" >&2; exit 1; }
readyz=$(kubectl -n plain exec outsider -c outsider -- wget -q -T 2 -O - "http://$bare_ip:9003/readyz" 2>&1 || true)
[[ $readyz == *"503"* ]] || { echo "extproc without its sidecar is ready: $readyz" >&2; exit 1; }
got=$(kubectl -n plain exec outsider -c outsider -- /tmp/probe --addr "$bare_ip:9002" --route cart --path /kv/user-1 \
  --xfcc 'By=spiffe://cluster.local/ns/plain/sa/default;Hash=1;Subject="";URI=spiffe://cluster.local/ns/shop/sa/default')
[[ $got == "error PermissionDenied" ]] || { echo "extproc without a sidecar accepted a forged x-forwarded-client-cert: $got" >&2; exit 1; }
bare_logs=$(kubectl -n plain logs bare-extproc)
[[ $bare_logs == *"did not come through extproc's own Istio sidecar"* ]] ||
  { echo "extproc did not log why it refused the caller's identity" >&2; exit 1; }
echo "extproc without its sidecar: unready (no sidecar answers), forged x-forwarded-client-cert refused"

# 4. Deleting a pod moves its keys.
victim=$(owners | awk '$1 == "user-0" {print $2}')
kubectl -n shop delete pod "$victim" --wait=false
poll 60 "all(.tasks[]; .taskId != \"$victim\")" "$victim removed"
kubectl -n shop rollout status deployment/cart --timeout=180s
check "sidecar, after deleting $victim" via_sidecar
! grep -q " $victim\$" "$work/served" || { echo "a key was still served by deleted pod $victim" >&2; exit 1; }
check "ingress gateway, after deleting $victim" via_ingress

# 5. extproc down: requests still succeed (fail open), and the forged
# destination pins nothing (round robin spreads the same key).
kubectl -n shop scale deployment/k8s-ranger-extproc --replicas=0
for _ in {1..120}; do
  [[ -z $(kubectl -n shop get pods -l app.kubernetes.io/component=extproc -o name) ]] && break
  sleep 1
done
[[ -z $(kubectl -n shop get pods -l app.kubernetes.io/component=extproc -o name) ]] || { echo "extproc pods did not go away" >&2; exit 1; }
via_sidecar > "$work/served"
! grep -q ' none$' "$work/served" || { echo "requests failed with extproc down:" >&2; cat "$work/served" >&2; exit 1; }
via_ingress > "$work/served"
! grep -q ' none$' "$work/served" || { echo "ingress requests failed with extproc down:" >&2; cat "$work/served" >&2; exit 1; }
pinned_ip=$(kubectl -n shop get pods -l app=cart -o jsonpath='{.items[0].status.podIP}')
spread=$(kubectl -n shop exec "$client" -c client -- sh -c "
  for i in \$(seq 30); do
    wget -qS -T 5 -O /dev/null --header 'x-gateway-destination-endpoint: $pinned_ip:8000' http://cart/kv/user-0 2>&1 | sed -n 's/^ *[Xx]-[Ss]erved-[Bb]y: *//p'
  done" | sort -u | wc -l)
((spread >= 2)) || { echo "with extproc down a forged destination pinned every request to one pod" >&2; exit 1; }
echo "extproc down: every request succeeded; a forged destination spread over $spread pods"
printf 'Istio: sidecar, ingress gateway and InferencePool routing, forged destinations, authorization, pod deletion and fail-open passed.\n'
