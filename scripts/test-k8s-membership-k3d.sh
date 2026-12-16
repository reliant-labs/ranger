#!/usr/bin/env bash
# End-to-end test of the kubernetes membership source on a disposable k3d
# cluster (docs/design/kubernetes-membership.md). No default kubeconfig changes.
#
# Ranger is installed from the Helm chart with kubernetesMembership enabled for
# namespace "shop"; the UNMODIFIED examples/envoy backend runs there as a
# Deployment behind a Service, with no Rangelet or sidecar. Asserts:
#   - every ready pod becomes a task (task id = pod name, address = pod IP:port);
#   - `kubectl delete pod` drains the pod (terminating but serving: DRAINING,
#     no ranges) and removes it within seconds, far inside the job's task_ttl;
#   - the Deployment's replacement pod and a scale-up join with ranges.
#
# Optional: RANGER_TEST_IMAGE (a registry image of Ranger; otherwise this
# checkout is built), K3D_CLUSTER, K3D_SUBNET, POSTGRES_IMAGE.
set -euo pipefail
cd "$(dirname "$0")/.."

cluster=${K3D_CLUSTER:-ranger-k8s-$$}
image="ranger:k8s-membership-$cluster"
backend_image="ranger-envoy-backend:k8s-membership-$cluster"
source_image=${RANGER_TEST_IMAGE:-}
postgres=${POSTGRES_IMAGE:-postgres:16-alpine}
work=$(mktemp -d "${TMPDIR:-/tmp}/ranger-k8s.XXXXXX")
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
    kubectl -n shop get endpointslices -o yaml | tail -60 >&2
    kubectl -n ranger logs deploy/k8s-ranger --tail=40 >&2
    [[ -n ${status_json:-} ]] && echo "last job status: $status_json" >&2
  fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null; done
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

for tool in docker k3d kubectl helm jq curl openssl python3; do
  command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 1; }
done
if k3d cluster list -o json | jq -e --arg c "$cluster" 'any(.[]; .name == $c)' >/dev/null; then
  echo "Cluster $cluster already exists" >&2; exit 1
fi
subnet=()
if [[ -n ${K3D_SUBNET:-} ]]; then subnet=(--subnet "$K3D_SUBNET"); fi
api_port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
created=true
k3d cluster create "$cluster" "${subnet[@]}" --kubeconfig-update-default=false \
  --kubeconfig-switch-context=false --api-port "127.0.0.1:$api_port" --no-lb \
  --k3s-arg '--disable=traefik@server:*' --wait --timeout 180s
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
docker image inspect "$postgres" >/dev/null 2>&1 || docker pull --platform "$platform" "$postgres"
docker image save --platform "$platform" -o "$work/images.tar" "$image" "$backend_image" "$postgres"
k3d image import --mode direct -c "$cluster" "$work/images.tar"

# The control plane and its database.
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
kubectl -n ranger rollout status deployment/postgres --timeout=120s

# The application: the unmodified backend, three replicas, behind a Service.
# The preStop sleep keeps a terminating pod serving for a few seconds, the
# window in which Ranger must drain it.
kubectl create namespace shop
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
EOF
kubectl -n shop rollout status deployment/cart --timeout=120s

chart=(k8s ./charts/ranger --namespace ranger --wait --timeout 4m
  --set database.existingSecret=ranger-db --set image.repository=ranger
  --set "image.tag=k8s-membership-$cluster" --set image.pullPolicy=Never
  --set kubernetesMembership.enabled=true --set 'kubernetesMembership.namespaces={shop}')
helm lint ./charts/ranger --set database.existingSecret=ranger-db --set kubernetesMembership.enabled=true
helm upgrade --install "${chart[@]}"
kubectl -n ranger rollout status deployment/k8s-ranger --timeout=120s
# The server's ServiceAccount may watch endpointslices in shop, and nothing
# else: no pods, and nowhere outside its allowlist.
sa=system:serviceaccount:ranger:k8s-ranger
[[ $(kubectl auth can-i watch endpointslices.discovery.k8s.io -n shop --as "$sa") == yes ]]
[[ $(kubectl auth can-i get endpointslices.discovery.k8s.io -n shop --as "$sa" || true) == no ]]
[[ $(kubectl auth can-i list pods -n shop --as "$sa" || true) == no ]]
[[ $(kubectl auth can-i list endpointslices.discovery.k8s.io -n default --as "$sa" || true) == no ]]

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
admin=$(kubectl -n ranger exec deploy/k8s-ranger -- /app/ranger apikey create --name k8s-admin --role admin)
rpc() {
  curl --max-time 5 -fsS "$url/services.jobs.v1.JobsService/$1" \
    -H 'Content-Type: application/json' -H "X-API-Key: $admin" --data "$2"
}
status() { status_json=$(rpc GetJobStatus '{"job":{"name":"cart"}}') && printf '%s' "$status_json"; }
# poll <seconds> <jq filter> <what>: wait until the job status satisfies the filter.
poll() {
  local deadline=$((SECONDS + $1))
  while ((SECONDS < deadline)); do
    if status 2>/dev/null | jq -e "$2" >/dev/null 2>&1; then return 0; fi
    sleep .5
  done
  echo "timed out after $1s waiting for: $3" >&2
  return 1
}
pods() { kubectl -n shop get pods -l app=cart -o json | jq -c '[.items[] | select(.metadata.deletionTimestamp == null) | .metadata.name] | sort'; }

# A task_ttl of two minutes: every removal below must beat it by far.
rpc CreateJob '{"name":"cart","spec":{"membershipSource":"kubernetes","membershipSourceParams":{"namespace":"shop","service":"cart","port":"http"},"loadSource":"router","taskTtl":"120s"}}' | jq -e '.job.id' >/dev/null
# A namespace outside the allowlist is refused when the spec is written.
code=$(curl --max-time 5 -sS -o /dev/null -w '%{http_code}' "$url/services.jobs.v1.JobsService/CreateJob" \
  -H 'Content-Type: application/json' -H "X-API-Key: $admin" \
  --data '{"name":"denied","spec":{"membershipSource":"kubernetes","membershipSourceParams":{"namespace":"kube-system","service":"kube-dns"}}}')
[[ $code == 400 ]] || { echo "CreateJob outside the allowlist returned $code" >&2; exit 1; }

# 1. Every pod is a live task with ranges, named after it.
want=$(pods)
poll 60 "$(printf '([.tasks[] | select(.live) | .taskId] | sort) == %s and all(.tasks[]; (.rangeCount // 0) > 0)' "$want")" "every pod a task"
ip=$(kubectl -n shop get pod "$(jq -r '.[0]' <<<"$want")" -o jsonpath='{.status.podIP}')
status | jq -e --arg a "$ip:8000" 'any(.tasks[]; .address == $a)' >/dev/null
echo "all $(jq length <<<"$want") pods are tasks: $want"

# 2. kubectl delete pod: drained while terminating, then gone, in seconds.
victim=$(jq -r '.[0]' <<<"$want")
start=$SECONDS
kubectl -n shop delete pod "$victim" --wait=false
poll 8 "any(.tasks[]; .taskId == \"$victim\" and .draining == true and ((.rangeCount // 0) == 0))" "$victim draining with no ranges"
drained=$((SECONDS - start))
poll 45 "all(.tasks[]; .taskId != \"$victim\")" "$victim removed"
gone=$((SECONDS - start))
((gone < 60)) || { echo "eviction took ${gone}s" >&2; exit 1; }
echo "deleted pod $victim: draining after ${drained}s, removed after ${gone}s (task_ttl 120s)"

# 3. The replacement pod and a scale-up join with ranges.
kubectl -n shop scale deployment/cart --replicas=4
kubectl -n shop rollout status deployment/cart --timeout=120s
want=$(pods)
poll 60 "$(printf '([.tasks[] | select(.live and (.draining | not)) | .taskId] | sort) == %s and all(.tasks[]; (.rangeCount // 0) > 0)' "$want")" "the new pods tasks with ranges"
echo "after scale-up: $want"
printf 'Kubernetes membership: pods as tasks, drain on delete, eviction in seconds and scale-up passed.\n'
