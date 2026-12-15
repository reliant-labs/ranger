#!/usr/bin/env bash
# Smoke-test the Helm release on a disposable cluster. No default kubeconfig changes.
set -euo pipefail
cd "$(dirname "$0")/.."

cluster=${K3D_CLUSTER:-ranger-helm-$$}
namespace=ranger
image="ranger:helm-smoke-$cluster"
source_image=${RANGER_TEST_IMAGE:-} # Optional registry digest; otherwise build this checkout.
postgres=${POSTGRES_IMAGE:-postgres:16-alpine}
work=$(mktemp -d "${TMPDIR:-/tmp}/ranger-helm.XXXXXX")
pids=()
created=false
built=false
export KUBECONFIG="$work/kubeconfig"
k() { kubectl --namespace "$namespace" "$@"; }
cleanup() {
  local status=$? pid
  trap - EXIT
  set +e
  if ((status != 0)) && [[ -s $KUBECONFIG ]]; then
    k get pods,svc,jobs >&2
    k get events --sort-by=.lastTimestamp | tail -20 >&2
    k logs deploy/smoke-ranger --tail=25 >&2
  fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null; done
  if $created; then k3d cluster delete "$cluster"; fi
  if $built; then docker image rm "$image" >/dev/null; fi
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for tool in docker k3d kubectl helm jq curl openssl go python3; do
  command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 1; }
done
# Do not adopt or delete an existing cluster with the requested name.
if k3d cluster list -o json | jq -e --arg c "$cluster" 'any(.[]; .name == $c)' >/dev/null; then
  echo "Cluster $cluster already exists" >&2; exit 1
fi
subnet=()
if [[ -n ${K3D_SUBNET:-} ]]; then subnet=(--subnet "$K3D_SUBNET"); fi
# k3d renders literal port 0 into kubeconfig even when Docker picks a real port.
api_port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
created=true
k3d cluster create "$cluster" "${subnet[@]}" --kubeconfig-update-default=false \
  --kubeconfig-switch-context=false --api-port "127.0.0.1:$api_port" --no-lb \
  --k3s-arg '--disable=traefik@server:*' --wait --timeout 180s
k3d kubeconfig get "$cluster" > "$KUBECONFIG"
if [[ -n $source_image ]]; then
  docker pull "$source_image"
  docker tag "$source_image" "$image"
else
  docker build --provenance=false --target production -t "$image" .
fi
built=true
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
docker image inspect "$postgres" >/dev/null 2>&1 || docker pull --platform "$platform" "$postgres"
# Docker's local image index can mention platforms not present on disk.
# Export just the node's platform so containerd has every referenced layer.
docker image save --platform "$platform" -o "$work/images.tar" "$image" "$postgres"
k3d image import --mode direct -c "$cluster" "$work/images.tar"
kubectl create namespace "$namespace"
# Use a throwaway database and random credentials; no public Postgres port.
password=$(openssl rand -hex 24)
k create secret generic ranger-db --from-literal=POSTGRES_PASSWORD="$password" \
  --from-literal=DATABASE_URL="postgres://postgres:$password@postgres:5432/postgres?sslmode=disable"
unset password
cat <<EOF | k apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: postgres
spec:
  selector:
    matchLabels: {app: postgres}
  template:
    metadata:
      labels: {app: postgres}
    spec:
      containers:
        - name: postgres
          image: $postgres
          env:
            - name: POSTGRES_PASSWORD
              valueFrom:
                secretKeyRef: {name: ranger-db, key: POSTGRES_PASSWORD}
          readinessProbe:
            exec: {command: [pg_isready, -h, 127.0.0.1, -U, postgres]}
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata:
  name: postgres
spec:
  selector: {app: postgres}
  ports: [{port: 5432}]
EOF
k rollout status deployment/postgres --timeout=120s

chart=(smoke ./charts/ranger --namespace "$namespace" --wait --timeout 4m
  --set database.existingSecret=ranger-db --set image.repository=ranger
  --set "image.tag=helm-smoke-$cluster" --set image.pullPolicy=Never)
helm lint ./charts/ranger --set database.existingSecret=ranger-db
helm upgrade --install "${chart[@]}"
k rollout status deployment/smoke-ranger --timeout=120s
# Give kubectl a dynamic local port. Reconnect explicitly after a rollout.
forward() {
  : > "$work/port" # exists before the background process opens it
  kubectl -n "$namespace" port-forward svc/smoke-ranger :8080 > "$work/port" 2>&1 &
  port_pid=$!
  pids+=("$port_pid")
  for _ in {1..40}; do
    port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) -> .*/\1/p' "$work/port")
    if [[ -n $port ]]; then export RANGER_URL="http://127.0.0.1:$port"; return; fi
    sleep .25
  done
  cat "$work/port" >&2; return 1
}
forward
curl -fsS "$RANGER_URL/readyz" >/dev/null
creds() { k exec deploy/smoke-ranger -- /app/ranger apikey create "$@"; }
admin=$(creds --name helm-admin --role admin)
rpc() {
  curl --max-time 3 -fsS "$RANGER_URL/services.jobs.v1.JobsService/$1" \
    -H 'Content-Type: application/json' -H "X-API-Key: $admin" --data "$2"
}
status() { rpc GetJobStatus '{"job":{"name":"helm-smoke"}}'; }
[[ $(curl --max-time 3 -sS -o /dev/null -w '%{http_code}' "$RANGER_URL/services.jobs.v1.JobsService/GetJobStatus" -H 'Content-Type: application/json' --data '{"job":{"name":"helm-smoke"}}') == 401 ]]
rpc CreateJob '{"name":"helm-smoke","spec":{"rebalanceInterval":"3s"}}' | jq -e '.job.id' >/dev/null
export RANGER_JOB=helm-smoke
RANGER_API_KEY=$(creds --name helm-task --role dataplane --job default/helm-smoke)
export RANGER_API_KEY
go build -o "$work/server" ./examples/kvcache/server
go build -o "$work/client" ./examples/kvcache/client
# Host-side example tasks keep their data-plane addresses across control-plane rollouts.
base=${RANGER_TEST_PORT_BASE:-19380}
for i in 1 2 3; do
  "$work/server" -task-id "kv-$i" -listen "127.0.0.1:$((base + i))" > "$work/kv-$i" 2>&1 &
  pids+=("$!")
done
ready() { jq -e '([.tasks[]? | select(.live == true)] | length) == 3 and (.generation | tonumber) > 0 and (.leader | length) > 0' >/dev/null; }
for _ in {1..35}; do
  if before=$(status 2>/dev/null) && ready <<< "$before"; then break; fi
  sleep 1
done
ready <<< "$before"
"$work/client" -duration 8s -report 2s -concurrency 8 | tee "$work/load"
grep -Eq '^[1-9][0-9]* ok, 0 errors' "$work/load"
# Restart the port-forward on its original port so the task SDKs can redial.
forward_same() {
  local target=${1:-svc/smoke-ranger}
  kill "$port_pid" 2>/dev/null || true
  wait "$port_pid" 2>/dev/null || true
  kubectl -n "$namespace" port-forward "$target" "$port:8080" > "$work/port" 2>&1 &
  port_pid=$!
  pids+=("$port_pid")
  for _ in {1..40}; do
    if curl --max-time 1 -fsS "$RANGER_URL/readyz" >/dev/null 2>&1; then return; fi
    sleep .25
  done
  cat "$work/port" >&2; return 1
}
leader=$(status | jq -er '.leader')
leader_pod=${leader%-*}
k get pod "$leader_pod" >/dev/null
# kubectl port-forward binds to one Pod, not the Service's balancer. Pin
# it to the surviving replica so the test doesn't redial a terminating Pod.
standby=$(k get pods -l app.kubernetes.io/instance=smoke,app.kubernetes.io/component=server -o json |
  jq -er --arg leader "$leader_pod" '.items[] | select(.metadata.name != $leader and .metadata.deletionTimestamp == null) | .metadata.name')
forward_same "pod/$standby"
"$work/client" -duration 18s -report 3s -concurrency 8 > "$work/failover-load" 2>&1 &
load_pid=$!
pids+=("$load_pid")
# Wait for the client to receive an assignment before removing the leader.
for _ in {1..20}; do
  if grep -q 'req/s' "$work/failover-load"; then break; fi
  sleep .5
done
grep -q 'req/s' "$work/failover-load"
start=$SECONDS
k delete pod "$leader_pod" --grace-period=0 --force --wait=false
failover() { jq -e --arg old "$leader" --arg pod "$leader_pod" '.leader != $old and (.leader | length) > 0 and (.leader | startswith($pod + "-") | not)' >/dev/null; }
for _ in {1..35}; do
  if after=$(status 2>/dev/null) && failover <<< "$after"; then break; fi
  sleep 1
done
failover <<< "$after"
printf 'Assignment leadership transferred in %ss (%s → %s)\n' "$((SECONDS - start))" "$leader" "$(jq -r '.leader' <<< "$after")"
wait "$load_pid"
tail -5 "$work/failover-load"
grep -Eq '^[1-9][0-9]* ok, 0 errors' "$work/failover-load"
k rollout status deployment/smoke-ranger --timeout=120s
helm upgrade "${chart[@]}" --set 'extraEnv[0].name=LOG_SUCCESS_SAMPLE_WINDOW' --set 'extraEnv[0].value=15s'
k rollout status deployment/smoke-ranger --timeout=120s
# Helm wait can finish before old terminating Pods disappear. Do not pick one.
current=$(k get pods -l app.kubernetes.io/instance=smoke,app.kubernetes.io/component=server -o json |
  jq -er 'first(.items[] | select(.metadata.deletionTimestamp == null and any(.status.conditions[]; .type == "Ready" and .status == "True")) | .metadata.name)')
forward_same "pod/$current"
# The original scoped key and database-backed job survive the rolling upgrade.
for _ in {1..45}; do
  if latest=$(status 2>/dev/null) && ready <<< "$latest"; then break; fi
  sleep 1
done
ready <<< "$latest"
revision() { k get deploy smoke-ranger -o jsonpath='{.metadata.annotations.deployment\.kubernetes\.io/revision}'; }
revision_before=$(revision)
# An unusable migration secret must stop an upgrade before touching the Deployment.
if helm upgrade "${chart[@]}" --set migration.existingSecret=missing-smoke-secret \
  --set migration.activeDeadlineSeconds=10 > "$work/failed-upgrade" 2>&1; then
  echo 'Upgrade unexpectedly succeeded with a missing migration secret' >&2
  exit 1
fi
grep -qi 'pre-upgrade' "$work/failed-upgrade"
[[ $(revision) == "$revision_before" ]]
"$work/client" -duration 5s -report 2s -concurrency 8 | tee "$work/load"
grep -Eq '^[1-9][0-9]* ok, 0 errors' "$work/load"
printf 'Helm install, migration, authenticated routing, leader failover and rolling upgrade passed.\n'
