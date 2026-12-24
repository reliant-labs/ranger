#!/usr/bin/env bash
# End-to-end test of the RangerJob operator on a disposable k3d cluster
# (docs/design/operator.md). No default kubeconfig changes.
#
# Ranger is installed from the Helm chart with kubernetesMembership and
# operator enabled for namespace "shop"; the UNMODIFIED examples/envoy backend
# runs there as a Deployment behind the Service "cart". One RangerJob "cart"
# (membershipSource kubernetes, credentials for routing and proxy) is applied.
# Asserts, in order:
#   1. the Ranger job shop/cart exists with the spec, labelled with the CR's UID
#      and the operator instance (no name label: names do not fit label values);
#   2. both credential Secrets exist with the four env keys, the rangerjob-uid
#      and operator-instance labels and owner references;
#   3. the CR carries this instance's finalizer, goes Ready with liveTasks ==
#      the backend's replicas;
#   4. the routing key authenticates GetAssignment and is refused ReportLoad
#      and CreateJob; the proxy key authenticates GetAssignment;
#   5. an out-of-band UpdateJob is reverted within the resync interval, with a
#      DriftReverted event;
#   6. a spec edit propagates;
#   7. an immutable field edit (consistency) is refused at admission (CEL);
#   8. rotation (annotation) re-mints, and the old key is rejected;
#   9. deleting a credential Secret re-mints it, and the replaced key is rejected;
#  10. deleting the RangerJob deletes the job, revokes the keys and
#      garbage-collects the Secrets;
#  11. a RangerJob with a 200-character metadata.name (and spec.jobName) is
#      Ready and its Secrets are written;
#  12. two operator instances over one namespace: a second operator
#      (operator.instance=other, claimUnassigned=false) reconciles only the
#      RangerJob that names it, and leaves the first instance's alone, and the
#      first leaves its;
#  13. adoption needs Ranger's consent: a job made through the API is refused
#      (AdoptionRefused) until `ranger job allow-adoption` labels it with the
#      RangerJob's UID, then adopted.
#
# Optional: RANGER_TEST_IMAGE (a registry image of Ranger; otherwise this
# checkout is built), K3D_CLUSTER, K3D_SUBNET, POSTGRES_IMAGE.
set -euo pipefail
cd "$(dirname "$0")/.."

cluster=${K3D_CLUSTER:-ranger-op-$$}
image="ranger:operator-$cluster"
backend_image="ranger-envoy-backend:operator-$cluster"
source_image=${RANGER_TEST_IMAGE:-}
postgres=${POSTGRES_IMAGE:-postgres:16-alpine}
release=op
second=op2
work=$(mktemp -d "${TMPDIR:-/tmp}/ranger-op.XXXXXX")
pids=()
created=false
built=false
export KUBECONFIG="$work/kubeconfig"
cleanup() {
  local status=$? pid
  trap - EXIT
  set +e
  if ((status != 0)) && [[ -s $KUBECONFIG ]]; then
    {
      echo "=== FAILED (exit $status): diagnostics ==="
      kubectl get pods -A -o wide
      echo "--- rangerjob"
      kubectl -n shop get rangerjob cart -o yaml
      echo "--- all rangerjobs"
      kubectl -n shop get rangerjob -o custom-columns=NAME:.metadata.name,FINALIZERS:.metadata.finalizers
      echo "--- operator logs"
      # Every replica: the leader and the follower fail differently.
      kubectl -n ranger logs -l "app.kubernetes.io/instance=$release,app.kubernetes.io/component=operator" \
        --all-containers --prefix --tail=120
      echo "--- second operator logs"
      kubectl -n ranger logs deploy/$second-ranger-operator --all-containers --tail=60
      echo "--- events (shop)"
      kubectl -n shop get events --sort-by=.lastTimestamp
      echo "--- secrets (shop, names only)"
      kubectl -n shop get secrets -o custom-columns=NAME:.metadata.name,OWNER:.metadata.ownerReferences[0].kind
      echo "--- lease"
      kubectl -n ranger get lease -o yaml
      echo "--- server logs"
      kubectl -n ranger logs deploy/$release-ranger --tail=40
      [[ -n ${status_json:-} ]] && echo "--- last job status: $status_json"
    } >&2 2>&1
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

for tool in docker k3d kubectl helm jq curl openssl python3 base64; do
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

# --- helpers ---------------------------------------------------------------
# wait_for <seconds> <what> <command...>: retry the command until it succeeds.
wait_for() {
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  while ((SECONDS < deadline)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "timed out after the budget waiting for: $what" >&2
  return 1
}
fail() { echo "FAIL: $*" >&2; exit 1; }
# api <key> <Service/Method path> <json>: the response body on stdout, the HTTP
# status in $work/code. A transport error leaves the status "000".
api() {
  curl --max-time 10 -sS -o "$work/body" -w '%{http_code}' -X POST "$url/$2" \
    -H 'Content-Type: application/json' -H "X-API-Key: $1" --data "$3" >"$work/code" 2>/dev/null || echo 000 >"$work/code"
  cat "$work/body"
}
# denied <key> <path> <json> <connect code>: the call fails with that Connect code.
denied() {
  local body
  body=$(api "$1" "$2" "$3")
  jq -e --arg c "$4" '.code == $c' <<<"$body" >/dev/null || fail "$2 with that key: want $4, got HTTP $(cat "$work/code"): $body"
}
# allowed <key> <path> <json>: the call succeeds.
allowed() {
  api "$1" "$2" "$3" >/dev/null
  [[ $(cat "$work/code") == 200 ]] || fail "$2 with that key: HTTP $(cat "$work/code"): $(cat "$work/body")"
}
jobs=services.jobs.v1.JobsService
asg=services.assignments.v1.AssignmentsService
ref='{"job":{"namespace":"shop","name":"cart"}}'
status() { status_json=$(api "$admin" $jobs/GetJobStatus "$ref") && jq -e '.job.id' <<<"$status_json" >/dev/null && printf '%s' "$status_json"; }
# job_status <namespace> <name>: the Ranger job's status (a failure when it does not exist).
job_status() { api "$admin" $jobs/GetJobStatus "{\"job\":{\"namespace\":\"$1\",\"name\":\"$2\"}}" | jq -e '.job.id' >/dev/null && cat "$work/body"; }
# crf <name> <jsonpath>: a field of shop's RangerJob <name>.
crf() { kubectl -n shop get rangerjob "$1" -o jsonpath="$2"; }
# finalizers_are <name> <finalizer...>: the RangerJob's finalizers are exactly these.
finalizers_are() {
  local name=$1 want
  shift
  want=$(printf '%s\n' "$@" | sort | jq -R . | jq -s -c .)
  [[ $(kubectl -n shop get rangerjob "$name" -o json | jq -c '(.metadata.finalizers // []) | sort') == "$want" ]]
}
synced_reason_is() { [[ $(crf "$1" '{.status.conditions[?(@.type=="Synced")].reason}') == "$2" ]]; }
fin="ranger.reliantlabs.io/finalizer"
secret_field() { kubectl -n shop get secret "$1" -o json | jq -er --arg k "$2" '.data[$k] | @base64d'; }
cr() { kubectl -n shop get rangerjob cart -o jsonpath="$1"; }
interval_is() { status | jq -e --arg v "$1" '.job.spec.rebalanceInterval == $v'; }
# key_is_rejected <key>: GetAssignment with the key answers Unauthenticated.
key_is_rejected() { api "$1" $asg/GetAssignment "$ref" | jq -e '.code == "unauthenticated"'; }
# secret_key_differs <secret> <old key>: the Secret exists again and holds
# another key. A missing Secret reads as "" and must not count as different.
secret_key_differs() {
  local key
  key=$(secret_field "$1" RANGER_API_KEY) && [[ -n $key && $key != "$2" ]]
}
rotation_observed() { [[ $(cr '{.status.observedRotation}') == 1 ]]; }
live_tasks_are() { [[ $(cr '{.status.liveTasks}') == "$1" ]]; }
generation_observed() { [[ $(cr '{.status.observedGeneration}') == "$(cr '{.metadata.generation}')" ]]; }
drift_event() { kubectl -n shop get events --field-selector reason=DriftReverted,involvedObject.name=cart -o name | grep -q .; }
lease_held() { kubectl -n ranger get lease "$release-ranger-operator" -o jsonpath='{.spec.holderIdentity}' | grep -q .; }
secrets_gone() { ! kubectl -n shop get secret cart-ranger-routing >/dev/null 2>&1 && ! kubectl -n shop get secret cart-ranger-proxy >/dev/null 2>&1; }
sa=system:serviceaccount:ranger:$release-ranger-operator

# --- the control plane, the database and the application ---------------------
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
---
apiVersion: v1
kind: Service
metadata: {name: cart}
spec:
  selector: {app: cart}
  ports: [{name: http, port: 80, targetPort: http}]
EOF
kubectl -n shop rollout status deployment/cart --timeout=120s

# One Secret holds the admin key, made before anything runs: the server registers
# it (bootstrapAdminKey) and the operator uses it, so the first install needs no
# `kubectl exec`. The chart's crds/ installs the RangerJob CRD with it.
admin=$(docker run --rm "$image" apikey generate)
kubectl -n ranger create secret generic ranger-admin-key --from-literal=RANGER_API_KEY="$admin"
chart=(./charts/ranger --namespace ranger --wait --timeout 4m
  --set database.existingSecret=ranger-db --set image.repository=ranger
  --set "image.tag=operator-$cluster" --set image.pullPolicy=Never
  --set kubernetesMembership.enabled=true --set 'kubernetesMembership.namespaces={shop}')
operator_values=(--set operator.enabled=true --set operator.apiKey.existingSecret=ranger-admin-key
  --set bootstrapAdminKey.existingSecret=ranger-admin-key
  --set 'operator.namespaces={shop}' --set operator.resyncInterval=5s
  --set operator.advertiseURL="http://$release-ranger.ranger.svc:8080")
helm lint ./charts/ranger --set database.existingSecret=ranger-db --set kubernetesMembership.enabled=true \
  "${operator_values[@]}"
helm upgrade --install "$release" "${chart[@]}" "${operator_values[@]}"
kubectl -n ranger rollout status deployment/$release-ranger --timeout=120s
kubectl get crd rangerjobs.ranger.reliantlabs.io >/dev/null
kubectl wait --for=condition=Established crd/rangerjobs.ranger.reliantlabs.io --timeout=60s

# Create the file first: the backgrounded redirect may not have when sed reads it.
: >"$work/port"
kubectl -n ranger port-forward svc/$release-ranger :8080 > "$work/port" 2>&1 &
pids+=("$!")
port=
for _ in {1..40}; do
  port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) -> .*/\1/p' "$work/port")
  [[ -n $port ]] && break
  sleep .25
done
[[ -n $port ]] || { cat "$work/port" >&2; exit 1; }
url="http://127.0.0.1:$port"
curl -fsS "$url/readyz" >/dev/null

# The server registered the key in that same install, and logged only its prefix.
allowed "$admin" services.apikeys.v1.APIKeysService/ListAPIKeys '{}'
jq -e '[.apiKeys[] | select(.name == "bootstrap" and .createdBy == "bootstrap")] | length == 1' "$work/body" >/dev/null \
  || fail "no bootstrap key listed: $(cat "$work/body")"
# Every replica: one registers the key, the others find it there.
kubectl -n ranger logs -l "app.kubernetes.io/instance=$release,app.kubernetes.io/component=server" \
  --all-containers --prefix --tail=-1 >"$work/server.log"
grep -q 'bootstrap admin key registered' "$work/server.log" || fail "the server did not say it registered the key"
if grep -qF "${admin:11}" "$work/server.log"; then fail "the server logged the admin key"; fi
kubectl -n ranger rollout status deployment/$release-ranger-operator --timeout=120s

# The operator's ServiceAccount: its Role in shop, the Lease in ranger, nothing else.
[[ $(kubectl auth can-i create secrets -n shop --as "$sa") == yes ]]
[[ $(kubectl auth can-i update rangerjobs/status.ranger.reliantlabs.io -n shop --as "$sa") == yes ]]
[[ $(kubectl auth can-i list secrets -n default --as "$sa" || true) == no ]]
[[ $(kubectl auth can-i list secrets -n ranger --as "$sa" || true) == no ]]
[[ $(kubectl auth can-i delete rangerjobs.ranger.reliantlabs.io -n shop --as "$sa" || true) == no ]]
[[ $(kubectl auth can-i create leases.coordination.k8s.io -n ranger --as "$sa") == yes ]]
wait_for 30 "the operator's Lease held" lease_held
echo "operator running; leader: $(kubectl -n ranger get lease $release-ranger-operator -o jsonpath='{.spec.holderIdentity}')"

# The shipped example is a valid RangerJob (admission, with the CEL rules).
kubectl apply --dry-run=server -f examples/kubernetes/rangerjob-cart.yaml >/dev/null
kubectl apply --dry-run=server -f examples/kubernetes/python-adapter.yaml >/dev/null

# --- the RangerJob -------------------------------------------------------------
cat <<EOF | kubectl apply -f -
apiVersion: ranger.reliantlabs.io/v1alpha1
kind: RangerJob
metadata: {name: cart, namespace: shop}
spec:
  description: cart, from the operator e2e
  membershipSource: kubernetes
  membershipSourceParams: {port: http}
  loadSource: router
  taskTTL: 2m
  rebalanceInterval: 20s
  credentials:
    - {role: routing, secretName: cart-ranger-routing}
    - {role: proxy, secretName: cart-ranger-proxy}
EOF
uid=$(cr '{.metadata.uid}')
[[ -n $uid ]]

# 1. The Ranger job exists with the spec and the ownership labels.
wait_for 60 "the Ranger job shop/cart" status
status_json=$(status)
jq -e --arg uid "$uid" '
  .job.spec.membershipSource == "kubernetes"
  and .job.spec.membershipSourceParams.namespace == "shop"
  and .job.spec.membershipSourceParams.service == "cart"
  and .job.spec.membershipSourceParams.port == "http"
  and .job.spec.loadSource == "router"
  and .job.spec.taskTtl == "120s"
  and .job.spec.rebalanceInterval == "20s"
  and .job.description == "cart, from the operator e2e"
  and .job.labels["ranger.reliantlabs.io/managed-by"] == "ranger-operator"
  and .job.labels["ranger.reliantlabs.io/owner-uid"] == $uid
  and .job.labels["ranger.reliantlabs.io/owner-namespace"] == "shop"
  and .job.labels["ranger.reliantlabs.io/operator-instance"] == "'"$release"'"
  and (.job.labels | has("ranger.reliantlabs.io/owner-name") | not)' <<<"$status_json" >/dev/null \
  || fail "the Ranger job does not match the RangerJob: $status_json"
echo "1. job shop/cart exists, labelled with owner-uid $uid and instance $release"

# 2. Both Secrets, in the shape envFrom needs, owned by the CR.
wait_for 60 "both credential Secrets" kubectl -n shop get secret cart-ranger-routing cart-ranger-proxy
for s in cart-ranger-routing cart-ranger-proxy; do
  kubectl -n shop get secret "$s" -o json | jq -e --arg uid "$uid" '
    (.data | keys | sort) == ["RANGER_API_KEY","RANGER_JOB","RANGER_NAMESPACE","RANGER_URL"]
    and (.data.RANGER_API_KEY | @base64d | length) > 20
    and (.data.RANGER_NAMESPACE | @base64d) == "shop"
    and (.data.RANGER_JOB | @base64d) == "cart"
    and (.data.RANGER_URL | @base64d) == "'"http://$release-ranger.ranger.svc:8080"'"
    and .metadata.labels["app.kubernetes.io/managed-by"] == "ranger-operator"
    and .metadata.labels["ranger.reliantlabs.io/rangerjob-uid"] == $uid
    and .metadata.labels["ranger.reliantlabs.io/operator-instance"] == "'"$release"'"
    and (.metadata.labels | has("ranger.reliantlabs.io/rangerjob") | not)
    and (.metadata.annotations["ranger.reliantlabs.io/key-prefix"] | length) > 0
    and (.metadata.ownerReferences | length) == 1
    and .metadata.ownerReferences[0].kind == "RangerJob"
    and .metadata.ownerReferences[0].name == "cart"
    and .metadata.ownerReferences[0].uid == $uid
    and .metadata.ownerReferences[0].controller == true' >/dev/null \
    || fail "Secret $s is not as designed (keys only shown here): $(kubectl -n shop get secret "$s" -o json | jq -c '{keys: (.data | keys), meta: .metadata}')"
done
routing_key=$(secret_field cart-ranger-routing RANGER_API_KEY)
proxy_key=$(secret_field cart-ranger-proxy RANGER_API_KEY)
[[ $routing_key != "$proxy_key" ]] || fail "one key was written to both Secrets"
echo "2. Secrets cart-ranger-routing and cart-ranger-proxy hold their keys"

# 3. Ready, with every pod a live task.
kubectl -n shop wait --for=condition=Ready rangerjob/cart --timeout=120s
wait_for 60 "liveTasks == 3" live_tasks_are 3
[[ $(cr '{.status.job.name}') == cart ]]
generation_observed
finalizers_are cart "$fin.$release" || fail "cart finalizers = $(cr '{.metadata.finalizers}'), want [$fin.$release]"
[[ $(cr '{.metadata.annotations.ranger\.reliantlabs\.io/operator-instance}') == "$release" ]] || fail "cart does not record the claiming instance"
echo "3. RangerJob Ready, liveTasks=$(cr '{.status.liveTasks}'), generation $(cr '{.status.generation}')"

# 4. The minted keys authenticate with exactly their roles.
allowed "$routing_key" $asg/GetAssignment "$ref"
allowed "$proxy_key" $asg/GetAssignment "$ref"
denied "$routing_key" services.load.v1.LoadService/ReportLoad \
  '{"job":{"namespace":"shop","name":"cart"},"reporterId":"e2e","incarnation":"1","load":{"generation":1,"windowStart":"2026-01-01T00:00:00Z","windowEnd":"2026-01-01T00:00:10Z","ranges":[{"start":"0","end":"9223372036854775808","load":1}]}}' \
  permission_denied
denied "$routing_key" $jobs/CreateJob '{"name":"intruder","spec":{}}' permission_denied
denied "$proxy_key" $jobs/CreateJob '{"name":"intruder","spec":{}}' permission_denied
denied "not-a-key" $asg/GetAssignment "$ref" unauthenticated
echo "4. routing and proxy keys authenticate GetAssignment; routing is refused ReportLoad and CreateJob"

# 5. Drift: an out-of-band UpdateJob is reverted within the resync interval.
job_id=$(status | jq -r '.job.id')
drift=$(status | jq -c '{job: (.job | .spec.rebalanceInterval = "7s"), updateMask: "spec"}')
allowed "$admin" $jobs/UpdateJob "$drift"
status_json=$(status)
jq -e '.job.spec.rebalanceInterval == "7s"' <<<"$status_json" >/dev/null || fail "the out-of-band UpdateJob did not apply: $status_json"
wait_for 60 "rebalanceInterval reverted to 20s" interval_is 20s
wait_for 30 "a DriftReverted event" drift_event
status_json=$(status)
jq -e --arg id "$job_id" '.job.id == $id' <<<"$status_json" >/dev/null || fail "the job was recreated instead of updated"
echo "5. out-of-band change reverted; $(kubectl -n shop get events --field-selector reason=DriftReverted -o name | wc -l) DriftReverted event(s)"

# 6. A spec edit propagates.
kubectl -n shop patch rangerjob cart --type merge -p '{"spec":{"rebalanceInterval":"25s"}}'
wait_for 60 "rebalanceInterval 25s in Ranger" interval_is 25s
wait_for 30 "observedGeneration == generation" generation_observed
echo "6. spec edit propagated (rebalanceInterval 25s)"

# 7. An immutable field is refused at admission, and nothing changes.
before=$(cr '{.metadata.generation}')
if err=$(kubectl -n shop patch rangerjob cart --type merge -p '{"spec":{"consistency":"LEASED"}}' 2>&1); then
  fail "an edit of consistency was accepted: $err"
fi
grep -q "consistency is fixed when the job is created" <<<"$err" || fail "unexpected refusal: $err"
[[ $(cr '{.metadata.generation}') == "$before" && -z $(cr '{.spec.consistency}') ]] || fail "the refused edit changed the RangerJob"
echo "7. consistency edit refused: ${err##*: }"

# 8. Rotation: the annotation re-mints every credential; grace 0 kills the old keys.
old_routing=$routing_key old_proxy=$proxy_key
kubectl -n shop annotate rangerjob cart ranger.reliantlabs.io/rotate=1 --overwrite
wait_for 60 "the routing Secret re-minted" secret_key_differs cart-ranger-routing "$old_routing"
wait_for 60 "the proxy Secret re-minted" secret_key_differs cart-ranger-proxy "$old_proxy"
routing_key=$(secret_field cart-ranger-routing RANGER_API_KEY)
proxy_key=$(secret_field cart-ranger-proxy RANGER_API_KEY)
allowed "$routing_key" $asg/GetAssignment "$ref"
allowed "$proxy_key" $asg/GetAssignment "$ref"
wait_for 30 "the old routing key rejected" key_is_rejected "$old_routing"
wait_for 30 "the old proxy key rejected" key_is_rejected "$old_proxy"
wait_for 30 "observedRotation recorded" rotation_observed
echo "8. rotation re-minted both keys; the old keys are rejected"

# 9. A deleted credential Secret is re-minted; the key it held is revoked.
old_proxy=$proxy_key
kubectl -n shop delete secret cart-ranger-proxy --wait=true
wait_for 30 "cart-ranger-proxy re-minted" secret_key_differs cart-ranger-proxy "$old_proxy"
proxy_key=$(secret_field cart-ranger-proxy RANGER_API_KEY)
allowed "$proxy_key" $asg/GetAssignment "$ref"
wait_for 30 "the replaced proxy key rejected" key_is_rejected "$old_proxy"
[[ $(kubectl -n shop get secret cart-ranger-proxy -o jsonpath='{.metadata.ownerReferences[0].uid}') == "$uid" ]]
echo "9. deleted Secret re-minted; the lost key is revoked"

# 10. Deleting the RangerJob deletes the job, revokes the keys, collects the Secrets.
kubectl -n shop delete rangerjob cart --wait=true --timeout=90s
denied "$admin" $jobs/GetJobStatus "$ref" not_found
allowed "$admin" services.apikeys.v1.APIKeysService/ListAPIKeys '{"namePrefix":"rangerjob/'"$release"'/'"$uid"'/"}'
jq -e '(.apiKeys // []) | length == 0' "$work/body" >/dev/null || fail "keys of the deleted RangerJob remain listed: $(jq -c '[.apiKeys[]?.prefix]' "$work/body")"
denied "$routing_key" $asg/GetAssignment "$ref" unauthenticated
denied "$proxy_key" $asg/GetAssignment "$ref" unauthenticated
wait_for 60 "the credential Secrets garbage-collected" secrets_gone
echo "10. RangerJob deleted: job gone, keys rejected and unlisted, Secrets collected"

# 11. Names of any length: a 200-character metadata.name with spec.jobName.
long=$(printf 'x%.0s' $(seq 1 200))
cat <<EOF | kubectl apply -f -
apiVersion: ranger.reliantlabs.io/v1alpha1
kind: RangerJob
metadata: {name: $long, namespace: shop}
spec:
  jobName: longjob
  description: a 200-character resource name
  membershipSource: kubernetes
  membershipSourceParams: {service: cart, port: http}
  credentials:
    - {role: proxy, secretName: longjob-ranger-proxy}
EOF
kubectl -n shop wait --for=condition=Ready "rangerjob/$long" --timeout=120s
long_uid=$(kubectl -n shop get rangerjob "$long" -o jsonpath='{.metadata.uid}')
wait_for 60 "the long job's Secret" kubectl -n shop get secret longjob-ranger-proxy
kubectl -n shop get secret longjob-ranger-proxy -o json | jq -e --arg uid "$long_uid" --arg n "$long" '
  .metadata.labels["ranger.reliantlabs.io/rangerjob-uid"] == $uid
  and .metadata.ownerReferences[0].name == $n and (.metadata.ownerReferences[0].name | length) == 200' >/dev/null \
  || fail "the long-named RangerJob's Secret is not as designed"
job_status shop longjob | jq -e --arg uid "$long_uid" '.job.labels["ranger.reliantlabs.io/owner-uid"] == $uid' >/dev/null \
  || fail "the job longjob is not owned by the long-named RangerJob"
kubectl -n shop delete rangerjob "$long" --wait=true --timeout=90s
denied "$admin" $jobs/GetJobStatus '{"job":{"namespace":"shop","name":"longjob"}}' not_found
echo "11. a 200-character RangerJob name works: job longjob, Secret labelled with the UID"

# 12. Two operator instances over one namespace. The second is the chart's operator
# manifests for another release, applied on their own (the control plane is the first
# release's): instance "other", never claiming a RangerJob that names no instance.
helm template "$second" ./charts/ranger --namespace ranger --show-only templates/operator.yaml \
  --set database.existingSecret=ranger-db --set kubernetesMembership.enabled=true --set 'kubernetesMembership.namespaces={shop}' \
  --set image.repository=ranger --set "image.tag=operator-$cluster" --set image.pullPolicy=Never \
  --set operator.enabled=true --set operator.apiKey.existingSecret=ranger-admin-key \
  --set 'operator.namespaces={shop}' --set operator.resyncInterval=5s --set operator.replicaCount=1 \
  --set "operator.rangerURL=http://$release-ranger.ranger.svc:8080" --set operator.instance=other \
  --set operator.claimUnassigned=false | kubectl apply -f -
kubectl -n ranger rollout status "deployment/$second-ranger-operator" --timeout=120s
cat <<EOF | kubectl apply -f -
apiVersion: ranger.reliantlabs.io/v1alpha1
kind: RangerJob
metadata: {name: shared, namespace: shop}
spec:
  membershipSource: kubernetes
  membershipSourceParams: {service: cart, port: http}
  credentials:
    - {role: routing, secretName: shared-ranger-routing}
---
apiVersion: ranger.reliantlabs.io/v1alpha1
kind: RangerJob
metadata: {name: mine, namespace: shop}
spec:
  operatorInstance: other
  membershipSource: kubernetes
  membershipSourceParams: {service: cart, port: http}
  credentials:
    - {role: routing, secretName: mine-ranger-routing}
EOF
kubectl -n shop wait --for=condition=Ready rangerjob/shared rangerjob/mine --timeout=120s
# Settle for three resync intervals, so a wrong claim would have been made by now.
sleep 16
finalizers_are shared "$fin.$release" || fail "shared (names no instance) finalizers = $(crf shared '{.metadata.finalizers}'), want only the first instance's"
finalizers_are mine "$fin.other" || fail "mine (operatorInstance: other) finalizers = $(crf mine '{.metadata.finalizers}'), want only $fin.other"
[[ $(crf shared '{.metadata.annotations.ranger\.reliantlabs\.io/operator-instance}') == "$release" ]] || fail "shared does not record its claimant"
job_status shop shared | jq -e '.job.labels["ranger.reliantlabs.io/operator-instance"] == "'"$release"'"' >/dev/null || fail "job shop/shared is not the first instance's"
job_status shop mine | jq -e '.job.labels["ranger.reliantlabs.io/operator-instance"] == "other"' >/dev/null || fail "job shop/mine is not the second instance's"
for pair in "shared-ranger-routing:$release" mine-ranger-routing:other; do
  kubectl -n shop get secret "${pair%%:*}" -o json | jq -e --arg i "${pair##*:}" '.metadata.labels["ranger.reliantlabs.io/operator-instance"] == $i' >/dev/null \
    || fail "Secret ${pair%%:*} is not labelled with instance ${pair##*:}"
done
kubectl -n shop delete rangerjob shared mine --wait=true --timeout=90s
denied "$admin" $jobs/GetJobStatus '{"job":{"namespace":"shop","name":"shared"}}' not_found
denied "$admin" $jobs/GetJobStatus '{"job":{"namespace":"shop","name":"mine"}}' not_found
echo "12. two instances: shared claimed by $release only, mine reconciled by other only; both cleaned up by their own"

# 13. Adoption needs Ranger's consent. A job made through the API, then a RangerJob
# of the same name that asks to adopt it: refused until a Ranger admin consents.
allowed "$admin" $jobs/CreateJob '{"namespace":"shop","name":"legacy","description":"made with the API","spec":{"rebalanceInterval":"30s","taskTtl":"60s"}}'
cat <<EOF | kubectl apply -f -
apiVersion: ranger.reliantlabs.io/v1alpha1
kind: RangerJob
metadata:
  name: legacy
  namespace: shop
  annotations: {ranger.reliantlabs.io/adopt: "true"}
spec:
  description: adopted by the operator
  rebalanceInterval: 20s
EOF
legacy_uid=$(crf legacy '{.metadata.uid}')
wait_for 60 "AdoptionRefused" synced_reason_is legacy AdoptionRefused
msg=$(crf legacy '{.status.conditions[?(@.type=="Synced")].message}')
grep -q "allow-adoption shop/legacy --rangerjob-uid $legacy_uid" <<<"$msg" || fail "the refusal does not print the consent command with the UID: $msg"
job_status shop legacy | jq -e '(.job.labels // {}) | has("ranger.reliantlabs.io/owner-uid") | not' >/dev/null || fail "the job was taken without consent"
job_status shop legacy | jq -e '.job.spec.rebalanceInterval == "30s"' >/dev/null || fail "the refused adoption changed the job"
kubectl -n ranger exec "deploy/$release-ranger" -- /app/ranger job allow-adoption shop/legacy --rangerjob-uid "$legacy_uid"
wait_for 60 "legacy adopted" synced_reason_is legacy Synced
job_status shop legacy | jq -e --arg uid "$legacy_uid" '
  .job.labels["ranger.reliantlabs.io/owner-uid"] == $uid
  and (.job.labels | has("ranger.reliantlabs.io/adoptable-by") | not)
  and .job.spec.rebalanceInterval == "20s"' >/dev/null || fail "the adopted job is not as designed: $(cat "$work/body")"
kubectl -n shop delete rangerjob legacy --wait=true --timeout=90s
denied "$admin" $jobs/GetJobStatus '{"job":{"namespace":"shop","name":"legacy"}}' not_found
echo "13. adoption: refused without consent, adopted after allow-adoption; the job follows the spec"

printf 'RangerJob operator: job, credentials, drift revert, edits, admission, rotation, re-mint, deletion, long names, instances and adoption passed.\n'
