#!/usr/bin/env bash
# scripts/demo.sh — docs/getting-started.md, automated.
#
# Brings up the control plane (`reliant forge env up dev`), mints an admin and
# a dataplane API key, creates a job, starts three kvcache servers and runs the
# load generator through three phases:
#
#   1. uniform keys                       — traffic splits evenly
#   2. Zipf-skewed keys (-zipf 1.2)       — watch max/mean fall as Ranger rebalances
#   3. skewed keys, one server SIGTERMed  — its ranges move, the client keeps going
#
# Usage: scripts/demo.sh            (or: task demo)
#
# Environment:
#   RANGER_URL   use this control plane instead of starting one (it must be the
#                dev env's: the API keys are minted through `env exec dev`)
#   JOB          job name (default kvdemo); re-running reuses it
#   PORT_BASE    servers listen on PORT_BASE+1..3 (default 9000)
#   PHASE        seconds per load phase (default 30)
#   FORGE        the forge CLI (default "reliant forge")
#
# The servers stop when the script exits; the control plane keeps running.
# Stop it with `reliant forge env down dev`.
set -euo pipefail
cd "$(dirname "$0")/.."

read -r -a FORGE <<<"${FORGE:-reliant forge}"
JOB=${JOB:-kvdemo}
PORT_BASE=${PORT_BASE:-9000}
PHASE=${PHASE:-30}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/ranger-demo.XXXXXX")

log() { printf '\n\033[1;34m==>\033[0m %s\n' "$*"; }
die() { printf '\033[1;31merror:\033[0m %s\n' "$*" >&2; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

for tool in go curl; do have "$tool" || die "$tool is required"; done
have "${FORGE[0]}" || die "${FORGE[*]} is required (set FORGE to override)"

servers=() # n -> pid of server kv-n
cleanup() {
	local pid
	for pid in "${servers[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
	wait 2>/dev/null || true
	log "servers stopped (logs in $WORK). The control plane is still up: ${FORGE[*]} env down dev"
}
trap cleanup EXIT

# --- 1. The control plane ------------------------------------------------------
if [[ -z "${RANGER_URL:-}" ]]; then
	# --no-seed: forge's dev auto-seed would fill jobs/assignments with
	# placeholder rows the assigner then tries to lead.
	log "starting the control plane: ${FORGE[*]} env up dev --no-seed"
	out=$("${FORGE[@]}" env up dev --no-seed 2>&1) || { printf '%s\n' "$out"; die "env up failed"; }
	RANGER_URL=$(sed -n 's/^RESULT: ok env=dev url=\([^ ]*\).*/\1/p' <<<"$out" | tail -n 1)
	[[ -n "$RANGER_URL" ]] || { printf '%s\n' "$out"; die "could not find the API URL in env up's output"; }
fi
curl -fsS "$RANGER_URL/healthz" >/dev/null || die "control plane at $RANGER_URL is not healthy"
log "control plane: $RANGER_URL"

log "building ranger and the kvcache example into $WORK"
go build -o "$WORK/ranger" ./cmd/ranger
go build -o "$WORK/kvserver" ./examples/kvcache/server
go build -o "$WORK/kvclient" ./examples/kvcache/client

# `ranger apikey` talks to the database; env exec hands it the dev env's DATABASE_URL.
ranger() { "${FORGE[@]}" env exec dev -- "$WORK/ranger" "$@" 2>>"$WORK/ranger-cli.log"; }

# --- 2. Keys and the job ----------------------------------------------------------
ADMIN_KEY=$(ranger apikey create --name "demo-admin-$$" --role admin)

rpc() { # rpc <Service/Method> <json>
	curl -sS -X POST "$RANGER_URL/$1" -H 'Content-Type: application/json' -H "X-API-Key: $ADMIN_KEY" -d "$2"
}
pretty() { if have jq; then jq -c "$@"; else cat; echo; fi; }

log "creating job default/$JOB (rebalance every 10s, task_ttl 15s)"
resp=$(rpc services.jobs.v1.JobsService/CreateJob \
	"{\"name\": \"$JOB\", \"spec\": {\"balancer\": \"weighted-move\", \"rebalance_interval\": \"10s\", \"task_ttl\": \"15s\"}}")
case "$resp" in
*'"job"'*) ;;
*already_exists*) echo "job default/$JOB already exists; reusing it" ;;
*) die "CreateJob: $resp" ;;
esac
export RANGER_URL RANGER_JOB=$JOB
RANGER_API_KEY=$(ranger apikey create --name "demo-$JOB-$$" --role dataplane --job "default/$JOB")
export RANGER_API_KEY

status() {
	rpc services.jobs.v1.JobsService/GetJobStatus "{\"job\": {\"name\": \"$JOB\"}}" |
		pretty '{generation, reason: .stats.reason, imbalance: .stats.imbalance, tasks: [.tasks[]? | {taskId, live, rangeCount, load: (.load // 0 | floor)}]}'
}

# --- 3. Three servers ---------------------------------------------------------------
start_server() { # start_server <n>
	local id="kv-$1" port=$((PORT_BASE + $1))
	"$WORK/kvserver" -task-id "$id" -listen ":$port" >"$WORK/$id.log" 2>&1 &
	servers[$1]=$!
	echo "$id on :$port (pid $!, log $WORK/$id.log)"
}
log "starting three kvcache servers"
for n in 1 2 3; do start_server "$n"; done

live=0
for _ in $(seq 1 60); do
	live=$(rpc services.jobs.v1.JobsService/GetJobStatus "{\"job\": {\"name\": \"$JOB\"}}" | { grep -o '"live":true' || true; } | wc -l)
	[[ $live -ge 3 ]] && break
	sleep 1
done
[[ $live -ge 3 ]] || die "only $live of 3 tasks became live; see $WORK/kv-*.log"
status

# --- 4. Load ---------------------------------------------------------------------------
client() { "$WORK/kvclient" -concurrency 32 -report 5s "$@"; }

log "phase 1: uniform keys for ${PHASE}s — the three tasks split the traffic evenly"
client -duration "${PHASE}s"

log "phase 2: Zipf-skewed keys for $((PHASE * 2))s — watch max/mean fall as Ranger rebalances"
client -duration "$((PHASE * 2))s" -zipf 1.2
status

log "phase 3: skewed keys; kv-2 gets SIGTERM after 10s — it drains, its ranges move, the client keeps working"
client -duration "${PHASE}s" -zipf 1.2 &
cpid=$!
sleep 10
kill -TERM "${servers[2]}"
wait "${servers[2]}" 2>/dev/null || true
unset 'servers[2]'
echo "kv-2: $(grep -E 'all ranges moved away|not all released' "$WORK/kv-2.log" | tail -n 1 || true)"
wait "$cpid"
status

log "the last generations (newest first)"
rpc services.assignments.v1.AssignmentsService/ListGenerations "{\"job\": {\"name\": \"$JOB\"}}" |
	pretty '.generations[:8][] | {generation, reason: .stats.reason, tasks: .stats.taskCount, imbalance: .stats.imbalance, keyChurn: .stats.keyChurn}'
