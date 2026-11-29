#!/bin/sh
# One-shot setup for the example: an admin key, the job, and the two keys the
# data plane needs — a dataplane key for the sidecars and a proxy key for
# `ranger extproc` — written to the shared /keys volume.
set -eu
until wget -qO- http://ranger:8080/readyz >/dev/null 2>&1; do sleep 1; done
if [ -s /keys/proxy ]; then echo "already bootstrapped"; exit 0; fi

admin=$(/app/ranger apikey create --name example-admin --role admin)
# load_source router: the job balances on the load ranger extproc reports, so
# the unmodified backends need report nothing. A short rebalance interval
# keeps the demo lively.
wget -qO- --header 'Content-Type: application/json' --header "X-API-Key: $admin" \
  --post-data '{"name":"kvcache","spec":{"rebalance_interval":"15s","task_ttl":"10s","load_source":"router","load_source_params":{"window":"30s"}}}' \
  http://ranger:8080/services.jobs.v1.JobsService/CreateJob
echo
/app/ranger apikey create --name example-sidecars --role dataplane --job default/kvcache > /keys/dataplane
/app/ranger apikey create --name example-extproc --role proxy --job default/kvcache > /keys/proxy
chmod 0644 /keys/dataplane /keys/proxy
echo "bootstrapped: job default/kvcache, keys in /keys"
