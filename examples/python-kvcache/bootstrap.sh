#!/bin/sh
# One-shot setup for the example: an admin key, the job, and the keys the
# adapters need, written to the shared /keys volume:
#   dataplane - the backends' rangelet-mode adapters
#   routing   - the client's router-mode adapter (read-only access to the assignment)
set -eu
# The socket volumes are shared by an app and its adapter, both uid 65532: owner-only
# (0700) satisfies the adapter's refusal of group/other-writable socket directories.
for d in /sockets/*; do chown 65532:65532 "$d"; chmod 0700 "$d"; done
until wget -qO- http://ranger:8080/readyz >/dev/null 2>&1; do sleep 1; done
if [ -s /keys/routing ]; then echo "already bootstrapped"; exit 0; fi

admin=$(/app/ranger apikey create --name example-admin --role admin)
# load_source rangelet (the default): the backends report the load they record
# through RangeletService.RecordLoad. A short rebalance interval keeps the
# demo lively.
wget -qO- --header 'Content-Type: application/json' --header "X-API-Key: $admin" \
  --post-data '{"name":"pykv","spec":{"rebalance_interval":"15s","task_ttl":"10s","load_source_params":{"window":"30s"}}}' \
  http://ranger:8080/services.jobs.v1.JobsService/CreateJob
echo
/app/ranger apikey create --name example-backends --role dataplane --job default/pykv > /keys/dataplane
/app/ranger apikey create --name example-client --role routing --job default/pykv > /keys/routing
chmod 0644 /keys/dataplane /keys/routing
echo "bootstrapped: job default/pykv, keys in /keys"
