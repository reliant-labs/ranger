"""
What ranger RUNS — every workload, declared ONCE.

YOURS. forge scaffolds this file once and never rewrites it. `forge
scaffold service|worker|binary|operator` APPENDS a new declaration to the
end; nothing else forge does touches what is already here. Edit it
freely — reorder it, comment it, delete a workload you no longer ship.

DECLARE ONCE, BIND PER ENV
==========================
A declaration here states the facts that are true WHEREVER the workload
runs: how it is built, the subcommand it runs (`args`), its ports, and the
credentials it reads (`config_secrets`). It says nothing about WHERE it
runs. Each environment's `deploy/kcl/<env>/main.k` binds it to a runtime:

    forge.OnHost {runner = "go-run"}      a local process (the dev loop)
    forge.OnCluster {target = _prod}      a Kubernetes cluster you operate
    forge.OnHosted {}                     the forge control plane
    forge.OnCompose {service = "nats"}    a docker-compose service
    forge.BuildOnly {}                    built and shipped, never run

The same `args` select the subcommand on every runtime: forge derives
`go run ./cmd/ranger <args>` on the host, and a pod runs the
image's ENTRYPOINT (`/app/ranger`) with `<args>`. Nothing about a
workload is re-stated per runtime, so the dev loop and prod cannot drift.

Probes are not declared here, and do not need to be: forge writes a
`/readyz` readiness and a `/healthz` liveness probe on the `http` port into
the spec of every service it builds, on every runtime. That is exactly what
the scaffolded server serves. Declare `probes` only to change them.

WHAT A WORKLOAD IS
==================
One deployable unit: an executable, the args that select what it does,
and where it runs. In Kubernetes terms, what becomes ONE Deployment.

A workload is NOT a proto service. One binary can mount a dozen Connect
services on a shared mux and still be ONE workload, because it is one
process with one image and one set of args. The binary's commands are
the roots of its composition graph (cmd/ranger/cmd/roots_gen.go):
`args = ["server"]` runs the default root — every service and worker in
one process — and there is NO command per service. So no service or
worker is declared here: each env runs them all as its `_api` (the
binary's `server`), in deploy/kcl/<env>/main.k.

Splitting one into a process of its own is a new root: a `//forge:root`
struct in internal/app (forge generate gives it a command), then a
workload bound to it (`import config_gen` above), which renders only
if the root exists:

    billing = fw.Workload {
        name = "billing"
        kind = "service"
        build = forge.GoBuild {cmd = "./cmd/ranger", output_name = "ranger", flags = ["-trimpath"]}
        ports = [fw.Port {name = "http", port = 8080, expose = True}]
    } | config_gen.root_of("billing")

A subcommand of your own that mounts SEVERAL components (an `admin-api`
serving every admin service, say) is one workload too. List what it
runs in its `serves`, so `forge lint` knows those components are
deployed and `forge scaffold` does not declare a second workload for one:

    serves = ["billing-admin", "user-admin"]

When most components of a kind run in such processes and none states
`serves`, `forge scaffold` declares no workload for a new one either; it
prints the choice instead.

  kind = "service"   Deployment + Service (named ports)
  kind = "worker"    Deployment, no Service (nothing dials it)
  kind = "cron"      CronJob on `schedule` (a process that runs to completion)
  kind = "job"       one-shot; `before` names who waits on it
  kind = "operator"  controller Deployment + cluster RBAC
  kind = "tool"      built, never scheduled

A field a kind or a runtime cannot honour is REJECTED at render, naming
the field and the reason, rather than silently dropped: `replicas` on a
job, `namespacedRBAC` on a host process, `clusterRBAC` on the hosted
runtime.

REFINE PER ENV
==============
An environment refines a declaration with KCL's `|` merge and states only
the difference:

    wl.billing | {replicas = 3}
    wl.billing | {runtime = forge.OnCluster {target = _k3d}}

`|` preserves the schema type, so every check re-runs on the merged
result: a bad override fails at that env, naming the field.

ADDING SOMETHING THAT ISN'T GO CODE
===================================
Anything can be a workload. Declare it in the env that HAS it rather than
here, and only that env gets it. Every image names its own registry — a
third-party one included, because there is no env registry to fall back on:

    # in deploy/kcl/dev/main.k
    _nats = fw.Workload {
        name = "nats"
        image = "docker.io/library/nats:2.10"
        ports = [fw.Port {name = "client", port = 4222}]
        runtime = forge.OnCluster {target = _k3d}
    }
"""

import forge
import forge.workloads as fw

# One NAMED declaration per deployable unit. The name is what each
# environment refines (`wl.billing | {...}`), which is why these are
# bindings rather than entries in one anonymous list.

# The deploy-time schema migration — YOURS to change.
#
# `before = [fw.BEFORE_ALL]` is the BROADCAST form: it gates EVERY workload
# in whichever environment deploys it, without naming any of them. On a
# cluster that is an initContainer on each dependent, so the schema is
# current BEFORE any new pod serves a request and a failed migration stalls
# the rollout with the old pods still serving. On the host runtime forge
# runs it to completion before starting anything it gates, and on the
# hosted runtime the control plane does the same. Concurrent replicas are
# safe — golang-migrate takes a postgres advisory lock.
#
# Do NOT replace the wildcard with a list of workload names. The list would
# go stale the next time someone adds a workload, and the failure is silent:
# it renders, it passes every check, and the new workload just is not gated.
#
# An environment that migrates OUT OF BAND (a DBA-run pipeline, a managed
# database console, a separate release train) drops this workload from the
# list it deploys, in deploy/kcl/<env>/main.k:
#
#     workloads = [w for w in wl.ALL if w.name != "migrate"]
#
# To run a different tool entirely, set `command` (the argv, verbatim).
migrate = fw.Workload {
    name = "migrate"
    kind = "job"
    image = "ghcr.io/reliant-labs/ranger"
    # flags: -trimpath lets every worktree share Go's build cache; forge build,
    # go run and air all pass it, and debug builds stay untrimmed. To keep
    # absolute source paths, remove it or add "-trimpath=false" after it.
    build = forge.GoBuild {cmd = "./cmd/ranger", output_name = "ranger", flags = ["-trimpath"]}
    args = ["db", "migrate", "up"]
    before = [fw.BEFORE_ALL]
    config_secrets = ["DATABASE_URL"]
}

# `ranger extproc`: the Envoy ext_proc endpoint picker (docs/envoy.md). The
# same image, its own subcommand and typed config (ExtprocConfig); it needs no
# database, only a proxy-role key and a route table. It is declared here but
# NOT in ALL: a route table and a key exist only in a real deployment, so an
# environment that fronts a job with Envoy adds it explicitly, e.g. in
# deploy/kcl/<env>/main.k:
#
#     workloads = wl.ALL + [wl.extproc | {runtime = forge.OnCluster {target = _prod}}]
#
# and supplies RANGER_EXTPROC_ROUTES (a mounted file) and RANGER_API_KEY
# (a secret). The Helm chart (charts/ranger, extproc.enabled) is the
# packaged alternative.
extproc = fw.Workload {
    name = "extproc"
    kind = "service"
    image = "ghcr.io/reliant-labs/ranger"
    build = forge.GoBuild {cmd = "./cmd/ranger", output_name = "ranger", flags = ["-trimpath"]}
    args = ["extproc"]
    ports = [fw.Port {name = "grpc", port = 9002}, fw.Port {name = "admin", port = 9003}]
    config_secrets = ["RANGER_API_KEY"]
}

# Every workload this project ships. `forge scaffold` appends to this
# list, and each environment starts from it.
#
# An environment is NOT obliged to deploy all of them — `deploy/kcl/<env>/main.k`
# names what IT runs, so an env can drop one, refine one, or add a workload
# only it has. This list is "what exists", not "what every env deploys".
ALL: [fw.Workload] = [migrate]
