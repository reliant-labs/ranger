"""
The `dev` environment of ranger: the local dev loop.

This file BINDS; it does not declare. `deploy/kcl/workloads.k` states what
each workload is (build, subcommand, ports, credentials). This file says
where each one runs HERE, and states the values only this environment
knows: ports on this machine and the dev database.

Each workload is bound HERE, one line each, to where it runs in dev. The
API and jobs run as HOST PROCESSES (`forge.OnHost`), so there is no docker
build in the loop and no container runtime required. The API is ONE
process — `_api`, the binary's `server`, every service on one Connect mux;
air rebuilds and restarts it when a .go file changes. A job runs
`go run ./cmd/ranger <args>`.

dev is the only forge environment. Ranger is deployed with its Helm chart
(charts/ranger, docs/kubernetes.md), from the image the Dockerfile builds.

RENDER THIS THROUGH FORGE (`forge env render dev`, `forge env up
dev`), not a bare `kcl run`: the ports below are declared with forge
builtins (`plugin.resolve_port` / `plugin.allocate_port`) that exist only
when forge evaluates the file. `output = forge.render(bundle)` is the one
entrypoint.
"""

import forge
import forge.workloads as fw

# The port primitives — forge builtins, imported from the plugin namespace.
import kcl_plugin.forge as plugin

# What this project RUNS — declared once, shared by every env.
import ..workloads as wl

# Per-environment config values (the typed AppConfig instance in config.k,
# next to this file); `config_gen.appConfigEnvMap` projects them into each
# workload's env.
import config_gen
import .config as appcfg

# Gateway API ingress topology — user-owned. Base lives in
# `deploy/kcl/ingress.k`; this env may override hosts, ports, or TLS.
import .ingress as ing

# ---------------------------------------------------------------------------
# PORTS — declared HERE, once, and referenced everywhere else.
# ---------------------------------------------------------------------------
# A port is a fact TWO things have to agree on: whatever binds it and
# whatever dials it. Each one is a variable, and every reference reads it.
#
#   plugin.resolve_port(name, preferred) is AVAILABILITY-CHECKED: it takes
#   `preferred` when free, steps to the next free port when not, and
#   remembers the answer in the primary checkout's .forge/host-ports.json,
#   scoped to this exact worktree and environment. Concurrent forge processes
#   reserve under one lock, even before listeners start.
#
#   plugin.allocate_port(base, key) is DETERMINISTIC: it does NOT step off a
#   busy port. Use it when something outside these declarations was already
#   told the number (a cluster's pre-mapped ingress port).

# The dev database. On a machine already running another stack on 5432 this
# steps to 5433 and stays there, and the DSN below follows it.
_postgres_port = plugin.resolve_port("ranger-dev-postgres", 5432)

# The port each long-running host process BINDS (the API's mux, a split-out
# worker's health endpoint). Host processes share this machine, so each one
# gets its own availability-checked port instead of the container convention
# (every pod owns :8080). The API (`_api`) holds the
# `ranger-dev-api` key.
_port_of = lambda name: str -> int {
    plugin.resolve_port("ranger-dev-api" if name == "api" else "ranger-dev-" + name, 8085)
}

# The loopback pprof side-listener of each long-running host process. The
# config default (127.0.0.1:6060) is one port for every process on the
# machine: the second one to start loses it, and `forge env status` then
# probes whichever process DID bind it and reports that process's profiles
# as this app's. Each process gets its own, by the same rule as its PORT.
_pprof_port_of = lambda name: str -> int {
    plugin.resolve_port("ranger-dev-pprof-" + name, 6060)
}

# The dev database's connection string, composed from the port declared
# above rather than written out a second time.
_database_url = "postgres://postgres:postgres@localhost:${_postgres_port}/ranger?sslmode=disable"

# This env's SECRET VALUES: the gitignored `secrets/dev.yaml`, a flat
# map of env-var name to value. A value reaches only a workload that names it
# (`config_secrets`, or a forge.SecretRef in its env). Populate it with
# `forge secret set --env dev <KEY>` (value on stdin).
_secret_store = forge.FileSecrets {path = "secrets/dev.yaml"}

# ── OBSERVABILITY — ON BY DEFAULT ───────────────────────────────────────────
# Where this env's telemetry goes is DECLARED here, once, and forge renders the
# plumbing. Apps never learn the backend: they export OTLP to a local endpoint
# (`forge env up` gives every host process the standard OTEL_EXPORTER_OTLP_*
# variables) and the collector behind it decides where the data lands.
#
#   * no destination (the default) runs docker-compose.yml's `clickstack`
#     beside the stack: ClickHouse, the HyperDX UI and a collector in ONE
#     container (HyperDX's no-auth local mode, ~0.8 GB resident). Traces and
#     metrics arrive over OTLP; the collector tails .forge/logs/dev/*.log
#     for logs. `forge env up` lists the HyperDX URL with the other services.
#   * a destination swaps ClickStack for a small forwarder (`otel-forwarder`)
#     that sends all of it to YOUR OTLP endpoint instead. Its headers come from
#     the secret store, never from this file:
#
#         _destination = forge.ObservabilityDestination {
#             endpoint = "https://otlp.example.com"
#             headers_secret = forge.ObservabilitySecretRef {name = "otlp", key = "OTLP_HEADERS"}
#         }
#
#     then `forge secret set --env dev OTLP_HEADERS` with
#     {"authorization": "<key>"} on stdin.
#
# NO DOCKER (a cloud sandbox, a CI container)? These services are declared
# `optional = True`, so `forge env up` skips them with one warning and brings up
# everything else (Postgres runs as a host process). Drop `optional`
# from a service to make it required: the run then fails, naming Docker.
#
# TO TURN IT OFF set `_observability = False`: no container starts and no
# endpoint is exported, so processes run exactly as they did before
# observability. The runtime still propagates trace context; it just has
# nowhere to send spans.
#
# Everything the declaration controls (signals, sampling, retention) is on
# `forge.Observability` below; see the `observability` skill.
_observability = True
_destination = None

# The ports compose publishes on loopback and host processes export to.
# resolve_port steps off a busy preferred port, so two worktrees never fight
# over 4318. The declaration below reads them back, so the exported endpoint
# cannot drift from the published port.
_otlp_http_port = plugin.resolve_port("ranger-dev-otlp-http", 4318) if _observability else 0
_otlp_grpc_port = plugin.resolve_port("ranger-dev-otlp-grpc", 4317) if _observability else 0
_hyperdx_port = plugin.resolve_port("ranger-dev-hyperdx", 8180) if _observability and not _destination else 0
# Continuous profiles go to their own collector (docker-compose.yml
# `otel-profiles`), which writes into ClickStack's ClickHouse, so it runs only
# beside ClickStack.
_profiles_otlp_port = plugin.resolve_port("ranger-dev-otlp-profiles", 4328) if _observability and not _destination else 0
# Alerts fire HERE too: the `alerts` workload below evaluates the env's
# forge.Alerts against the local ClickStack and posts what fires to
# docker-compose.yml's `alertmanager`, configured by the control plane's own
# renderer. Its in-app receiver (the default route) lands in
# .forge/logs/dev/alerts.log; declare more in
# `forge.Alerts.receivers` (a webhook, Slack, an Autopilot automation).
_alertmanager_port = plugin.resolve_port("ranger-dev-alertmanager", 9093) if _observability and not _destination else 0
_alerts_port = plugin.resolve_port("ranger-dev-alerts", 9095) if _observability and not _destination else 0

# A led job whose leader says it is stalled (ranger_assigner_stalled: no
# decision for longer than the job's own threshold), and a job whose lease
# was lost at least twice within ten lease_ttl, summed over replicas
# (ranger_assigner_recent_lease_losses, what the leader's flapping warning
# counts). Both read gauges, so the threshold lives in one place: the code.
#
# A replica that stops leading a job, or stops running, stops reporting it,
# but its last sample stays in the table. So each query only counts what was
# reported recently: metrics are exported every 60s, and 90s covers one
# export plus its delay. RangerJobStalled reads the newest sample of the job
# from any replica, so the new leader's 0 replaces the old leader's 1 at its
# first export after a failover. RangerLeaderFlapping sums each replica's
# newest sample, counting only replicas that reported within 90s.
_assigner_alerts = [
    forge.AlertRule {
        alert = "RangerJobStalled"
        expr = """
SELECT Attributes['job'] AS job, argMax(Value, TimeUnix) AS value
FROM otel_metrics_gauge
WHERE MetricName = 'ranger_assigner_stalled' AND TimeUnix >= now() - INTERVAL 90 SECOND
GROUP BY job HAVING value >= 1"""
        "for" = "1m"
        labels = {severity = "warning"}
        annotations = {summary = "Ranger job {{ $labels.job }}: its leader has decided nothing for longer than its stall threshold (GetJobStatus leader_status says why)"}
    }
    forge.AlertRule {
        alert = "RangerLeaderFlapping"
        expr = """
SELECT job, sum(v) AS value FROM (
    SELECT Attributes['job'] AS job, ResourceAttributes['service.instance.id'] AS instance, argMax(Value, TimeUnix) AS v
    FROM otel_metrics_gauge
    WHERE MetricName = 'ranger_assigner_recent_lease_losses' AND TimeUnix >= now() - INTERVAL 90 SECOND
    GROUP BY job, instance
) GROUP BY job HAVING value >= 2"""
        "for" = "1m"
        labels = {severity = "warning"}
        annotations = {summary = "Ranger job {{ $labels.job }}: its lease was lost {{ $value }} times within ten lease_ttl; give the control plane CPU or raise ranger.lease_ttl"}
    }
]

_observability_decl = forge.Observability {
    local_port = _otlp_http_port
    alertmanager_port = _alertmanager_port
    alerts_port = _alerts_port
    # Where host processes push profiles. With the local ClickStack, profiles
    # are ON by default (`signals.profiles` unset); set
    # `signals = forge.ObservabilitySignals {profiles = False}` to turn them off.
    profiles_port = _profiles_otlp_port
    destination = _destination
    # Retention hints (days), e.g. `retention = forge.ObservabilityRetention {logs_days = 7}`,
    # become ClickStack's table TTL below. Sampling and signals live here too.
    # The assigner's own alerts (docs/runbook.md, "A job stops publishing";
    # the Prometheus form of each is there too).
    alerts = forge.Alerts {rules = _assigner_alerts}
} if _observability else None
_ttl = forge.observability_ttl(_observability_decl) if _observability_decl else ""

# ---------------------------------------------------------------------------
# Each workload's env here.
# ---------------------------------------------------------------------------
# The kinds that run as a long-lived process (and so bind a port).
_LONG_RUNNING = ["service", "worker", "operator"]

# The env every workload sees here, layered LAST-wins (a map, so a later
# layer replaces an earlier one by name):
#
#   1. the typed per-env config (config.k), projecting a credential only
#      into the workloads that list it in `config_secrets`;
#   2. the workload's own declared env;
#   3. this machine's facts. DATABASE_URL is composed from the port above
#      and overrides the secret reference: a DSN seeded into the secret
#      store at scaffold time names whatever port was free THEN, and a stale
#      port is exactly what connects an app to another project's database.
#
# OTEL_SERVICE_NAME is not set here: forge.render gives every workload its
# own name unless its env sets one.
_env = lambda w: fw.Workload -> {str:} {
    _machine = {
        DATABASE_URL = _database_url
    }
    _port = {
        PORT = str(_port_of(w.name))
        PPROF_ADDR = "127.0.0.1:${_pprof_port_of(w.name)}"
    } if w.kind in _LONG_RUNNING else {}
    config_gen.workloadEnvMap(appcfg.app_config, w) | w.env | _machine | _port
}

# The local k3d cluster (deploy/k3d.yaml, created by `forge cluster up`).
# It runs what a host process cannot be — an operator watches the
# Kubernetes API, a cron is scheduled by it — and this env's ingress Gateway.
_k3d = forge.ClusterTarget {
    cluster = "k3d-ranger"
    namespace = "ranger-dev"
}

# The image a pod in this env runs, on the k3d registry deploy/k3d.yaml
# creates — `forge env up dev` pushes here, and a k3d node can only
# pull from a host-local registry. A workload declares its real image in
# deploy/kcl/workloads.k; this env says what IT runs instead, and the
# `_on_k3d` binder below sets it.
#
# It is an ordinary KCL string and an ordinary variable. forge has no helper
# for composing it and prescribes no pattern: one constant here because every
# workload this env puts on the cluster runs the same project image. A
# workload that needs its own says so on its binding line:
#
#     _on_k3d(_api) | {image = "localhost:5050/something-else"}
_LOCAL_IMAGE = "localhost:5050/ranger"

# ---------------------------------------------------------------------------
# THE BINDINGS: where each workload runs in this env.
# ---------------------------------------------------------------------------
# There is no env-wide runtime. Every workload below states its own, through
# one of these binders (each also applies this env's env vars). Rebinding a
# workload is editing its one line:
#
#     _on_k3d(_api)       # run it as a pod in the local cluster instead
#
# A pod reaches the host processes through the target's `host_gateway`
# (host.k3d.internal) when a workload names them with forge.WorkloadURL.

# A long-running host process, on its own port (`listen_ports`, so the
# pre-flight names a collision before anything starts).
#
# The binary's `server` — the API — runs under air: it rebuilds and restarts
# the server when a .go file changes (HOT RELOAD). .air.toml's `entrypoint`
# is that same `server` command, so air and this declaration cannot run
# different things; `forge doctor` checks air is installed (`go install
# github.com/air-verse/air@latest`). Anything else bound here — a worker or
# service split out of `server` — runs `go run ./cmd/ranger <args>`,
# since air would run `server` for it, not its args.
_on_host = lambda w: fw.Workload -> fw.Workload {
    w | {env = _env(w), runtime = forge.OnHost {runner = "air" if w.args == ["server"] else "go-run", listen_ports = [_port_of(w.name)]}}
}
# A host job: run to completion, before whatever it gates.
_on_host_job = lambda w: fw.Workload -> fw.Workload {
    w | {env = _env(w), runtime = forge.OnHost {runner = "go-run"}}
}
# A pod in the local k3d cluster, from the image `forge build dev`
# pushes to the local registry.
_on_k3d = lambda w: fw.Workload -> fw.Workload {
    w | {
        env = _env(w)
        image = _LOCAL_IMAGE
        runtime = forge.OnCluster {target = _k3d}
    }
}
# Built, never run.
_build_only = lambda w: fw.Workload -> fw.Workload {
    w | {runtime = forge.BuildOnly {}}
}

# THE API, as ONE process: the binary's `server` command, which mounts every
# service on one Connect mux and supervises every worker beside it — the same
# process the Helm chart (charts/ranger) deploys. It holds the
# `ranger-dev-api` port, which `_port_of` gives `_api`.
#
# `server` runs every service and worker, so `forge scaffold service|worker`
# declares no workload and adds no line below for one, and `forge env up
# dev --target api` restarts the whole API. The binary has no
# command per service: running one on its own — to debug it alone, say — is
# a root of its own (a `//forge:root` struct in internal/app, then a
# workload bound with `config_gen.root_of("<root>")`, see workloads.k).
_api = fw.Workload {
    name = "api"
    kind = "service"
    image = "ghcr.io/reliant-labs/ranger"
    # flags: -trimpath lets every worktree share Go's build cache; forge build,
    # go run and air all pass it, and debug builds stay untrimmed. To keep
    # absolute source paths, remove it or add "-trimpath=false" after it.
    build = forge.GoBuild {cmd = "./cmd/ranger", output_name = "ranger", flags = ["-trimpath"]}
    args = ["server"]
    root = "server"
    ports = [fw.Port {name = "http", port = 8080, expose = True}]
    config_secrets = ["DATABASE_URL"]
}

# Every workload this env runs, one binding each. `forge scaffold` appends
# a line here when it adds a workload; drop a line to not run it here.
_workloads = [
    _on_host_job(wl.migrate)
    _on_host(_api)
]

# The local collector, when `_observability` (above) is on: compose owns the
# container, and this hands it the ports to publish. ClickStack stores what it
# receives; with a destination the forwarder sends it on instead.
_telemetry_workloads = ([fw.Workload {
    name = "otel-forwarder"
    runtime = forge.OnCompose {
        service = "otel-forwarder"
        optional = True
        env = {
            "OTEL_FORWARDER_HTTP_PORT" = str(_otlp_http_port)
            "OTEL_FORWARDER_GRPC_PORT" = str(_otlp_grpc_port)
        }
    }
}] if _destination else [fw.Workload {
    name = "clickstack"
    runtime = forge.OnCompose {
        service = "clickstack"
        optional = True
        env = {
            "CLICKSTACK_UI_PORT" = str(_hyperdx_port)
            "CLICKSTACK_OTLP_HTTP_PORT" = str(_otlp_http_port)
            "CLICKSTACK_OTLP_GRPC_PORT" = str(_otlp_grpc_port)
        } | ({"CLICKSTACK_TABLES_TTL" = _ttl} if _ttl else {})
    }
}, fw.Workload {
    # Continuous profiles: a contrib collector (feature gate on) that writes to
    # the ClickHouse inside clickstack. Hosts push to CLICKSTACK_PROFILES_OTLP_PORT.
    name = "otel-profiles"
    runtime = forge.OnCompose {
        service = "otel-profiles"
        optional = True
        env = {"CLICKSTACK_PROFILES_OTLP_PORT" = str(_profiles_otlp_port)}
    }
}, fw.Workload {
    # Local alert delivery (see `_alertmanager_port` above).
    name = "alertmanager"
    runtime = forge.OnCompose {
        service = "alertmanager"
        optional = True
        env = {"ALERTMANAGER_PORT" = str(_alertmanager_port)}
    }
}, fw.Workload {
    # The evaluator: `forge` here is the forge running `forge env up`, never
    # one from PATH. It listens on all interfaces because the Alertmanager
    # container delivers to it through the docker bridge; a bearer token
    # forge generates guards it. Drop this and `alertmanager` to stop local
    # alerting (`forge obs alerts check` still evaluates once).
    name = "alerts"
    kind = "worker"
    requires = ["clickstack", "alertmanager"]
    command = ["forge", "obs", "alerts", "run", "--env", "dev",
        "--alertmanager", "http://127.0.0.1:${_alertmanager_port}", "--listen", "0.0.0.0:${_alerts_port}"]
    runtime = forge.OnHost {listen_ports = [_alerts_port]}
}]) if _observability else []


_bundle = forge.Bundle {
    project = "ranger"
    # WHO APPLIES this env: forge, directly. This is YOUR machine's cluster
    # (`k3d-ranger`, created by `forge cluster up`), so the inner
    # loop applies straight to it.
    #
    # A REAL environment declares NOTHING here. It is reconciled from a
    # bundle instead (`forge env build` → Flux), which is why the field is
    # optional and why unset means "a real env": an environment whose author
    # forgot to declare it is treated as production, not as scratch. The
    # other value is "ephemeral", for a throwaway per-run CI cluster.
    #
    # forge checks the claim rather than trusting it: a declared lifecycle
    # may only target clusters forge creates, so a cloud env cannot keep
    # direct apply by adding this line.
    lifecycle = "local"
    # Where the env's support objects (Namespace, gateways, routes) land.
    cluster_target = _k3d
    workloads = _workloads + _telemetry_workloads
    observability = _observability_decl
    # ── THIS ENVIRONMENT'S INFRASTRUCTURE ─────────────────────────────────
    #
    # The servers the app DIALS but does not build, as HOST PROCESSES: forge
    # fetches a pinned, checksummed binary once, caches it, supervises it,
    # and reports it up only once it accepts connections. A REAL postgres
    # (the one forge introspects your migrations with), with its data dir
    # (.forge/hostinfra/postgres) persisting across runs.
    #
    # WANT CONTAINERS INSTEAD? docker-compose.yml still defines them; drop
    # the entry here and add a compose-bound workload:
    #
    #     fw.Workload {name = "postgres", runtime = forge.OnCompose {service = "postgres"}}
    infra = [
        forge.HostInfra {
            name = "postgres"
            port = _postgres_port
            database = "ranger"
        }
    ]
    # SECRET VALUES for this env — `_secret_store`, declared above.
    secret_provider = _secret_store
    gateways = ing.GATEWAYS
    http_routes = ing.HTTP_ROUTES
    grpc_routes = ing.GRPC_ROUTES
}

output = forge.render(_bundle)
