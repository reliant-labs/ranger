# Contributing to Ranger

Thanks for your interest in contributing! This doc covers the bare minimum to
get a working dev loop and land a PR. Read
[`docs/design/architecture.md`](docs/design/architecture.md) first: it is the
source of truth for the design, and decisions that are hard to reverse carry
their rejected alternatives there. [`docs/concepts.md`](docs/concepts.md) is
the vocabulary.

Ranger is a [Reliant Forge](https://github.com/reliant-labs/forge) project, driven by the
`reliant forge` CLI. Proto files are the API and SQL migrations are the
schema; Forge generates the rest.

## Prerequisites

- Go (matching the version in `go.mod`)
- Docker (for local Postgres / OTEL collector / other dev infra)
- [`task`](https://taskfile.dev) for the repo's automation entrypoints
- [`buf`](https://buf.build) for proto codegen
- [`pre-commit`](https://pre-commit.com) — see **Pre-commit hooks** below

New contributors can bootstrap every tool on PATH via:

```bash
bash scripts/bootstrap.sh
```

Or open the repo in the supplied devcontainer (`.devcontainer/devcontainer.json`),
which runs the same script automatically.

## Pre-commit hooks

This repo ships a [`.pre-commit-config.yaml`](./.pre-commit-config.yaml) that
formats Go, runs `go vet`, checks proto formatting, scans for leaked
secrets (gitleaks), and formats docs and config files with prettier. Install it once:

```bash
pip install pre-commit
pre-commit install
```

Afterwards the hooks run on every `git commit`. CI runs the same hooks
via `.github/workflows/pre-commit.yml`, so skipping the local install
only means you'll find out about issues a bit later.

## Layout

| Path                                                                               | What                                                                                   |
| ---------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `pkg/keyspace`, `pkg/balancer`, `pkg/routing`, `pkg/rangelet`, `pkg/rangerclient`  | The public library: data model, balancers, SDK. No database, no server.                |
| `internal/assigner`, `internal/distributor`, `internal/handlers`, `internal/store` | The control plane (`ranger server`).                                                   |
| `internal/config`, `internal/middleware`                                           | Forge's generated config loader and server middleware. Not public API.                 |
| `proto/`, `gen/`                                                                   | The wire API, and the code generated from it. **Never edit `gen/` or any `*_gen.go`.** |
| `db/migrations/`                                                                   | The schema.                                                                            |
| `examples/`                                                                        | Runnable examples, built and tested with everything else.                              |

## Dev loop

```bash
# After changing a proto file or a migration: regenerate. Never edit generated
# files (gen/, *_gen.go); edit their inputs. Safe to run any time.
reliant forge generate

# Iterate on one package: cached, fast. (No -count=1, no -race.)
task test:short -- ./pkg/balancer/...

# The whole stack locally (Postgres + ranger server); logs land in .forge/logs/dev/
reliant forge env up dev
```

`task deps` installs Go dependencies. `task dev-up` runs the same stack in
docker compose instead (Postgres, the app under Delve, and the local
observability services).

`deploy/kcl/dev` is the only forge environment: Ranger is deployed with its
Helm chart ([docs/kubernetes.md](docs/kubernetes.md)).

## Before opening a PR

Keep the feedback loop tight, and make sure this is green:

```bash
reliant forge generate && reliant forge lint && go build ./... && task test
```

`reliant forge lint --scope <dir> --quiet` lints just your slice; run it unscoped
before merging. `task ci` runs the whole PR gate locally. A test that takes
more than about two seconds should call `testkit.Slow(t, "<why>")` first.

For changes that touch RPC shapes or data-plane boundaries, also run:

```bash
task test:e2e   # requires docker compose; spins up the full stack
```

Balancer changes should come with simulator coverage (`pkg/balancer/sim`):
deterministic, no database. Pure logic gets table-driven and property tests.

## Commit messages

This project follows [Conventional Commits](https://www.conventionalcommits.org).

```
<type>(<scope>): <summary>

<optional body>
<optional footer>
```

Common types: `feat`, `fix`, `docs`, `refactor`, `test`, `chore`, `ci`, `build`.
The scope is the package or area you touched (e.g. `api`, `db`, `deploy`).

The pre-commit `commit-msg` hook enforces this via
[commitlint](https://commitlint.js.org/). Install hooks with
`pre-commit install --hook-type commit-msg` to catch violations locally.

## Pull requests

- Branch from `main`, rebase before you open the PR.
- Keep PRs focused — one logical change per PR.
- Fill in the PR description: what changed, why, and how you verified it.
- CI must be green before merge.

## Filing issues

Please open issues in this repository's issue tracker with:

1. A clear, reproducible description (version, OS, command, expected vs actual)
2. Relevant logs or stack traces (with secrets scrubbed)
3. The smallest repro you can manage

## Project conventions

Run `reliant forge skill list` to discover Forge-specific conventions — proto-first
design, `gen/` ownership, and the CLI commands. See `reliant.md` at the
project root for the critical rules.
