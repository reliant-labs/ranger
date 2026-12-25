# Ranger preview release checklist

Keep the repository and GHCR package private during rehearsal. A version tag triggers the image workflow; it does not trigger a deployment. Ranger is deployed with its Helm chart ([Kubernetes](kubernetes.md)).

## Verify the image

1. Verify main's unit, integration and pre-commit checks. The image workflow publishes `ghcr.io/<owner>/ranger:sha-<commit>` on main, and `:vX.Y.Z` for a version tag. Check that its scan passes and use the digest from the run summary.
2. On a clean machine, authenticate to private GHCR if necessary and run:

   ```sh
   RANGER_TEST_IMAGE=ghcr.io/reliant-labs/ranger@sha256:YOUR_DIGEST scripts/test-helm-k3d.sh
   ```

   This imports the registry image into k3d instead of rebuilding it. On a public release also verify an anonymous pull, and repeat the chart smoke with the release digest. See [Kubernetes install](kubernetes.md) for TLS and database requirements.

## Publish the chart

Before tagging `vX.Y.Z`, set `version: X.Y.Z` and `appVersion: "vX.Y.Z"` in `charts/ranger/Chart.yaml`. The tag's image workflow publishes `oci://ghcr.io/<owner>/charts/ranger`, and refuses a chart that does not match the tag. The first publish creates a new GHCR package: if the workflow warns that it cannot be pulled anonymously, an organization admin has to make the package public.

## Release and verify the Go SDK

The generated code in `gen/` is part of the root module, so a release is one tag, `vX.Y.Z`. `gen/` stopped being a module of its own after v0.8.0; `go.mod` requires one empty version of it (see `pkg/keyspace/genmodule.go`).

**Once, with the first release after v0.8.0,** also tag that empty version as `gen/v0.8.1`, on the commit `go.mod`'s pseudo-version names, and push both tags together:

```sh
git tag vX.Y.Z <release commit>
git tag gen/v0.8.1 08fbc97267ed
git push --atomic origin vX.Y.Z gen/v0.8.1
```

The tag keeps that commit for good, and moves projects that require only `gen` on to the root module. Never push it before the root release: `gen@latest` would then hold no packages while no released root has them, and a new project could not resolve them at all. Create no other `gen/` tags.

1. `scripts/check-installable.sh` must pass (CI runs it): `go install …@version` refuses a `go.mod` with a `replace` directive. To build against local code, use an uncommitted `go.work`.
2. From a fresh directory, set `GOWORK=off`, then run `go install github.com/reliant-labs/ranger/...@vX.Y.Z`. In a module there (`go mod init example.test/ranger-smoke`), `go get github.com/reliant-labs/ranger@vX.Y.Z` and compile a small program importing `github.com/reliant-labs/ranger/pkg/routing` and `github.com/reliant-labs/ranger/pkg/rangelet`. This also works against untagged code with its commit in place of the version.

## Public launch decision

Review the intended public tree, Git history, and pull requests before changing repository visibility. Removing working notes from the current tree does not remove them from history. Review GHCR package visibility separately from repository visibility.

Describe this as experimental. Ranger provides eventual range affinity, not exclusive ownership or data replication. A job's task keys trust all task processes for that job. Clients with a cached assignment can keep routing during a Ranger outage; that cached assignment cannot route around a concurrent task failure until membership is reconciled. See [Security](../SECURITY.md).
