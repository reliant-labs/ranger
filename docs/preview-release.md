# Ranger preview release checklist

Keep the repository and GHCR package private during rehearsal. A version tag triggers the self-hosted image workflow; it does not trigger a deployment. The separate Reliant hosting workflow is manual.

## Verify the image

1. Verify main's unit, integration and pre-commit checks. The image workflow publishes `ghcr.io/<owner>/ranger:sha-<commit>` on main, and `:vX.Y.Z` for a version tag. Check that its scan passes and use the digest from the run summary.
2. On a clean machine, authenticate to private GHCR if necessary and run:

   ```sh
   RANGER_TEST_IMAGE=ghcr.io/reliant-labs/ranger@sha256:YOUR_DIGEST scripts/test-helm-k3d.sh
   ```

   This imports the registry image into k3d instead of rebuilding it. On a public release also verify an anonymous pull, and repeat the chart smoke with the release digest. See [Kubernetes install](kubernetes.md) for TLS and database requirements.

## Release and verify the Go SDK

`gen/` is a separate Go module. The root checkout's `replace` directive lets contributors build from adjacent generated sources, but **a downstream module ignores that directive**.

1. After freezing the protobufs, tag the commit containing the generated sources as `gen/vX.Y.Z`. Check that `go list -m github.com/reliant-labs/ranger/gen@vX.Y.Z` resolves on a clean machine (for a private rehearsal, configure Git authentication and `GOPRIVATE=github.com/reliant-labs/ranger`).
2. Pin `github.com/reliant-labs/ranger/gen vX.Y.Z` in the root `go.mod`, update the sums, and commit. The root source tag must include that pin, not `v0.0.0`. If preparing a vetted public snapshot under the same module path, create and verify the nested tag there too.
3. From a fresh directory, set `GOWORK=off`, `go mod init example.test/ranger-smoke`, `go get github.com/reliant-labs/ranger@vX.Y.Z`, and compile a small program importing `github.com/reliant-labs/ranger/pkg/routing` and `github.com/reliant-labs/ranger/pkg/rangelet`. Do not add a local replacement. This also works against untagged preview code by substituting its exact commit for the root version once the nested dependency resolves.

## Public launch decision

Review the intended public tree and history separately. Removing private working notes from the current tree does not remove them from existing commits, pull requests, or Actions artifacts. Use a vetted fresh snapshot if private material must stay private; do not flip visibility on an unaudited repository. Review GHCR package visibility separately from repository visibility.

Describe this as experimental. Ranger provides eventual range affinity, not exclusive ownership or data replication. A job's task keys trust all task processes for that job. Clients with a cached assignment can keep routing during a Ranger outage; that cached assignment cannot route around a concurrent task failure until membership is reconciled. See [Security](../SECURITY.md).
