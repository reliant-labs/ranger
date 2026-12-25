#!/usr/bin/env bash
# Checks that `go install github.com/reliant-labs/ranger/...@vX.Y.Z` will work
# for the committed tree.
#
# `go install …@version` differs from a build in a checkout: it refuses a
# go.mod with a replace or exclude directive, ignores go.work, and sees only
# what goes into a module zip. So refuse those directives, then build the
# committed files, without nested modules, with no workspace.
set -euo pipefail
cd "$(dirname "$0")/.."
export GOWORK=off GOFLAGS=

if go mod edit -json | grep -qE '^\s*"(Replace|Exclude)": \['; then
	echo "go.mod has a replace or exclude directive, so go install ...@version refuses this module." >&2
	echo "To build against local code, use an uncommitted go.work." >&2
	exit 1
fi

tree=$(mktemp -d)
trap 'rm -rf "$tree"' EXIT
git archive HEAD | tar -x -C "$tree"
# A module zip leaves out nested modules.
find "$tree" -mindepth 2 -name go.mod -exec dirname {} \; | while read -r nested; do rm -rf "$nested"; done
cd "$tree"
go build -o /dev/null ./cmd/ranger
go build ./...

# go.mod requires an empty version of the gen module (pkg/keyspace/genmodule.go).
# While that is a pseudo-version, it names a commit of this repository, which
# must stay in history: a squash or rebase merge would drop it, leaving nothing
# but a branch or the module proxy's cache holding it. A tag keeps it too.
cd - >/dev/null
gen=$(go list -m -f '{{.Version}}' github.com/reliant-labs/ranger/gen)
if [[ $gen =~ [0-9]{14}-([0-9a-f]{12})$ ]] && [[ $(git rev-parse --is-shallow-repository) == false ]]; then
	commit=${BASH_REMATCH[1]}
	if ! git merge-base --is-ancestor "$commit" HEAD 2>/dev/null && [[ -z $(git tag --contains "$commit" 2>/dev/null) ]]; then
		echo "go.mod requires gen $gen, but commit $commit is neither in this history nor tagged." >&2
		echo "Was its pull request squashed or rebased? Tag it (git tag gen/vX.Y.Z $commit) or restore it to main." >&2
		exit 1
	fi
fi
echo "installable"
