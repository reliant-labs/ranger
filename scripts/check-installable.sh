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
echo "installable"
