#!/usr/bin/env bash
# Regenerate the Python stubs in src/ranger_adapter/_gen from
# proto/ranger/adapter/v1/*.proto.
#
#   scripts/generate.sh           rewrite the stubs
#   scripts/generate.sh --check   regenerate into a temp dir and fail if the
#                                 committed stubs differ (CI drift check)
#
# Needs `pip install -r scripts/requirements-gen.txt` (an exact grpcio-tools,
# so the output is reproducible). PYTHON=/path/to/python selects the
# interpreter that has it.
set -euo pipefail

here=$(cd "$(dirname "$0")/.." && pwd)
repo=$(cd "$here/../.." && pwd)
dest=$here/src/ranger_adapter/_gen
python=${PYTHON:-python3}
required=$(sed -n 's/^grpcio-tools==//p' "$here/scripts/requirements-gen.txt")

mode=generate
case "${1:-}" in
  "") ;;
  --check) mode=check ;;
  *) echo "usage: $0 [--check]" >&2; exit 2 ;;
esac

have=$("$python" -c 'import importlib.metadata as m; print(m.version("grpcio-tools"))' 2>/dev/null || true)
if [ "$have" != "$required" ]; then
  echo "need grpcio-tools==$required (found: ${have:-none}); run: $python -m pip install -r $here/scripts/requirements-gen.txt" >&2
  exit 2
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
raw=$tmp/raw
out=$tmp/out
mkdir -p "$raw" "$out"

"$python" -m grpc_tools.protoc -I "$repo/proto" \
  --python_out="$raw" --pyi_out="$raw" --grpc_python_out="$raw" \
  "$repo/proto/ranger/adapter/v1/types.proto" \
  "$repo/proto/ranger/adapter/v1/router.proto" \
  "$repo/proto/ranger/adapter/v1/rangelet.proto"

# protoc imports its siblings as `ranger.adapter.v1.<x>`; this package must not
# claim a top-level `ranger` (ranger-fm owns that name on PyPI), so make the
# imports package-relative.
# Stripped trailing whitespace and a single final newline keep the pre-commit
# whitespace hooks from rewriting the committed stubs.
#
# protoc's Python gRPC plugin also copies a service's detached leading
# comments into its class docstrings, which carries forge's
# `// forge:unmanaged …` directive (above each service in the .proto) into the
# API docs; drop it. Workaround until reliant-labs/forge#3662 ships, which lets
# the marker name its service from the file header instead.
for f in "$raw"/ranger/adapter/v1/*.py "$raw"/ranger/adapter/v1/*.pyi; do
  sed -E -e 's/^from ranger\.adapter\.v1 import /from . import /' -e 's/[[:space:]]+$//' "$f" \
    | "$python" -c 'import re, sys; s = re.sub(r"\"\"\"forge:unmanaged[^\n]*\n(?:[ \t]*\n)*[ \t]*", "\"\"\"", sys.stdin.read()); sys.stdout.write(s.rstrip("\n") + "\n")' \
    > "$out/$(basename "$f")"
done
printf '"""Generated protobuf/gRPC stubs for ranger.adapter.v1 (scripts/generate.sh). Do not edit."""\n' > "$out/__init__.py"

if [ "$mode" = check ]; then
  if diff -ru -x __pycache__ "$dest" "$out"; then
    echo "stubs up to date"
  else
    echo "stubs are stale: run clients/python/scripts/generate.sh and commit the result" >&2
    exit 1
  fi
  exit 0
fi

mkdir -p "$dest"
find "$dest" -maxdepth 1 \( -name '*.py' -o -name '*.pyi' \) -delete
cp "$out"/* "$dest"/
echo "wrote $(ls "$out" | wc -l | tr -d ' ') files to ${dest#$repo/}"
