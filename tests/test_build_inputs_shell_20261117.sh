#!/bin/sh
# Fake-runtime argument gates for deploy/images/build.sh; no image is pulled or built.
set -eu
ROOT=$(git rev-parse --show-toplevel)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir "$TMP/bin"
cat > "$TMP/bin/fake-runtime" <<'RUNTIME'
#!/bin/sh
echo "$*" >> "$RUNTIME_LOG"
exit 99
RUNTIME
chmod +x "$TMP/bin/fake-runtime"
export RUNTIME_LOG="$TMP/runtime.log"
export HIVE_IMAGE_RUNTIME="$TMP/bin/fake-runtime"
export PYTHON_IMAGE='registry.example/python@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'

# test_worker_commit_is_required: invalid calls stop before invoking the fake runtime.
if "$ROOT/deploy/images/build.sh" --out "$TMP/out" 2>"$TMP/err"; then
  echo 'expected missing worker commit to fail' >&2; exit 1
fi
grep -q -- '--worker-ref COMMIT is required' "$TMP/err"
[ ! -e "$RUNTIME_LOG" ]
echo 'ok test_worker_commit_is_required'

# test_mutable_base_is_rejected: a tag is never pulled or expanded to a digest.
if PYTHON_IMAGE='registry.example/python:3.12-slim' "$ROOT/deploy/images/build.sh" --out "$TMP/out" --worker-ref 0123456789012345678901234567890123456789 2>"$TMP/err"; then
  echo 'expected mutable base to fail' >&2; exit 1
fi
grep -q 'immutable name@sha256 digest' "$TMP/err"
[ ! -e "$RUNTIME_LOG" ]
echo 'ok test_mutable_base_is_rejected'
