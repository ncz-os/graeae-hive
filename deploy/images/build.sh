#!/bin/sh
# Build the wheel once, then the four images from it (PRODUCT-RELEASE-PLAN-20261111 5.1).
#
#   deploy/images/build.sh --out DIR --worker-ref COMMIT [--tag TAG] [--check-reproducible]
#
# Everything is built from COMMITTED state: the source is a `git archive` of HEAD (a dirty tree is
# refused unless --allow-dirty), the wheel is built inside the pinned base image with
# SOURCE_DATE_EPOCH set to the commit time, and the base image is pinned by digest. DIR receives the
# staged context, the wheel and provenance.json (commit, base digest, wheel sha256, image ids); it
# must not be on a tmpfs. The engine image's own selftest runs after it is built and a failure
# removes every image this run built: a failed smoke produces no image.
#
#   --worker-ref COMMIT    immutable commit of the rollout line hive-worker packages
#   --update-lock          resolve the runtime dependencies and rewrite constraints.txt, then exit
#   --check-reproducible   build the wheel twice and refuse when the two differ
#
# Rootless podman on a host without pasta/slirp4netns has only the host network, so every build
# and run here uses --network host.
set -eu

die() { echo "build.sh: $*" >&2; exit 2; }
# an option that needs a value names it instead of tripping set -u on a missing $2
need() { [ $# -ge 2 ] && [ -n "$2" ] || die "$1 needs a value"; }

OUT=""
TAG=""
WORKER_REF=""
UPDATE_LOCK=0
REPRO=0
ALLOW_DIRTY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --out) need "$@"; OUT=$2; shift 2 ;;
    --tag) need "$@"; TAG=$2; shift 2 ;;
    --worker-ref) need "$@"; WORKER_REF=$2; shift 2 ;;
    --lock|--update-lock) UPDATE_LOCK=1; shift ;;
    --check-reproducible) REPRO=1; shift ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    -h|--help) sed -n '2,24p' "$0"; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done
[ -n "$OUT" ] || die "--out DIR is required"

ROOT=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
IMAGES="$ROOT/deploy/images"
RUNTIME=${HIVE_IMAGE_RUNTIME:-podman}
PYTHON_IMAGE=${PYTHON_IMAGE:-}
SETUPTOOLS=${SETUPTOOLS_VERSION:-84.2.1}
WHEEL_PKG=${WHEEL_VERSION:-0.48.0}

[ -n "$PYTHON_IMAGE" ] || die "PYTHON_IMAGE must be set to an immutable name@sha256 digest"
printf '%s\n' "$PYTHON_IMAGE" | grep -Eq '^[^@]+@sha256:[0-9a-f]{64}$' || die "PYTHON_IMAGE must be an immutable name@sha256 digest"
if [ "$UPDATE_LOCK" -eq 0 ]; then
  [ -n "$WORKER_REF" ] || die "--worker-ref COMMIT is required"
  printf '%s\n' "$WORKER_REF" | grep -Eq '^[0-9a-f]{40,64}$' || die "--worker-ref must be a full immutable commit id"
fi

case "$(findmnt -no FSTYPE -T "$(dirname "$OUT")" 2>/dev/null || echo unknown)" in
  tmpfs|ramfs) die "$OUT is on a tmpfs: build scratch must be on disk" ;;
esac
if [ "$ALLOW_DIRTY" -ne 1 ] && [ -n "$(git -C "$ROOT" status --porcelain --untracked-files=no)" ]; then
  die "the tree has uncommitted changes; images are built from committed state only"
fi

COMMIT=$(git -C "$ROOT" rev-parse HEAD)
EPOCH=$(git -C "$ROOT" log -1 --format=%ct HEAD)
TAG=${TAG:-$(git -C "$ROOT" rev-parse --short=12 HEAD)}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
CTX="$OUT/context"
SRC="$OUT/src"
rm -rf "$CTX" "$SRC"
mkdir -p "$CTX/wheel" "$CTX/dashboard" "$CTX/worker" "$SRC"

# --- the base image reference is already immutable ------------------------------------------------
BASE=$PYTHON_IMAGE

# --- the wheel, once, inside the pinned base image ------------------------------------------------
# through a file, not a pipe: sh has no pipefail, so a failed git archive would hide behind tar's status
git -C "$ROOT" archive --format=tar -o "$OUT/src.tar" HEAD
tar -x -C "$SRC" -f "$OUT/src.tar"
rm -f "$OUT/src.tar"
INPUTS="$SRC/deploy/images"
# Every build input, including repo-data and its referenced files, comes from the same commit archive.
REPO_DATA=$(grep -v '^#' "$INPUTS/repo-data.txt" | grep -v '^$' || true)
[ -n "$REPO_DATA" ] || die "deploy/images/repo-data.txt lists nothing in $COMMIT"
for rel in $REPO_DATA; do
  [ -f "$SRC/$rel" ] || die "repo-data.txt names $rel, which $COMMIT does not have"
done
build_wheel() {
  dest=$1
  mkdir -p "$dest"
  "$RUNTIME" run --rm --network host -e SOURCE_DATE_EPOCH="$EPOCH" -e PIP_DISABLE_PIP_VERSION_CHECK=1 \
    -v "$SRC:/src:ro" -v "$dest:/dist" "$BASE" sh -ec "
      pip install -q --no-cache-dir setuptools==$SETUPTOOLS wheel==$WHEEL_PKG
      cp -r /src /tmp/src
      pip wheel -q --no-cache-dir --no-deps --no-build-isolation -w /dist /tmp/src
    "
}
build_wheel "$CTX/wheel"
WHEEL=$(cd "$CTX/wheel" && ls ./*.whl | head -1 | sed 's#^\./##')
[ -n "$WHEEL" ] || die "no wheel was built"
WHEEL_SHA=$(sha256sum "$CTX/wheel/$WHEEL" | cut -d' ' -f1)
if [ "$REPRO" -eq 1 ]; then
  build_wheel "$OUT/wheel-again"
  AGAIN=$(sha256sum "$OUT/wheel-again/$WHEEL" | cut -d' ' -f1)
  rm -rf "$OUT/wheel-again"
  [ "$AGAIN" = "$WHEEL_SHA" ] || die "the wheel is not reproducible: $WHEEL_SHA then $AGAIN"
fi

# --- the runtime dependency pins ------------------------------------------------------------------
if [ "$UPDATE_LOCK" -eq 1 ]; then
  "$RUNTIME" run --rm --network host -e PIP_DISABLE_PIP_VERSION_CHECK=1 -v "$CTX/wheel:/w:ro" "$BASE" sh -ec "
      pip install -q --no-cache-dir /w/$WHEEL asyncpg
      pip freeze --exclude graeae-hive-mind
    " > "$IMAGES/constraints.txt"
  echo "build.sh: rewrote deploy/images/constraints.txt; commit it before building images" >&2
  exit 0
fi
cp "$INPUTS/constraints.txt" "$CTX/wheel/constraints.txt"
cp "$INPUTS/repo-data.txt" "$CTX/wheel/repo-data.txt"

# --- the repository files the package reads beside itself (deploy/images/repo-data.txt) -------------
mkdir -p "$CTX/wheel/repo-data"
for rel in $REPO_DATA; do
  mkdir -p "$CTX/wheel/repo-data/$(dirname "$rel")"
  cp "$SRC/$rel" "$CTX/wheel/repo-data/$rel"
done

# --- the dashboard and the worker files -----------------------------------------------------------
cp "$SRC/dashboard.html" "$CTX/dashboard/"
cp -r "$SRC/static" "$CTX/dashboard/static"
WORKER_SHA=$(git -C "$ROOT" rev-parse "$WORKER_REF^{commit}")
[ "$WORKER_SHA" = "$WORKER_REF" ] || die "--worker-ref must name a full commit id"
# the module list is the rollout line's own (deploy/hive-worker-deploy.sh MODULES=), never a copy
git -C "$ROOT" show "$WORKER_SHA:deploy/hive-worker-deploy.sh" > "$OUT/worker-deploy.sh"
MODULES=$(sed -n 's/^MODULES="\(.*\)"$/\1/p' "$OUT/worker-deploy.sh")
rm -f "$OUT/worker-deploy.sh"
[ -n "$MODULES" ] || die "no MODULES list in $WORKER_SHA:deploy/hive-worker-deploy.sh"
# shellcheck disable=SC2086 - the list is word-split on purpose
git -C "$ROOT" archive --format=tar -o "$OUT/worker.tar" "$WORKER_SHA" hive_worker.py $MODULES
tar -x -C "$CTX/worker" -f "$OUT/worker.tar"
rm -f "$OUT/worker.tar"

# --- the four images ------------------------------------------------------------------------------
BUILT=""
cleanup_failed() {
  for name in $BUILT; do "$RUNTIME" rmi -f "localhost/$name:$TAG" >/dev/null 2>&1 || true; done
}
trap 'cleanup_failed' EXIT
for name in hive-bus hive-control-plane hive-engine hive-worker; do
  revision=$COMMIT
  [ "$name" = hive-worker ] && revision=$WORKER_SHA
  "$RUNTIME" build -q --network host \
    --build-arg PYTHON_IMAGE="$BASE" \
    --label org.opencontainers.image.revision="$revision" \
    --label org.opencontainers.image.source=graeae-hive \
    --label io.hive.wheel.sha256="$WHEEL_SHA" \
    -t "localhost/$name:$TAG" -f "$INPUTS/$name.Containerfile" "$CTX" >/dev/null
  BUILT="$BUILT $name"
done

# --- the build-time smokes: the engine selftest, the worker's imports -----------------------------
"$RUNTIME" run --rm --network none "localhost/hive-engine:$TAG" selftest > "$OUT/engine-selftest.json" \
  || die "hive-engine selftest failed: $(cat "$OUT/engine-selftest.json")"
set +e
"$RUNTIME" run --rm --network none -e WORKER_KIND=selftest "localhost/hive-worker:$TAG" > "$OUT/worker-smoke.txt" 2>&1
code=$?
set -e
# WORKER_KIND outside zeroclaw/codex exits 1 after every module imported, before any bus call
grep -q "WORKER_KIND must be" "$OUT/worker-smoke.txt" && [ "$code" -eq 1 ] \
  || die "hive-worker did not start cleanly: $(cat "$OUT/worker-smoke.txt")"
"$RUNTIME" run --rm --network none --entrypoint python3 "localhost/hive-bus:$TAG" -c "import hive.bus.app" \
  || die "hive-bus does not import its app"
# every repo-relative file resolves where the package looks for it (an image reads what a checkout reads)
for name in hive-bus hive-control-plane; do
  "$RUNTIME" run --rm --network none --entrypoint python3 "localhost/$name:$TAG" -c '
import os, sys, sysconfig
base = sysconfig.get_paths()["purelib"]
want = [l.strip() for l in open(sys.argv[1]) if l.strip() and not l.startswith("#")]
missing = [p for p in want if not os.path.isfile(os.path.join(base, p))]
from hive.cp import v2_rules
assert os.path.isfile(v2_rules.RULES_PATH), v2_rules.RULES_PATH
sys.exit("missing: %s" % missing if missing else 0)
' /usr/local/share/hive/repo-data.txt || die "$name: a repo-relative file is not where the package reads it"
done
"$RUNTIME" run --rm --network none "localhost/hive-control-plane:$TAG" --help > /dev/null \
  || die "hive-control-plane does not start its runner"
trap - EXIT

# --- provenance -----------------------------------------------------------------------------------
RELEASE_INPUT_HASH=$(
  { printf '%s\n' "$COMMIT" "$WORKER_SHA" "$BASE" "$SETUPTOOLS" "$WHEEL_PKG"; \
    sha256sum "$0"; \
    (cd "$SRC" && find . -type f -print | LC_ALL=C sort | xargs sha256sum); \
    (cd "$CTX/worker" && find . -type f -print | LC_ALL=C sort | xargs sha256sum); \
  } | sha256sum | cut -d' ' -f1
)
{
  printf '{\n  "commit": "%s",\n  "source_date_epoch": %s,\n  "tag": "%s",\n  "release_input_sha256": "%s",\n' "$COMMIT" "$EPOCH" "$TAG" "$RELEASE_INPUT_HASH"
  printf '  "base_image": "%s",\n  "wheel": {"file": "%s", "sha256": "%s"},\n' "$BASE" "$WHEEL" "$WHEEL_SHA"
  printf '  "worker_ref": "%s",\n  "runtime": "%s",\n  "images": {\n' "$WORKER_SHA" "$("$RUNTIME" --version)"
  sep=""
  for name in hive-bus hive-control-plane hive-engine hive-worker; do
    id=$("$RUNTIME" image inspect --format '{{.Id}}' "localhost/$name:$TAG")
    id=${id#sha256:}  # docker answers with the prefix, podman without
    printf '%s    "%s": {"ref": "localhost/%s:%s", "id": "sha256:%s"}' "$sep" "$name" "$name" "$TAG" "$id"
    sep=",
"
  done
  printf '\n  }\n}\n'
} > "$OUT/provenance.json"
rm -rf "$SRC"
cat "$OUT/provenance.json"
