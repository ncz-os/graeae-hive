#!/bin/sh
# Bring the scratch environment up from built images, prove it, tear it down (PRODUCT-RELEASE-PLAN 5.1 step 4).
#
#   deploy/compose/scratch-smoke.sh --tag TAG --work DIR [--pg 16|17]
#
# Checks: Postgres accepts the bus; the bus answers /health 200 as the primary with its reaper running and
# /v1/stats/costs 200; the control plane's runner ticks once against that bus with every loop off
# (exit 0, a heartbeat for every known loop in the store); the engine's selftest passes. Uses
# `podman compose` (podman-compose from a venv under DIR when the host has no provider). The password is
# random per run and never printed. Everything this created -- containers, the network-less volumes, the
# venv -- is removed on success and on failure. --pg picks the Postgres major (default 16, the bus host's).
set -eu

die() { echo "scratch-smoke: $*" >&2; exit 1; }
need() { [ $# -ge 2 ] && [ -n "$2" ] || die "$1 needs a value"; }
TAG=""
WORK=""
PG=16
while [ $# -gt 0 ]; do
  case "$1" in
    --tag) need "$@"; TAG=$2; shift 2 ;;
    --work) need "$@"; WORK=$2; shift 2 ;;
    --pg) need "$@"; PG=$2; shift 2 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done
[ -n "$TAG" ] && [ -n "$WORK" ] || die "--tag and --work are required"
case "$PG" in 16|17) ;; *) die "--pg must be 16 or 17" ;; esac
case "$(findmnt -no FSTYPE -T "$(dirname "$WORK")" 2>/dev/null || echo unknown)" in
  tmpfs|ramfs) die "$WORK is on a tmpfs" ;;
esac

ROOT=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
COMPOSE_FILE="$ROOT/deploy/compose/hive.yaml"
mkdir -p "$WORK"
WORK=$(cd "$WORK" && pwd)
export HIVE_TAG="$TAG"
export HIVE_SCRATCH_PG_VERSION="$PG"
export HIVE_SCRATCH_PG_PORT=${HIVE_SCRATCH_PG_PORT:-25432}
export HIVE_SCRATCH_BUS_PORT=${HIVE_SCRATCH_BUS_PORT:-25005}
HIVE_SCRATCH_PG_PASSWORD=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
export HIVE_SCRATCH_PG_PASSWORD
BUS="http://127.0.0.1:$HIVE_SCRATCH_BUS_PORT"

for port in "$HIVE_SCRATCH_PG_PORT" "$HIVE_SCRATCH_BUS_PORT"; do
  if ss -ltnH "sport = :$port" 2>/dev/null | grep -q .; then die "port $port is in use"; fi
done

if podman compose version >/dev/null 2>&1; then
  compose() { podman compose -f "$COMPOSE_FILE" "$@"; }
else
  python3 -m venv "$WORK/venv"
  "$WORK/venv/bin/pip" install -q --disable-pip-version-check podman-compose==1.6.0
  compose() { "$WORK/venv/bin/podman-compose" -f "$COMPOSE_FILE" "$@"; }
fi

teardown() {
  compose down -v >/dev/null 2>&1 || true
  rm -rf "$WORK/venv"
}
trap teardown EXIT

compose up -d postgres >/dev/null
# every service runs with network_mode: host (deploy/compose/hive.yaml): Postgres listens on the scratch port
# itself (its command sets -p), so the probe inside its container names that port, and 127.0.0.1 inside any
# service is the host's loopback, where the bus binds its scratch port
i=0
until compose exec -T postgres pg_isready -h 127.0.0.1 -p "$HIVE_SCRATCH_PG_PORT" -U hive >/dev/null 2>&1; do
  i=$((i + 1)); [ "$i" -lt 60 ] || die "postgres never became ready"; sleep 1
done

compose up -d hive-bus >/dev/null
i=0
until code=$(curl -s -o "$WORK/health.json" -w '%{http_code}' "$BUS/health") && [ "$code" = 200 ]; do
  i=$((i + 1)); [ "$i" -lt 60 ] || { compose logs hive-bus | tail -40 >&2; die "/health never answered 200 (last: ${code:-none})"; }
  sleep 1
done
grep -q '"status":"healthy"' "$WORK/health.json" || die "/health: $(cat "$WORK/health.json")"
server=$(compose exec -T postgres psql -h 127.0.0.1 -p "$HIVE_SCRATCH_PG_PORT" -U hive -d hive -tAc "SHOW server_version_num") \
  || die "postgres: server version unreadable"
case "$server" in "$PG"*) ;; *) die "postgres: expected major $PG, the server is $server" ;; esac
[ "$(curl -s -o /dev/null -w '%{http_code}' "$BUS/v1/stats/costs")" = 200 ] || die "/v1/stats/costs did not answer 200"

# one tick of the control plane against the scratch bus: every loop off, so it reads and heartbeats only
compose run --rm -T hive-control-plane --once --bus-url "$BUS" > "$WORK/tick.json" \
  || die "the runner's tick failed: $(tail -c 2000 "$WORK/tick.json")"
compose run --rm -T --entrypoint python3 hive-control-plane -c '
import sqlite3, sys
from hive.cp.loops import KNOWN_LOOPS
rows = dict(sqlite3.connect("/var/lib/hive/cp.db").execute("SELECT loop, heartbeat_at FROM loop_control").fetchall())
missing = [loop for loop in KNOWN_LOOPS if not rows.get(loop)]
modes = set(r[0] for r in sqlite3.connect("/var/lib/hive/cp.db").execute("SELECT mode FROM loop_control"))
print({"loops": len(rows), "missing_heartbeat": missing, "modes": sorted(modes)})
sys.exit(1 if missing or modes != {"off"} else 0)
' > "$WORK/loops.txt" || die "the control-plane store: $(cat "$WORK/loops.txt")"

compose run --rm -T hive-engine-selftest > "$WORK/engine-selftest.json" \
  || die "the engine selftest failed: $(cat "$WORK/engine-selftest.json")"

echo "scratch-smoke: ok (postgres $server)"
echo "  /health: $(cat "$WORK/health.json")"
echo "  control-plane store: $(grep "^{" "$WORK/loops.txt" | tail -1)"
echo "  engine: $(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d["selftest"], [c["name"] for c in d["checks"] if c["ok"]])' "$WORK/engine-selftest.json")"
