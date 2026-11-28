"""Host capability records for the placer (WORK-BREAKDOWN rank 11).

The bus already stores every system watcher's ``metadata.specs`` on the
``agents`` row (that is what ``GET /v1/hosts`` renders). ``host_caps`` is an
additive table that turns those specs plus an optional per-host capability
file into the declarative ``HostCapabilities`` the placer matches against:

* from the watcher: ``arch``, ``cores``, ``ram_gb``, ``gpu`` vendor, ``npu``;
* from the file (``HIVE_HOST_CAPS_FILE``, JSON or TOML, ``[hosts.<name>]``):
  ``classes`` (build | test | model | general), ``temporary``, ``drain_at``,
  ``draining``, ``hardware_id``, ``slots``, ``model_routes`` and overrides for
  any watcher field (a host with no watcher may be declared entirely here);
* a worker host with neither is treated as amd64 / build+general / permanent
  (MIGRATION.md compatibility rule).

The ledger columns (``consecutive_failures``, ``quarantined_until``) are
written by the placer's failure path and the pool manager, never by a refresh.
Everything here is SQLite (the bus) and additive: no existing table changes.
"""

from __future__ import annotations

import json
import math
import os
import sqlite3
import tomllib
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from hive.cp.placer import HostCapabilities, HostClass, HostState

HOST_CAPS_FILE_ENV = "HIVE_HOST_CAPS_FILE"

#: Classes a host gets when nothing declares them. ``build`` is included on
#: purpose: the fleet's ordinary workers build today, and the kind table
#: derives ``host_class=build`` for image/kernel kinds. ``test`` and ``model``
#: are the scarce roles and must be declared in the capability file.
DEFAULT_CLASSES: frozenset[HostClass] = frozenset({HostClass.BUILD, HostClass.GENERAL})

#: File spellings accepted for each class (the spec says build|test|model|general).
CLASS_ALIASES = {
    "build": HostClass.BUILD,
    "test": HostClass.TEST,
    "model": HostClass.MODEL_SERVING,
    "model-serving": HostClass.MODEL_SERVING,
    "model_serving": HostClass.MODEL_SERVING,
    "general": HostClass.GENERAL,
}

HOST_STATES = ("admitted", "draining", "quarantined")

#: The operator's per-host capacity wishes in ``HIVE_HOST_CAPS_FILE`` (or the
#: caps table). They bound the pool manager's capacity target: ``min_workers``
#: is a floor it will not shed below, ``max_workers`` a ceiling it will not
#: grow past, ``reserved_cpu`` threads it never counts as worker slots, and
#: ``reserved_ram_gb`` memory it never counts as free.
CAPACITY_OVERRIDE_KEYS = ("min_workers", "max_workers", "reserved_cpu", "reserved_ram_gb")

DDL = """
CREATE TABLE IF NOT EXISTS host_caps (
  host TEXT PRIMARY KEY,
  arch TEXT,
  cores INTEGER,
  ram_gb REAL,
  gpu TEXT,
  gpus_json TEXT,
  npu TEXT,
  classes_json TEXT,
  hardware_id TEXT,
  temporary INTEGER NOT NULL DEFAULT 0,
  drain_at REAL,
  draining INTEGER NOT NULL DEFAULT 0,
  slots INTEGER,
  model_routes_json TEXT,
  state TEXT,
  consecutive_failures INTEGER NOT NULL DEFAULT 0,
  quarantined_until REAL,
  source TEXT,
  watcher_urn TEXT,
  last_heartbeat REAL,
  updated_at REAL
);
"""

_COLUMNS = (
    "host",
    "arch",
    "cores",
    "ram_gb",
    "gpu",
    "gpus_json",
    "npu",
    "classes_json",
    "hardware_id",
    "temporary",
    "drain_at",
    "draining",
    "slots",
    "model_routes_json",
    "state",
    "consecutive_failures",
    "quarantined_until",
    "source",
    "watcher_urn",
    "last_heartbeat",
    "updated_at",
)


def ddl_statements(ddl: str = DDL) -> list[str]:
    return [s.strip() for s in ddl.split(";") if s.strip()]


def create_schema(connection: sqlite3.Connection) -> None:
    """Create the additive ``host_caps`` table on a sync SQLite connection."""
    connection.executescript(DDL)


async def ensure_schema(db: Any) -> None:
    """Create the table on an aiosqlite-style connection (idempotent)."""
    for statement in ddl_statements():
        await db.execute(statement)


# ----------------------------------------------------------------- watcher
_ARCH_ALIASES = {
    "x86_64": "amd64",
    "x86-64": "amd64",
    "amd64": "amd64",
    "x64": "amd64",
    "aarch64": "arm64",
    "arm64": "arm64",
    "armv8": "arm64",
}


def normalise_arch(raw: Any) -> str:
    """Watcher spellings (``x86_64``, ``aarch64``) to the placer's ``amd64``/``arm64``."""
    text = str(raw or "").strip().lower()
    if not text:
        return "amd64"
    return _ARCH_ALIASES.get(text, text)


_GPU_VENDORS = ("nvidia", "amd", "intel", "apple", "qualcomm")


def gpu_vendor(gpus: Any) -> str | None:
    """Vendor string of the first GPU the watcher reported, or None."""
    if not gpus or not isinstance(gpus, list):
        return None
    first = gpus[0]
    text = " ".join(str(v) for v in first.values()) if isinstance(first, Mapping) else str(first)
    lowered = text.lower()
    for vendor in _GPU_VENDORS:
        if vendor in lowered:
            return vendor
    return "unknown"


def _as_int(value: Any, default: int) -> int:
    try:
        number = int(float(value))
    except (TypeError, ValueError):
        return default
    return number if number > 0 else default


def _capacity_overrides(base: Mapping[str, Any]) -> dict[str, int | float]:
    """The declared capacity wishes on one host, absent ones omitted."""
    out: dict[str, int | float] = {}
    for key in CAPACITY_OVERRIDE_KEYS:
        value = _override_value(base.get(key))
        if value is not None:
            out[key] = value
    return out


def _override_value(value: Any) -> int | float | None:
    """A capacity override as a number, or None when absent/unusable.

    ``min_workers: 0`` is a real request (no floor), so an explicit 0 survives;
    anything that is not a finite number is dropped rather than guessed.
    """
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or number < 0:
        return None
    return int(number) if number.is_integer() else number


def _as_float(value: Any, default: float) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    return number if math.isfinite(number) else default


def caps_from_watcher(
    host: str, specs: Mapping[str, Any] | None, *, urn: str | None = None, last_heartbeat: float | None = None
) -> dict[str, Any]:
    """One host's static capabilities from the watcher's ``metadata.specs``."""
    specs = specs or {}
    gpus = specs.get("gpus") if isinstance(specs.get("gpus"), list) else []
    return {
        "host": host,
        "arch": normalise_arch(specs.get("arch")),
        "cores": _as_int(specs.get("cpu_threads") or specs.get("cpu_count"), 1),
        "ram_gb": _as_float(specs.get("ram_gb"), 0.0),
        "gpu": gpu_vendor(gpus),
        "gpus": gpus,
        "npu": "npu" if specs.get("has_npu") else None,
        "source": "watcher",
        "watcher_urn": urn,
        "last_heartbeat": last_heartbeat,
    }


# -------------------------------------------------------------------- file
def load_caps_file(path: str | os.PathLike[str] | None) -> dict[str, dict[str, Any]]:
    """``{host: overrides}`` from a JSON or TOML capability file; ``{}`` when
    the path is unset, missing or unreadable (the placer then runs on watcher
    data alone, and ``/v1/cp/hosts`` says so in ``caps_file``)."""
    if not path:
        return {}
    file = Path(path)
    try:
        raw = file.read_bytes()
    except OSError:
        return {}
    try:
        data = tomllib.loads(raw.decode("utf-8")) if file.suffix.lower() == ".toml" else json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return {}
    hosts = data.get("hosts", data) if isinstance(data, Mapping) else {}
    out: dict[str, dict[str, Any]] = {}
    if isinstance(hosts, Mapping):
        for host, overrides in hosts.items():
            if isinstance(overrides, Mapping):
                out[str(host)] = dict(overrides)
    return out


def caps_file_path(env: Mapping[str, str] | None = None) -> str | None:
    env = os.environ if env is None else env
    value = (env.get(HOST_CAPS_FILE_ENV) or "").strip()
    return value or None


# ------------------------------------------------------------------- merge
def parse_classes(raw: Any) -> list[str]:
    """Class names from a file list (unknown names dropped, never fatal)."""
    if isinstance(raw, str):
        raw = [part.strip() for part in raw.split(",")]
    if not isinstance(raw, list):
        return []
    seen: list[str] = []
    for item in raw:
        cls = CLASS_ALIASES.get(str(item).strip().lower())
        if cls is not None and cls.value not in seen:
            seen.append(cls.value)
    return seen


#: A worker agent counts toward a host's slots while it heartbeated this recently.
ONLINE_WORKER_S = 300.0


def default_slots(cores: int, ram_gb: float, gpu_count: int) -> int:
    """Pool-manager slot target: min(cores/4, ram/8) + gpus, at least 1."""
    base = min(cores // 4, int(ram_gb // 8))
    return max(1, base + gpu_count)


def host_state_name(*, draining: bool, drain_at: float | None, quarantined_until: float | None, now: float) -> str:
    if quarantined_until and now < quarantined_until:
        return "quarantined"
    if draining or (drain_at is not None and now >= drain_at):
        return "draining"
    return "admitted"


def merge_host_caps(
    watcher_rows: Iterable[Mapping[str, Any]],
    overrides: Mapping[str, Mapping[str, Any]],
    *,
    worker_hosts: Iterable[str] | Mapping[str, int],
    now: float,
    ledger: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Combine watcher specs, file overrides and the worker host list into
    one row per host (dicts shaped like the ``host_caps`` columns, with
    ``classes``/``gpus``/``model_routes`` still as Python lists).

    ``worker_hosts`` is either a plain iterable of host names or a mapping of
    host -> online worker count.  The mapping form is what the roster read
    (:func:`hive.bus.routers.cp_hosts.read_roster`) produces: a host's slot
    count is then its real worker count rather than the cores/ram formula.
    Both forms name the same set of hosts, so a caller may pass either.
    """
    ledger = ledger or {}
    merged: dict[str, dict[str, Any]] = {}
    for row in watcher_rows:
        merged[str(row["host"])] = dict(row)
    for host, data in overrides.items():
        base = merged.get(host)
        if base is None:
            base = {
                "host": host,
                "arch": "amd64",
                "cores": 1,
                "ram_gb": 0.0,
                "gpu": None,
                "gpus": [],
                "npu": None,
                "source": "file",
                "watcher_urn": None,
                "last_heartbeat": None,
            }
            merged[host] = base
        else:
            base["source"] = "watcher+file"
        for key in ("arch", "cores", "ram_gb", "gpu", "npu", "hardware_id", "slots", "drain_at"):
            if key in data and data[key] is not None:
                base[key] = data[key]
        if "arch" in data:
            base["arch"] = normalise_arch(data["arch"])
        if "classes" in data:
            base["classes"] = parse_classes(data["classes"])
        # the backoff the file declares for a host (an operator pinning a host
        # out of rotation, or a fleet-wide file carrying the ledger): kept on
        # the row so a host in quarantine is not offered work just because the
        # live ledger has not caught up yet.
        for key in ("quarantined_until", "consecutive_failures", *CAPACITY_OVERRIDE_KEYS):
            if key in data and data[key] is not None:
                base[key] = data[key]
        if "model_routes" in data and isinstance(data["model_routes"], list):
            base["model_routes"] = [str(r) for r in data["model_routes"]]
        base["temporary"] = 1 if data.get("temporary") else base.get("temporary", 0)
        base["draining"] = 1 if data.get("draining") else base.get("draining", 0)
    # The placer's headroom is a host's real worker count, not a cores/ram formula
    # (2026-11-06: ARGOS was credited 8 slots with 4 workers, so the placer kept offering it
    # review jobs it could not start and pinned them there while other hosts idled).
    # ``worker_hosts`` may be a mapping host -> online workers; a slot count the capability
    # file sets explicitly still wins.
    worker_counts = dict(worker_hosts) if isinstance(worker_hosts, Mapping) else {}
    for host in worker_hosts:
        if host and host not in merged:
            merged[host] = {
                "host": host,
                "arch": "amd64",
                "cores": 1,
                "ram_gb": 0.0,
                "gpu": None,
                "gpus": [],
                "npu": None,
                "source": "default",
                "watcher_urn": None,
                "last_heartbeat": None,
            }

    for host, count in worker_counts.items():
        base = merged.get(host)
        file_slots = (overrides.get(host) or {}).get("slots") if isinstance(overrides, Mapping) else None
        if base is not None and file_slots is None and int(count or 0) > 0:
            base["slots"] = int(count)

    rows: list[dict[str, Any]] = []
    for host in sorted(merged):
        base = merged[host]
        led = ledger.get(host, {})
        cores = _as_int(base.get("cores"), 1)
        ram_gb = _as_float(base.get("ram_gb"), 0.0)
        gpus = base.get("gpus") if isinstance(base.get("gpus"), list) else []
        gpu = base.get("gpu") or gpu_vendor(gpus)
        classes = base.get("classes") or [c.value for c in sorted(DEFAULT_CLASSES, key=lambda c: c.value)]
        drain_at = base.get("drain_at")
        drain_at = _as_float(drain_at, 0.0) if drain_at is not None else None
        draining = bool(base.get("draining"))
        quarantined_until = led.get("quarantined_until")
        if quarantined_until is None:
            quarantined_until = base.get("quarantined_until")
        rows.append(
            {
                "host": host,
                "arch": normalise_arch(base.get("arch")),
                "cores": cores,
                "ram_gb": ram_gb,
                "gpu": gpu,
                "gpus": gpus,
                "npu": base.get("npu"),
                "classes": classes,
                "hardware_id": base.get("hardware_id"),
                "temporary": 1 if base.get("temporary") else 0,
                "drain_at": drain_at,
                "draining": 1 if draining else 0,
                "slots": _as_int(
                    base.get("slots"), default_slots(cores, ram_gb, len(gpus) if gpus else (1 if gpu else 0))
                ),
                "model_routes": base.get("model_routes") or [],
                "state": host_state_name(
                    draining=draining, drain_at=drain_at, quarantined_until=quarantined_until, now=now
                ),
                # the ledger's 0 is a fact -- it means "this host has been
                # healthy since we last quarantined it" -- so an explicit None
                # check picks the source, never ``or``.
                "consecutive_failures": int(
                    _as_float(
                        led["consecutive_failures"]
                        if led.get("consecutive_failures") is not None
                        else base.get("consecutive_failures"),
                        0.0,
                    )
                ),
                "quarantined_until": quarantined_until,
                # the operator's per-host capacity wishes, carried on the row
                # so the pool manager's dry run honours them (the caps file is
                # the only place they can be declared). One nested key, not four
                # columns: the caps table's DDL is unchanged, and a caller that
                # writes the row back drops the block it cannot store.
                "capacity_overrides": _capacity_overrides(base),
                "source": base.get("source", "default"),
                "watcher_urn": base.get("watcher_urn"),
                "last_heartbeat": base.get("last_heartbeat"),
                "updated_at": now,
            }
        )
    return rows


# ------------------------------------------------------------ placer types
def to_host_capabilities(row: Mapping[str, Any]) -> HostCapabilities:
    classes = row.get("classes")
    if classes is None:
        classes = json.loads(row.get("classes_json") or "[]")
    routes = row.get("model_routes")
    if routes is None:
        routes = json.loads(row.get("model_routes_json") or "[]")
    return HostCapabilities(
        host=str(row["host"]),
        arch=normalise_arch(row.get("arch")),
        cores=int(row.get("cores") or 1),
        ram_gb=float(row.get("ram_gb") or 0.0),
        classes=frozenset(CLASS_ALIASES[c] for c in classes if c in CLASS_ALIASES) or DEFAULT_CLASSES,
        gpu=row.get("gpu") or None,
        npu=row.get("npu") or None,
        hardware_id=row.get("hardware_id") or None,
        temporary=bool(row.get("temporary")),
        model_routes=frozenset(str(r) for r in routes),
    )


def to_host_state(row: Mapping[str, Any], *, now: float, in_flight: int = 0) -> HostState:
    caps = to_host_capabilities(row)
    drain_at = row.get("drain_at")
    return HostState(
        caps=caps,
        slots=int(row.get("slots") or 1),
        in_flight=max(0, int(in_flight)),
        draining=bool(row.get("draining")) or (drain_at is not None and now >= float(drain_at)),
        drain_at=float(drain_at) if drain_at is not None else None,
        quarantined_until=float(row.get("quarantined_until") or 0.0),
        consecutive_failures=int(row.get("consecutive_failures") or 0),
        last_heartbeat=float(row.get("last_heartbeat") or 0.0),
    )


def default_row(host: str, *, now: float) -> dict[str, Any]:
    """Row for a worker host the table does not know yet (amd64/general/permanent)."""
    return merge_host_caps([], {}, worker_hosts={host}, now=now)[0]


# ----------------------------------------------------------------- refresh
def _row_to_record(row: Mapping[str, Any]) -> dict[str, Any]:
    record = dict(row)
    # derived, not stored: the capacity wishes live in the caps file, which is
    # reread on every merge (see ``merge_host_caps``).
    record.pop("capacity_overrides", None)
    record["gpus_json"] = json.dumps(record.pop("gpus", []))
    record["classes_json"] = json.dumps(record.pop("classes", []))
    record["model_routes_json"] = json.dumps(record.pop("model_routes", []))
    return record


def record_to_row(record: Mapping[str, Any]) -> dict[str, Any]:
    """A ``host_caps`` table row back into the list-shaped dict the API returns."""
    row = dict(record)
    row["gpus"] = json.loads(row.pop("gpus_json", None) or "[]")
    row["classes"] = json.loads(row.pop("classes_json", None) or "[]")
    row["model_routes"] = json.loads(row.pop("model_routes_json", None) or "[]")
    return row


def ledger_of(rows: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """``{host: {consecutive_failures, quarantined_until}}`` from host_caps rows.

    ``merge_host_caps`` takes the ledger separately from the capability rows, and
    the placer path had only the rows: this is the projection between them
    (2026-11-05, item 16b).
    """
    out: dict[str, dict[str, Any]] = {}
    for host, row in (rows or {}).items():
        name = str(host or "").strip()
        if not name or not isinstance(row, Mapping):
            continue
        out[name] = {
            "consecutive_failures": row.get("consecutive_failures"),
            "quarantined_until": row.get("quarantined_until"),
        }
    return out


async def read_host_caps(db: Any) -> dict[str, dict[str, Any]]:
    await ensure_schema(db)
    cols = ", ".join(_COLUMNS)
    out: dict[str, dict[str, Any]] = {}
    async with await db.execute(f"SELECT {cols} FROM host_caps") as cur:
        async for raw in cur:
            record = dict(zip(_COLUMNS, raw, strict=True))
            out[record["host"]] = record_to_row(record)
    return out


async def refresh_host_caps(
    db: Any, *, now: float, caps_file: str | None = None, stale_after_s: float = 86400.0
) -> list[dict[str, Any]]:
    """Rebuild ``host_caps`` from the agents table and the capability file.

    Watcher rows older than ``stale_after_s`` are ignored (a re-imaged
    temporary host should not linger as capacity). Ledger columns are kept.
    """
    await ensure_schema(db)
    caps_path = caps_file if caps_file is not None else caps_file_path()
    overrides = load_caps_file(caps_path)
    watcher_rows: dict[str, dict[str, Any]] = {}
    worker_hosts: dict[str, int] = {}
    cutoff = now - stale_after_s
    async with await db.execute(
        "SELECT urn, kind, host, status, last_heartbeat, metadata FROM agents ORDER BY last_heartbeat DESC"
    ) as cur:
        async for urn, kind, host, _status, last_heartbeat, metadata in cur:
            if not host or (last_heartbeat or 0) < cutoff:
                continue
            if kind == "system":
                if host in watcher_rows:
                    continue
                try:
                    meta = json.loads(metadata) if metadata else {}
                except ValueError:
                    meta = {}
                specs = meta.get("specs") if isinstance(meta, Mapping) else None
                watcher_rows[host] = caps_from_watcher(
                    host, specs if isinstance(specs, Mapping) else {}, urn=urn, last_heartbeat=last_heartbeat
                )
            else:
                worker_hosts.setdefault(str(host), 0)
                if (last_heartbeat or 0) >= now - ONLINE_WORKER_S and str(_status or "online") == "online":
                    worker_hosts[str(host)] += 1
    ledger: dict[str, dict[str, Any]] = {}
    async with await db.execute("SELECT host, consecutive_failures, quarantined_until FROM host_caps") as cur:
        async for host, failures, until in cur:
            ledger[host] = {"consecutive_failures": failures, "quarantined_until": until}
    rows = merge_host_caps(watcher_rows.values(), overrides, worker_hosts=worker_hosts, now=now, ledger=ledger)
    placeholders = ", ".join("?" for _ in _COLUMNS)
    updates = ", ".join(
        f"{c}=excluded.{c}" for c in _COLUMNS if c not in {"host", "consecutive_failures", "quarantined_until"}
    )
    for row in rows:
        record = _row_to_record(row)
        await db.execute(
            f"INSERT INTO host_caps ({', '.join(_COLUMNS)}) VALUES ({placeholders}) "
            f"ON CONFLICT(host) DO UPDATE SET {updates}",
            tuple(record[c] for c in _COLUMNS),
        )
    return rows
