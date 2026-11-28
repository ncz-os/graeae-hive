"""Control-plane host capabilities: ``GET /v1/cp/hosts``.

Read-only view of the ``host_caps`` table (hive.cp.host_caps), refreshed on
each call from the system-watcher specs on ``agents.metadata`` and the
optional ``HIVE_HOST_CAPS_FILE``. Served next to the legacy ``/v1/hosts``
(which stays unchanged); this one speaks the placer's vocabulary (arch,
cores, ram_gb, gpu, npu, classes, temporary, drain_at, state).

The path needs BOTH stores: the roster (``agents``) is a bus table read
through ``hive_repo()``, and ``host_caps`` is a control-plane table read and
written through :func:`hive.cp.store.cp_connection`. On the reference backend
both are the same database; on ``HIVE_BACKEND=oracle`` (and the other
translated backends) the control plane is the dedicated SQLite file, which is
what stopped this endpoint answering ORA-00942 (and then ``supported=false``).
The two connections are never held at once: on a shared file an open write
transaction would block the other read, so the roster read finishes first.
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from typing import Any

from fastapi import APIRouter

from hive.bus.deps import hive_repo
from hive.cp import host_caps as _hc
from hive.cp.placer import placer_mode
from hive.cp.store import cp_connection

router = APIRouter()


async def read_roster(now: float, *, stale_after_s: float) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    """``{host: watcher caps}`` and ``{host: online worker count}``, from ``agents``.

    The same selection rule :func:`hive.cp.host_caps.refresh_host_caps` applies
    (system watchers that heartbeated inside the window, newest first; every
    other kind is a worker host), read through the bus repository so it works
    on every backend.

    The worker half is a MAPPING, not a set of names: a host's slot count is
    the number of workers that heartbeated inside ``ONLINE_WORKER_S`` and are
    online, so the placer is offered the headroom the host really has.  The
    mapping is passed straight to
    :func:`hive.cp.host_caps.merge_host_caps`, which accepts either form.
    """
    watcher_rows: dict[str, dict[str, Any]] = {}
    worker_hosts: dict[str, int] = {}
    cutoff = now - stale_after_s
    async with hive_repo().connection() as db:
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
                    watcher_rows[host] = _hc.caps_from_watcher(
                        host, specs if isinstance(specs, Mapping) else {}, urn=urn, last_heartbeat=last_heartbeat
                    )
                else:
                    worker_hosts.setdefault(str(host), 0)
                    if (last_heartbeat or 0) >= now - _hc.ONLINE_WORKER_S and str(_status or "online") == "online":
                        worker_hosts[str(host)] += 1
    return watcher_rows, worker_hosts


async def sync_host_caps(db: Any, *, now: float, caps_file: str | None, stale_after_s: float) -> list[dict[str, Any]]:
    """Rebuild ``host_caps`` on the control-plane connection from watcher data."""
    await _hc.ensure_schema(db)
    watcher_rows, worker_hosts = await read_roster(now, stale_after_s=stale_after_s)
    overrides = _hc.load_caps_file(caps_file)
    ledger: dict[str, dict[str, Any]] = {}
    async with await db.execute("SELECT host, consecutive_failures, quarantined_until FROM host_caps") as cur:
        async for host, failures, until in cur:
            ledger[host] = {"consecutive_failures": failures, "quarantined_until": until}
    rows = _hc.merge_host_caps(watcher_rows.values(), overrides, worker_hosts=worker_hosts, now=now, ledger=ledger)
    placeholders = ", ".join("?" for _ in _hc._COLUMNS)
    updates = ", ".join(
        f"{c}=excluded.{c}" for c in _hc._COLUMNS if c not in {"host", "consecutive_failures", "quarantined_until"}
    )
    for row in rows:
        record = _hc._row_to_record(row)
        await db.execute(
            f"INSERT INTO host_caps ({', '.join(_hc._COLUMNS)}) VALUES ({placeholders}) "
            f"ON CONFLICT(host) DO UPDATE SET {updates}",
            tuple(record[c] for c in _hc._COLUMNS),
        )
    return rows


@router.get("/v1/cp/hosts")
async def list_cp_hosts(refresh: bool = False, include_stale: bool = False):
    """Capability record per host for the placer.

    ``refresh=true`` rebuilds the rows from the watcher specs and the
    capability file first; the default returns the stored rows -- an anonymous
    GET must not write (audit 2026-11-11, M17).
    ``include_stale`` also lists hosts whose watcher has not heartbeated for
    a day. Anonymous read, like ``/v1/hosts``.
    """
    now = time.time()
    caps_file = _hc.caps_file_path()
    stale_after_s = 10 * 365 * 86400.0 if include_stale else 86400.0
    async with cp_connection() as db:
        if refresh:
            rows = await sync_host_caps(db, now=now, caps_file=caps_file or "", stale_after_s=stale_after_s)
            await db.commit()
        else:
            rows = list((await _hc.read_host_caps(db)).values())
    hosts = sorted(rows, key=lambda r: r["host"])
    return {
        "count": len(hosts),
        "placer_mode": placer_mode(),
        "caps_file": caps_file,
        "hosts": hosts,
    }
