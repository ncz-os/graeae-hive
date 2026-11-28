"""Liveness + dashboard shell (Phase 1c).

/health is the external-monitor liveness probe; / serves the single-page
dashboard. Both are read-only and touch no persistence beyond the DB liveness
probe.
"""

from __future__ import annotations

import html as _html
import math
import time

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse

import hive
from hive.bus.deps import connect_db
from hive.bus.multiproc import role, runs_reaper

#: Digest env: the build digest wins over the provenance file.
BUILD_DIGEST_ENV = "HIVE_BUILD_DIGEST"
#: Provenance-path env: names the provenance.json file build.sh wrote.
BUILD_PROVENANCE_ENV = "HIVE_BUILD_PROVENANCE"

router = APIRouter()


def build_digest(environ=None) -> str | None:
    """The build digest, or None when no source names one.

    ``HIVE_BUILD_DIGEST`` wins when set and non-blank. Otherwise the
    provenance file named by ``HIVE_BUILD_PROVENANCE`` is parsed (``images``
    map: the first ``id`` found, insertion order) and its image id returned.
    A missing file, an unparseable file, or a file without an image id
    yields None -- never an exception (the version endpoint must not 500).
    """
    import json as _json
    import os as _os

    env = _os.environ if environ is None else environ
    digest = (env.get(BUILD_DIGEST_ENV) or "").strip()
    if digest:
        return digest
    path = (env.get(BUILD_PROVENANCE_ENV) or "").strip()
    if not path:
        return None
    try:
        with open(path) as f:
            provenance = _json.load(f)
        if not isinstance(provenance, dict):
            return None
        images = provenance.get("images")
        if not isinstance(images, dict):
            return None
        for entry in images.values():
            if isinstance(entry, dict) and entry.get("id"):
                return str(entry["id"])
        return None
    except (OSError, ValueError):
        return None


async def cp_schema_versions() -> dict[str, int | None]:
    """``{"expected": <tip-or-null>, "applied": <pg-max-or-null>}``.

    ``expected`` is the tip migration id :mod:`hive.cp.migrate` would apply
    (the packaged migrations' max id); None when the migrator is unavailable
    (NG-GH-52 not merged) or carries no migrations. ``applied`` is the
    ``cp_schema_version`` max only when the control-plane store is postgres,
    else None. Any lookup failure yields None for that field, never an
    exception.
    """
    expected: int | None = None
    try:
        from hive.cp import migrate as _migrate

        if hasattr(_migrate, "expected_version"):
            expected = _migrate.expected_version()
        else:
            found = _migrate.discover()
            if found:
                expected = max(mid for mid, _name, _blob in found)
    except Exception:  # noqa: BLE001 -- migrator absent or unreadable: expected stays null
        expected = None
    applied: int | None = None
    try:
        from hive.cp import store as _store

        if _store.bus_backend() == "postgres" and _store.cp_backend() == _store.BACKEND_SQLITE:
            from hive.bus.deps import connect_db as _connect

            async with _connect() as db:
                async with db.execute("SELECT MAX(id) FROM cp_schema_version") as cur:
                    row = await cur.fetchone()
            if row is not None and row[0] is not None:
                applied = int(row[0])
    except Exception:  # noqa: BLE001 -- no version table / wrong backend: applied stays null
        applied = None
    return {"expected": expected, "applied": applied}


def capabilities() -> dict[str, list[str] | bool]:
    """What this bus knows that the control plane must not assume (feature probes, never a version compare).

    ``supersede_kinds``: the supersession kinds the admin reclassify honours with their server-side re-checks
    (:func:`hive.bus.routers.admin.supersede_kinds`). Any failure yields an empty list: a bus that cannot say
    is a bus the control plane does not propose new kinds to.
    """
    try:
        from hive.bus.routers import admin as _admin

        kinds = _admin.supersede_kinds()
    except Exception:  # noqa: BLE001 - the version endpoint must not 500
        kinds = []
    return {"supersede_kinds": kinds, "cp_operations_apply": True}


@router.get("/v1/version")
async def version():
    """Build + schema identity (unauthenticated, no secrets).

    ``{"api": "v1", "package": hive.__version__, "build": <digest-or-null>,
    "schema": {"expected": <tip-or-null>, "applied": <pg-max-or-null>},
    "capabilities": {"supersede_kinds": [...]}}``.
    Never 500s on a missing or unparseable provenance file: ``build`` is
    then null.
    """
    return {
        "api": "v1",
        "package": hive.__version__,
        "build": build_digest(),
        "schema": await cp_schema_versions(),
        "capabilities": capabilities(),
    }


@router.get("/health")
async def health(request: Request):
    """Liveness — 200 only if the DB probe succeeds AND the reaper is running.

    Returning 200 unconditionally (as the argonas line did) hides a downed DB or
    a stopped reaper from any external monitor. 503 carries the reason.

    NG2-HV-005: a reaper that still RUNS but no longer makes progress — a
    persistently failing step (orphans, schedules, stale_cancel, retention,
    ledger) or a pass that never completes — is equally invisible at 200, so
    the per-step outcomes recorded on ``app.state.reaper_status`` are reported
    as ``reaper: {last_pass_ts, age_s, steps}`` and a stalled reaper is a 503
    ``reaper stalled`` (stale pass beyond ``HIVE_REAPER_STALL_AFTER_S``, or
    any step at ``HIVE_REAPER_MAX_CONSECUTIVE_FAILURES`` consecutive
    failures)."""
    from hive.bus.app import reaper_max_consecutive_failures, reaper_stall_after_s

    base = {"ts": time.time(), "service": "graeae-hive-mind", "version": hive.__version__}
    try:
        async with connect_db() as db:
            async with db.execute("SELECT 1") as cur:
                await cur.fetchone()
    except Exception as e:  # noqa: BLE001
        return JSONResponse(
            {**base, "status": "unhealthy", "detail": f"database probe failed: {e}"},
            status_code=503,
        )
    reaper = getattr(request.app.state, "reaper_task", None)
    # 200 only if the reaper is running: a missing task (e.g. lifespan never
    # completed) or a finished one is unhealthy.
    #
    # Multiprocess: a read worker does not run the reaper BY DESIGN (the primary
    # owns it — N reapers would fire scheduled jobs N times), so its absence is
    # not ill health THERE. The excuse is role-scoped: a PRIMARY whose reaper
    # died is unhealthy and must not hide behind the read-worker answer. The
    # process proves liveness with the DB probe above and reports its role.
    # Single process: reaper is always started, so the deployed check is
    # byte-identical.
    if reaper is None or reaper.done():
        if runs_reaper():
            return JSONResponse(
                {**base, "status": "unhealthy", "detail": "reaper task is not running"},
                status_code=503,
            )
        return {**base, "status": "healthy", "role": role(), "reaper": "not-run (read worker)"}
    status = getattr(request.app.state, "reaper_status", None)
    if status is None:
        return {**base, "status": "healthy"}
    # A liveness probe must never 500 on corrupt in-process state. Anything
    # unexpected in the record degrades gracefully: a bad timestamp is
    # fail-CLOSED (stalled — no trustworthy pass), bad step counts are
    # fail-OPEN (treated as 0 — auxiliary telemetry must not flap liveness
    # while the timestamp path remains fail-closed), and a non-dict record
    # or steps mapping is ignored back to the legacy healthy shape.
    if not isinstance(status, dict):
        return {**base, "status": "healthy"}
    now = time.time()
    last_pass_ts = status.get("last_pass_ts")
    # A non-numeric last_pass_ts means no trustworthy pass timestamp, so the
    # reaper is reported stalled (NaN/+inf can never be "recent", so stale).
    try:
        age_s: float | None = (now - last_pass_ts) if last_pass_ts is not None else None
    except TypeError:
        last_pass_ts, age_s = None, None
    if isinstance(age_s, float) and not math.isfinite(age_s):
        last_pass_ts, age_s = None, None
    steps = status.get("steps") or {}
    if not isinstance(steps, dict):
        steps = {}
    detail = None
    if last_pass_ts is None or (age_s is not None and age_s > reaper_stall_after_s()):
        detail = (
            f"reaper stalled: no completed pass for {age_s:.0f}s"
            if age_s is not None
            else "reaper stalled: no completed pass yet"
        )
    else:
        limit = reaper_max_consecutive_failures()

        def _streak(entry: object) -> int:
            if not isinstance(entry, dict):
                return 0
            try:
                return int(entry.get("consecutive_failures") or 0)
            except (TypeError, ValueError):
                return 0

        bad = sorted(str(n) for n, e in steps.items() if _streak(e) >= limit)
        if bad:
            detail = f"reaper stalled: step(s) failing {limit} consecutive passes: {', '.join(bad)}"
    block = {"last_pass_ts": last_pass_ts, "age_s": age_s, "steps": steps}
    if detail is not None:
        return JSONResponse(
            {**base, "status": "unhealthy", "detail": detail, "reaper": block},
            status_code=503,
        )
    return {**base, "status": "healthy", "reaper": block}


@router.get("/")
async def dashboard():
    """Minimal HTML+JS dashboard. Auto-refreshes /v1/agents + /v1/jobs + /v1/stats/* + SSE.

    Served from ``HIVE_DASHBOARD_PATH`` (default ``/srv/agent-bus/dashboard.html``).
    That live-deploy path is root-owned on the bus host; on any other machine a
    bus import that has not yet been deployed there cannot READ it
    (PermissionError, distinct from the absent-file 404). When the file is
    simply missing or unreadable the route falls back to the dashboard shipped
    in the repo so the page stays reachable; a readable live file always wins.
    """
    import os as _os

    p = _os.environ.get("HIVE_DASHBOARD_PATH") or "/srv/agent-bus/dashboard.html"
    try:
        with open(p) as f:
            html = f.read()
    except (FileNotFoundError, PermissionError):
        # The live file is absent or unreadable (root-owned on the bus host):
        # fall back to the copy this repository ships at the repo root
        # (routers -> bus -> hive -> repo root: four levels up from __file__).
        fallback = _os.path.join(
            _os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))),
            "dashboard.html",
        )
        try:
            with open(fallback) as f:
                html = f.read()
        except OSError:
            return HTMLResponse(
                f"<h1>dashboard.html missing</h1><p>Expected at {_html.escape(p, quote=True)}</p>",
                status_code=404,
            )
    # Cache-bust the static bundles by mtime: /static/* is served without
    # Cache-Control, so a browser can keep an OLD dashboard.js and mask a
    # deploy (e.g. a removed token prompt kept reappearing). The HTML is
    # no-store, so stamping ?v=<mtime> on each asset URL forces a fresh fetch.
    for asset in ("dashboard.css", "dashboard.js"):
        try:
            v = int(_os.path.getmtime(f"/srv/agent-bus/static/{asset}"))
        except OSError:
            v = 0
        html = html.replace(f"/static/{asset}", f"/static/{asset}?v={v}")
    return HTMLResponse(
        html,
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Pragma": "no-cache",
        },
    )
