"""The control-plane loop runner: ``python -m hive.cp.runner``.

One process, one tick at a time. Each tick:

1. reads the bus jobs over HTTP (``GET /v1/jobs?limit=500``, anonymous read,
   never a write) — the bus is the only place job rows live — plus the review
   backlog the newest-500 window misses (:func:`read_review_backlog`);
2. backfills/refreshes the ``lifecycle`` table from those rows with the
   status -> state mapping of ``docs/control-plane/MIGRATION.md``
   (:func:`hive.cp.lifecycle.derive_lifecycle_state`). A row's ``entered_at``
   moves only when its derived state changes, so a refresh never makes a row
   look younger or older than it is;
3. for every loop in :data:`hive.cp.loops.KNOWN_LOOPS` whose ``loop_control``
   mode is not ``off``, runs its pure ``decide`` function over the rows it
   owns and records one ``decisions`` row per decision through
   :func:`hive.cp.loops._insert_decision` (the same writer the dry-run
   decorator uses). ``dry_run`` records only. ``live`` is implemented for the
   ``disposition`` loop ONLY, and only when ``HIVE_CP_ACTOR_URN`` is set: its
   eligible decisions are executed through :mod:`hive.cp.live_executor`
   (``requeue_elsewhere`` -> ``POST /v1/admin/jobs/requeue``). Every other
   loop on ``live`` is logged as ``live not enabled`` and runs as ``dry_run``;
   nothing else acts on the bus, a forge or a host;
4. respects each loop's per-hour action budget (a recorded decision is one
   action; a live executor counts the actions it ATTEMPTED) and writes the
   loop heartbeat (``loop_control.heartbeat_at``).

A decision is keyed by ``(job_id, loop, rule, action)``. A tick records a
decision only when that key has no ``decisions`` row from the latest recorded
run of the loop, so a second tick over unchanged rows records nothing; when a
row's action changes (it aged past a timeout) the new decision is recorded.

The placer and the pool manager (2026-11-05). Both loops were skipped because
the tick did not read their inputs. It reads them now, still GET-only:

* ``GET /v1/hosts`` on the same base URL, through :func:`fetch_hosts`, turned
  into one ``HostCapabilities``/``HostState`` per host by
  :func:`hive.cp.host_caps.merge_host_caps` (the watcher specs plus the optional
  ``HIVE_HOST_CAPS_FILE``; a missing file is the documented default);
* the queued and claimed jobs are the bus rows the tick already read;
* the routes ledger is read with the control-plane connection the tick already
  holds (:func:`hive.cp.routes.ledger_rows`; an absent table is an empty
  ledger).

Both reads are made once per tick by :class:`BusReads`, which remembers the
outcome: the two loops share one ``GET /v1/hosts`` and one job read.

The placer records, per queued job, the host it *would* be offered to or the
reason it is withheld (:class:`hive.cp.placer.Scheduler`), and
``requeue_elsewhere`` for a claimed job whose host is quarantined or
draining. The pool manager records its slot targets, quarantine releases, the
re-offer of a lost or drained host's claimed job and the review reserve
(:class:`hive.cp.pool.PoolManager`). A failed read is a recorded observation
(``hosts_read_failed`` / ``jobs_read_failed``), never an exception that kills
the tick. Nothing here writes to the bus or to a host.

``verifier`` and ``deployer`` have no pure decide function yet, so they stay
skipped -- but each records ONE ``not_implemented`` observation per hour while
its mode is not ``off``, so the dashboard shows the loop alive.

Two facts the disposition engine cannot read from a row alone are supplied
here (2026-11-04):

* **superseded work** -- whether the row's ``head_sha`` is an ancestor of the
  lane target is answered by an injectable ``ancestor_check(sha, target)``
  callable, and whether a *newer* row on the same ``head_branch`` root exists
  in a terminal state is answered from the bus rows the tick already read. With
  no ``ancestor_check`` wired the ancestry fact is unknown (``None``) and the
  rule is inert: nothing here shells out to git.
* **worker/daemon faults** -- a failed row whose result says the author never
  ran (:func:`hive.cp.disposition.daemon_fault_evidence`) is a worker fault, and
  the tick counts those per claiming host over :data:`DAEMON_FAULT_WINDOW_S`
  for the decision's ``quarantine_candidate`` report.

Both only ever *record* a decision (``dry_run``); every loop keeps its mode
(only the disposition loop's live executor, above, ever writes to the bus).

The process is systemd-friendly: everything goes to stdout, and ``SIGTERM`` or
``SIGINT`` ends an ``--interval`` run after the current tick with exit 0.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import functools
import importlib
import importlib.util
import json
import logging
import os
import re
import signal
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any

from hive.cp import doctor_state_path

if __name__ == "__main__":
    # ``python -m hive.cp.runner`` (the service). The doctor builds its durable
    # store ONCE, at import (``hive.workers.doctor.STATE``), from the environment,
    # and the import block below pulls the doctor in -- so the runner's default
    # for DOCTOR_STATE_PATH (next to the control-plane store, where this process
    # CAN write; the doctor's own default is under a home the service cannot)
    # must be in force here, before any of those imports runs. An explicit
    # DOCTOR_STATE_PATH is kept. 2026-11-11: without this, the bus host's runner
    # refused every triage/continuation/author-gap action for a day with
    # "PermissionError: [Errno 13] Permission denied: '/home/<svc>/.local'".
    doctor_state_path.install()

import hive.cp.disk_pressure as disk_pressure  # own line, same reason (retirement row 24)
import hive.cp.escalation as escalation  # own line, same reason (the escalation ladder, 2026-11-14)
import hive.cp.failed_supersede as failed_supersede  # own line, same reason (superseded failed attempts)
import hive.cp.ghost_rows as ghost_rows
import hive.cp.heads as heads  # own lines: the ``from hive.cp import`` line is pinned by test_runner_imports_20261105
import hive.cp.orphan_failures as orphan_failures  # own line, same reason (retirement row 9)
import hive.cp.pin_conversion as pin_conversion  # own line, same reason (retirement row 10)
import hive.cp.verify_ledger as verify_ledger
from hive import review_policy, review_queue, review_verdict
from hive.bus.domain import review_seat_size
from hive.cp import (
    author_gap,
    bus_client,
    bus_retention,
    closure_sweep,
    continuation_sweep,
    decision_inputs,
    dlq_sweep,
    live_executor,
    live_registry,
    obsolete_delivery,
    retirement,
    supervisor_questions,
    triage,
    v2_rules,
    verify_deploy,
)
from hive.cp.lifecycle import DDL as LIFECYCLE_DDL
from hive.cp.lifecycle import TRANSITION_TRIGGERS, TRANSITIONS_DDL, derive_lifecycle_state
from hive.cp.loops import (
    KNOWN_LOOPS,
    WINDOW_SECONDS,
    _begin_tick,
    _heartbeat,
    _insert_decision,
    _touch_heartbeat,
    _touch_heartbeats,
)
from hive.cp.merge_lanes import DDL as LANES_DDL
from hive.cp.merge_lanes import SELECT_LANES, decide_retarget, ensure_columns_async, lanes_from_rows, normalise_policy
from hive.cp.store import cp_connection as store_cp_connection

#: The approver a lane's standing (``merge_policy = auto``) approval records (:mod:`hive.cp.approvals`).
AUTO_APPROVER = "policy:non-author-approve"
AUTO_APPROVE_ENV = "HIVE_CP_AUTO_APPROVE"


GHOST_CLOSE_ENV = "HIVE_CP_GHOST_CLOSE"


def ghost_close_enabled(env: Mapping[str, str] | None = None) -> bool:
    """On unless ``HIVE_CP_GHOST_CLOSE`` is 0/off/false: rows outside the listing are read by id (404 closes)."""
    value = str((env if env is not None else os.environ).get(GHOST_CLOSE_ENV, "1")).strip().lower()
    return value not in ("0", "off", "false", "no")


def auto_approve_enabled(env: Mapping[str, str] | None = None) -> bool:
    """On unless ``HIVE_CP_AUTO_APPROVE`` is 0/off/false (the operator's kill switch)."""
    value = str((env if env is not None else os.environ).get(AUTO_APPROVE_ENV, "1")).strip().lower()
    return value not in ("0", "off", "false", "no")


#: An explicit negative REVIEW verdict (the review child's word, judged at the delivered head)
#: blocks the standing approval.  The parent's ``final_verdict`` (the author loop's bookkeeping:
#: empty, "reviewer_unavailable", ...) is a different thing and never decides here (05:30Z).
MERGE_REJECT_WORDS = frozenset(
    {"request_changes", "changes_requested", "reject", "rejected", "deny", "denied", "blocked", "fail", "failed"}
)
MERGE_APPROVE_WORDS = frozenset({"approve", "approved", "lgtm_structured"})

LOGGER = logging.getLogger("hive.cp.runner")

#: Loops whose "live not enabled" fallback has been logged by this process. The
#: fallback is a STATE (the loop is live, its action allow-list is not
#: configured), not an event: the tick report carries ``live_not_enabled`` every
#: tick, so the log line belongs to the transition. Live 2026-11-06:
#: ``hive-cp-runner`` wrote 168 identical warnings in three hours.
_LIVE_NOT_ENABLED_LOGGED: set[str] = set()

DEFAULT_LIMIT = 500
DEFAULT_INTERVAL = 60.0
URL_ENV = "HIVE_URL"
BUS_TIMEOUT = 30.0
#: how many decisions one tick records at most (a runaway guard on top of the
#: hourly budget; the rest are picked up by the next tick).
MAX_DECISIONS_PER_TICK = 500

#: A ``(job, rule, action)`` key recorded inside this window is not recorded
#: again: the loop's own budget hour. The old rule compared against the LATEST
#: run only, so a batch larger than :data:`MAX_DECISIONS_PER_TICK` rotated
#: forever -- production wrote ~20,000 rows an hour with nothing changing
#: (INBOX 29, 2026-11-05). One observation per key per hour is the ceiling.
DECISION_DEDUP_WINDOW_S = WINDOW_SECONDS
#: A SETTLED observation -- a non-action on a row in a terminal lifecycle state
#: (``closed`` / ``deployed``: the engine's park, a named leave) -- is recorded
#: once per this window, not once per hour (2026-11-11). Production carried
#: ~8,000 closed rows whose unchanged ``terminal`` park was re-recorded every
#: hour: ~500 "new" decisions per tick, the per-tick cap hit every tick, and
#: the tail that did not fit rotated in as "new" on the next one. Nothing about
#: a settled row changes between ticks, and the decision log keeps the per-tick
#: trail; an action, a question or a live row's wait keep the hour.
SETTLED_OBSERVATION_DEDUP_WINDOW_S = 24 * 3600.0
#: the lifecycle states whose non-action observations are settled
SETTLED_STATES = frozenset({"closed", "deployed"})

#: How long decision rows are kept (``HIVE_CP_DECISIONS_RETENTION_DAYS``), how
#: many one tick deletes, and the store size that starts an hourly WARNING.
DECISIONS_RETENTION_ENV = "HIVE_CP_DECISIONS_RETENTION_DAYS"
DEFAULT_DECISIONS_RETENTION_DAYS = 7.0
DECISIONS_PRUNE_BATCH = 5000
#: Row cap on decisions (2026-11-11: ~200,000 rows a day, 160,000 of them disposition dry_run observations).
#: The cap never takes a row younger than DECISIONS_MIN_KEEP_S: the refresh cap, the merged-tree
#: verification cap and the dedup window all count rows of the last 24 h.
DECISIONS_MAX_ROWS_ENV = "HIVE_CP_DECISIONS_MAX_ROWS"
DEFAULT_DECISIONS_MAX_ROWS = 1_500_000
DECISIONS_MIN_KEEP_S = 48 * 3600.0
#: Wall-clock budget one tick spends deleting (decisions and the decision log share it) and the
#: most decisions batches it runs; every batch commits on its own so the write lock is short.
STORE_PRUNE_BUDGET_ENV = "HIVE_CP_STORE_PRUNE_BUDGET_S"
DEFAULT_STORE_PRUNE_BUDGET_S = 3.0
DECISIONS_PRUNE_MAX_BATCHES = 20
#: Pages one tick hands back to the filesystem when the store is in auto_vacuum=INCREMENTAL mode (set by the
#: one-time reclaim, scripts/cp_store_reclaim.py) and more than the slack is free; a no-op otherwise.
STORE_VACUUM_PAGES_ENV = "HIVE_CP_STORE_VACUUM_PAGES"
DEFAULT_STORE_VACUUM_PAGES = 8192
STORE_FREE_SLACK_PAGES = 16384
#: How long ``lifecycle_transitions`` rows are kept (2026-11-11). The triggers write one row per state
#: change of every lifecycle row and nothing deleted them; the only reader is the merge-ready drain over
#: the last 26 h (``hive.bus.routers.cp_lifecycle``), so 30 days is conservative. Same batch/commit
#: discipline as the decisions prune.
TRANSITIONS_KEEP_DAYS_ENV = "HIVE_CP_TRANSITIONS_KEEP_DAYS"
DEFAULT_TRANSITIONS_KEEP_DAYS = 30.0
TRANSITIONS_PRUNE_BATCH = 5000
STORE_ALERT_ENV = "HIVE_CP_DB_ALERT_BYTES"
DEFAULT_STORE_ALERT_BYTES = 512 * 1024 * 1024
SIZE_ALERT_INTERVAL_S = 3600.0
_last_size_alert = 0.0

#: actions that spend the per-hour budget. "wait" and "ask_human" are
#: observations, not actions: a dry_run tick records them every time the row's
#: state still says so, and they never crowd out a real action.
NON_ACTIONS = frozenset({"wait", "ask_human", "", "decided", "decision_pending"})


def is_action(name: Any) -> bool:
    """Whether the action is work the budget must pay for."""
    return str(name or "") not in NON_ACTIONS


#: what a row in each lifecycle state waits for (the dashboard's "waiting_for").
WAITING_FOR = {
    "queued": "a capable host with headroom",
    "placing": "the offer to be claimed",
    "authoring": "the worker's delivery",
    "verifying": "the build gate",
    "awaiting_review": "a review verdict",
    # INBOX 41: the states the triage table already knew, so "who acts next"
    # never depends on the dashboard re-deriving it.
    "stale_approval": "a re-review at the delivered head",
    "blocked_infra": "the review environment (sandbox or merge base)",
    "stale_base": "a rebase onto the target",
    "empty_delivery_wip": "the delivery's WIP commits to be verified",
    "lane_b_hold": "the lane-B session",
    "review_changes_requested": "a fix round on the same branch",
    "checking": "the running build to report",
    "in_review": "the running review to report",
    "merge_ready": "a merge lane",
    "merged": "a deploy window",
    "deployed": "nothing",
    "closed": "nothing",
    "needs_human": "a named person (escalated with a deadline and a default action)",
}
#: lifecycle states without a decide table yet (the merge train keeps its own).
UNMODELLED_STATES = frozenset({"merging", "deploying"})

#: how far back the per-host worker/daemon fault counter looks.
DAEMON_FAULT_WINDOW_S = 3600.0

#: loops of KNOWN_LOOPS with no pure decide function yet, and why. The reason is
#: reported beside the loop on every tick; the loop still records one
#: ``not_implemented`` observation an hour (:data:`ALIVE_LOOPS`) so the
#: dashboard shows it alive rather than silent.
NO_DECIDER = {
    "deployer": "deployment needs a deploy window; no pure decide function exists yet",
}

#: loops that have no decider but are still expected to appear alive: one
#: ``not_implemented`` observation per hour, while their mode is not ``off``.
ALIVE_LOOPS = frozenset({"verifier", "deployer"})
NOT_IMPLEMENTED_RULE = "not_implemented"
NOT_IMPLEMENTED_ACTION = "not_implemented"
#: the shortest gap between two ``not_implemented`` observations of one loop.
NOT_IMPLEMENTED_INTERVAL_S = 3600.0

#: the bus's host roster (specs plus current load), and the timeout for it.
HOSTS_PATH = "/v1/hosts"
#: job statuses that mean "claimed and not finished" (a row a host is running).
CLAIMED_STATUSES = frozenset({"claimed", "running"})
#: job statuses that mean "waiting for a host" (a row the placer would offer).
QUEUED_STATUS = "queued"
#: the lifecycle states that mean "a host is running it" (see ``claimed_rows``).
CLAIMED_STATES = CLAIMED_STATUSES


# ---------------------------------------------------------------------------
# The store: ``cp_connection()`` (hive.cp.store when it lands, a shim until).
# ---------------------------------------------------------------------------


async def _open_aiosqlite(path: str):
    """An aiosqlite-style connection (aiosqlite, else the repo's compat shim)."""
    if importlib.util.find_spec("aiosqlite") is not None:
        mod = importlib.import_module("aiosqlite")
    else:  # pragma: no cover - the repo always imports one of the two
        from hive.persistence import _sqlite_async as mod
    conn = await mod.connect(path)
    with contextlib.suppress(Exception):
        await conn.execute("PRAGMA busy_timeout=30000")
    return conn


@asynccontextmanager
async def cp_connection() -> Any:
    """The control-plane store, through ``hive.cp.store.cp_connection()``.

    On a SQLite bus that is the bus's own database; on any other back end it is
    the file named by ``HIVE_CP_DB`` (unset: one clear refusal, no loop
    runs). ``--db`` overrides both with :func:`sqlite_connection`.
    """
    async with store_cp_connection() as conn:
        yield conn


@asynccontextmanager
async def sqlite_connection(path: str) -> Any:
    """An aiosqlite-style connection to an explicit SQLite file (``--db``)."""
    conn = await _open_aiosqlite(path)
    try:
        yield conn
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# Logging and the bus.
# ---------------------------------------------------------------------------


def configure_logging(stream=None) -> None:
    """Plain lines on stdout; the journal adds the timestamps."""
    handler = logging.StreamHandler(stream if stream is not None else sys.stdout)
    handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    LOGGER.handlers[:] = [handler]
    LOGGER.setLevel(logging.INFO)
    LOGGER.propagate = False


def fetch_jobs(base_url: str, *, limit: int = DEFAULT_LIMIT, timeout: float = BUS_TIMEOUT) -> dict[str, Any]:
    """``GET {base_url}/v1/jobs?limit=N`` as JSON. Anonymous, GET only."""
    url = f"{base_url.rstrip('/')}/v1/jobs?limit={int(limit)}"
    request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - http(s), GET only
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("jobs"), list):
        raise ValueError("GET /v1/jobs did not answer a {'jobs': [...]} object")
    return payload


#: The review backlog (operator 2026-11-07: "Reviews have to be prioritized before new work."). The base
#: read is the newest :data:`DEFAULT_LIMIT` jobs; a delivered row that left that window was never refreshed
#: again (live: 10 of 190 awaiting rows were in it), so its review verdict never landed and the reviewer
#: re-asked for a review it already had. Every tick therefore also reads the rows waiting for a review --
#: the bus's own server-side filters, at the bus's cap -- and merges them by id into the snapshot.
REVIEW_BACKLOG_LIMIT = 1000
REVIEW_BACKLOG_PATHS = (
    f"/v1/jobs?status=needs-review&limit={REVIEW_BACKLOG_LIMIT}",
    f"/v1/jobs?status=done&review_state=awaiting_review&limit={REVIEW_BACKLOG_LIMIT}",
)
#: How many children one backlog row's listing reads (``GET /v1/jobs?parent_job_id=``).
REVIEW_BACKLOG_CHILDREN_LIMIT = 200
#: The one snapshot the batched stale refresh reads (perf order 2026-11-08: the by-id loop was N+1 -- one
#: ``GET /v1/jobs/{id}`` per pending row). ``/v1/jobs?limit=500`` is the base window the tick already reads;
#: the batched refresh reuses its shape and answers from the same listing, at most one read per tick.
REVIEW_BACKLOG_SNAPSHOT_PATH = "/v1/jobs?limit=500"
#: Lifecycle rows awaiting review that no listing carried (a ``done`` row whose branch is unmerged is not
#: filterable on the bus) are re-read in one batch, least recently refreshed first, at most this many per tick.
REVIEW_REFRESH_ENV = "HIVE_CP_REVIEW_REFRESH_PER_TICK"
DEFAULT_REVIEW_REFRESH_PER_TICK = 40


#: The failed backlog (2026-11-12). The failed-row stage (``hive.cp.orphan_failures``, run from
#: ``decide_disposition``) decides only the BUS rows the tick's snapshot carries: the classifier reads
#: ``result`` and the lifecycle reconstruction does not keep it. The base read is the newest
#: :data:`DEFAULT_LIMIT` jobs, so a failed row older than that window never reached the stage -- its
#: lifecycle row kept the bare ``terminal`` park for ever (live 2026-11-12 07:50Z: 33 of 95 failed rows, 10
#: of 33 ``delivery_integrity_check_failed`` rows, were in the window; the relabel the port proved for two
#: older rows was never decided). Every tick therefore also reads the bus's own ``status=failed`` filter,
#: once, at the bus's cap, and merges it by id into the snapshot exactly as the review backlog is merged.
#: ``HIVE_CP_FAILED_BACKLOG=0`` turns the read off.
FAILED_BACKLOG_LIMIT = 300
FAILED_BACKLOG_PATH = f"/v1/jobs?status=failed&limit={FAILED_BACKLOG_LIMIT}"
FAILED_BACKLOG_ENV = "HIVE_CP_FAILED_BACKLOG"


def failed_backlog_enabled(env: Mapping[str, str] | None = None) -> bool:
    raw = str((os.environ if env is None else env).get(FAILED_BACKLOG_ENV, "1")).strip().lower()
    return raw not in {"0", "off", "false", "no"}


def read_failed_backlog(
    get: Callable[[str], Any], base_rows: Iterable[Mapping[str, Any]], *extras: Iterable[Mapping[str, Any]]
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The ``failed`` rows the base window (and ``extras``, the other backlog reads) do not carry.

    ONE read (:data:`FAILED_BACKLOG_PATH`); pure apart from ``get``. The status filter is re-applied (a bus
    or a double that ignores the query parameter must not flood the snapshot), a row already listed is kept
    from the listing, and a failed read is reported in ``errors`` and costs only this backlog: the base
    window and the review backlog stand.
    """
    taken: set[str] = set()
    for listing in (base_rows, *extras):
        for row in listing or ():
            if isinstance(row, Mapping) and _job_id(row):
                taken.add(_job_id(row))
    report: dict[str, Any] = {"added": 0, "listed": 0, "errors": []}
    try:
        rows = _listing_rows(get(FAILED_BACKLOG_PATH), f"GET {FAILED_BACKLOG_PATH}")
    except Exception as exc:  # noqa: BLE001 - one failed read costs only this backlog
        report["errors"].append(f"{FAILED_BACKLOG_PATH}: {_error_text(exc)}")
        return [], report
    report["listed"] = len(rows)
    out: list[dict[str, Any]] = []
    for row in rows:
        job_id = _job_id(row)
        if not job_id or job_id in taken or str(row.get("status") or "") != "failed":
            continue
        taken.add(job_id)
        out.append(dict(row))
    report["added"] = len(out)
    return out, report


def review_refresh_per_tick(env: Mapping[str, str] | None = None) -> int:
    """``HIVE_CP_REVIEW_REFRESH_PER_TICK``; unset, blank or unusable keeps the default, 0 turns it off."""
    raw = str((os.environ if env is None else env).get(REVIEW_REFRESH_ENV) or "").strip()
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_REVIEW_REFRESH_PER_TICK
    return value if value >= 0 else DEFAULT_REVIEW_REFRESH_PER_TICK


def bus_get(base_url: str, path: str, *, timeout: float = BUS_TIMEOUT) -> dict[str, Any] | None:
    """``GET {base_url}{path}`` as JSON; ``None`` for a 404 (a job the bus no longer has). Anonymous, GET only."""
    url = f"{base_url.rstrip('/')}{path}"
    request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - http(s), GET only
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    if not isinstance(payload, dict):
        raise ValueError(f"GET {path} did not answer a JSON object")
    return payload


def bus_get_job(base_url: str, path: str, *, timeout: float = BUS_TIMEOUT) -> dict[str, Any] | None:
    """``GET {base_url}{path}`` for ONE job: ``None`` only for the bus's own ``job not found`` 404.

    :func:`bus_get` answers ``None`` for any 404, so a proxy or a misrouted bus URL that answers 404 makes every
    job look purged. A report settle that reads its parent through that would close up to a tick's cap of rows on
    a wrong answer; this read raises unless the 404 body says ``job not found`` (the bus's detail, 2026-11-14).
    """
    url = f"{base_url.rstrip('/')}{path}"
    request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - http(s), GET only
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            try:
                body = json.loads(exc.read().decode("utf-8", "replace"))
            except (ValueError, OSError):
                body = None
            detail = str(body.get("detail") or "") if isinstance(body, dict) else ""
            if detail.strip().lower().startswith("job not found"):
                return None
            raise ValueError(f"GET {path} answered 404 without a 'job not found' detail") from exc
        raise
    if not isinstance(payload, dict):
        raise ValueError(f"GET {path} did not answer a JSON object")
    return payload


def _job_id(row: Mapping[str, Any]) -> str:
    return str(row.get("id") or row.get("job_id") or "")


def merge_job_listings(base: Iterable[Mapping[str, Any]], *extras: Iterable[Mapping[str, Any]]) -> list[dict]:
    """The base window, then every row of ``extras`` whose id it does not already carry (first copy wins).

    Pure. The base copy wins because it is the listing the rest of the tick already reasons over; a row
    without an id is kept only from the base, as the base read always did.
    """
    out = [dict(row) for row in base if isinstance(row, Mapping)]
    seen = {_job_id(row) for row in out if _job_id(row)}
    for listing in extras:
        for row in listing or ():
            if not isinstance(row, Mapping):
                continue
            job_id = _job_id(row)
            if not job_id or job_id in seen:
                continue
            seen.add(job_id)
            out.append(dict(row))
    return out


def _waiting_for_review(row: Mapping[str, Any]) -> bool:
    """What :data:`REVIEW_BACKLOG_PATHS` ask the bus for: a ``needs-review`` row, or a ``done`` one marked awaiting."""
    status = str(row.get("status") or "")
    if status == "needs-review":
        return True
    return status == "done" and review_queue.review_state(dict(row)) is not None


def _listing_rows(payload: Any, what: str) -> list[dict[str, Any]]:
    if not isinstance(payload, Mapping) or not isinstance(payload.get("jobs"), list):
        raise ValueError(f"{what} did not answer a {{'jobs': [...]}} object")
    return [dict(row) for row in payload["jobs"] if isinstance(row, Mapping)]


def read_review_backlog(
    get: Callable[[str], Any],
    base_rows: Iterable[Mapping[str, Any]],
    stale_ids: Iterable[str],
    *,
    refresh_cap: int = DEFAULT_REVIEW_REFRESH_PER_TICK,
    child_readers: int = 1,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The rows waiting for a review that the base window does not carry, each with its children.

    ``get(path)`` answers a bus GET (``None`` for a 404, an exception for a failed read). Pure apart from
    ``get``. Read, in order:

    1. :data:`REVIEW_BACKLOG_PATHS` -- the bus's ``needs-review`` and ``done`` + ``awaiting_review`` filters;
    2. ``stale_ids`` -- lifecycle rows awaiting review that neither listing carried, by id, the first
       ``refresh_cap`` of them (the caller orders them least recently refreshed first). They are read in
       ONE batched fetch (:data:`REVIEW_BACKLOG_SNAPSHOT_PATH`, one read for the whole tick) instead of one
       ``GET /v1/jobs/{id}`` per row (the N+1 perf order 2026-11-08 named); a row the newest-first window
       does not carry falls back to its own by-id read (the window is not a 404 -- the bus holds more jobs
       than the window), and "gone" stays exactly the by-id 404 fact (a job the bus no longer has);
    3. the children of every row added above (``parent_job_id=``): the review / verification child is what
       moves the row on, and a parent refreshed WITHOUT it would lose the verdict the store already holds,
       so a row whose children cannot be read is dropped from this tick, never refreshed half-read.

    Every failure is reported in ``errors`` and costs only its own rows: a failed query never hides the
    other query, the stale refresh or the base window.
    """
    base = [row for row in base_rows if isinstance(row, Mapping)]
    listed = {_job_id(row) for row in base if _job_id(row)}
    report: dict[str, Any] = {"added": 0, "refreshed": 0, "gone": [], "dropped": 0, "children": 0, "errors": []}
    parents: list[dict[str, Any]] = []
    taken: set[str] = set(listed)
    for path in REVIEW_BACKLOG_PATHS:
        try:
            rows = _listing_rows(get(path), f"GET {path}")
        except Exception as exc:  # noqa: BLE001 - one failed read costs only its own rows
            report["errors"].append(f"{path}: {_error_text(exc)}")
            continue
        for row in rows:
            job_id = _job_id(row)
            # the filter is re-applied here: a bus (or a double) that ignores a query parameter must not
            # flood the snapshot with rows that are not waiting for a review
            if job_id and job_id not in taken and _waiting_for_review(row):
                taken.add(job_id)
                parents.append(row)
                report["added"] += 1
    pending = [str(job_id) for job_id in stale_ids if str(job_id or "") and str(job_id) not in taken]
    cap = max(int(refresh_cap or 0), 0)
    pending = pending[:cap]
    if pending:
        # ONE batched read for every pending row: the snapshot the base window already reads, re-fetched
        # here so a row that left the window is refreshed with its current copy (the by-id loop did this
        # one row at a time; N+1 reads became one). The snapshot is a newest-first window, NOT a 404: a
        # row it does not carry falls back to its own by-id read, so "gone" stays exactly the 404 fact
        # (ghost_rows' invariant) and an old row outside the window is never falsely dropped.
        try:
            snapshot = _listing_rows(get(REVIEW_BACKLOG_SNAPSHOT_PATH), f"GET {REVIEW_BACKLOG_SNAPSHOT_PATH}")
        except Exception as exc:  # noqa: BLE001 - one failed read costs only the stale refresh
            # the snapshot read failed: report it, but do NOT mark every pending row as gone -- a
            # transient error is not a proof the bus no longer has the job (the original per-row loop
            # marked each row on its own 404; a batched failure has no per-row signal).
            report["errors"].append(f"{REVIEW_BACKLOG_SNAPSHOT_PATH}: {_error_text(exc)}")
            snapshot = None
        if snapshot is not None:
            by_id = {_job_id(row): row for row in snapshot if _job_id(row)}
            for job_id in pending:
                row = by_id.get(job_id)
                if row is None:
                    # outside the newest-first window: one by-id read, never "gone" from windowing
                    path = f"/v1/jobs/{job_id}"
                    try:
                        row = get(path)
                    except Exception as exc:  # noqa: BLE001 - one failed read costs only its own row
                        report["errors"].append(f"{path}: {_error_text(exc)}")
                        continue
                    if row is None:
                        report["gone"].append(job_id)  # the bus no longer has it: nothing to refresh
                        continue
                    if not isinstance(row, Mapping) or _job_id(row) != job_id:
                        report["errors"].append(f"{path}: not the job asked for")
                        continue
                taken.add(job_id)
                parents.append(dict(row))
                report["refreshed"] += 1
        # else: snapshot fetch failed; the pending rows are left alone (no gone, no refresh)

    def fetch_children(parent):
        path = f"/v1/jobs?parent_job_id={_job_id(parent)}&limit={REVIEW_BACKLOG_CHILDREN_LIMIT}"
        try:
            return parent, _listing_rows(get(path), f"GET {path}"), None
        except Exception as exc:  # a failed child read excludes this parent only
            return parent, [], f"{path}: {_error_text(exc)}"

    out: list[dict[str, Any]] = []
    workers = min(4, max(1, child_readers), len(parents))
    with contextlib.ExitStack() as stack:
        if workers > 1:
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=workers, thread_name_prefix="review-backlog"))
            results = pool.map(fetch_children, parents)
        else:
            results = map(fetch_children, parents)
        for parent, children, error in results:
            if error:
                report["errors"].append(error)
                report["dropped"] += 1
                continue
            out.append(parent)
            for child in children:
                child_id = _job_id(child)
                if child_id and child_id not in taken:
                    taken.add(child_id)
                    out.append(child)
                    report["children"] += 1
    return out, report


async def stale_awaiting_ids(conn) -> list[str]:
    """The rows the by-id refresh reads: folded-back parents first, then the rows awaiting review.

    The awaiting rows come least recently refreshed first. The folded-back parents
    (:func:`folded_back_parents`) come before them: their work has no other owner.
    """
    try:
        rows = await _fetchall(
            await conn.execute(
                "SELECT job_id FROM lifecycle WHERE state = 'awaiting_review' ORDER BY updated_at, job_id"
            )
        )
    except Exception as exc:  # noqa: BLE001 - no store yet is no stale row, never a failed tick
        LOGGER.warning("stale awaiting rows not read: %s", _error_text(exc))
        return []
    awaiting = [str(row[0]) for row in rows if row and row[0]]
    folded = await folded_back_parents(conn)
    return list(dict.fromkeys(folded + awaiting))


#: How long a live fix-round fold-back keeps its parent on the by-id refresh (2026-11-12).
FOLD_BACK_WINDOW_S = 24 * 3600.0
FOLD_BACK_ACTION = "close_fix_round_child"


async def folded_back_parents(conn, *, now: float | None = None) -> list[str]:
    """Parents a live ``close_fix_round_child`` folded a delivered fix round into, while still ``merged``.

    2026-11-12 (deploy 36): the reviewer cancelled delivered fix-round children as superseded by their
    parent ("the parent row carries the review"). A parent whose lifecycle had derived ``merged`` while the
    child was the branch's newest delivery, and which sits outside the newest-first window, was never read
    again: 10 branches' unmerged work had no owner. Such a parent is read by id until its state moves; the
    backfill then derives it from the merge port like any delivered row. Never raises.
    """
    since = (time.time() if now is None else float(now)) - FOLD_BACK_WINDOW_S
    try:
        rows = await _fetchall(
            await conn.execute(
                "SELECT inputs_json, outcome_json FROM decisions WHERE loop = 'reviewer' AND created_at >= ? "
                "AND action = ? AND mode = 'live' ORDER BY created_at",
                (since, FOLD_BACK_ACTION),
            )
        )
    except Exception as exc:  # noqa: BLE001 - an unread table repairs nothing this tick
        LOGGER.warning("fold-back parents not read: %s", _error_text(exc))
        return []
    parents: list[str] = []
    for inputs_raw, outcome_raw in rows or ():
        outcome = _result_dict(outcome_raw)
        if outcome.get("executed") is not True:
            continue
        evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
        parent = str(evidence.get("superseded_by") or _result_dict(inputs_raw).get("parent_job_id") or "").strip()
        if parent and parent not in parents:
            parents.append(parent)
    if not parents:
        return []
    marks = ",".join("?" for _ in parents)
    try:
        states = dict(
            await _fetchall(
                await conn.execute(f"SELECT job_id, state FROM lifecycle WHERE job_id IN ({marks})", tuple(parents))
            )
        )
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning("fold-back parent states not read: %s", _error_text(exc))
        return []
    return [parent for parent in parents if states.get(parent) == "merged"]


def fetch_hosts(base_url: str, *, include_stale: bool = True, timeout: float = BUS_TIMEOUT) -> dict[str, Any]:
    """``GET {base_url}/v1/hosts`` as JSON. Anonymous, GET only.

    ``include_stale=True``: the placer and the pool manager decide what to do
    about a stale host (no headroom, a lost heartbeat), so a host the listing
    would hide is still a fact they must see.
    """
    suffix = "?include_stale=true" if include_stale else ""
    url = f"{base_url.rstrip('/')}{HOSTS_PATH}{suffix}"
    request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - http(s), GET only
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("hosts"), list):
        raise ValueError("GET /v1/hosts did not answer a {'hosts': [...]} object")
    return payload


#: The agent listing the reviewer tick reads for live STUDIO seat daemons (2026-11-11).
AGENTS_PATH = "/v1/agents"


def fetch_agents(base_url: str, *, timeout: float = BUS_TIMEOUT) -> list[dict[str, Any]]:
    """``GET {base_url}/v1/agents`` as a list of agent records. Anonymous, GET only."""
    url = f"{base_url.rstrip('/')}{AGENTS_PATH}?limit=1000"
    request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - http(s), GET only
        payload = json.loads(response.read().decode("utf-8"))
    agents = payload.get("agents") if isinstance(payload, dict) else payload
    if not isinstance(agents, list):
        raise ValueError("GET /v1/agents did not answer an agent list")
    return [a for a in agents if isinstance(a, dict)]


def _review_state(row: Mapping[str, Any]) -> str | None:
    result = row.get("result")
    marker = result.get("review_state") if isinstance(result, Mapping) else None
    state = marker.get("state") if isinstance(marker, Mapping) else None
    return state if isinstance(state, str) else None


#: The verdict words that mean "the reviewer approved" / "the reviewer refused".
APPROVE_WORDS = frozenset({"approve", "approved", "lgtm_structured"})
CHANGES_WORDS = frozenset({"request_changes", "changes_requested", "blocked", "reject", "rejected"})


def review_children(rows: Iterable[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """``parent_job_id -> the review child that speaks for it`` from one listing.

    The child the parent recorded (``result.auto_review_job_id``) wins, unless it
    failed and a completed sibling has a verdict at the delivered head; else the
    newest ``done`` review child. A child that is missing from the listing (a
    purged row) simply earns no entry: absence is "no verdict", never "in
    flight" (INBOX 37/31).
    """
    by_id: dict[str, Mapping[str, Any]] = {}
    children: list[Mapping[str, Any]] = []
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        job_id = str(row.get("id") or row.get("job_id") or "")
        if job_id:
            by_id[job_id] = row
        if str(row.get("kind") or "").startswith("review:") and row.get("parent_job_id"):
            children.append(row)
    out: dict[str, Mapping[str, Any]] = {}
    for child in children:
        parent = str(child.get("parent_job_id") or "")
        if not parent:
            continue
        current = out.get(parent)
        if current is None or _child_preferred(child, current):
            out[parent] = child
    # A recorded child normally wins, even if the listing's kind is odd.
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        result = row.get("result")
        recorded = str((result or {}).get("auto_review_job_id") or "") if isinstance(result, Mapping) else ""
        job_id = str(row.get("id") or row.get("job_id") or "")
        if recorded and job_id and recorded in by_id:
            candidate = by_id[recorded]
            if str(candidate.get("parent_job_id") or "") == job_id:
                if str(candidate.get("status") or "") in {"failed", "cancelled", "dead-letter", "dead_letter"}:
                    chosen = _valid_review_sibling(row, children, _delivered_head_of(row, result))
                    if chosen is not None:
                        out[job_id] = chosen
                        continue
                out[job_id] = candidate
    return out


def _valid_review_sibling(
    parent: Mapping[str, Any], children: Iterable[Mapping[str, Any]], head: str
) -> Mapping[str, Any] | None:
    """Find the newest valid completed sibling at the head currently being judged."""
    chosen = None
    parent_id = str(parent.get("id") or parent.get("job_id") or "")
    for sibling in children:
        if str(sibling.get("parent_job_id") or "") != parent_id or not _finished_review(sibling, parent):
            continue
        facts = child_review_facts(parent, sibling)
        if (
            head
            and facts.get("verdict_head")
            and _review_head_matches(sibling, str(facts["verdict_head"]), head)
            and facts.get("review_verdict") in APPROVE_WORDS | CHANGES_WORDS
            and review_verdict.review_failure(_result_dict(sibling.get("result"))) is None
            and (chosen is None or _child_preferred(sibling, chosen))
        ):
            chosen = sibling
    return chosen


def _gate_refused_child(child: Mapping[str, Any]) -> bool:
    result = child.get("result") if isinstance(child, Mapping) else None
    return isinstance(result, Mapping) and review_verdict.gate_refusal(dict(result)) is not None


def _child_preferred(candidate: Mapping[str, Any], current: Mapping[str, Any]) -> bool:
    """A later ``done`` child beats an earlier one; a running child beats neither."""
    cand_done = str(candidate.get("status") or "") == "done"
    cur_done = str(current.get("status") or "") == "done"
    cand_refused, cur_refused = _gate_refused_child(candidate), _gate_refused_child(current)
    if cand_refused != cur_refused:
        return cur_refused  # a review the engine gate refused never speaks for the row over one it did not
    if cand_done != cur_done:
        return cand_done
    return float(candidate.get("started_at") or 0.0) >= float(current.get("started_at") or 0.0)


def _delivered_head_of(parent: Mapping[str, Any], parent_result: Mapping[str, Any]) -> str:
    """The head the row delivered: ``head_sha``, else what the remote holds.

    The evidence in INBOX 37 is written the second way: the parent records the
    verified remote head, not ``head_sha``.
    """
    delivered = review_verdict.delivered_head(dict(parent), dict(parent_result))
    if delivered:
        return delivered
    return str(parent_result.get("remote_sha") or "").strip()


def _review_head_matches(child: Mapping[str, Any], reviewed: str, wanted: str) -> bool:
    """A bounded credit review authenticates one full commit ID."""
    if not (reviewed or "").strip() or not (wanted or "").strip():
        return False
    if review_policy.paid_review.credit_child(child):
        return reviewed == wanted
    return review_verdict.same_sha(reviewed, wanted)


def child_review_marker(
    parent: Mapping[str, Any], child: Mapping[str, Any] | None, *, delivered: str | None = None
) -> str | None:
    """The lifecycle review marker a finished review child earns, or ``None``.

    * approve AND the verdict's head is the head the row is JUDGED at
      (``delivered`` when given -- the branch tip when the branch moved --
      else the row's own result head) -> ``approved_mergeable`` (the merge
      train may take it);
    * request_changes / blocked -> ``changes_requested`` (the author reworks);
    * anything else -- no child, a child that has not finished, a verdict for an
      older head -- earns nothing: the row keeps ``awaiting_review``.
    """
    if not isinstance(child, Mapping) or str(child.get("status") or "") != "done":
        return None
    facts = child_review_facts(parent, child)
    word = facts.get("review_verdict")
    reviewed = str(facts.get("verdict_head") or "")
    wanted = delivered or str(facts.get("delivered_head") or "")
    matches = _review_head_matches(child, reviewed, wanted)
    if word in CHANGES_WORDS:
        if review_policy.paid_review.credit_child(child) and not matches:
            return None
        return "changes_requested"
    if word not in APPROVE_WORDS or not matches:
        return None
    return "approved_mergeable"


def reviewer_row_facts(row: Mapping[str, Any]) -> dict[str, Any]:
    """The review facts a lifecycle row carries, in the shape the reviewer loop reads.

    INBOX 40(3): the loop built its row with an empty ``result``, so a stale
    approval looked like a first review (``delivered_head: ""``). The backfill
    already stores ``delivered_head``/``verdict_head``/``review_verdict``
    (INBOX 37); this names them for the decision inputs and flags the approval
    that does not cover the head that was delivered.
    """
    delivered = heads.judged_head(row)
    reviewed = str(row.get("verdict_head") or "").strip()
    verdict = str(row.get("review_verdict") or "").strip()
    facts: dict[str, Any] = {
        "delivered_head": delivered,
        "reviewed_head": reviewed,
        "review_verdict": verdict,
        "review_model": str(row.get("review_model") or "").strip(),
        "review_child": str(row.get("review_child") or "").strip(),
        "review_child_status": str(row.get("review_child_status") or "").strip(),
    }
    facts = {key: value for key, value in facts.items() if value}
    if delivered and reviewed and verdict and not review_verdict.same_sha(reviewed, delivered):
        facts["stale_approval"] = True
    return facts


def child_review_facts(parent: Mapping[str, Any], child: Mapping[str, Any] | None) -> dict[str, Any]:
    """The facts the reviewer loop and the dashboard read, from the same child."""
    if not isinstance(child, Mapping):
        return {}
    result = child.get("result") if isinstance(child.get("result"), Mapping) else {}
    # a review the engine gate refused under enforce (recorded on the child by the bus reconcile) speaks no verdict, head
    # or model: every reader of these facts -- the lifecycle marker, the merge quorum, the strong-changes block -- then
    # reads it as a child that did not review (2026-11-14, lane B HIGH)
    refused = review_verdict.gate_drops_child(dict(child), parent=dict(parent))
    verdict = {} if refused else (review_verdict.cp_child_verdict(dict(result)) or {})
    credit = review_policy.paid_review.verified_credit(child)
    parent_result = parent.get("result") if isinstance(parent.get("result"), Mapping) else {}
    delivered = _delivered_head_of(parent, parent_result)
    facts: dict[str, Any] = {
        "review_child": str(child.get("id") or ""),
        "review_child_status": str(child.get("status") or ""),
        "delivered_head": delivered or None,
        "verdict_head": None
        if refused
        # under enforce the SIGNED head wins over the worker's unsigned claim (gate_signed_head)
        else (
            (credit[1] if credit else "")
            or review_verdict.gate_signed_head(dict(result), rows=(dict(child), dict(parent)))
            or review_verdict.reviewed_head_of_artifact_child(dict(result))
            or str(verdict.get("head") or verdict.get("head_sha") or "").strip()
            or None
        ),
        "review_verdict": review_queue.verdict_word(verdict.get("verdict")) or None,
        "structured_approve": (
            review_queue.verdict_word(verdict.get("verdict")) in MERGE_APPROVE_WORDS
            and verdict.get("raw_verdict") != "comment"
            and not str(result.get("failure") or "").strip()
            and review_verdict.review_failure(result) is None
        ),
    }
    reviewer = result.get("reviewer") if isinstance(result.get("reviewer"), Mapping) else {}
    legacy = result.get("verdict") if isinstance(result.get("verdict"), Mapping) else {}
    # the model the signed envelope names wins over the worker's unsigned claim (the gate verified it under enforce)
    model = (
        ""
        if refused
        else (credit[0].model if credit else "")
        or review_verdict.gate_signed_model(dict(result), rows=(dict(child), dict(parent)))
        or review_verdict.named_model(
            (reviewer or {}).get("model") or (legacy or {}).get("model") or result.get("review_model")
        )
    )
    facts["review_model"] = model or None
    return {key: value for key, value in facts.items() if value is not None}


def _finished_review(child: Mapping[str, Any], parent: Mapping[str, Any] | None = None) -> bool:
    """A review child whose verdict counts: ``done`` (2026-11-14), and not one that records a failure kind.

    Any other status (queued, claimed, cancelled, failed...) is no review, and a ``done`` child whose result carries a
    ``failure`` (``reviewer_unavailable``...) did not review: its words never reach a quorum or a block.
    """
    if not isinstance(child, Mapping) or str(child.get("status") or "") != "done":
        return False
    result = child.get("result")
    if review_verdict.gate_drops_child(dict(child), parent=dict(parent) if isinstance(parent, Mapping) else None):
        return False  # refused by the engine gate under enforce, or never screened after the cutover: no review
    return not (isinstance(result, Mapping) and str(result.get("failure") or "").strip())


def _comment_reading_unfinished(child: Mapping[str, Any], parent: Mapping[str, Any]) -> bool:
    """A ``comment`` the control plane resolves (HIVE_CP_COMMENT_AS_APPROVE) on a child that is not a finished review.

    A real approve keeps counting from a cancelled child the parent recorded (``report_consumed``: the report was
    taken, the verdict stands). A comment READ AS an approve is the control plane's own reading, so it needs a ``done``
    child with no recorded ``failure``, or a queue-churn cancel could mint an approve nobody gave.
    """
    result = child.get("result") if isinstance(child, Mapping) else None
    if not isinstance(result, Mapping) or _finished_review(child, parent):
        return False
    verdict = review_verdict.cp_child_verdict(dict(result)) or {}
    return verdict.get("raw_verdict") == "comment"


def approve_models_at_head(parent: Mapping[str, Any], children: Iterable[Mapping[str, Any]], *, head: str) -> list[str]:
    """The models of every review child that approved ``head`` exactly (2026-11-11 12:12Z).

    The merge gate's quorum needs the LIST, not the newest child's single model: a
    CRITICAL row (``reviews`` 2) can only meet its tier through two distinct non-author
    families at the floor. Approves of any other head and refusals are not counted, a
    model twice is one entry, and nothing is proven at a head no one named.

    2026-11-12: an approve its own reviewer withdrew does not count -- when the same model's
    NEWEST verdict at ``head`` (by the child's end time, then listing order) is a request for
    changes, that model is not listed (live: deepseek-flash and Muse approved a CRITICAL
    head, then both asked for changes on it). A comment withdraws nothing, and another
    reviewer's objection is the reviewer loop's quorum, not this list.
    """
    wanted = str(head or "").strip()
    if not wanted:
        return []
    out: list[str] = []
    newest: dict[str, tuple[float, int, bool]] = {}
    for index, child in enumerate(children or ()):
        if _comment_reading_unfinished(child, parent):
            continue
        facts = child_review_facts(parent, child)
        word = str(facts.get("review_verdict") or "")
        approve = word in MERGE_APPROVE_WORDS
        if not approve and word not in MERGE_REJECT_WORDS:
            continue
        verdict_head = str(facts.get("verdict_head") or "")
        # an approve that names no head proves nothing about this one (review 2026-11-11)
        if not _review_head_matches(child, verdict_head, wanted):
            continue
        model = str(facts.get("review_model") or "")
        if not model:
            continue
        if approve and model not in out:
            out.append(model)
        at = _review_child_time(child)
        seen = newest.get(model)
        if seen is None or (at, index) >= seen[:2]:
            newest[model] = (at, index, approve)
    return [model for model in out if newest[model][2]]


#: The words that block a head: an explicit objection. A subset of both word sets that already exist: the loop's own
#: ``reviewer.CHANGES_WORDS`` (what ``quorum`` reads as a block) and ``MERGE_REJECT_WORDS`` (what withdraws an approve in
#: ``approve_models_at_head``). ``blocked``/``fail``/``failed`` are left out on purpose: a review that could not answer
#: is no verdict. ``deny``/``denied`` are left out because ``quorum`` does not read them as a block, so listing them
#: here would block a head the quorum would still pass. A test pins the relation so the sets cannot drift.
_BLOCKING_CHANGES_WORDS = frozenset({"request_changes", "changes_requested", "reject", "rejected"})

RULE_REVIEW_CAP_NO_QUORUM = "review_cap_no_quorum"
RULE_REVIEW_CAP_EXHAUSTED = "review_cap_exhausted"


def reject_models_at_head(
    parent: Mapping[str, Any],
    children: Iterable[Mapping[str, Any]],
    *,
    head: str,
    exclude_families: Iterable[str] = (),
) -> list[str]:
    """The models whose NEWEST exact-head verdict is a request for changes (RV-HV-001, 2026-11-15).

    The mirror of :func:`approve_models_at_head`: the same per-child facts, the same newest-verdict-per-model rule
    (a model that later approved the same head withdrew its request), the same exact-head proof. The families in
    ``exclude_families`` (the row's author family) never count: an author's own objection is not a review. Live
    2026-11-15: rows with 11-14 request_changes children stayed ``awaiting_review`` because the lifecycle follows
    the ONE child that speaks for the row, so the loop never saw the objections and asked again until the bus cap.
    """
    wanted = str(head or "").strip()
    if not wanted:
        return []
    excluded = {str(f or "") for f in exclude_families}
    order: list[str] = []
    newest: dict[str, tuple[float, int, bool]] = {}
    for index, child in enumerate(children or ()):
        if _comment_reading_unfinished(child, parent):
            continue
        facts = child_review_facts(parent, child)
        word = str(facts.get("review_verdict") or "")
        blocking = word in _BLOCKING_CHANGES_WORDS
        if not blocking and word not in MERGE_APPROVE_WORDS:
            continue
        verdict_head = str(facts.get("verdict_head") or "")
        if not _review_head_matches(child, verdict_head, wanted):
            continue
        model = str(facts.get("review_model") or "")
        if not model or review_queue.family_of(model) in excluded:
            continue
        if model not in order:
            order.append(model)
        at = _review_child_time(child)
        seen = newest.get(model)
        if seen is None or (at, index) >= seen[:2]:
            newest[model] = (at, index, blocking)
    return [model for model in order if newest[model][2]]


def review_cap_no_quorum(
    parent: Mapping[str, Any], children: Iterable[Mapping[str, Any]], head: str
) -> dict[str, Any] | None:
    """Typed evidence when ``head`` has used half the bus's per-head review cap without a quorum, else ``None``.

    The bus stops asking at ``MAX_REVIEWS_PER_HEAD`` (409 ``review_exists``, for ever): live 2026-11-15, 20 rows sat
    there with 12-31 finished reviews, and the loop kept submitting refused asks. Past half the cap one more review
    of the same head earns nothing the earlier ones did not, so the loop stops asking and records WHY: the head,
    the children counted at it by verdict word and the cap. It asks no person (a review never waits on one,
    operator 2026-11-08); the row is visible as a decision, not a silent refusal.
    """
    dispatch = importlib.import_module("hive.bus.domain.review_dispatch")
    reviews = [c for c in children or () if str(c.get("kind") or "").startswith("review:")]
    recorded = _result_dict(parent.get("result")).get("review_cap")
    if isinstance(recorded, Mapping) and recorded.get("cap") in {"row", "head", "dead"}:
        recorded_head = str(recorded.get("head") or "")
        cap = str(recorded["cap"])
        still_capped = (
            len(dispatch.dead_reviews_for_head(reviews, head)) >= dispatch.MAX_DEAD_REVIEW_RETRIES
            if cap == "dead"
            else dispatch.review_cap_reached(reviews, head) == cap
        )
        if head and recorded_head and review_verdict.same_sha(recorded_head, head) and still_capped:
            return dict(recorded)
    at_head = dispatch.reviews_for_head(reviews, str(head or ""))
    bound = max(1, int(dispatch.MAX_REVIEWS_PER_HEAD) // 2)
    if len(at_head) < bound:
        return None
    by_verdict: dict[str, int] = {}
    for child in at_head:
        word = str(child_review_facts(parent, child).get("review_verdict") or "none")
        by_verdict[word] = by_verdict.get(word, 0) + 1
    return {
        "head": str(head or ""),
        "reviews_at_head": len(at_head),
        "bound": bound,
        "bus_cap_per_head": int(dispatch.MAX_REVIEWS_PER_HEAD),
        "verdicts": dict(sorted(by_verdict.items())),
        "reason": (
            f"{len(at_head)} reviews of this head without a quorum (bound {bound} of the bus cap "
            f"{int(dispatch.MAX_REVIEWS_PER_HEAD)}): no further review is asked for it"
        ),
    }


STRONG_CHANGES_ENV = "HIVE_CP_STRONG_CHANGES_BLOCK"


def strong_changes_block_enabled(env: Mapping[str, str] | None = None) -> bool:
    """Off unless ``HIVE_CP_STRONG_CHANGES_BLOCK`` is on: the rule changes which rows read approved (2026-11-14)."""
    value = str((env if env is not None else os.environ).get(STRONG_CHANGES_ENV, "off")).strip().lower()
    return value in ("1", "on", "true", "yes")


def strong_changes_objector(
    parent: Mapping[str, Any],
    speaking: Mapping[str, Any] | None,
    children: Iterable[Mapping[str, Any]],
    *,
    head: str,
    env: Mapping[str, str] | None = None,
) -> Mapping[str, Any] | None:
    """The review child whose request for changes withdraws the speaking child's approve of ``head``, else ``None``.

    The lifecycle reads the ONE child that speaks for the row. A weak approve (the local weak-strength reviewer, 0.64) as
    that child hid fifteen request_changes at the same head from deepseek, Gemini and Claude (live 01a1c542-ea55):
    the row read approved while the merge gate refused it ``needs_strong_review`` and the reviewer asked again. With
    the switch on, the approve is withdrawn when another model whose strength is known and AT LEAST the approver's
    (not a fixed 0.80: an approver with no score has floor 0, so any scored reviewer's request blocks it) has, as its
    NEWEST done verdict at exactly ``head``, asked for changes. The approver's own later words, other heads,
    unfinished or failed children and unscored models never count. With several objectors the strongest is returned
    (newest on a tie): its verdict, head and model are the facts the row then carries.
    """
    if not strong_changes_block_enabled(env) or not isinstance(speaking, Mapping) or not str(head or "").strip():
        return None
    spoken = child_review_facts(parent, speaking)
    if str(spoken.get("review_verdict") or "") not in MERGE_APPROVE_WORDS:
        return None
    approver = str(spoken.get("review_model") or "")
    floor = review_policy.strength(approver) if approver else None
    floor = 0.0 if floor is None else floor
    newest: dict[str, tuple[float, int, str, Mapping[str, Any]]] = {}
    for index, child in enumerate(children or ()):
        if not _finished_review(child, parent):
            continue
        facts = child_review_facts(parent, child)
        word = str(facts.get("review_verdict") or "")
        model = str(facts.get("review_model") or "")
        verdict_head = str(facts.get("verdict_head") or "")
        if not model or not _review_head_matches(child, verdict_head, head):
            continue
        if word not in MERGE_APPROVE_WORDS and word not in MERGE_REJECT_WORDS:
            continue
        at = _review_child_time(child)
        seen = newest.get(model)
        if seen is None or (at, index) >= seen[:2]:
            newest[model] = (at, index, word, child)
    best: tuple[float, float, int, Mapping[str, Any]] | None = None
    for model, (at, index, word, child) in newest.items():
        if model == approver or word not in MERGE_REJECT_WORDS:
            continue
        strength = review_policy.strength(model)
        if strength is None or strength < floor:
            continue
        key = (strength, at, index)
        if best is None or key > best[:3]:
            best = (strength, at, index, child)
    return best[3] if best else None


def strong_changes_block(
    parent: Mapping[str, Any],
    speaking: Mapping[str, Any] | None,
    children: Iterable[Mapping[str, Any]],
    *,
    head: str,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Whether the speaking child's approve of ``head`` is withdrawn (see :func:`strong_changes_objector`)."""
    return strong_changes_objector(parent, speaking, children, head=head, env=env) is not None


def _review_child_time(child: Mapping[str, Any]) -> float:
    """When a review child answered: its end, else its last update, else its start (0 when none is known)."""
    for key in ("ended_at", "last_update_at", "started_at"):
        try:
            value = float(child.get(key) or 0)
        except (TypeError, ValueError):
            continue
        if value > 0:
            return value
    return 0.0


# ---------------------------------------------------------------------------
# The store: schema, backfill, loop state.
# ---------------------------------------------------------------------------


def _statements(ddl: str) -> list[str]:
    return [s.strip() for s in ddl.split(";") if s.strip()]


async def _fetchall(cursor) -> list[Any]:
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return list(rows or [])


#: the spec's "lifecycle rows plus ``owner``/``waiting_for``" needs one column
#: the shipped DDL does not have yet: the bus facts a decide run reads
#: (``triage_class``, ``review_rounds`` and the rest) kept as JSON. Additive and
#: nullable, so the module's own DDL and every reader of it keep working.
FACTS_DDL = (
    "ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT",
    # the repo the bus row named: lifecycle has no repo column and the bus is
    # read over HTTP only, so the first sighting records it here.
    "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)",
    # when the row's delivered head was first seen as an ancestor of its lane
    # target (2026-11-06): "merged 24 h" counts these, not only the rows the old
    # merge path stamped "merged". Additive and nullable.
    "ALTER TABLE lifecycle ADD COLUMN merged_at REAL",
)


async def ensure_schema(conn) -> None:
    """Create the additive control-plane tables (CREATE IF NOT EXISTS)."""
    for ddl in (LIFECYCLE_DDL, LANES_DDL, importlib.import_module("hive.cp.merge_train").DDL, verify_ledger.DDL):
        for statement in _statements(ddl):
            await conn.execute(statement)
    columns = {str(row[1]) for row in await _fetchall(await conn.execute("PRAGMA table_info(lifecycle)"))}
    if "inputs_json" not in columns:
        await conn.execute(FACTS_DDL[0])
    if "merged_at" not in columns:
        await conn.execute(FACTS_DDL[2])
    await conn.execute(FACTS_DDL[1])
    # the state-transition log the merge-ready drain reads (2026-11-11): the
    # triggers are one statement each and never go through the ``;`` split
    for statement in _statements(TRANSITIONS_DDL):
        await conn.execute(statement)
    for trigger in TRANSITION_TRIGGERS:
        await conn.execute(trigger)
    # merge_lanes columns added after the table shipped (merge_policy, merge_cap_per_hour; 2026-11-07)
    await ensure_columns_async(conn)
    # verify_ledger columns added after the table shipped (the measured counts; 2026-11-11)
    await verify_ledger.ensure_columns(conn)
    # the dedup window reads (loop, created_at); the decisions table's own index is (job_id, created_at), the
    # wrong column. The retention delete reads created_at alone: idx_decisions_created (lifecycle.DDL) serves
    # it, without which every prune batch was a full table scan under the write lock (2026-11-11).
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_decisions_loop_created ON decisions(loop, created_at)")


def _owner_waits(state: str) -> tuple[str, str]:
    """(owner loop, what the row waits for) for a lifecycle state; blank when unknown."""
    try:
        engine = _disposition()
    except (ImportError, AttributeError):  # pragma: no cover - the engine ships in-tree
        return "", ""
    try:
        owner, _timeout = engine.OWNERSHIP[engine.State(state)]
    except (KeyError, ValueError):
        return "", ""
    return owner.value, WAITING_FOR.get(engine.State(state), "")


def _deadlines(state: str, entered_at: float) -> tuple[float | None, float | None]:
    """(deadline_at, escalate_at) from the state's timeout in OWNERSHIP."""
    try:
        engine = _disposition()
        _owner, timeout = engine.OWNERSHIP[engine.State(state)]
    except (ImportError, AttributeError, KeyError, ValueError):  # pragma: no cover
        return None, None
    if timeout is None:
        return entered_at, None
    deadline = entered_at + float(timeout) * 60.0
    # the disposition engine escalates at the deadline; disposition-owned states
    # (merged, closed, deployed) have no escalate time at all.
    escalate = None if _owner_waits(state)[0] == "disposition" else deadline
    return deadline, escalate


#: facts a decide function needs that the bus job row already holds.
#: ``backfill_lifecycle`` copies these into ``lifecycle.inputs_json`` on every
#: tick, so a decide run never has to read the bus's ``jobs`` table.
EXTRA_COLUMNS = (
    "triage_class",
    "review_rounds",
    "base_merged_into_target",
    "rebase_clean",
    "fix_rounds",
    "review_wait_min",
    "head_sha",
    "claimed_model",
    "head_branch",
    "base_branch",
    "status",
    "failure_reason",
    "kind",
    "lane_b_excluded",
    "author_elapsed_s",
    "author_changed_nothing",
    "delivered_remote_verified",
    "final_verdict",
    "output_tail",
    # the delivery time: the verify policy's per-branch debounce reads the newest one (2026-11-07)
    "ended_at",
    "max_retries",
    "retry_count",
)

#: The bus statuses a worker/daemon fault may be recorded on: the run is over
#: (``failed``) or the delivery is in review with nothing to review
#: (``needs-review``). A queued, placing or claimed row has no dead run to
#: classify, so no fault fact is written for it at all -- the live 2026-11-05
#: soak requeued a QUEUED row (01a1a974-29a1) whose only sin was an earlier
#: attempt's text (operator rule: "a row that is queued or claimed is never
#: requeued").
DAEMON_FAULT_STATUSES = frozenset({"failed", "failed_completion", "needs-review"})


def _result_dict(value: Any) -> dict:
    """A bus row's ``result`` as a dict (a JSON string column is parsed)."""
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _as_number(value: Any) -> float | None:
    """A recorded number, or None: ``True``/``"30"``/NaN are not numbers we trust."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if number == number else None


def pushed_fact(res: Mapping[str, Any]) -> bool | None:
    """Whether the run's commits reached the git host: True, False, or None (not recorded).

    An explicit ``pushed`` boolean wins. Without one, the doctor's own
    lost-work predicate (``doctor_closure.not_pushed``, ported 2026-11-11):
    ``remote_verified`` explicitly false (a bool, or the string ``"false"``)
    is not pushed. Anything else is unknown, and unknown is never proof.
    """
    pushed = res.get("pushed")
    if isinstance(pushed, bool):
        return pushed
    verified = res.get("remote_verified")
    if isinstance(verified, str):
        verified = {"true": True, "false": False}.get(verified.strip().lower())
    return False if verified is False else None


def delivered_run_facts(row: Mapping[str, Any]) -> dict[str, Any]:
    """The facts the two 2026-11-05 rules read, taken from the row's own result.

    * ``author_elapsed_s`` -- ``result.elapsed_s`` (None when unrecorded);
    * ``author_changed_nothing`` -- True only when BOTH ``commits`` and
      ``files_changed`` are recorded and both are empty (an absent list is not
      proof that nothing changed);
    * ``delivered_remote_verified`` -- the branch was pushed AND the remote SHA
      verified with commits on it;
    * ``remote_sha`` -- what the remote really holds (None unless the run
      recorded ``remote_verified``, the trust rule
      ``hive.review_verdict.child_verdict`` applies), so the head-vs-remote arm
      needs no injected facts reader (INBOX item 24's gap, 2026-11-11);
    * ``final_verdict`` -- ``loop_result.teardown.final_verdict``, normalised.
    * ``files_changed`` / ``complexity`` -- the tier inputs
      (``hive.review_policy.tier_of``), which live in ``result.*``.  The
      backfill copies only the row's TOP-LEVEL bus fields, so without these a
      decide run had no tier inputs and read STANDARD for every row: the
      heavy/critical floors never applied (nemotron review 2026-11-11).
    * ``author_model`` -- the author, resolved: ``claimed_model`` then the
      result's legacy fallbacks (``models.author`` / ``author_model`` /
      ``author``).  The backfill lands ``claimed_model`` but not the
      fallbacks, so without this the merge gate's family arm went blind on a
      legacy-author row (nemotron round 2, 2026-11-11).

    Read here, in one place, because a decide run never touches the bus row
    again (``lifecycle_rows`` reads the store).
    """
    res = _result_dict(row.get("result")) if isinstance(row, Mapping) else {}
    commits = res.get("commits")
    files = res.get("files_changed")
    changed_nothing: bool | None = None
    # BOTH lists must be recorded: ``commits: []`` with ``files_changed`` absent
    # is not "nothing changed", it is half the evidence (review 2026-11-05).
    if isinstance(commits, list) and isinstance(files, list):
        changed_nothing = not commits and not files
    loop = res.get("loop_result") if isinstance(res.get("loop_result"), dict) else {}
    teardown = loop.get("teardown") if isinstance(loop.get("teardown"), dict) else {}
    verdict = str(teardown.get("final_verdict") or "").strip().lower().replace("-", "_")
    # Every recorded failure string, so a failure the loop wrote down cannot be
    # hidden behind a noisy tail: the result's own error, the raw tail, and the
    # loop teardown's error/detail (its ``reason`` is a category, not a message).
    pieces = [res.get(key) for key in ("error", "tail")]
    pieces.extend(teardown.get(key) for key in ("error", "detail"))
    output = "\n".join(text for text in pieces if isinstance(text, str) and text.strip())
    # The attempt count the engine's ladders read: the bus counts RETRIES and the
    # first run is attempt 1 (2026-11-05: ``facts_for`` never supplied this, so
    # every ladder saw 0 and could not advance past its first rung).
    raw_retries = row.get("retry_count") if isinstance(row, Mapping) else None
    retries = _as_number(raw_retries)
    if retries is None and isinstance(raw_retries, str) and raw_retries.strip().isdigit():
        retries = float(raw_retries.strip())
    return {
        "author_attempts": int(retries) + 1 if retries is not None and retries >= 0 else 1,
        # Does the result carry commits? ``None`` when the row does not say: the
        # engine closes a row with evidence only on a recorded "nothing".
        "has_commits": bool(commits) if isinstance(commits, list) else None,
        "author_elapsed_s": _as_number(res.get("elapsed_s")),
        "author_changed_nothing": changed_nothing,
        "delivered_remote_verified": bool(res.get("remote_verified") is True and commits),
        # INBOX item 24's gap (2026-11-11): the remote's sha, only when the run
        # verified it. The lifecycle row now carries it, so verify_deploy's
        # head-vs-remote arm compares the delivered head with a real remote
        # without any injected facts reader.
        "remote_sha": (str(res.get("remote_sha") or "").strip() or None)
        if res.get("remote_verified") is True
        else None,
        # S7 (2026-11-07): the row recorded commits but the run did not push them.
        # Only an EXPLICIT false counts; an absent field is not proof.
        "pushed": pushed_fact(res),
        # The tier inputs (2026-11-11): result.* is where the run records them,
        # and tier_of reads the ROW, so the backfill must land them there.
        "files_changed": files if isinstance(files, list) else None,
        "complexity": str(res.get("complexity") or "").strip() or None,
        # The author the family arm reads: claimed_model then the result's
        # legacy fallbacks (nemotron round 2, 2026-11-11).
        "author_model": review_queue.legacy_author_model(dict(row), res) or None,
        "final_verdict": verdict or None,
        # what the cleanup-noise rule reads: the recorded output, not the
        # structured failure text (which never carries ``tail``).
        "output_tail": output or None,
        # the failure signature a previous release stamped on the result: the
        # per-signature retry guard reads it back from the tick's rows (row 29).
        "signature": res.get("signature") if isinstance(res.get("signature"), str) else None,
    }


def failure_text(row: Mapping[str, Any]) -> str:
    """The text a failed run left behind: its error, failure reason and teardown.

    Joined rather than picked, because the two daemon-fault markers live in
    different fields: the zoder cancel in ``result.error``, the empty review in
    ``result.loop_result.teardown``.
    """
    if isinstance(row, str):
        return row
    if not isinstance(row, Mapping):
        return ""
    result = row.get("result")
    if isinstance(result, str):
        return result.strip()
    if not isinstance(result, Mapping):
        return ""
    pieces: list[str] = []
    for key in ("error", "failure_reason", "detail", "message", "raw", "stderr", "last_decline_reason"):
        value = result.get(key)
        if isinstance(value, str) and value:
            pieces.append(value)
    loop_result = result.get("loop_result")
    if isinstance(loop_result, Mapping):
        teardown = loop_result.get("teardown")
        if isinstance(teardown, Mapping):
            pieces.extend(str(v) for v in teardown.values() if isinstance(v, str) and v)
        elif isinstance(teardown, str) and teardown:
            pieces.append(teardown)
        for key in ("error", "detail", "reason"):
            value = loop_result.get(key)
            if isinstance(value, str) and value:
                pieces.append(value)
    return "\n".join(pieces)


def claimed_host(row: Mapping[str, Any]) -> str:
    """The host that ran the row: ``claimed_host``, else the host part of ``claimed_by``."""
    host = str(row.get("claimed_host") or "").strip()
    if host:
        return host
    # only the claim urn ``urn:agent:<kind>:<host>:<session>`` names a host; a
    # guessed host would quarantine the wrong machine, so anything else is ""
    urn = str(row.get("claimed_by") or row.get("claimed_agent") or "")
    parts = urn.split(":")
    if len(parts) >= 5 and parts[0] == "urn" and parts[1] == "agent":
        return parts[3].strip().lower()
    return ""


_COST_RE = re.compile(r'"total_cost_usd"\s*:\s*([0-9]+(?:\.[0-9]+)?)')


def total_cost(row: Mapping[str, Any]) -> float | None:
    """The run's spend in dollars, or ``None`` when the row does not say.

    zoder prints ``"total_cost_usd": N`` inside the result text (``error``/``tail``),
    so that is read first (the last report wins); an explicit numeric
    ``result.total_cost`` is accepted too. A row with no cost anywhere is
    UNKNOWN, never 0.0: a worker/daemon fault needs proof that nothing was spent.
    """
    result = row.get("result")
    if not isinstance(result, Mapping):
        return None
    value = result.get("total_cost")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    found = None
    for key in ("error", "tail"):
        text = result.get(key)
        if isinstance(text, str):
            for match in _COST_RE.finditer(text):
                found = float(match.group(1))
    return found


def branch_root(head_branch: str | None) -> str:
    """``hv/x`` for ``hv/x`` and for every ``hv/x-r1`` / ``hv/x-r1-r1`` sibling.

    The rework chains this rule exists for append ``-rN`` to the *same* branch,
    so the root is the branch with its trailing rework suffixes removed.
    """
    branch = str(head_branch or "").strip()
    while True:
        _head, sep, tail = branch.rpartition("-")
        if not sep or len(tail) < 2 or tail[0] != "r" or not tail[1:].isdigit():
            return branch
        branch = _head


TERMINAL_STATES = frozenset({"merged", "deployed", "closed"})


def newer_sibling(rows: Sequence[Mapping[str, Any]], row: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """A *newer* row on the same branch root that is terminal, else ``None``.

    Only a terminal sibling is evidence that this row's work is superseded: a
    sibling still being authored says nothing about this one.
    """
    root = branch_root(row.get("head_branch"))
    if not root:
        return None
    job_id = str(row.get("job_id") or row.get("id") or "")
    for other in rows:
        if not isinstance(other, Mapping):
            continue
        if str(other.get("job_id") or other.get("id") or "") in ("", job_id):
            continue
        if branch_root(other.get("head_branch")) != root:
            continue
        if str(other.get("state") or "") not in TERMINAL_STATES:
            continue
        if not newer_than(row, other):
            continue
        return other
    return None


def newer_than(row: Mapping[str, Any], other: Mapping[str, Any]) -> bool:
    """Whether ``other`` entered its state after ``row`` (id breaks ties)."""
    try:
        a = float(row.get("entered_at") or 0.0)
        b = float(other.get("entered_at") or 0.0)
    except (TypeError, ValueError):
        a, b = 0.0, 0.0
    if b != a:
        return b > a
    return str(other.get("job_id") or other.get("id") or "") > str(row.get("job_id") or row.get("id") or "")


def daemon_fault_hosts(rows: Sequence[Mapping[str, Any]], *, now: float, window_s: float) -> dict[str, set[str]]:
    """host -> the job ids that hit a worker/daemon fault on it inside the window.

    Counted per *row*, not per fault token, so one row that says the same
    thing twice is one fault.
    """
    engine = _disposition()
    out: dict[str, set[str]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or not row.get("failure_text"):
            continue
        try:
            age = now - float(row.get("seen_at") or now)
        except (TypeError, ValueError):
            age = 0.0
        if age > window_s:
            continue
        host = str(row.get("claimed_host") or "")
        if not host:
            continue
        if engine.daemon_fault_evidence(row["failure_text"], total_cost=row.get("total_cost")) is None:
            continue
        out.setdefault(host, set()).add(str(row.get("job_id") or ""))
    return out


def _delivered_rule_applies(row: Mapping[str, Any]) -> bool:
    """The status/state gate the delivered-run and unproductive rules share.

    ``decide()`` refuses to act on a row whose run is over for another reason
    (cancelled, done, deployed), so the runner must refuse to LABEL it too: a
    stored triage class the engine would never act on is a lie on the row (and
    it owns the row through ``OWN_RULE_TRIAGE``). Review 2026-11-05.
    """
    if str(row.get("state") or "").strip() in {"merged", "deployed"}:
        return False
    status = str(row.get("status") or "").strip()
    engine = _disposition()
    return status in engine.DELIVERED_RULE_STATUSES


def triage_class(row: Mapping[str, Any]) -> str | None:
    """The row's triage class, adding the two rules' own classes.

    A failed row whose run never reached the author is a worker fault whatever
    the older doctor wrote in its triage field. A row proven superseded is
    closed with evidence before any of its other classes are consulted.

    The worker-fault class is only ever honoured on a row whose bus status is
    a DEAD run (:data:`DAEMON_FAULT_STATUSES`): a queued, placing or claimed
    row that carries the fact from an earlier attempt is not requeued for it.
    A row that records no status keeps the fact (older rows, and the store's
    own readers, never gained one).
    """
    engine = _disposition()
    merged = _flag_or_none(row.get("head_merged_into_target"))
    if merged is True:  # a newer sibling row alone is never proof (see disposition.superseded_evidence)
        return engine.Triage.SUPERSEDED_BY_MERGED.value
    if _flag_or_none(row.get("content_landed")) is True:  # row 14: the target carries the content under other shas
        return engine.Triage.SUPERSEDED_BY_MERGED.value
    if (
        row.get("repo_class") in engine.SUPERSEDE_BY_NEWER_CLASSES
        and row.get("newer_row_landed") is True
        and row.get("superseded_by_landed_job")
        and row.get("superseded_by_sha")
    ):  # kernel/image series (2026-11-07): a newer row of the series is proven landed
        return engine.Triage.SUPERSEDED_BY_MERGED.value
    status = row.get("status")
    if row.get("daemon_fault") and (
        not isinstance(status, str) or status.strip() == "" or status.strip() in DAEMON_FAULT_STATUSES
    ):
        return engine.Triage.WORKER_DAEMON_FAULT.value
    # 2026-11-05: the two classes that are NOT the author's failure and are not
    # a daemon fault either -- a delivered run carrying only zoder's cleanup
    # chatter, and a run that burned half an hour and changed nothing.
    if _delivered_rule_applies(row):
        if engine.is_cleanup_noise_delivery(
            delivered_remote_verified=row.get("delivered_remote_verified"),
            final_verdict=row.get("final_verdict"),
            output_text=row.get("output_tail"),
        ):
            return engine.Triage.DELIVERED_WITH_CLEANUP_NOISE.value
        if engine.is_route_unproductive(
            author_changed_nothing=row.get("author_changed_nothing"),
            author_elapsed_s=row.get("author_elapsed_s"),
        ):
            return engine.Triage.ROUTE_UNPRODUCTIVE.value
    return row.get("triage_class")


#: bus statuses of a delivering row the doctor may close as merged (2026-11-06)
BRANCH_MERGE_STATUSES = ("needs-review", "failed")
#: production supplies the merged-branch fact from the merge port when this is "1" (tests leave it unset)
SUPERSEDED_FROM_PORT_ENV = "HIVE_CP_SUPERSEDED_FROM_PORT"


def branch_merge_candidates(
    rows: Sequence[Mapping[str, Any]], *, any_status_repos: Iterable[str] = ()
) -> list[tuple[str, str, str]]:
    """(repo, head_branch, target_branch) of the delivering rows whose merged state is worth checking.

    Rows of ``any_status_repos`` (the kernel/image lanes, 2026-11-07) are checked at any status: a landed
    newer row of a series is what supersedes the older open ones, and a landed row is no longer delivering.
    """
    every = set(any_status_repos)
    out: list[tuple[str, str, str]] = []
    for row in rows:
        if str(row.get("status") or "") not in BRANCH_MERGE_STATUSES and str(row.get("repo") or "") not in every:
            continue
        if str(row.get("kind") or "").startswith(UNMERGED_KINDS_SKIP):
            continue
        key = (str(row.get("repo") or ""), str(row.get("head_branch") or ""), str(row.get("target_branch") or ""))
        if all(key) and key not in out:
            out.append(key)
    return out


async def with_superseded(
    rows: Sequence[Mapping[str, Any]],
    *,
    ancestor_check: Callable[[str, str], bool] | None = None,
    branch_merged: Mapping[tuple[str, str, str], bool] | None = None,
    lanes: Mapping[str, Any] | None = None,
    content_landed: Mapping[tuple[str, str, str], bool] | None = None,
) -> list[dict[str, Any]]:
    """The lifecycle rows plus the superseded-work facts (2026-11-04).

    ``content_landed`` (row 14, 2026-11-11) is the merge port's content proof per (repo, branch, target):
    an UNMERGED branch whose head's content the target already carries (:func:`content_landed_facts`).
    Only a key proven ``True`` sets the row's ``content_landed`` fact, and never on a head already proven
    merged (that row keeps its own close).

    ``ancestor_check`` answers "is this sha an ancestor of that target?", the
    only fact in this file that needs a repository; tests inject a lambda and
    the default (``None``) leaves the fact unknown. Everything else comes from
    the rows the tick already read.

    With ``lanes`` (2026-11-07) each row also carries its lane's ``repo_class``,
    and an open row of a kernel/image lane carries the newest LANDED row of its
    series (:func:`newer_landed_sibling`), the fact that supersedes it.
    """
    out: list[dict[str, Any]] = []
    for row in rows:
        row = dict(row)
        newer = newer_sibling(rows, row)
        if newer is not None:
            row["newer_row_state"] = str(newer.get("state"))
            row["superseded_by_job"] = str(newer.get("job_id") or newer.get("id") or "")
        head = str(row.get("head_sha") or "")
        target = str(row.get("target_branch") or "")
        if ancestor_check is not None and head and target:
            try:
                row["head_merged_into_target"] = bool(ancestor_check(head, target))
            except Exception as exc:  # noqa: BLE001 - unreadable ancestry is unknown
                LOGGER.warning("ancestor_check(%s, %s) failed: %s; ancestry unknown", head, target, exc)
                row["head_merged_into_target"] = None
        elif branch_merged:
            # the merge port's verdict for the row's whole branch: a branch whose tip is an ancestor of the
            # target carries every head it delivered; an absent key is unknown and never closes anything
            key = (str(row.get("repo") or ""), str(row.get("head_branch") or ""), target)
            if key in branch_merged:
                row["head_merged_into_target"] = bool(branch_merged[key])
        if content_landed and row.get("head_merged_into_target") is not True:
            key = (str(row.get("repo") or ""), str(row.get("head_branch") or ""), target)
            if content_landed.get(key) is True:
                row["content_landed"] = True
        if lanes:
            lane = lanes.get(str(row.get("repo") or ""))
            if lane is not None:
                row["repo_class"] = lane.repo_class
        out.append(row)
    classes = _disposition().SUPERSEDE_BY_NEWER_CLASSES if lanes else frozenset()
    for row in out:
        series = row.get("repo_class") in classes
        # Row 23 (2026-11-11), the doctor's lost-work supersede: a row whose commits never reached the
        # git host is superseded by a NEWER row of its series that DELIVERED and landed, whatever the
        # lane; nothing the fleet holds is lost by closing it. A pushed head of a normal lane keeps the
        # 2026-11-04 rule (a newer sibling alone is never proof).
        lost = row.get("pushed") is False and row.get("has_commits") is True
        if not (series or lost) or str(row.get("state") or "") in TERMINAL_STATES:
            continue
        if row.get("head_merged_into_target") is True:
            continue  # its own proof closes it (the 2026-11-04 rule)
        if lost:
            # the lost-work close needs a sibling that DELIVERED, whatever the lane (review 2026-11-11:
            # a series row is not exempt); ``lost_work_landed`` is the fact that close reads
            delivered = newer_landed_sibling(out, row, delivered_only=True)
            if delivered is not None:
                row["lost_work_landed"] = True
                _mark_landed(row, delivered)
                continue
        if series:
            landed = newer_landed_sibling(out, row)
            if landed is not None:
                _mark_landed(row, landed)
    return out


def _mark_landed(row: dict[str, Any], landed: Mapping[str, Any]) -> None:
    row["newer_row_landed"] = True
    row["superseded_by_landed_job"] = str(landed.get("job_id") or landed.get("id") or "")
    row["superseded_by_sha"] = str(landed.get("head_sha") or "")


def newer_landed_sibling(
    rows: Sequence[Mapping[str, Any]], row: Mapping[str, Any], *, delivered_only: bool = False
) -> Mapping[str, Any] | None:
    """The newest row of ``row``'s series that is PROVEN merged into the same target, else ``None``.

    Same series = same repo, same :func:`branch_root` and same target branch; the landed row must be newer
    (:func:`newer_than`), carry a different head sha, and have ``head_merged_into_target`` proven True (unknown
    never supersedes anything). ``delivered_only`` (the lost-work supersede, row 23) also requires the landed
    row to have DELIVERED commits: an empty rerun's head is its base and is trivially "merged" (the doctor's
    ``merged_sibling`` guard).
    """
    root = branch_root(row.get("head_branch"))
    repo = str(row.get("repo") or "")
    target = str(row.get("target_branch") or "")
    head = str(row.get("head_sha") or "")
    job_id = str(row.get("job_id") or row.get("id") or "")
    if not (root and repo and target):
        return None
    best: Mapping[str, Any] | None = None
    for other in rows:
        if not isinstance(other, Mapping) or other.get("head_merged_into_target") is not True:
            continue
        if delivered_only and other.get("has_commits") is not True:
            continue
        other_id = str(other.get("job_id") or other.get("id") or "")
        other_sha = str(other.get("head_sha") or "")
        if other_id in ("", job_id) or not other_sha or other_sha == head:
            continue
        if str(other.get("repo") or "") != repo or str(other.get("target_branch") or "") != target:
            continue
        if branch_root(other.get("head_branch")) != root or not newer_than(row, other):
            continue
        if best is None or newer_than(best, other):
            best = other
    return best


def _merged_flag(row: Mapping[str, Any]) -> Any:
    """``base_merged_into_target`` from the row, else from its review marker."""
    if row.get("base_merged_into_target") is not None:
        return bool(row["base_merged_into_target"])
    return None


def _row_numbers(row: Mapping[str, Any]) -> dict[str, Any]:
    """The integer facts a decide run reads, defaulted rather than guessed.

    ``review_rounds`` 0 and ``fix_rounds`` 0 mean "no round yet": the review
    loop's own default. A row that carries neither is a first-round review.
    """
    return {
        "review_rounds": int(row.get("review_rounds") or 0),
        "fix_rounds": int(row.get("fix_rounds") or 0),
        "review_wait_min": row.get("review_wait_min"),
    }


def verification_facts(row: Mapping[str, Any], child: Mapping[str, Any] | None) -> dict[str, Any]:
    """The facts a verification child records: the verified head and the counts.

    The child is the read-only build the verifier submitted (`[verify]` in its
    description, a `build:` kind, parented to the row). A finished child names
    the head it verified and both pass/fail counts; a running one is "open".
    Anything else is no fact at all, never a guess.
    """
    if not isinstance(child, Mapping):
        return {}
    status = str(child.get("status") or "")
    result = _result_dict(child.get("result"))
    if status == "done":
        from hive.core import verify_pins

        if verify_pins.refusal(str(child.get("description") or ""), result):
            status = "failed"
    facts: dict[str, Any] = {"verification_child": str(child.get("id") or "")}
    if status != "done":
        facts["verification_open"] = status in {"queued", "offered", "claimed", "running"}
        facts["verification_failed"] = not facts["verification_open"]
        facts["verification_finished_at"] = _as_number(
            child.get("ended_at") or child.get("finished_at") or child.get("updated_at") or child.get("started_at")
        )
        return facts
    head = str(result.get("head_sha") or result.get("remote_sha") or "").strip()
    if head:
        facts["verified_head"] = head
        # the target tip it was measured against: half of the verify-once key (hive.cp.verify_ledger)
        base = str(result.get("base_sha") or "").strip()
        if base:
            facts["verified_base"] = base
    for key in ("tests_base", "tests_head"):
        if result.get(key) is not None:
            facts[key] = result.get(key)
    facts["verification_open"] = False
    return {key: value for key, value in facts.items() if value is not None}


def _verification_children(rows: Iterable[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """``parent_job_id -> the verification child`` from one listing (newest wins)."""
    out: dict[str, Mapping[str, Any]] = {}
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        kind = str(row.get("kind") or "")
        parent = str(row.get("parent_job_id") or "")
        if not parent or not kind.startswith(("build:", "verify:build:")):
            continue
        if "[verify]" not in str(row.get("description") or ""):
            continue
        current = out.get(parent)
        if current is None or float(row.get("started_at") or 0.0) >= float(current.get("started_at") or 0.0):
            out[parent] = row
    return out


#: The bus statuses that mean "the job exists and has not finished": a child
#: in one of these is work in flight, not a verdict (2026-11-06).
OPEN_CHILD_STATUSES = frozenset({"queued", "offered", "claimed", "running"})


def _is_review_kind(kind: str, description: Any = None) -> bool:
    """A review child: ``review:``, or a ``build:`` row carrying the ``[review]`` marker."""
    if kind.startswith("review:"):
        return True
    return kind.startswith("build:") and "[review]" in str(description or "")


def _is_verify_kind(kind: str, description: Any) -> bool:
    """A verification child: ``verify:``, or a ``build:`` row carrying ``[verify]``."""
    if kind.startswith("verify:"):
        return True
    return kind.startswith("build:") and "[verify]" in str(description or "")


def open_children(rows: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, list[Mapping[str, Any]]]]:
    """``parent_job_id -> {"review": [...], "verify": [...]}`` of the children still RUNNING.

    The 2026-11-06 defect the dashboard showed: the parent bus row is ``done``
    the moment the worker finishes, so a claimed ``review:build:zeroclaw`` or
    ``verify:build:zeroclaw`` child is invisible to anything that reads only the
    parent. The listing carries the children (they are bus rows with a
    ``parent_job_id``), so one pass collects the open ones per parent and kind.

    Only :data:`OPEN_CHILD_STATUSES` count: a finished child's verdict arrives
    through ``review_children`` / ``verification_facts``, and a failed child is
    a retry the verifier decides, never "in flight".
    """
    out: dict[str, dict[str, list[Mapping[str, Any]]]] = {}
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        parent = str(row.get("parent_job_id") or "")
        if not parent or str(row.get("status") or "") not in OPEN_CHILD_STATUSES:
            continue
        kind = str(row.get("kind") or "")
        if _is_review_kind(kind, row.get("description")):
            bucket = "review"
        elif _is_verify_kind(kind, row.get("description")):
            bucket = "verify"
        else:
            bucket = ""
        if not bucket:
            continue
        out.setdefault(parent, {"review": [], "verify": []})[bucket].append(row)
    return out


def _in_flight_facts(open_by_parent: Mapping[str, list[Mapping[str, Any]]] | None) -> dict[str, Any]:
    """The child ids (and newest status) a lifecycle row carries for its open children."""
    if not open_by_parent:
        return {}
    facts: dict[str, Any] = {}
    for bucket, prefix in (("review", "review"), ("verify", "verification")):
        children = open_by_parent.get(bucket) or []
        if not children:
            continue
        newest = max(children, key=lambda c: float(c.get("started_at") or c.get("created_at") or 0.0))
        ids = sorted(str(c.get("id") or c.get("job_id") or "") for c in children)
        facts[f"{prefix}_child"] = ids[-1]
        facts[f"{prefix}_child_status"] = str(newest.get("status") or "")
        facts[f"{prefix}_in_flight"] = True
        if len(ids) > 1:
            facts[f"{prefix}_child_ids"] = [job for job in ids if job]
    return facts


def verification_history(
    row: Mapping[str, Any],
    rows: Iterable[Mapping[str, Any]],
    previous: Mapping[str, Any] | None = None,
    *,
    head: str | None = None,
) -> dict[str, Any]:
    """Count attempts for this delivered head, never reopen terminal children.

    ``head`` is the head the backfill judges the row at (:func:`hive.cp.heads.judged_head` of its facts: the
    branch tip when the branch moved). Without it the head in the row's own result is used, which is what made
    a finished verification of the tip never count (2026-11-07).
    """
    from hive.cp.live_verifier import _same

    job_id = str(row.get("id") or row.get("job_id") or "")
    head = (
        str(head or "").strip()
        or _delivered_head_of(row, _result_dict(row.get("result")))
        or str(row.get("head_sha") or "")
    )
    children = []
    for child in rows:
        if str(child.get("parent_job_id") or "") != job_id:
            continue
        if not str(child.get("kind") or "").startswith(("build:", "verify:build:")):
            continue
        description = str(child.get("description") or "")
        if "[verify]" not in description:
            continue
        result = _result_dict(child.get("result"))
        child_head = str(result.get("head_sha") or result.get("remote_sha") or "")
        # Old children record the requested head only in their generated description.
        if not (_same(child_head, head) or (not child_head and head and f"verification of {head[:12]}" in description)):
            continue
        children.append(child)
    previous = previous or {}
    same_head = _same(previous.get("verification_head"), head)
    if not children:
        return (
            {
                k: v
                for k, v in previous.items()
                if k.startswith("verification_") or k in {"verified_head", "verified_base", "tests_base", "tests_head"}
            }
            if same_head
            else {}
        )
    latest = max(children, key=lambda c: float(c.get("started_at") or c.get("created_at") or 0))
    facts = verification_facts(row, latest)
    if not facts.get("verified_head"):
        # A dead newest child must not erase an older measurement at this head (INBOX 2026-11-09: the
        # verify job landed at the approved head, but a cancelled retry shadowed its measurement out of
        # the facts and the gate stayed not_verified_at_head).  The newest measurement stands; a dead
        # attempt is only an attempt.
        for candidate in sorted(
            children, key=lambda c: float(c.get("started_at") or c.get("created_at") or 0), reverse=True
        ):
            measured = verification_facts(row, candidate)
            if not measured.get("verified_head"):
                continue
            facts["verification_child"] = measured["verification_child"]
            for key in ("verified_head", "verified_base", "tests_base", "tests_head"):
                if key in measured:
                    facts[key] = measured[key]
            facts.pop("verification_failed", None)
            break
    ids = set(previous.get("verification_attempt_ids") or []) if same_head else set()
    ids.update(str(c.get("id")) for c in children)
    facts.update(verification_attempts=len(ids), verification_attempt_ids=sorted(ids), verification_head=head)
    # A newer failed child cannot hide another build still in flight.
    facts["verification_open"] = any(c.get("status") in {"queued", "offered", "claimed", "running"} for c in children)
    return facts


#: ``done`` jobs only mean "the worker finished" (2026-11-06): a pushed branch that is not an ancestor of
#: its lane target is delivered but unmerged and must enter the review/merge phases.  Checked over the
#: merge port (read-only ``merge-base``), cached per branch so one tick stays cheap.
#: (checked_at, unmerged, branch_tip): the tip read in the same check is the authoritative delivered head of a
#: done-but-unmerged branch, and it expires with the verdict it belongs to
_UNMERGED_CACHE: dict[tuple[str, str, str], tuple[float, bool, str]] = {}
#: (repo, branch, target) -> (checked_at, content_landed): the row-14 proof that an UNMERGED branch tip's
#: content is already in the target (``hive.cp.obsolete_delivery.content_landed``), read with the same TTL
_CONTENT_LANDED: dict[tuple[str, str, str], tuple[float, bool | None]] = {}
#: (repo, target) -> (checked_at, target tip) read in the same check: the target half of the verify-once key.
_TARGET_TIPS: dict[tuple[str, str], tuple[float, str]] = {}
#: (repo, branch) -> (read_at, branch tip): S18 needs the tip even when the branch is merged.
_BRANCH_TIPS: dict[tuple[str, str], tuple[float, str]] = {}
#: (repo, branch sha, target sha) -> ancestry answer: two fixed shas never change their relation, so the
#: answer is cached without a TTL and bounded (LRU) instead of expiring every ``UNMERGED_TTL_S``. The key is
#: shas only: a ref spelling (``branch`` vs ``refs/heads/branch``) or the path that read the tip (batched
#: ``heads()`` map vs per-branch ``current()``) never changes what the two commits contain.
_ANCESTOR_CACHE: dict[tuple[str, str, str], bool] = {}
_ANCESTOR_CACHE_MAX = 4096
UNMERGED_TTL_S = 300.0
#: how long an unknown ancestry check may keep the row's previous judged tip (the same bound as the check's own stale limit)
TIP_CARRY_MAX_S = 1800.0
UNMERGED_CHECKS_PER_TICK = 40
#: How old a verdict may be and still answer when this tick's check budget is spent (2026-11-12).
UNMERGED_STALE_MAX_S = 1800.0
UNMERGED_KINDS_SKIP = ("review:", "verify:", "triage:")


def _check_order(checks: list[tuple[str, str, str]]) -> list[tuple[str, str, str]]:
    """The keys in the order the budget reads them: never checked first, then the oldest verdict first.

    2026-11-12: the tick lists ~2,100 rows (hundreds of branch keys) and takes ~6 minutes, longer than the
    5-minute TTL, so every key was expired at every tick and the budget of 40 always went to the SAME first
    40 keys of the listing. A key past them was never checked: its row read as unknown every tick (a done
    parent stayed ``merged``, a merge-ready row lost its branch tip and fell back to awaiting_review for six
    minutes in every eighteen). Oldest-first rotates the budget through every key.
    """
    position = {key: index for index, key in enumerate(dict.fromkeys(checks))}

    def rank(key: tuple[str, str, str]) -> tuple[int, float, int]:
        cached = _UNMERGED_CACHE.get(key)
        return (1, cached[0], position[key]) if cached else (0, 0.0, position[key])

    return sorted(position, key=rank)


def _ancestor_cached(port: Any, repo: str, branch_sha: str, target_sha: str) -> bool | None:
    """Whether commit ``branch_sha`` is contained in commit ``target_sha``; the answer for two fixed shas never changes.

    Cached by ``(repo, branch sha, target sha)`` and bounded (LRU eviction), not TTL-expired:
    re-checking the same pair every five minutes was the per-tick ancestry cost. On a cache hit no git call
    runs.

    The query names the SAME two immutable shas the key is built from, never a live ref (F1, 2026-11-15).
    It used to ask ``is_ancestor(refs/heads/<branch>, target_sha)`` while keying by the tip read earlier in
    the tick: when the branch moved between that read and the git call, the answer for the NEW tip was stored
    (and kept, there is no TTL) under the OLD tip's key, so a later ask about the old tip got a verdict that
    belonged to another commit. That fed the closure_sweep supersession proofs (``head_in_target`` /
    ``tree_equivalent``). A moved target needs no explicit invalidation: its new sha is a different key, and
    the old pair's answer stays true for the old pair.
    """
    key = (repo, branch_sha, target_sha)
    hit = _ANCESTOR_CACHE.get(key)
    if hit is not None:
        # touch the hit so eviction below drops the least-recently-used key, not merely the oldest-inserted
        del _ANCESTOR_CACHE[key]
        _ANCESTOR_CACHE[key] = hit
        return hit
    state = getattr(port, "ancestor_state", None)
    if callable(state):
        answer = state(repo, branch_sha, target_sha)
        if answer is None:  # a git error says nothing about ancestry: not an answer, so it is not stored
            return None
        answer = bool(answer)
    else:
        answer = bool(port.is_ancestor(repo, branch_sha, target_sha))
    _ANCESTOR_CACHE[key] = answer
    while len(_ANCESTOR_CACHE) > _ANCESTOR_CACHE_MAX:
        _ANCESTOR_CACHE.pop(next(iter(_ANCESTOR_CACHE)))
    return answer


def _heads_for_tick(port: Any, repo: str, keys: list[tuple[str, str, str]]) -> dict[str, str] | None:
    """One ``heads(repo)`` read for every ``(repo, ...)`` key of this tick's pass, else ``None``.

    ``None`` is the fallback signal: the port has no ``heads`` (an older fake), the advertisement was
    unreadable, or the wanted ref is absent from it. The caller then reads tips branch by branch.
    A transport failure (:class:`PortUnavailable`) is not a fallback: the pass ends.
    """
    from hive.cp import live_mergetrain

    read = getattr(port, "heads", None)
    if not callable(read):
        return None
    try:
        advertised = read(repo)
    except live_mergetrain.PortUnavailable:
        raise
    except Exception:
        return None
    if not isinstance(advertised, dict) or not advertised:
        return None
    wanted = {branch for _, branch, _ in keys} | {target for _, _, target in keys}
    try:
        tips = {ref: str(sha).strip() for ref, sha in advertised.items() if str(sha).strip()}
    except Exception:
        return None
    if any(ref not in tips or not tips[ref] for ref in wanted):
        return None
    return tips


def _delivered_unmerged_sync(
    checks: list[tuple[str, str, str]], now: float
) -> dict[tuple[str, str, str], tuple[bool, str]]:
    from hive.cp import live_mergetrain

    out: dict[tuple[str, str, str], tuple[bool, str]] = {}
    budget = UNMERGED_CHECKS_PER_TICK
    ordered = _check_order(checks)
    # one ls-remote per repo per tick (2026-11-12): today's loop re-read the same target tip for every branch
    # of a lane (three ssh round trips per key). The map is built lazily per repo and only for keys this pass
    # actually reads; a repo whose every key is answered from the verdict cache costs no git call at all.
    heads_maps: dict[str, dict[str, str] | None] = {}

    def _tip(port: Any, repo: str, ref: str, keys: list[tuple[str, str, str]]) -> str:
        if repo not in heads_maps:
            heads_maps[repo] = _heads_for_tick(port, repo, keys)
        tips = heads_maps.get(repo)
        if tips is not None:
            return tips.get(ref, "")
        return str(port.current(repo, ref) or "").strip()

    for key in ordered:
        cached = _UNMERGED_CACHE.get(key)
        if cached and now - cached[0] < UNMERGED_TTL_S:
            out[key] = (cached[1], cached[2])
            continue
        if budget <= 0:
            if cached and now - cached[0] < UNMERGED_STALE_MAX_S:
                # the budget is spent: the last verdict (read within the stale bound) answers instead of unknown
                out[key] = (cached[1], cached[2])
            continue
        budget -= 1
        repo, branch, target = key
        try:
            port = live_mergetrain.get_port()
            repo_keys = [k for k in ordered if k[0] == repo]
            tip = _tip(port, repo, target, repo_keys)
            if not tip:
                # the batched map lacks the ref: read it directly (an absent tip is unknown, never guessed)
                tip = str(port.current(repo, target) or "").strip()
            if tip:
                _TARGET_TIPS[(repo, target)] = (now, tip)
            branch_tip_all = _tip(port, repo, branch, repo_keys)
            if not branch_tip_all:
                branch_tip_all = str(port.current(repo, branch) or "").strip()
            if branch_tip_all:
                _BRANCH_TIPS[(repo, branch)] = (now, branch_tip_all)
            if not (branch_tip_all and tip):
                # a tip the port could not read is unknown, never guessed (and never a live-ref query). Nothing
                # after this point is per-iteration work other than this key's own cache and out entries, which
                # an unknown answer must NOT write, so skipping the rest of the body is the intent.
                continue
            contained = _ancestor_cached(port, repo, branch_tip_all, tip)
            if contained is None:
                # the port could not say (git error): unknown, never cached, asked again next tick; the writes
                # below (_UNMERGED_CACHE / out / _CONTENT_LANDED) are this key's verdict and must not happen
                continue
            unmerged = not contained
            branch_tip = branch_tip_all if unmerged else ""
        except live_mergetrain.PortUnavailable:
            return out
        except live_mergetrain.MergeConflict:
            continue  # branch or target ref missing: unknown, never guessed
        _UNMERGED_CACHE[key] = (now, unmerged, branch_tip)
        out[key] = (unmerged, branch_tip)
        if unmerged and branch_tip and tip:
            # row 14 (2026-11-11): an unmerged tip whose content the target already carries (a rebase or a
            # squash merge landed it under other shas) is the doctor's obsolete delivery; one more read per
            # unmerged branch, bounded by the same per-tick budget and TTL
            _CONTENT_LANDED[key] = (now, obsolete_delivery.content_landed(port, repo, tip, branch_tip))
    return out


def content_landed_facts(keys: Iterable[tuple[str, str, str]], now: float) -> dict[tuple[str, str, str], bool]:
    """``{key: True}`` for every (repo, branch, target) this tick's port check (within its TTL) proved content-landed.

    Only a definite ``True`` is a fact; ``False`` (real work) and ``None`` (unknown) are left out, and an absent
    key never closes anything.
    """
    out: dict[tuple[str, str, str], bool] = {}
    for key in keys:
        cached = _CONTENT_LANDED.get(key)
        if cached and now - cached[0] < UNMERGED_TTL_S and cached[1] is True:
            out[key] = True
    return out


def _target_tip(repo: str, target: str, now: float) -> str:
    """The target tip the merge port read for (repo, target) within the unmerged TTL, else ``""``."""
    cached = _TARGET_TIPS.get((repo, target)) if repo and target else None
    if not cached or now - cached[0] >= UNMERGED_TTL_S:
        return ""
    return cached[1]


def proven_merged(repo: str, branch: str, target: str, *, now: float) -> bool:
    """Whether this tick's port check (within its TTL) proved the branch tip merged into the target.

    Only a definite ``unmerged = False`` answer is proof; an unchecked or expired key is unknown, never merged.
    """
    cached = _UNMERGED_CACHE.get((repo, branch, target)) if repo and branch and target else None
    if not cached or now - cached[0] >= UNMERGED_TTL_S:
        return False
    return cached[1] is False


def _unmerged_verdict(checked: bool | None, prior: tuple[str, Any] | None, kind: str) -> bool:
    """Whether a ``done`` job is delivered-but-unmerged.  An UNKNOWN ancestry check (port outage, throttled
    tick, missing ref) is never read as "merged": a row already in a delivered state stays there."""
    if kind.startswith(UNMERGED_KINDS_SKIP):
        return False
    if checked is not None:
        return checked
    return bool(prior) and prior[0] in {
        "awaiting_review",
        "merge_ready",
        "review_changes_requested",
        "checking",
        "in_review",
    }


def suite_verdict(tests_base: Any, tests_head: Any) -> list[str] | None:
    """``[]`` when the head's suite is not worse than the base's, a one-entry list naming the regression when it is,
    ``None`` when either side was not measured.  "Tests not worse" is the operator's merge gate (2026-10-26)."""
    if not isinstance(tests_base, Mapping) or not isinstance(tests_head, Mapping):
        return None
    hard = tests_head.get("hard_failed")
    if hard:
        # a head that fails a HARD step (zeroclaw's `cargo check`: the tree does not compile) is a regression whatever
        # the base shows; a base that is already red the same way is a distinct state that needs a person, not a pass
        if not isinstance(hard, Iterable):
            hard = (hard,)  # malformed scalar evidence is still red, not a tick-wide exception
        return [f"hard_failure:{','.join(str(h) for h in hard)}"]
    try:
        base_failed, head_failed = int(tests_base["failed"]), int(tests_head["failed"])
        head_passed = int(tests_head["passed"])
    except (KeyError, TypeError, ValueError):
        return None
    if head_passed <= 0:
        return None  # a suite that ran nothing proves nothing
    return [] if head_failed <= base_failed else [f"regression:+{head_failed - base_failed}"]


#: ``HIVE_CP_SUITE_PASSED_DROP_GUARD`` (default off; ``on``/``1``/``true``/``yes`` enables): the cache writers refuse
#: to write GREEN for a head whose passed count fell far below the base's although its failed count did not grow.
#: ``suite_verdict`` compares failed counts only, so a stale branch that lacks hundreds of the target's tests (or one
#: whose modules fail to collect) reads "not worse" (production 2026-11-14, ``01a1c63a-e3d1``: 7552 passed on the base,
#: 6837 on the head, 101 -> 98 failed).  The rule, applied only when the base's passed count is known:
#: ``base_passed - head_passed > max(PASSED_DROP_MIN (10), ceil(PASSED_DROP_PCT (2) % of base_passed))`` writes the failure
#: ``regression:passed_drop``.  It never turns a red green and ``suite_verdict`` itself is unchanged.
SUITE_PASSED_DROP_GUARD_ENV = "HIVE_CP_SUITE_PASSED_DROP_GUARD"
PASSED_DROP_MIN = 10
PASSED_DROP_PCT = 2  # percent of the base's passed count, rounded up
PASSED_DROP_VERDICT = "regression:passed_drop"


def suite_passed_drop_guard(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(SUITE_PASSED_DROP_GUARD_ENV, "off")).strip().lower() in {"on", "1", "true", "yes"}


def cache_verdict(tests_base: Any, tests_head: Any, *, env: Mapping[str, str] | None = None) -> list[str] | None:
    """:func:`suite_verdict`, plus the passed-count guard when ``HIVE_CP_SUITE_PASSED_DROP_GUARD`` is on."""
    verdict = suite_verdict(tests_base, tests_head)
    if verdict or verdict is None or not suite_passed_drop_guard(env):
        return verdict
    try:
        base_passed, head_passed = int(tests_base["passed"]), int(tests_head["passed"])
    except (KeyError, TypeError, ValueError):
        return verdict  # no base passed count: no rule
    if base_passed - head_passed > max(PASSED_DROP_MIN, -(-base_passed * PASSED_DROP_PCT // 100)):
        return [PASSED_DROP_VERDICT]
    return verdict


def _measurement_time(child: Mapping[str, Any], result: Mapping[str, Any]) -> float | None:
    """When a verify child measured: its ``verified_at``, else ``ended_at``/``last_update_at``; ``None`` when untimed.

    The same evidence time the verify ledger keeps (:func:`hive.cp.verify_ledger._observe`)."""
    for value in (result.get("verified_at"), child.get("ended_at"), child.get("last_update_at")):
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if number > 0.0:
            return number
    return None


def _current_tips(repo: str, now: float) -> list[str]:
    """The target tips the merge port read for ``repo`` within the unmerged TTL (any target branch of the repo)."""
    return [
        tip
        for (name, _target), (read_at, tip) in _TARGET_TIPS.items()
        if name == repo and tip and now - read_at < UNMERGED_TTL_S
    ]


async def record_suite_cache(
    conn, rows: list[Mapping[str, Any]], *, now: float, env: Mapping[str, str] | None = None
) -> dict[str, int]:
    """Write ``base_suite_cache`` from finished verification children (item 4, 2026-11-06).

    The merge gate (``live_mergetrain.suite_green``) reads this table keyed by (repo, head sha) and treats an
    absent row as UNKNOWN, so without a writer every merge was refused with ``suite_unknown``.  A child
    that measured base and head writes one row for the head it verified.

    One row per head, from the child that best answers "is this head ok to merge onto the target as it is NOW"
    (production 2026-11-14, mnemos: three rows refused ``suite_red`` on a verdict from the OLDEST child).  A head is
    measured again whenever the target tip moves, so a listing holds several children of it; the old writer replaced
    the row once per child in listing order (newest first), so the last write -- the oldest measurement, against an
    older target tip -- stood, and stamping it with the tick time kept it fresh for ever and made
    :func:`refresh_suite_cache_from_ledger` (which never lets an older stamp replace a newer one) leave the newer,
    green measurement it had read from the ledger unused.

    The chosen child ranks, in order: measured against a CURRENT target tip of the repo (``base_sha`` equal to a tip
    the merge port read this tick, :func:`_current_tips`: an older red at the current tip is not overruled by a
    newer green at a tip the target has left); has a time; the newest time; red on an equal time.  The row is
    stamped with that time (never after ``now``); an untimed child is stamped ``now`` and loses to every timed
    one.  A row already stamped LATER than the evidence stays -- older evidence never replaces newer -- except that a
    red never lets a green row stand.  The row expires with the measurement (24 h), like the verifier's reuse.
    A tick-stamped row written by the old code is therefore not replaced until it expires or is deleted.
    """
    written = skipped = 0
    #: (repo, head) -> ((current tip, timed, time, red), time to stamp, verdict): the best child so far
    best: dict[tuple[str, str], tuple[tuple[bool, bool, float, bool], float, list[str]]] = {}
    tips: dict[str, list[str]] = {}
    for child in rows or ():
        if not isinstance(child, Mapping) or child.get("status") != "done":
            continue
        if not str(child.get("kind") or "").startswith("verify:"):
            continue
        result = _result_dict(child.get("result"))
        from hive.core import verify_pins

        description = str(child.get("description") or "")
        if verify_pins.refusal(description, result):
            skipped += 1
            continue
        pins = verify_pins.parse(description)
        head = str(result.get("head_sha") or "").strip()
        repo = str(child.get("repo") or result.get("repo") or "").strip()
        verdict = cache_verdict(result.get("tests_base"), result.get("tests_head"), env=env)
        if not head or not repo or verdict is None:
            skipped += 1
            continue
        measured = _measurement_time(child, result)
        at = float(now) if measured is None else min(measured, float(now))
        if repo not in tips:
            tips[repo] = _current_tips(repo, now)
        base_sha = str(result.get("base_sha") or "")
        current = any(verify_ledger.same_sha(base_sha, tip) for tip in tips[repo])
        if pins and _target_tip(repo, str(child.get("base_branch") or ""), now) != pins[1]:
            skipped += 1
            continue
        rank = (current, measured is not None, at, bool(verdict))
        held = best.get((repo, head))
        if held is None or rank > held[0]:
            best[(repo, head)] = (rank, at, verdict)
    for (repo, head), (_rank, at, verdict) in best.items():
        cursor = await conn.execute(
            "SELECT failures_json, recorded_at FROM base_suite_cache WHERE repo = ? AND tip_sha = ?", (repo, head)
        )
        found = await _fetchall(cursor)
        if found:
            try:
                existing_green = json.loads(found[0][0] or "[]") == []
            except (TypeError, ValueError):
                existing_green = False
            existing_at = float(found[0][1] or 0.0)
            if existing_at > at and not (verdict and existing_green):
                continue  # older evidence never replaces a newer row (a red still overrules a green)
            if existing_at == at and (not existing_green or existing_green == (not verdict)):
                continue  # an equal stamp keeps a red, and a row that already says this
        await conn.execute(
            "INSERT OR REPLACE INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES (?, ?, ?, ?)",
            (repo, head, json.dumps(verdict), float(at)),
        )
        written += 1
    return {"written": written, "skipped": skipped}


#: ``HIVE_CP_SUITE_LEDGER_REFRESH``: refresh the merge gate's suite cache from the verify ledger (on unless 0/off/false/no).
SUITE_LEDGER_REFRESH_ENV = "HIVE_CP_SUITE_LEDGER_REFRESH"
#: ``HIVE_CP_SUITE_LEDGER_REFRESH_PER_TICK``: the most cache rows one tick writes from the ledger.
SUITE_LEDGER_REFRESH_CAP_ENV = "HIVE_CP_SUITE_LEDGER_REFRESH_PER_TICK"
SUITE_LEDGER_REFRESH_CAP = 50


def suite_ledger_refresh_enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(SUITE_LEDGER_REFRESH_ENV, "on")).strip().lower() not in {"0", "off", "false", "no"}


def suite_ledger_refresh_cap(env: Mapping[str, str] | None = None) -> int:
    source = os.environ if env is None else env
    try:
        return max(0, int(str(source.get(SUITE_LEDGER_REFRESH_CAP_ENV, SUITE_LEDGER_REFRESH_CAP)).strip()))
    except ValueError:
        return SUITE_LEDGER_REFRESH_CAP


async def refresh_suite_cache_from_ledger(
    conn,
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    ledger: verify_ledger.Ledger | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, int | str]:
    """Give the merge gate's suite cache a row for every delivered head the ledger measured at the CURRENT target tip.

    The deadlock (production 2026-11-13, 14 graeae-hive + 3 mnemos merge_ready rows refused ``suite_unknown`` every
    tick): the verifier asks the ledger (``verified_once``: this head was measured against this target) and never
    submits a new verification, while the merge gate asks ``base_suite_cache`` -- written only from finished verify
    children still inside the tick's newest-500 job window, and dropped after 24 h.  A head measured days ago has
    no cache row and may not be measured again.

    The measurement is still true while the target tip it ran against is the tip the merge train uses now (the
    merged tree is unchanged), so the cache row is rewritten from it with the same verdict
    :func:`suite_verdict` gives.  The tip is THIS tick's merge-port read of the row's target branch
    (:func:`_target_tip`, 300 s), and it must equal the row's persisted ``target_sha`` fact and the measurement's
    target: a row fact alone is last tick's snapshot and wrote a green row from an older-tip measurement over a
    red one (review 2026-11-13).  Never written: a measurement against another target (the verifier re-verifies
    it), a tip this tick did not read, a measurement without counts, a lane-B row.

    The row is stamped with the EVIDENCE time (``finished_at`` of the measurement, as
    :func:`verifier_inheritance` keeps its source's ``recorded_at``), so it expires with the measurement and the
    gate never trusts it longer than the verifier would.  A row at least as new as the evidence is left alone,
    which also makes a second tick write nothing.  ``HIVE_CP_SUITE_LEDGER_REFRESH=off`` writes nothing;
    ``..._PER_TICK`` (default 50) caps the writes.  The cache table has no provenance column and a migration is
    not worth the risk here: a ledger-derived row is identified by ``recorded_at`` equal to a ledger entry's
    ``finished_at`` and by the ``suite_ledger`` counters of the tick report.

    A locked or unreadable store raises (the tick rolls back and reports it); only a missing cache table is a
    quiet skip.
    """
    from hive.core import lane_b

    report: dict[str, int | str] = {
        "considered": 0,
        "refreshed": 0,
        "green": 0,
        "red": 0,
        "fresh": 0,
        "no_measurement_at_target": 0,
        "stale_target": 0,
        "lane_b": 0,
        "capped": 0,
    }
    if not suite_ledger_refresh_enabled(env):
        return {"skipped": "disabled"}
    if ledger is None:
        if not verify_ledger.enabled():
            return {"skipped": "no_ledger"}
        try:
            ledger = await verify_ledger.load(conn, now=now)
        except Exception as exc:  # noqa: BLE001 - only a missing table is quiet; a lock or an IO error is not
            if "no such table" in str(exc).lower():
                return {"skipped": "no_ledger"}
            raise
    cap = suite_ledger_refresh_cap(env)
    from hive.cp.live_verifier import DELIVERED_STATES

    candidates = [r for r in rows or () if isinstance(r, Mapping) and str(r.get("state") or "") in DELIVERED_STATES]
    # the rows the merge train is waiting on first, then the oldest
    candidates.sort(key=lambda r: (r.get("state") != "merge_ready", float(r.get("entered_at") or 0.0)))
    seen: set[tuple[str, str, str]] = set()
    #: (repo, head) -> (verdict, evidence_at): the cache has ONE slot per head, whatever the number of target tips
    plan: dict[tuple[str, str], tuple[list[str], float]] = {}
    for row in candidates:
        repo = str(row.get("repo") or "").strip()
        if not repo:
            continue
        if row.get("lane_b_excluded") or lane_b.hit(row):
            report["lane_b"] += 1
            continue
        fact = str(row.get("target_sha") or "").strip()
        target_branch = str(row.get("verification_target_branch") or row.get("target_branch") or "").strip()
        tip = _target_tip(repo, target_branch, now)
        if not tip or not fact or tip != fact:
            report["stale_target"] += 1  # no read this tick, or the row's fact is last tick's tip
            continue
        for head in dict.fromkeys([str(heads.judged_head(row) or "").strip(), str(row.get("head_sha") or "").strip()]):
            if not head or (repo, head, tip) in seen:
                continue
            seen.add((repo, head, tip))
            report["considered"] += 1
            measured = ledger.measured(repo, head, tip)
            if measured is None or not verify_ledger.same_sha(measured.target_sha, tip):
                report["no_measurement_at_target"] += 1
                continue
            verdict = cache_verdict(measured.tests_base, measured.tests_head, env=env)
            if verdict is None:
                report["no_measurement_at_target"] += 1  # counts were never kept: no fact, never guessed
                continue
            # the evidence time, never in the future (a skewed host clock would outlive its own measurement)
            evidence_at = min(float(measured.finished_at or measured.submitted_at or 0.0), float(now))
            if evidence_at <= 0.0:
                report["no_measurement_at_target"] += 1
                continue
            held = plan.get((repo, head))
            # a red at ANY current tip wins the head's one slot; else the newer evidence
            if held is None or (bool(verdict), evidence_at) > (bool(held[0]), held[1]):
                plan[(repo, head)] = (verdict, evidence_at)
    for (repo, head), (verdict, evidence_at) in plan.items():
        try:
            found = await _fetchall(
                await conn.execute(
                    "SELECT failures_json, recorded_at FROM base_suite_cache WHERE repo = ? AND tip_sha = ?",
                    (repo, head),
                )
            )
        except Exception as exc:  # noqa: BLE001 - only a missing table is quiet; a lock or an IO error is not
            if "no such table" in str(exc).lower():
                return {"skipped": "no_cache_table"}
            raise
        if found:
            try:
                existing_green = json.loads(found[0][0] or "[]") == []
            except (TypeError, ValueError):
                existing_green = False
            # a row at least as new as the evidence stays, except that a red never lets a green row stand
            if float(found[0][1] or 0.0) >= evidence_at and not (verdict and existing_green):
                report["fresh"] += 1
                continue
        if report["refreshed"] >= cap:
            report["capped"] += 1
            continue
        await conn.execute(
            "INSERT OR REPLACE INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES (?, ?, ?, ?)",
            (repo, head, json.dumps(verdict), evidence_at),
        )
        report["refreshed"] += 1
        report["red" if verdict else "green"] += 1
    if report["refreshed"] or report["capped"]:
        LOGGER.info("suite cache refreshed from the verify ledger: %s", report)
    return report


async def _reuse_ledger(conn, *, now: float) -> verify_ledger.Ledger | None:
    """The verify ledger for the backfill's reuse facts, or ``None`` (kill switch, or no ledger table yet)."""
    if not verify_ledger.enabled():
        return None
    try:
        return await verify_ledger.load(conn, now=now)
    except Exception as exc:  # noqa: BLE001 - a missing/unreadable ledger only means no reuse this tick
        LOGGER.warning("backfill: verify ledger unreadable, no verified_once reuse: %s", _error_text(exc))
        return None


def _ledger_reuse(ledger: verify_ledger.Ledger, row: Mapping[str, Any], extra: Mapping[str, Any]) -> dict[str, Any]:
    """The ledger's measurement of the row's judged head and target when the row's own children carry none.

    The same lookup :func:`hive.cp.live_verifier._ledger_gate` answers ``verified_once`` from
    (:func:`hive.cp.verify_ledger.reuse_facts`); a row whose own children already verified its judged head keeps
    its own facts.
    """
    from hive.cp.live_verifier import _same

    head = heads.judged_head(extra) or ""
    if not head or _same(extra.get("verified_head"), head):
        return {}
    repo = str(row.get("repo") or "").strip()
    return verify_ledger.reuse_facts(ledger, repo=repo, head=head, target=str(extra.get("target_sha") or "").strip())


#: The reviewer loop's quorum action (``hive.cp.reviewer.ACT_MERGE_READY``) and how long one of its live
#: settlements stays readable.  A settlement past the window is simply decided (and settled) again: the row
#: falls back to its child-derived state, the reviewer loop sees the same exact-head quorum, and re-settles it.
MERGE_READY_ACTION = "mark_merge_ready"
MERGE_READY_SETTLE_WINDOW_S = 7 * 86400.0


async def merge_ready_settlements(conn, *, now: float, window_s: float = MERGE_READY_SETTLE_WINDOW_S) -> dict[str, str]:
    """``job_id -> head`` the reviewer loop settled into ``merge_ready`` live (newest settlement wins).

    The live ``mark_merge_ready`` handler (:func:`hive.cp.live_reviewer.mark_merge_ready`) makes no bus call:
    a ``done`` bus row cannot be written (the admin reclassify skips it), and the lifecycle state is the control
    plane's own.  Its executed decision -- ``mode='live'``, ``executed: true``, the response naming the head --
    IS the fact, the same pattern :func:`hive.cp.live_rebase.apply_rebased` reads.  Never raises: an unread
    table settles nothing (the rows keep their child-derived state).
    """
    try:
        cursor = await conn.execute(
            "SELECT job_id, outcome_json, created_at FROM decisions WHERE loop = 'reviewer' AND action = ? "
            "AND mode = 'live' AND created_at >= ? ORDER BY created_at",
            (MERGE_READY_ACTION, float(now) - float(window_s)),
        )
        fetched = await _fetchall(cursor)
    except Exception as exc:  # noqa: BLE001 - no settlement read: the derivation is unchanged
        LOGGER.warning("merge_ready settlements not read: %s", _error_text(exc))
        return {}
    out: dict[str, str] = {}
    for job_id, raw, _created in fetched:
        outcome = _result_dict(raw)
        response = outcome.get("response") if isinstance(outcome.get("response"), Mapping) else {}
        head = str(response.get("head") or "").strip().lower()
        if outcome.get("executed") is True and response.get("merge_ready_settled") is True and head:
            out[str(job_id)] = head
    return out


def settled_review_marker(
    marker: str | None,
    *,
    child_marker: str | None,
    child_verdict_head: Any,
    settled_head: Any,
    judged_head: Any,
) -> str | None:
    """The review marker once the reviewer loop's exact-head settlement is applied.

    ``approved_mergeable`` when the loop settled a quorum at the head the row is JUDGED at now -- the
    settlement is head-keyed, so a moved branch voids it without any write.  A finished child that requests
    changes AT that head (or names no head) still wins: one request_changes on the head blocks the quorum,
    as in :func:`hive.cp.reviewer.quorum`.  A child that did not finish (``child_marker`` ``None``: the later
    cancelled child the parent recorded) never overrides it, and neither does the bus row's own
    ``awaiting_review`` dispatch marker.  The bus row's ``truncated``/``changes_requested`` marker stands.
    """
    settled, judged = str(settled_head or "").strip(), str(judged_head or "").strip()
    if not settled or not judged or not review_verdict.same_sha(settled, judged):
        return marker
    if child_marker == "changes_requested":
        reviewed = str(child_verdict_head or "").strip()
        if not reviewed or review_verdict.same_sha(reviewed, judged):
            return marker
    elif child_marker is None and marker in ("changes_requested", "truncated"):
        return marker
    return "approved_mergeable"


_LEDGER_UNSET: Any = object()


async def backfill_lifecycle(
    conn, rows: list[Mapping[str, Any]], *, now: float, ledger: Any = _LEDGER_UNSET
) -> dict[str, Any]:
    """Upsert one ``lifecycle`` row per bus job; ``entered_at`` moves on a state change only.

    ``ledger``: the tick's already-loaded verify ledger (``None`` = the kill switch, no reuse); left out, it is
    loaded here.

    Never writes to the bus: the job rows come from the HTTP read. A refreshed
    row keeps its ``entered_at`` (so its age keeps counting) and its
    ``target_branch`` (written by the merge-lane retarget).
    """
    cursor = await conn.execute("SELECT job_id, state, entered_at, inputs_json FROM lifecycle")
    stored = await _fetchall(cursor)
    existing = {str(row[0]): (str(row[1]), row[2]) for row in stored}
    previous_facts = {str(row[0]): _result_dict(row[3]) for row in stored}
    seen = await _repo_hints(conn)
    settled = await merge_ready_settlements(conn, now=now)
    # 2026-11-11: the train's own executed merges and already-merged settlements are merged proof for a row whose
    # port check did not run this tick (the per-tick budget below); a definite port answer still wins.
    settled_merges = await merge_settlements(conn, now=now)
    children = review_children(rows)
    # 2026-11-11 (12:12Z): every review child per parent, not just the one that speaks for
    # the row -- the merge gate needs the models of ALL exact-head approvals (a CRITICAL row
    # needs two distinct non-author families and could never meet it one model at a time).
    children_by_parent: dict[str, list[Mapping[str, Any]]] = {}
    for candidate in rows:
        if str(candidate.get("kind") or "").startswith("review:") and candidate.get("parent_job_id"):
            children_by_parent.setdefault(str(candidate["parent_job_id"]), []).append(candidate)
    # the review/verify children still RUNNING per parent (2026-11-06): the parent row is "done" the moment its
    # worker finished, so without this the panel showed "0 checking" beside seven claimed builds.
    open_by_parent = open_children(rows)
    counts = {"inserted": 0, "state_changed": 0, "refreshed": 0, "skipped": 0}
    # 2026-11-11: the verify-once memory, read once. The verifier answers ``verified_once`` from it (a sibling row's
    # verify child measured this head against this target), so the row's facts must carry that measurement too or
    # the merge gate answers ``not_verified_at_head`` for ever. ``HIVE_VERIFY_ONCE=0`` reads nothing, as the
    # verifier does.
    reuse_ledger = await _reuse_ledger(conn, now=now) if ledger is _LEDGER_UNSET else ledger
    # only where the verifier decides (its DELIVERED_STATES) can it answer ``verified_once``
    from hive.cp.live_verifier import DELIVERED_STATES as reuse_states

    lanes_now = await _load_lanes(conn)
    targets = {name: lane.target for name, lane in lanes_now.items() if getattr(lane, "target", None)}
    wanted: list[tuple[str, str, str]] = []
    # Several delivered jobs can share one head branch (iterations, -rN reworks).  Only the NEWEST job (UUIDv7 ids
    # sort by time) delivers the branch tip; older ones asked for superseded heads and were failing verification
    # with head_mismatch (2026-11-06), so they stay "merged"/closed and never re-enter review.  A needs-review row
    # is a delivery too (2026-11-09: excluding it left the branch tip out of its facts and the gate judged it at
    # its stale result head for ever).
    newest_done: dict[tuple[str, str], str] = {}
    for row in rows:
        if (
            row.get("status") in {"done", "needs-review"}
            and row.get("head_branch")
            and not str(row.get("kind") or "").startswith(UNMERGED_KINDS_SKIP)
        ):
            key = (str(row.get("repo") or ""), str(row["head_branch"]))
            newest_done[key] = max(newest_done.get(key, ""), str(row.get("id") or row.get("job_id") or ""))
    for row in rows:
        if (
            row.get("status") in {"done", "needs-review"}
            and row.get("head_branch")
            and not str(row.get("kind") or "").startswith(UNMERGED_KINDS_SKIP)
        ):
            repo_name = str(row.get("repo") or "")
            if repo_name in targets:
                wanted.append((repo_name, str(row["head_branch"]), targets[repo_name]))
    wanted_keys = set(wanted)
    unmerged_now: dict[tuple[str, str, str], tuple[bool, str]] = {}
    if wanted:
        unmerged_now = await asyncio.to_thread(_delivered_unmerged_sync, list(dict.fromkeys(wanted)), now)
    for row in rows:
        job_id = row.get("id") or row.get("job_id")
        status = row.get("status")
        if not job_id or not isinstance(status, str):
            counts["skipped"] += 1
            continue
        child = children.get(str(job_id))
        daemon_fault = _disposition().daemon_fault_evidence(failure_text(row), total_cost=total_cost(row))
        # A delivered-but-unmerged branch is judged at the tip ARGONAS holds NOW: a result's head goes stale when a
        # later iteration pushes to the same branch, and verification of the stale sha fails head_mismatch (9 of 16
        # failures in one hour, 2026-11-06).  Review, verification and merge must all name the same head -- ONE head
        # for every loop (hive.cp.heads).  Only the NEWEST delivered row of the branch may claim the tip (older ones
        # asked for superseded heads and stay merged/closed), so the tip is read before the marker and the facts.
        unmerged_key = (
            str(row.get("repo") or ""),
            str(row.get("head_branch") or ""),
            targets.get(str(row.get("repo") or ""), ""),
        )
        unmerged_flag, tip_candidate = unmerged_now.get(unmerged_key) or (None, "")
        tip_now = (
            tip_candidate
            if unmerged_flag
            and newest_done.get((str(row.get("repo") or ""), str(row.get("head_branch") or ""))) == str(job_id)
            # a tip that is not a commit id (a port answered without one) is no tip:
            # the row stays judged at its own delivered head
            and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", str(tip_candidate or ""))
            else ""
        )
        # The tip a row was judged at STAYS its judged head while the port cannot answer (2026-11-14, engine gate
        # false positives): the per-tick check budget and the TTL leave a row's ancestry check unknown on some ticks,
        # and the facts then fell back to the row's FIRST push for that tick (delivered_head flipped between the first
        # push and the tip from one tick to the next; the bus gate, reading the facts at that tick, refused reviews of
        # the real tip). An UNKNOWN check keeps the previous tip, exactly as an unknown merge check keeps the previous
        # state (``_unmerged_verdict``); a definite answer (merged, not the newest row, no tip) drops it.
        tip_state = ""
        tip_checked_at: float | None = None
        tip_carry_age: float | None = None
        tip_carry_expired = False
        if tip_now:
            tip_state = "applied"
            cached_tip = _UNMERGED_CACHE.get(unmerged_key)
            tip_checked_at = cached_tip[0] if cached_tip else now
        elif (
            unmerged_flag is None
            and unmerged_key in wanted_keys
            and newest_done.get((str(row.get("repo") or ""), str(row.get("head_branch") or ""))) == str(job_id)
        ):
            prior = previous_facts.get(str(job_id)) or {}
            prior_tip = str(prior.get("judged_tip") or "").strip()
            prior_read = prior.get("tip_checked_at")
            prior_read = (
                float(prior_read) if isinstance(prior_read, (int, float)) and not isinstance(prior_read, bool) else None
            )
            tip_state = "unknown"
            counts["tip_unknown"] = counts.get("tip_unknown", 0) + 1
            if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", prior_tip):
                if prior_read is not None and 0 <= now - prior_read <= TIP_CARRY_MAX_S:
                    tip_now, tip_state, tip_checked_at = prior_tip, "carried", prior_read
                    tip_carry_age = now - prior_read
                    counts["tip_carried"] = counts.get("tip_carried", 0) + 1
                else:
                    # the carry has a bound: the tip read it rests on is older than ``TIP_CARRY_MAX_S`` (or carries no
                    # read time to age it by). The row drops back to its own head and is HELD there -- no judged tip,
                    # nothing merge-ready derived from a tip nobody has seen for that long -- until the ancestry check
                    # answers. A force-push or a rebase in that time can never be judged at the old tip.
                    tip_carry_expired = True
                    counts["tip_carry_expired"] = counts.get("tip_carry_expired", 0) + 1
        # A finished review child speaks for the head it reviewed and is newer than the marker the bus wrote on the
        # PARENT when it dispatched the review ("awaiting_review"): read the child first, or an approval never lands
        # (live 2026-11-06: 8 of 9 reviewed rows stayed awaiting_review).
        judged_now = tip_now or _delivered_head_of(row, _result_dict(row.get("result")))
        siblings = children_by_parent.get(str(job_id), ())
        recorded_id = str(_result_dict(row.get("result")).get("auto_review_job_id") or "")
        recorded_child = next((c for c in siblings if str(c.get("id") or "") == recorded_id), None)
        if recorded_child and str(recorded_child.get("status") or "") in {
            "failed",
            "cancelled",
            "dead-letter",
            "dead_letter",
        }:
            child = _valid_review_sibling(row, siblings, judged_now) or recorded_child
        child_marker = child_review_marker(row, child, delivered=judged_now or None)
        # the child whose facts the row carries: the speaking one, unless a stronger reviewer's newest word at this
        # head is a request for changes (HIVE_CP_STRONG_CHANGES_BLOCK) -- then the marker AND the facts (verdict, model,
        # head, child) are the objector's, so the state, the facts and the reviewer loop's inputs cannot disagree
        facts_child = child
        if child_marker == "approved_mergeable":
            objector = strong_changes_objector(row, child, children_by_parent.get(str(job_id), ()), head=judged_now)
            if objector is not None:
                child_marker = "changes_requested"
                facts_child = objector
        marker = child_marker or _review_state(row)
        # 2026-11-11 (mark_merge_ready): the reviewer loop settled an exact-head quorum for
        # this row.  It holds only at that head, and a later child that did not finish (the
        # cancelled ``report_consumed`` child the parent recorded) never undoes it.
        marker = settled_review_marker(
            marker,
            child_marker=child_marker,
            child_verdict_head=child_review_facts(row, facts_child).get("verdict_head"),
            settled_head=settled.get(str(row.get("id") or row.get("job_id") or "")),
            judged_head=judged_now,
        )
        # INBOX 41: the same facts the loop reads decide WHICH review wait this
        # is -- lane B, an empty delivery, a stale approval, a blocked review or
        # a stale base -- so the state and the inputs cannot disagree.
        excluded = bool(bus_client.exclusion_reason(row))
        review_facts = child_review_facts(row, facts_child)
        derive_facts = {
            "lane_b_excluded": excluded,
            "empty_delivery": review_queue.is_empty_delivery(dict(row)),
            "base_merged_into_target": _merged_flag(row),
            "rebase_clean": row.get("rebase_clean"),
            **review_facts,
        }
        if tip_now:
            # ONE head for every loop: the tip is what this row delivers now, so
            # the state derivation judges the verdict at the same head the facts
            # record below (a stale approval is then a real mismatch only).
            derive_facts["delivered_head"] = tip_now
        unmerged_checked = (unmerged_now.get(unmerged_key) or (None, ""))[0]
        if unmerged_checked is None and str(job_id) in settled_merges:
            unmerged_checked = False  # the train's executed merge/settlement is the proof when the port did not answer
        try:
            state = derive_lifecycle_state(
                status,
                marker,
                worker_daemon_fault=daemon_fault is not None,
                delivered_unmerged=_unmerged_verdict(
                    unmerged_checked,
                    existing.get(str(job_id)),
                    str(row.get("kind") or ""),
                )
                and newest_done.get((str(row.get("repo") or ""), str(row.get("head_branch") or ""))) == str(job_id),
                facts=derive_facts,
                # the children still running for this row (2026-11-06): a claimed build is "checking", a claimed
                # review is "in_review".  Only open review/verify children are candidates; the parent's own kind
                # never makes it one.
                verification_in_flight=bool((open_by_parent.get(str(job_id)) or {}).get("verify")),
                review_in_flight=bool((open_by_parent.get(str(job_id)) or {}).get("review")),
            )
        except ValueError:
            counts["skipped"] += 1  # an unknown status is reported, never guessed
            continue
        job_id = str(job_id)
        repo = row.get("repo")
        if repo and seen.get(job_id) != str(repo):
            await _remember_repo(conn, job_id, str(repo), now=now)
        owner, waiting_for = _owner_waits(state)
        extra = {name: row.get(name) for name in EXTRA_COLUMNS if row.get(name) is not None}
        # 2026-11-06: a review/verify child is a row of its own in the listing and
        # carries its parent's repo, so the lane summary must be able to tell the
        # two apart. The link is the bus row's own ``parent_job_id``.
        if row.get("parent_job_id"):
            extra["parent_job_id"] = str(row["parent_job_id"])
        if "base_merged_into_target" not in extra and (flag := _merged_flag(row)) is not None:
            extra["base_merged_into_target"] = flag
        if "head_sha" not in extra:
            # the worker records the delivered head inside ``result`` (head_sha / remote_sha), never on the row:
            # without it the verifier says nothing_delivered and the reviewer not_reviewable (2026-11-06, 168 rows)
            delivered = _delivered_head_of(row, _result_dict(row.get("result")))
            if delivered:
                extra["head_sha"] = delivered
        # The job's OWN recorded delivered head, kept beside the judged head below: the newest delivered row of an
        # unmerged branch is judged at the live branch tip, which after a force-push or a reused branch name is not
        # its work. The supersession proofs (hive.cp.supersede) are made at THIS head.
        own_head = _delivered_head_of(row, _result_dict(row.get("result")))
        if own_head:
            extra["own_head_sha"] = own_head
        # an operator's undo of a supersession close leaves a marker in the row's closure_evidence: the pass honours
        # it (never superseded again at the head that was undone)
        closure = _result_dict(row.get("result")).get("closure_evidence")
        if isinstance(closure, dict) and closure.get("undone_at"):
            extra["undone_at"] = closure["undone_at"]
            extra["undone_head"] = str(closure.get("undone_head") or "")
        # The tip was read before the marker above; only the newest delivered row of an unmerged branch claims it.
        if tip_now:
            extra["head_sha"] = tip_now
        if tip_carry_age is not None:
            extra["tip_carry_age_s"] = round(tip_carry_age, 1)
        if tip_carry_expired:
            extra["tip_carry_expired"] = True
        if tip_state:
            # why the judged head is (or is not) the branch tip, for the next tick and for the bus gate (it reads
            # ``judged_tip`` / ``tip_checked_at`` to tell a stale expected head from a stale review)
            extra["tip_state"] = tip_state
        if tip_now:
            extra["judged_tip"] = tip_now
            if tip_checked_at is not None:
                extra["tip_checked_at"] = tip_checked_at
        # the two 2026-11-04 rules: the worker/daemon fault is decided from the
        # row's own result; the superseded facts are added by
        # ``with_superseded`` when a loop with that rule runs.
        text = failure_text(row)
        if text:
            extra["failure_text"] = text
            extra["total_cost"] = total_cost(row)
            # 2026-11-05 (operator): only a DEAD run can be a worker/daemon
            # fault. A queued/placing/claimed row keeps no fault fact, so a
            # later tick cannot requeue work whose earlier attempt wedged.
            if daemon_fault is not None and str(status) in DAEMON_FAULT_STATUSES:
                extra["daemon_fault"] = True
                host = claimed_host(row)
                if host:
                    extra["claimed_host"] = host
        # 2026-11-05 (operator, lane-B guard): an excluded repository is never
        # acted on live. The bus row is the only place the description lives, so
        # the fact is settled here, where ``repo`` may be empty and the lane's
        # own branch or the delivery preamble names the repository instead.
        if excluded:
            extra["lane_b_excluded"] = True
        # 2026-11-05: the delivered / unproductive facts both new rules read.
        extra.update({k: v for k, v in delivered_run_facts(row).items() if v is not None})
        # S18: the branch tip read in the merge check (also when the branch is merged).
        branch_key = (str(row.get("repo") or ""), str(row.get("head_branch") or ""))
        branch_cached = _BRANCH_TIPS.get(branch_key)
        if branch_cached and now - branch_cached[0] < UNMERGED_TTL_S and branch_cached[1]:
            extra["branch_head"] = branch_cached[1]
        # INBOX 37: the review child's verdict and the head it names, so a
        # finished review is visible to every loop that reads the row.
        extra.update(review_facts)
        if tip_now:
            # ONE head for every loop (hive.cp.heads, delivered head wins): the tip is what this row delivers now,
            # so the reviewer's delivered_head names the same commit the verifier and the merge train judge.
            extra["delivered_head"] = tip_now
        # 2026-11-11 (12:12Z): the models of every review child that approved the judged head.
        # ONE rule with the merge gate (approvals_meet over this list); the single review_model
        # stays only as the fallback for rows predating the fact.
        approve_models = approve_models_at_head(
            row, children_by_parent.get(str(job_id), ()), head=heads.judged_head(extra) or ""
        )
        if approve_models:
            extra["approve_models_at_head"] = approve_models
        target_tip = _target_tip(unmerged_key[0], unmerged_key[2], now)
        if target_tip:
            extra["target_sha"] = target_tip
            extra["verification_target_branch"] = unmerged_key[2]
        extra.update(verification_history(row, rows, previous_facts.get(job_id), head=heads.judged_head(extra) or None))
        if (
            reuse_ledger is not None
            and state in reuse_states
            and not str(row.get("kind") or "").startswith(UNMERGED_KINDS_SKIP)
        ):
            reused = _ledger_reuse(reuse_ledger, row, extra)
            if reused:
                # a measurement stands over a dead own attempt, as in verification_history
                extra.update(reused)
                extra.pop("verification_failed", None)
        # review facts are applied once (``extra.update(review_facts)`` above): a second
        # ``child_review_facts`` call here re-wrote ``delivered_head`` at the row's stale result
        # head and undid the tip refresh (same defect class as the head-keyed verification read).
        # 2026-11-06: the children still running, so the panel can name them
        # (``review_child``/``verification_child`` ids plus their status).
        extra.update(_in_flight_facts(open_by_parent.get(job_id)))
        # One head-keyed read only (2026-11-09): the second call without ``head=`` re-counted at the
        # row's own result head and overwrote the tip's facts (the "a finished verification of the tip
        # never count" defect), so the gate judged stale evidence at the tip for ever.
        current = existing.get(job_id)
        if current is None:
            deadline, escalate = _deadlines(state, now)
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, deadline_at, escalate_at, "
                "target_branch, merged_at, inputs_json, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    state,
                    owner,
                    waiting_for,
                    now,
                    deadline,
                    escalate,
                    row.get("base_branch"),
                    now if state == "merged" else None,
                    json.dumps(extra, sort_keys=True) if extra else None,
                    now,
                ),
            )
            counts["inserted"] += 1
        elif current[0] != state:
            deadline, escalate = _deadlines(state, now)
            # 2026-11-06: the tick that first sees the delivered head as an
            # ancestor is when it merged. A row leaving "merged" keeps the stamp
            # it earned, so the 24 h count never loses a real merge.
            await conn.execute(
                "UPDATE lifecycle SET state = ?, owner = ?, waiting_for = ?, entered_at = ?, deadline_at = ?, "
                "escalate_at = ?, inputs_json = ?, merged_at = ?, updated_at = ? WHERE job_id = ?",
                (
                    state,
                    owner,
                    waiting_for,
                    now,
                    deadline,
                    escalate,
                    json.dumps(extra, sort_keys=True) if extra else None,
                    now if state == "merged" else None,
                    now,
                    job_id,
                ),
            )
            counts["state_changed"] += 1
        else:
            # same state: refresh the facts a decide run reads, keep entered_at.
            # A row that is merged and has no stamp yet earns one now (it was
            # merged before this column existed, or the stamp was cleared).
            await conn.execute(
                "UPDATE lifecycle SET inputs_json = ?, merged_at = CASE WHEN state = 'merged' "
                "THEN COALESCE(merged_at, ?) ELSE merged_at END, updated_at = ? WHERE job_id = ?",
                (json.dumps(extra, sort_keys=True) if extra else None, now, now, job_id),
            )
            counts["refreshed"] += 1
    return counts


async def lifecycle_rows(conn) -> list[dict[str, Any]]:
    """The rows a decide function reads: lifecycle columns plus ``repo``/``submitter``.

    ``repo`` comes from the lane whose target is the row's branch (the
    ``merge_lanes`` table is the only repo roster the control plane owns);
    the job row's ``base_branch`` seeds ``target_branch`` at backfill.

    ``lifecycle`` carries the bus facts the decisions need (``target_branch`` is
    seeded from the job's base branch at insert and moved by a retarget), so a
    tick never joins the bus's own ``jobs`` table: the runner reads the bus over
    HTTP only.
    """
    cursor = await conn.execute(
        "SELECT job_id, state, entered_at, triage_class, review_rounds, owner, waiting_for, target_branch, "
        "merged_at, inputs_json FROM lifecycle ORDER BY job_id"
    )
    names = (
        "job_id",
        "state",
        "entered_at",
        "triage_class",
        "review_rounds",
        "owner",
        "waiting_for",
        "target_branch",
        "merged_at",
        "inputs_json",
    )
    lanes = await _load_lanes(conn)
    hints = await _repo_hints(conn)
    rows = []
    for raw in await _fetchall(cursor):
        row = dict(zip(names, tuple(raw), strict=True))
        # the repo the bus row named when the row was first seen; a row seen
        # before that lands in the lane whose target is its branch, else "".
        row["repo"] = hints.get(str(row["job_id"]), "") or next(
            (lane.name for lane in lanes.values() if lane.is_target(str(row.get("target_branch") or ""))), ""
        )
        row["submitter"] = ""
        try:
            facts = json.loads(row.pop("inputs_json") or "{}")
        except (TypeError, ValueError):
            facts = {}
        if isinstance(facts, dict):
            row.update({name: None for name in EXTRA_COLUMNS})
            row.update(facts)
        rows.append(row)
    return rows


#: The dashboard's per-lane counts (``static/dashboard.js`` ``LANE_STATES``), in
#: the order the panel shows them. ``in_review``/``checking`` report work that is
#: RUNNING (a claimed review/verify child); ``merged_24h`` counts rows whose
#: delivered head became an ancestor of the lane target inside the window.
LANE_COUNTS = ("waiting_review", "in_review", "checking", "ready", "merged_24h")
MERGED_WINDOW_S = 86400.0


def _add_in_flight(bucket: list[str], child_id: Any, child_ids: Any) -> None:
    """Add one row's running child ids to a lane's in-flight list (no duplicates)."""
    ids = [str(child) for child in (child_ids if isinstance(child_ids, list) else []) if child]
    if child_id:
        ids.append(str(child_id))
    for job_id in ids:
        if job_id not in bucket:
            bucket.append(job_id)


def lane_summary(
    rows: Iterable[Mapping[str, Any]],
    *,
    targets: Mapping[str, str] | None = None,
    now: float,
) -> dict[str, dict[str, Any]]:
    """Per-lane counts and the ids of the child jobs still running, from lifecycle rows.

    2026-11-06: the operator's panel said "13 waiting for review, 0 fix in
    progress, 0 checking, 0 ready to merge ... merged 24 h 0" while seven
    claimed ``verify:``/``review:`` children were running and the merge train
    had fast-forwarded two lanes that day. Both were invisible because nothing
    turned lifecycle rows into the counts the panel renders:

    * ``state`` -> the count it belongs to (``awaiting_review`` ->
      ``waiting_review``, ``in_review`` -> ``in_review``, ``checking`` ->
      ``checking``, ``merge_ready`` -> ``ready``);
    * ``in_flight.review`` / ``in_flight.verify`` -- the child job ids the row's
      facts name (``review_child`` / ``verification_child``), so the panel can
      show WHAT is running and on which host, not just a number;
    * ``merged_24h`` -- rows stamped ``merged_at`` inside the window. The stamp
      is written by ``backfill_lifecycle`` when the delivered head first reads
      as an ancestor of the lane target (``_UNMERGED_CACHE`` already answers
      that question), which is the merge train's fast-forward, whether or not
      the old merge path stamped the row.

    ``targets`` maps a lane name (a repo) to its target branch; it is only used
    to place a row whose ``repo`` is empty on the lane whose target is its own
    ``target_branch``. A row with no lane is left to the caller: nothing is
    invented for a repo the lanes do not name.
    """
    targets = dict(targets or {})
    by_target = {target: name for name, target in targets.items() if target}
    out: dict[str, dict[str, Any]] = {}
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        # A child row is in the same lane as its parent (it carries the same
        # repo) and would be counted twice: once as its parent's in-flight job
        # and once as a row of its own. The panel's counts are rows waiting for
        # a decision, so a review/verify child is never one.
        if str(row.get("parent_job_id") or ""):
            continue
        lane = str(row.get("repo") or "") or by_target.get(str(row.get("target_branch") or ""), "")
        if not lane:
            continue
        lane_row = out.setdefault(
            lane,
            {
                "repo": lane,
                "target": targets.get(lane, ""),
                "counts": dict.fromkeys(LANE_COUNTS, 0),
                "in_flight": {"review": [], "verify": []},
            },
        )
        state = str(row.get("state") or "")
        if state == "awaiting_review":
            lane_row["counts"]["waiting_review"] += 1
        elif state == "in_review":
            lane_row["counts"]["in_review"] += 1
        elif state == "checking":
            lane_row["counts"]["checking"] += 1
        elif state == "merge_ready":
            lane_row["counts"]["ready"] += 1
        if state == "merged":
            merged_at = _as_number(row.get("merged_at"))
            if merged_at is not None and 0 <= float(now) - merged_at <= MERGED_WINDOW_S:
                lane_row["counts"]["merged_24h"] += 1
        # a running child is named by its OWN id: the panel's question is what is
        # running, and the row it belongs to is the row's job_id.
        if row.get("review_in_flight") is True:
            _add_in_flight(lane_row["in_flight"]["review"], row.get("review_child"), row.get("review_child_ids"))
        if row.get("verification_in_flight") is True:
            _add_in_flight(
                lane_row["in_flight"]["verify"], row.get("verification_child"), row.get("verification_child_ids")
            )
    for lane_row in out.values():
        for bucket in lane_row["in_flight"].values():
            bucket.sort()
    return out


async def _remember_repo(conn, job_id: str, repo: str, *, now: float) -> None:
    """Record the repo the bus row named, beside the lifecycle row (one per job)."""
    for statement, args in (
        (
            "INSERT OR REPLACE INTO lifecycle_repo (job_id, repo, updated_at) VALUES (?, ?, ?)",
            (job_id, repo, now),
        ),
    ):
        await conn.execute(statement, args)


async def _repo_hints(conn) -> dict[str, str]:
    """job_id -> repo, as recorded when the row was first seen.

    A lifecycle row has no repo column, so the first sighting keeps it here:
    the bus row names its repo, and every later tick (and every decide) reads
    it back instead of guessing from a branch that two lanes may share.
    """
    try:
        rows = await _fetchall(await conn.execute("SELECT job_id, repo FROM lifecycle_repo"))
    except Exception:  # noqa: BLE001 - no store, no hints
        return {}
    return {str(job): str(repo) for job, repo in rows if job and repo}


async def _load_lanes(conn) -> dict[str, Any]:
    """``merge_lanes.load_lanes`` over an aiosqlite connection (it takes a sync one)."""
    try:
        cursor = await conn.execute(SELECT_LANES)
        fetched = await _fetchall(cursor)
    except Exception:  # noqa: BLE001 - a store without the lane table has no lanes
        return {}
    # ``SELECT *`` mapped by column name: a table not migrated yet still loads (default policy)
    return lanes_from_rows(cursor.description, fetched)


#: A merge decision's response names the sha the target moved to; a refresh or a merged-tree verification moved
#: nothing, so neither counts against the lane's hourly cap.  An already-merged settlement (2026-11-11) moved
#: nothing either: the target already held the head.
_MOVED_NOTHING_KEYS = ("refresh_submitted", "merged_tree_verification_submitted")
_NOT_A_MERGE_KEYS = (*_MOVED_NOTHING_KEYS, "already_merged")

#: How far back the train's own merges are read as merged proof (the reviewer's settlement window).
MERGE_SETTLE_WINDOW_S = 7 * 86400.0


async def merge_settlements(conn, *, now: float, window_s: float = MERGE_SETTLE_WINDOW_S) -> dict[str, str]:
    """``job_id -> target sha`` for the rows the live merge train proved merged (2026-11-11).

    Two records count, both ``merge_train``/``merge`` rows with ``mode='live'`` and ``executed: true``: a merge
    the train performed (the response names ``sha``, the sha the target moved to, and no refresh/verification
    key) and an already-merged settlement (``merged_settled``: the handler found the delivered head, or the
    branch tip, already in the target at ``expected_old``).  Either is proof the head is in the target, read by
    the backfill where the port's ancestry check did not run this tick.  The port's own DEFINITE answer always
    wins over this record (a branch that gained commits after its merge is unmerged again).  Never raises.
    """
    try:
        cursor = await conn.execute(
            "SELECT job_id, outcome_json FROM decisions WHERE loop = 'merge_train' AND action = 'merge' "
            "AND mode = 'live' AND created_at >= ? ORDER BY created_at",
            (float(now) - float(window_s),),
        )
        fetched = await _fetchall(cursor)
    except Exception as exc:  # noqa: BLE001 - no settlement read: the derivation is unchanged
        LOGGER.warning("merge settlements not read: %s", _error_text(exc))
        return {}
    out: dict[str, str] = {}
    for job_id, raw in fetched:
        outcome = _result_dict(raw)
        if outcome.get("executed") is not True:
            continue
        response = outcome.get("response") if isinstance(outcome.get("response"), Mapping) else {}
        if any(response.get(key) for key in _MOVED_NOTHING_KEYS):
            continue
        if response.get("merged_settled") is True:
            sha = str(response.get("expected_old") or "").strip().lower()
        else:
            sha = str(response.get("sha") or "").strip().lower()
        if sha:
            out[str(job_id)] = sha
            for member in response.get("merged_via_batch", []):
                out[str(member)] = sha
    return out


async def lane_merges_last_hour(conn, *, now: float, window_s: float | None = None) -> dict[str, int]:
    """``{lane: merges}`` the live merge train landed in the rolling window, from the durable decisions table.

    Survives a runner restart (the in-memory refresh cap did not: 2026-11-07). A merge is a ``live`` row of
    ``merge_train``/``merge`` whose response is executed and names the sha the target moved to.
    """
    approvals_mod = importlib.import_module("hive.cp.approvals")
    window = float(window_s if window_s is not None else approvals_mod.LANE_MERGE_WINDOW_S)
    cursor = await conn.execute(
        "SELECT inputs_json, outcome_json FROM decisions WHERE loop = 'merge_train' AND action = 'merge' "
        "AND mode = 'live' AND created_at >= ?",
        (float(now) - window,),
    )
    counts: dict[str, int] = {}
    for inputs_json, outcome_json in await _fetchall(cursor):
        try:
            inputs = json.loads(inputs_json or "{}")
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        if not isinstance(outcome, Mapping) or outcome.get("executed") is not True:
            continue
        if not isinstance(inputs, Mapping):
            continue  # a malformed row is skipped, never the whole count
        response = outcome.get("response") if isinstance(outcome.get("response"), Mapping) else {}
        if not response.get("sha") or any(response.get(key) for key in _NOT_A_MERGE_KEYS):
            continue
        lane = str(inputs.get("lane") or inputs.get("repo") or "")
        if lane:
            counts[lane] = counts.get(lane, 0) + max(1, len(response.get("merged_via_batch", [])))
    return counts


async def merged_verifications(conn, *, now: float, window_s: float | None = None) -> dict[str, int]:
    """``{job_id: merged-tree verifications submitted}`` in the rolling window (durable, like the refresh cap)."""
    train = importlib.import_module("hive.cp.live_mergetrain")
    window = float(window_s if window_s is not None else train.MERGED_VERIFY_WINDOW_S)
    cursor = await conn.execute(
        "SELECT job_id, outcome_json FROM decisions WHERE loop = 'merge_train' AND action = 'merge' "
        "AND mode = 'live' AND created_at >= ?",
        (float(now) - window,),
    )
    counts: dict[str, int] = {}
    for job_id, outcome_json in await _fetchall(cursor):
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        response = outcome.get("response") if isinstance(outcome, Mapping) else None
        if isinstance(response, Mapping) and response.get("merged_tree_verification_submitted"):
            for member in set(response.get("verification_members") or [str(job_id)]):
                counts[str(member)] = counts.get(str(member), 0) + 1
    return counts


async def loop_mode(conn, loop: str, now: float) -> str:
    """The loop's mode; a loop with no row is created OFF (the runtime default)."""
    mode, _budget, _used, _window = await _begin_tick(conn, loop, now)
    await conn.commit()
    return str(mode)


def _decision_key(job_id: Any, rule: str, action: str, inputs: Any) -> tuple[Any, ...]:
    """What makes one decision the same decision as another.

    A job-scoped decision is identified by ``(job, rule, action)``. A LOOP-level
    decision (no job) is identified by its inputs too: three pool hosts share
    rule and action, and collapsing them would lose two of the three targets.
    """
    base = (job_id, rule, action)
    if job_id is not None:
        return base
    if isinstance(inputs, str):
        try:
            payload = json.loads(inputs or "{}")
        except (TypeError, ValueError):
            payload = {}
    else:
        payload = inputs or {}
    return base + (json.dumps(payload, sort_keys=True, default=str),)


async def recent_decision_keys(conn, loop: str, since: float) -> set[tuple[Any, ...]]:
    """The :func:`_decision_key` keys ``loop`` recorded since ``since``.

    The dedup window, not "the latest run": a batch larger than the per-tick
    cap used to rotate its tail back in as "new" on the next tick, so the same
    unchanged observation was written every two minutes (INBOX 29).
    """
    return set(await recent_decision_key_times(conn, loop, since))


async def recent_decision_key_times(conn, loop: str, since: float) -> dict[tuple[Any, ...], float]:
    """:func:`_decision_key` -> the newest ``created_at`` ``loop`` recorded for it since ``since``."""
    cursor = await conn.execute(
        "SELECT job_id, rule, action, inputs_json, created_at FROM decisions WHERE loop = ? AND created_at >= ? "
        "AND mode IN ('live', 'dry_run')",
        (loop, float(since)),
    )
    out: dict[tuple[Any, ...], float] = {}
    for row in await _fetchall(cursor):
        key = _decision_key(row[0], row[1], row[2], row[3])
        stamp = float(row[4] or 0.0)
        if stamp > out.get(key, float("-inf")):
            out[key] = stamp
    return out


def is_settled_observation(decision: Mapping[str, Any]) -> bool:
    """A ``wait`` about a row in a terminal lifecycle state: the same fact every tick until the row moves.

    Only a wait: a question (``ask_human`` / ``decision_pending``) is the decision logic's and keeps the hour.
    """
    if str(decision.get("action") or "") != "wait":
        return False
    inputs = decision.get("inputs") if isinstance(decision.get("inputs"), Mapping) else {}
    if str(inputs.get("state") or "") in SETTLED_STATES:
        return True
    rule = str(decision.get("rule") or "")
    return rule == "terminal" or (rule.startswith("orphan_failure:") and rule.endswith((":leave", ":hold")))


def decisions_retention_days(env=None) -> float:
    """``HIVE_CP_DECISIONS_RETENTION_DAYS``; unset/blank/unparsable keeps 7."""
    import os

    raw = str((os.environ if env is None else env).get(DECISIONS_RETENTION_ENV) or "").strip()
    try:
        days = float(raw)
    except (TypeError, ValueError):
        return DEFAULT_DECISIONS_RETENTION_DAYS
    return days if days > 0 else DEFAULT_DECISIONS_RETENTION_DAYS


def store_alert_bytes(env=None) -> int:
    """``HIVE_CP_DB_ALERT_BYTES``; unset/blank/unparsable keeps 512 MiB."""
    import os

    raw = str((os.environ if env is None else env).get(STORE_ALERT_ENV) or "").strip()
    try:
        value = int(float(raw))
    except (TypeError, ValueError):
        return DEFAULT_STORE_ALERT_BYTES
    return value if value > 0 else DEFAULT_STORE_ALERT_BYTES


def _positive_env(name: str, default: float, env=None) -> float:
    """A positive finite number from ``name``; unset, blank, unparsable or not positive keeps ``default``."""
    import math

    raw = str((os.environ if env is None else env).get(name) or "").strip()
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return float(default)
    return value if value > 0 and math.isfinite(value) else float(default)


def decisions_max_rows(env=None) -> int:
    """``HIVE_CP_DECISIONS_MAX_ROWS``; unset/blank/unparsable keeps 1,500,000."""
    return int(_positive_env(DECISIONS_MAX_ROWS_ENV, DEFAULT_DECISIONS_MAX_ROWS, env))


def store_prune_budget_s(env=None) -> float:
    """``HIVE_CP_STORE_PRUNE_BUDGET_S``; unset/blank/unparsable keeps 3 s."""
    return _positive_env(STORE_PRUNE_BUDGET_ENV, DEFAULT_STORE_PRUNE_BUDGET_S, env)


def store_vacuum_pages(env=None) -> int:
    """``HIVE_CP_STORE_VACUUM_PAGES``; unset/blank/unparsable keeps 8192 (32 MiB at 4 KiB pages)."""
    return int(_positive_env(STORE_VACUUM_PAGES_ENV, DEFAULT_STORE_VACUUM_PAGES, env))


def transitions_keep_days(env=None) -> float:
    """``HIVE_CP_TRANSITIONS_KEEP_DAYS``; unset/blank/unparsable keeps 30."""
    return _positive_env(TRANSITIONS_KEEP_DAYS_ENV, DEFAULT_TRANSITIONS_KEEP_DAYS, env)


async def decisions_cutoff(conn, *, now: float, days: float | None = None, max_rows: int | None = None) -> float:
    """The ``created_at`` below which decisions go: the age window, raised by the row cap but never past 48 h.

    The row cap reads the newest rowid and the row ``max_rows`` below it (one O(log n) lookup: rows are only
    appended, and pruning only takes the oldest). The cap is a ceiling: a rowid gap only keeps fewer rows, and
    nothing younger than :data:`DECISIONS_MIN_KEEP_S` is ever taken by it.
    """
    keep_days = decisions_retention_days() if days is None else float(days)
    cutoff = float(now) - keep_days * 86400.0
    cap = decisions_max_rows() if max_rows is None else int(max_rows)
    if cap > 0:
        top = await _fetchall(await conn.execute("SELECT max(rowid) FROM decisions"))
        top_id = top[0][0] if top else None
        if top_id is not None and int(top_id) > cap:
            edge = await _fetchall(
                await conn.execute(
                    "SELECT created_at FROM decisions WHERE rowid <= ? ORDER BY rowid DESC LIMIT 1",
                    (int(top_id) - cap,),
                )
            )
            if edge and edge[0][0] is not None:
                import math

                # the edge row itself goes too (``created_at < cutoff``): exactly ``cap`` rows stay above it
                past_edge = math.nextafter(float(edge[0][0]), math.inf)
                cutoff = max(cutoff, min(past_edge, float(now) - DECISIONS_MIN_KEEP_S))
    return cutoff


async def prune_decisions(
    conn,
    *,
    now: float,
    days: float | None = None,
    batch: int = DECISIONS_PRUNE_BATCH,
    cutoff: float | None = None,
) -> int:
    """Delete one batch of decisions older than the retention window (or below ``cutoff`` when given).

    Bounded on purpose: the tick keeps running (no VACUUM here, the file is
    reused) and repeated ticks drain the backlog.
    """
    if cutoff is None:
        keep_days = decisions_retention_days() if days is None else float(days)
        cutoff = float(now) - keep_days * 86400.0
    cursor = await conn.execute(
        "DELETE FROM decisions WHERE id IN (SELECT id FROM decisions WHERE created_at < ? LIMIT ?)",
        (float(cutoff), int(batch)),
    )
    return int(cursor.rowcount or 0)


async def prune_decisions_bounded(
    conn,
    *,
    now: float,
    deadline: float,
    clock: Callable[[], float] = time.monotonic,
    batch: int = DECISIONS_PRUNE_BATCH,
    max_batches: int = DECISIONS_PRUNE_MAX_BATCHES,
) -> dict[str, Any]:
    """Batches of :func:`prune_decisions` (age + row cap), each committed, until done, ``max_batches`` or ``deadline``."""
    out: dict[str, Any] = {"deleted": 0, "batches": 0, "done": False}
    cutoff = await decisions_cutoff(conn, now=now)
    out["cutoff_at"] = cutoff
    while out["batches"] < max_batches:
        gone = await prune_decisions(conn, now=now, batch=batch, cutoff=cutoff)
        await conn.commit()
        out["deleted"] += gone
        out["batches"] += 1
        if gone < batch:
            out["done"] = True
            break
        if clock() >= deadline:
            break
        await asyncio.sleep(0)
    return out


async def prune_transitions_bounded(
    conn,
    *,
    now: float,
    deadline: float,
    clock: Callable[[], float] = time.monotonic,
    days: float | None = None,
    batch: int = TRANSITIONS_PRUNE_BATCH,
    max_batches: int = DECISIONS_PRUNE_MAX_BATCHES,
) -> dict[str, Any]:
    """Age-only retention for ``lifecycle_transitions``, batched and committed per batch like the decisions prune.

    The table has no retention of its own: the triggers append a row per state change and nothing read
    further back than 26 h, yet nothing deleted. ``idx_lifecycle_transitions_at`` serves the cutoff.
    """
    keep_days = transitions_keep_days() if days is None else float(days)
    cutoff = float(now) - keep_days * 86400.0
    out: dict[str, Any] = {"deleted": 0, "batches": 0, "done": False, "cutoff_at": cutoff}
    while out["batches"] < max_batches:
        cursor = await conn.execute(
            "DELETE FROM lifecycle_transitions WHERE rowid IN "
            "(SELECT rowid FROM lifecycle_transitions WHERE at < ? LIMIT ?)",
            (cutoff, int(batch)),
        )
        await conn.commit()
        gone = max(0, int(cursor.rowcount or 0))
        out["deleted"] += gone
        out["batches"] += 1
        if gone < batch:
            out["done"] = True
            break
        if clock() >= deadline:
            break
        await asyncio.sleep(0)
    return out


async def incremental_vacuum(conn, *, pages: int | None = None) -> dict[str, Any]:
    """Hand free pages back to the filesystem, a bounded number per tick, when the store allows it.

    Only a store in ``auto_vacuum = INCREMENTAL`` (2) can; the one-time reclaim sets it. Below the slack the
    free pages are left for the next inserts to reuse (shrinking them away just to grow again is churn).
    """
    mode = await _fetchall(await conn.execute("PRAGMA auto_vacuum"))
    free = await _fetchall(await conn.execute("PRAGMA freelist_count"))
    out: dict[str, Any] = {
        "auto_vacuum": int(mode[0][0]) if mode else None,
        "free_pages": int(free[0][0]) if free else 0,
    }
    if out["auto_vacuum"] != 2 or out["free_pages"] <= STORE_FREE_SLACK_PAGES:
        out["vacuumed_pages"] = 0
        return out
    count = store_vacuum_pages() if pages is None else max(1, int(pages))
    count = min(count, out["free_pages"] - STORE_FREE_SLACK_PAGES)
    await _fetchall(await conn.execute(f"PRAGMA incremental_vacuum({int(count)})"))
    await conn.commit()
    out["vacuumed_pages"] = count
    return out


async def store_size_bytes(conn) -> int:
    """The store's size in bytes (page_count x page_size); 0 when unreadable."""
    try:
        pages = await _fetchall(await conn.execute("PRAGMA page_count"))
        size = await _fetchall(await conn.execute("PRAGMA page_size"))
        return int(pages[0][0]) * int(size[0][0])
    except Exception:  # noqa: BLE001 - a size read never fails a tick
        return 0


async def check_store_size(conn, *, now: float = 0.0, threshold: int | None = None) -> dict[str, Any]:
    """The store's size and whether it is over the alert threshold."""
    del now  # the tick's clock; the reading itself is now
    limit = store_alert_bytes() if threshold is None else int(threshold)
    size = await store_size_bytes(conn)
    out = {"bytes": size, "alert_bytes": limit, "alert": size > limit}
    try:
        free = await _fetchall(await conn.execute("PRAGMA freelist_count"))
        page = await _fetchall(await conn.execute("PRAGMA page_size"))
        out["free_bytes"] = int(free[0][0]) * int(page[0][0])  # pruned pages the file still holds
    except Exception:  # noqa: BLE001 - a size read never fails a tick
        pass
    return out


async def _store_housekeeping(
    conn, *, now: float, clock: Callable[[], float] = time.monotonic, budget_s: float | None = None
) -> dict[str, Any]:
    """Bounded retention once per tick and a report of the store (INBOX 29; 2026-11-11).

    decisions (age + row cap, batched) and the decision log (:func:`hive.cp.decision_log.prune`: age + row
    cap, whole ticks) share one wall-clock budget; every DELETE batch commits on its own, so the write
    lock is never held for more than one batch. Before 2026-11-11 nothing pruned the decision log at all
    and the store reached 18.7 GB in a day. Housekeeping never fails a tick.
    """
    global _last_size_alert
    from hive.cp import decision_log

    budget = store_prune_budget_s() if budget_s is None else float(budget_s)
    deadline = clock() + budget
    out: dict[str, Any] = {"pruned": 0}
    try:
        decisions = await prune_decisions_bounded(conn, now=now, deadline=deadline, clock=clock)
        out["pruned"] = decisions["deleted"]
        out["decisions_prune"] = decisions
    except Exception as exc:  # noqa: BLE001 - housekeeping never fails a tick
        out["prune_error"] = _error_text(exc)
        with contextlib.suppress(Exception):
            await conn.rollback()
    try:
        out["decision_log_prune"] = await decision_log.prune(
            conn, now, budget_s=max(0.0, deadline - clock()), clock=clock
        )
        out["decision_log_pruned"] = int(out["decision_log_prune"].get("deleted") or 0)
    except Exception as exc:  # noqa: BLE001
        out["decision_log_prune_error"] = _error_text(exc)
    try:
        out["transitions_prune"] = await prune_transitions_bounded(conn, now=now, deadline=deadline, clock=clock)
    except Exception as exc:  # noqa: BLE001
        out["transitions_prune_error"] = _error_text(exc)
        with contextlib.suppress(Exception):
            await conn.rollback()
    try:
        out["vacuum"] = await incremental_vacuum(conn)
    except Exception as exc:  # noqa: BLE001
        out["vacuum_error"] = _error_text(exc)
        with contextlib.suppress(Exception):
            await conn.rollback()
    try:
        out.update(await check_store_size(conn, now=now))
    except Exception as exc:  # noqa: BLE001
        out["size_error"] = _error_text(exc)
    if out.get("alert") and float(now) - _last_size_alert >= SIZE_ALERT_INTERVAL_S:
        _last_size_alert = float(now)
        LOGGER.warning(
            "control-plane store is %d bytes (alert at %d); retention pruning may be behind "
            "(decisions done=%s, decision_log done=%s); a file that stays large after pruning needs the "
            "one-time reclaim (scripts/cp_store_reclaim.py)",
            int(out.get("bytes") or 0),
            int(out.get("alert_bytes") or 0),
            (out.get("decisions_prune") or {}).get("done"),
            (out.get("decision_log_prune") or {}).get("done"),
        )
    return out


async def record_decisions(
    conn,
    loop: str,
    decisions: list[dict[str, Any]],
    *,
    now: float,
    budget: int | None = None,
    used: int | None = None,
    window_start: float | None = None,
) -> dict[str, Any]:
    """Record the new decisions within the budget, then heartbeat. dry_run only.

    The tick state (``budget``, ``used``, ``window_start``) is opened here by
    default. A caller that already holds an open transaction on ``conn`` --
    the live executor, whose tick began one -- passes it in: SQLite does not
    nest ``BEGIN``, and one tick must be one transaction so its decisions, its
    budget spend and its heartbeat are committed together or not at all.
    """
    if budget is None or used is None:
        mode, budget, used, window_start = await _begin_tick(conn, loop, now)
        if mode == "off":
            await conn.commit()
            return {"mode": mode, "recorded": 0, "budget_exhausted": False}
    # keys of the long window with their newest stamp: a settled observation (a terminal row's park) is one
    # row per SETTLED_OBSERVATION_DEDUP_WINDOW_S, everything else one per DECISION_DEDUP_WINDOW_S (2026-11-11)
    long_since = float(now) - max(DECISION_DEDUP_WINDOW_S, SETTLED_OBSERVATION_DEDUP_WINDOW_S)
    recorded = await recent_decision_key_times(conn, loop, long_since)
    #: what each job is already observed waiting FOR in this window. An
    #: observation (a non-action like the park) is one row per job and action,
    #: whichever rule speaks (the 2026-11-10 cap pin): the engine's default
    #: park and the v2 table's classification of the same wait are one
    #: observation, not two keys to alternate between -- the alternation ate
    #: the per-tick cap that belongs to rows nobody answered. A real action
    #: keeps its ``(job, rule, action)`` identity: a changed placement is a
    #: new decision (``test_a_changed_placement_records_a_new_decision``).
    observed: dict[tuple[Any, Any], float] = {}
    for key, stamp in recorded.items():
        if key and key[0] is not None:
            pair = (key[0], key[2])
            observed[pair] = max(stamp, observed.get(pair, float("-inf")))
    fresh: list[dict] = []
    for decision in decisions:
        window = SETTLED_OBSERVATION_DEDUP_WINDOW_S if is_settled_observation(decision) else DECISION_DEDUP_WINDOW_S
        since = float(now) - window
        key = _decision_key(decision.get("job_id"), decision["rule"], decision["action"], decision.get("inputs"))
        if recorded.get(key, float("-inf")) >= since:
            continue
        job_id = decision.get("job_id")
        if (
            job_id is not None
            and not is_action(decision["action"])
            and observed.get((job_id, decision["action"]), float("-inf")) >= since
        ):
            continue  # the row's standing observation already answers for this wait
        recorded[key] = float(now)  # the same key twice in one batch is one observation
        if job_id is not None:
            observed[(job_id, decision["action"])] = float(now)
        fresh.append(decision)
    # The cap is applied here, before ``new_decisions`` is counted, so this
    # function must remember whether it truncated or a caller cannot tell a
    # capped tick from one where every entry was deduped away.
    capped = len(fresh) > MAX_DECISIONS_PER_TICK
    new = fresh[:MAX_DECISIONS_PER_TICK]
    remaining = max((budget or 0) - (used or 0), 0)
    take = []
    for decision in new:
        if is_action(decision["action"]):
            if remaining <= 0:
                continue  # the budget is for actions; the rest wait for the next window
            remaining -= 1
        take.append(decision)
    for decision in take:
        # ``mode_override`` is the live-mode policy's verdict on this row (the
        # lane-B guard): a refused decision is recorded as an observation, so
        # nothing downstream can mistake it for an action that ran.
        decision_mode = str(decision.get("mode_override") or "dry_run")
        await _insert_decision(
            conn,
            job_id=decision.get("job_id"),
            loop=loop,
            rule=str(decision["rule"]),
            action=str(decision["action"]),
            tier=str(decision.get("tier") or "automatic"),
            mode=decision_mode,
            inputs=decision.get("inputs") or {},
            outcome={"dry_run": decision_mode != "live", **dict(decision.get("outcome") or {})},
            timestamp=now,
        )
    used = (used or 0) + sum(1 for decision in take if is_action(decision["action"]))
    await _heartbeat(conn, loop, used, window_start if window_start is not None else now, now)
    await conn.commit()
    return {
        "mode": "dry_run",
        "recorded": len(take),
        # what this tick could not write: an entry the per-tick cap dropped is
        # as much "not everything fitted" as one the budget could not pay for,
        # and NONE of it may pass silently (see live_executor.execute).
        "new_decisions": len(fresh),
        # ``capped``: the per-tick cap dropped entries (its own condition,
        # counted separately so a caller can tell it from the action budget).
        "capped": capped,
        "budget_exhausted": len(take) < len(new),
        "actions_in_window": used,
    }


# ---------------------------------------------------------------------------
# Per-loop decisions: pure helpers over the lifecycle rows.
# ---------------------------------------------------------------------------


def _disposition() -> Any:
    return importlib.import_module("hive.cp.disposition")


def _triage_or_unknown(name: Any) -> Any:
    engine = _disposition()
    try:
        return engine.Triage(str(name)) if name else engine.Triage.UNKNOWN
    except ValueError:
        return engine.Triage.UNKNOWN


def _state_or_none(name: Any) -> Any:
    """A lifecycle state from a name, else ``None`` (a fact, never a guess)."""
    if not name:
        return None
    try:
        return _disposition().State(str(name))
    except ValueError:
        return None


def facts_for(row: Mapping[str, Any], *, now: float) -> Any:
    """``RowFacts`` for one lifecycle row from the columns the bus holds."""
    engine = _disposition()
    entered = float(row.get("entered_at") or now)
    cost = row.get("total_cost")
    return engine.RowFacts(
        job_id=str(row["job_id"]),
        state=engine.State(str(row["state"])),
        age_min=max(now - entered, 0.0) / 60.0,
        review_rounds=int(row.get("review_rounds") or 0),
        submitter=str(row.get("submitter") or "operator"),
        # the class the loop decided on (``triage_class``), then the two
        # 2026-11-04 rules' own: a proven superseded row, or a run whose
        # worker/daemon fault says the author never ran.
        triage=_triage_or_unknown(row.get("triage_class")),
        # superseded work: unknown stays None unless the runner proved it
        # (ancestor_check) or found a newer terminal row.
        head_merged_into_target=_flag_or_none(row.get("head_merged_into_target")),
        content_landed=_flag_or_none(row.get("content_landed")),
        newer_row_state=_state_or_none(row.get("newer_row_state")),
        superseded_by_job=row.get("superseded_by_job") or None,
        # kernel/image series (2026-11-07): the lane class and the landed newer row
        repo_class=str(row.get("repo_class") or "normal"),
        newer_row_landed=_flag_or_none(row.get("newer_row_landed")),
        superseded_by_landed_job=row.get("superseded_by_landed_job") or None,
        superseded_by_sha=row.get("superseded_by_sha") or None,
        # worker/daemon faults (2026-11-04)
        claimed_host=str(row.get("claimed_host") or "") or None,
        daemon_fault_evidence=(
            engine.daemon_fault_evidence(row.get("failure_text"), total_cost=cost) if row.get("failure_text") else None
        ),
        host_faults_1h=int(row.get("host_faults_1h") or 0),
        # lineage (2026-11-05): the branch and the result text the rule reads
        head_branch=str(row.get("head_branch") or "") or None,
        failure_text=row.get("failure_text") or None,
        # delivered / productive run facts (2026-11-05): the cleanup-noise and
        # route-unproductive rules read only these.
        author_elapsed_s=(row["author_elapsed_s"] if isinstance(row.get("author_elapsed_s"), (int, float)) else None),
        author_changed_nothing=_flag_or_none(row.get("author_changed_nothing")),
        delivered_remote_verified=_flag_or_none(row.get("delivered_remote_verified")),
        final_verdict=str(row.get("final_verdict") or "") or None,
        output_tail=str(row.get("output_tail") or "") or None,
        claimed_model=str(row.get("claimed_model") or "") or None,
        # operator 2026-11-08: a live review child means the parent is waiting, never age-stuck
        review_in_flight=str(row.get("review_child_status") or "") in {"queued", "offered", "claimed", "running"},
        # operator 2026-11-09 (00:30Z): the same for the verification child that
        # derives the ``checking`` state; its id and status are the rule's evidence.
        verification_in_flight=str(row.get("verification_child_status") or "")
        in {"queued", "offered", "claimed", "running"},
        verification_child=str(row.get("verification_child") or "") or None,
        verification_child_status=str(row.get("verification_child_status") or "") or None,
        # the bus status, so the two delivered/unproductive rules never re-open
        # a row whose run is over for another reason (cancelled, deployed).
        bus_status=str(row.get("status") or "") or None,
        # the repository: the owner's lane is identified by it (item 15)...
        repo=str(row.get("repo") or "") or None,
        # ...and by the fact the backfill settled from the bus row, which is the
        # only source that answers when the repo column is empty.
        lane_b_excluded=_flag_or_none(row.get("lane_b_excluded")),
        # the ladder facts (2026-11-05): the attempt count and whether the run
        # produced commits -- every attempt-aware rule reads them. A row read
        # straight from the bus (no backfill) answers them from its own result.
        attempts=_attempts_of(row),
        has_commits=_has_commits_of(row),
    )


def _attempts_of(row: Mapping[str, Any]) -> int:
    """The author-attempt count for a lifecycle row (or a raw bus row)."""
    stored = row.get("author_attempts")
    if isinstance(stored, int) and not isinstance(stored, bool):
        return stored
    return int(delivered_run_facts(row)["author_attempts"])


def _has_commits_of(row: Mapping[str, Any]) -> bool:
    """Whether the row delivered commits (False when the row cannot say).

    A lifecycle row carries the fact the backfill settled; a raw bus row is
    answered from its own result, so a direct ``facts_for`` call is not blind.
    """
    if row.get("has_commits") is True:
        return True
    return delivered_run_facts(row)["has_commits"] is True


def _flag_or_none(value: Any) -> bool | None:
    """A tri-state fact from JSON/SQL: True, False, or None for "not known"."""
    if value is None:
        return None
    if isinstance(value, str):
        low = value.strip().lower()
        if low in ("", "none", "unknown", "null"):
            return None
        return low in ("1", "true", "yes", "on")
    return bool(value)


def _merge_review_evidence_ok(row: Mapping[str, Any]) -> bool:
    """Whether the review evidence approves the row (orchestrator 2026-11-11 05:30Z).

    The REVIEW child's ``review_verdict`` decides (``merge_ready`` derives only from an exact-head
    non-author approve, so an explicit approve word is that approve read back).  The parent's
    ``final_verdict`` is the AUTHOR loop's bookkeeping ("reviewer_unavailable" on most delivered
    rows) and NEVER vetoes it -- that stale word is exactly the ``not_review_approved``
    contradiction the drain item names.  A missing review-verdict fact defers to the state
    (operator 2026-11-08 19:15Z: the state IS the approval) -- and so does an UNKNOWN word:
    only explicit reject words refuse and approve words approve, anything else is bookkeeping,
    not a verdict (nemotron review 2026-11-11).
    """
    verdict = str(row.get("review_verdict") or "").strip().lower().replace("-", "_").replace(" ", "_")
    if verdict in MERGE_REJECT_WORDS:
        return False
    if verdict in MERGE_APPROVE_WORDS:
        return True
    return str(row.get("state") or "").strip().lower() == "merge_ready"


def _merge_approvals_meet(row: Mapping[str, Any]) -> bool:
    """Whether the row's approving reviewers meet the row's tier (05:30Z: ``review_policy.approvals_meet``).

    Strength floor, non-author family, advisory approves do not count.  An unnamed or unscored
    approver defers to the state (``hive.review_policy``'s own convention: a model with no score
    is not advisory), so nothing that merges today parks.  2026-11-11 (12:12Z): the models of
    EVERY exact-head approval (``approve_models_at_head``, recorded from all review children) --
    one model alone can never meet a CRITICAL row's ``reviews: 2``, which is what kept those
    rows refused for ever.  Rows predating the fact fall back to the single ``review_model``.
    """
    raw = row.get("approve_models_at_head")
    if isinstance(raw, (list, tuple)):
        named = [str(m or "").strip() for m in raw if str(m or "").strip()]
    else:
        named = [str(raw).strip()] if raw and str(raw).strip() else []
    if not named:
        single = str(row.get("review_model") or "").strip()
        named = [single] if single else []
    if not named or all(review_policy.strength(m) is None for m in named):
        return True
    # the author_model fact is the resolved author (claimed_model then the legacy
    # fallbacks, landed by the backfill); review_author covers rows that predate it
    author = str(row.get("author_model") or "").strip() or review_author(row, {})
    return review_policy.approvals_meet(
        named,
        review_policy.tier_of(row),
        family_of=review_queue.family_of,
        author_families=[review_queue.family_of(author)] if author else [],
    )


def needs_strong_review(row: Mapping[str, Any]) -> bool:
    """A ``merge_ready`` row whose approve at the delivered head is advisory (05:30Z).

    The approve meets the head but not the row's tier floor (or is the author's own family):
    such a row goes back to the reviewer loop for the strong review, not to the merge train.
    A state-derived approve (no verdict bookkeeping) or an unscored model defers to the state;
    a stale approve (verdict head != delivered head) is INBOX 40's re-review, not this.
    """
    if str(row.get("state") or "").strip().lower() != "merge_ready":
        return False
    verdict = str(row.get("review_verdict") or "").strip().lower().replace("-", "_").replace(" ", "_")
    if verdict not in MERGE_APPROVE_WORDS:
        return False
    head = str(row.get("delivered_head") or row.get("head_sha") or "").strip()
    verdict_head = str(row.get("verdict_head") or "").strip()
    if verdict_head and head and not review_verdict.same_sha(verdict_head, head):
        return False
    return not _merge_approvals_meet(row)


#: Standing refusals that the verifier can clear.
OWNED_STANDING_REFUSALS: dict[str, str] = {
    "not_verified_at_head": "verifier (a read-only verification of the delivered head)",
    "verification_not_passed": "verifier (verify_fix: the measured regression at the head becomes one fix job)",
}
RULE_ALREADY_MERGED = "merge_train:already_merged"
RULE_VERIFICATION_CAP = "merge_train:merged_tree_verification_cap"


def _already_merged_entry(row: Mapping[str, Any], lane: Any, target: str) -> dict[str, Any]:
    """The observation for a merge_ready row this tick can already prove merged: nothing to merge."""
    return {
        "job_id": str(row.get("job_id") or ""),
        "rule": RULE_ALREADY_MERGED,
        "action": "wait",
        "tier": "automatic",
        "inputs": {
            "repo": str(row.get("repo") or ""),
            "base_branch": str(row.get("target_branch") or ""),
            "lane": getattr(lane, "name", None),
            "head_branch": str(row.get("head_branch") or ""),
        },
        "outcome": {
            "target": target,
            "reason": f"the delivered head is already in {target!r}: the lifecycle settles the row as merged",
        },
    }


async def decide_merge_lanes(conn, rows: list[dict[str, Any]], *, now: float) -> tuple[list[dict], str | None]:
    """``hive.cp.merge_lanes.decide_retarget`` over the ``merge_ready`` rows."""
    lanes = await _load_lanes(conn)
    if not lanes:
        return [], "merge_lanes is empty; the merge-pass target table has not been loaded"
    settled_merges = await merge_settlements(conn, now=now)
    approvals_mod = importlib.import_module("hive.cp.approvals")
    approvals = await approvals_mod.active(conn, now)
    live_verifier_mod = importlib.import_module("hive.cp.live_verifier")
    suite_gaps: dict[str, str] = {}

    def suite_gap(repo: str) -> str:
        if repo not in suite_gaps:
            suite_gaps[repo] = live_verifier_mod.suite_gap(repo)
        return suite_gaps[repo]

    try:
        merged_1h: dict[str, int] | None = await lane_merges_last_hour(conn, now=now)
    except Exception as exc:  # noqa: BLE001 - an unread count stops standing merges, never lifts the cap
        LOGGER.warning("merge_train lane merge count not read: %s; standing approvals hold", _error_text(exc))
        merged_1h = None
    try:
        verified_24h: dict[str, int] | None = await merged_verifications(conn, now=now)
    except Exception as exc:  # noqa: BLE001 - an unread count submits no merged-tree verification
        LOGGER.warning("merge_train merged-tree verification count not read: %s", _error_text(exc))
        verified_24h = None
    allotted: dict[str, int] = {}
    # One open build row per work item (operator 2026-11-07): a row held by another row of its branch neither
    # merges nor queues a refresh, and the refresh cap is read from the durable decisions table.
    items = importlib.import_module("hive.cp.branch_items")
    train = importlib.import_module("hive.cp.live_mergetrain")
    held = items.holders(rows, now=now)
    expired_holders = items.expired_delivered_holders(rows, now=now)
    try:
        history = await items.refresh_history(conn, rows, now=now, window_s=train.REFRESH_CAP_WINDOW_S)
    except Exception as exc:  # noqa: BLE001 - an unread history leaves the handler's in-memory cap as the guard
        LOGGER.warning("merge_train refresh history not read: %s", _error_text(exc))
        history = {}
    mismatched = await classify_mismatches(conn, rows, lanes, now=now)
    # 2026-11-11: the rows of each auto lane already at the merged-tree verification cap, so the cap asks ONE
    # question per lane (the first capped row carries it) instead of one per row.  Every count is a distinct
    # target tip under a clean candidate (a red merged tree takes the refresh path and never counts), so a
    # lane at the cap is a lane whose target moved under its waiting rows -- most often moved by the train.
    capped_by_lane: dict[str, list[str]] = {}
    # ONE cap per tick, the same value the handler refuses with (HIVE_CP_MERGED_VERIFY_CAP_PER_DAY, default 6)
    verify_cap = train.merged_verify_cap()
    if verified_24h is not None:
        for row in rows:
            lane = lanes.get(str(row.get("repo") or "")) if str(row.get("state") or "") == "merge_ready" else None
            if lane is None or normalise_policy(lane.merge_policy) != "auto":
                continue
            if verified_24h.get(str(row.get("job_id")), 0) >= verify_cap:
                capped_by_lane.setdefault(str(lane.name), []).append(str(row.get("head_branch") or row.get("job_id")))
    cap_asked: dict[str, str] = {}
    out = []
    for row in rows:
        if str(row["state"]) != "merge_ready":
            continue
        job_key = str(row["job_id"])
        if job_key in mismatched:
            # 2026-11-07: a target-mismatched row is classified (retarget / hold / one question), never re-asked
            # every dedup window.  ``None`` is "asked already for this head": emit nothing, so the recorded
            # question stays this job's latest merge_train decision.
            if mismatched[job_key] is not None:
                out.append(mismatched[job_key])
            continue
        lane_now = lanes.get(str(row.get("repo") or ""))
        if (
            lane_now is not None
            and str(row.get("status") or "") == "done"
            and (
                job_key in settled_merges
                or proven_merged(
                    str(row.get("repo") or ""), str(row.get("head_branch") or ""), lane_now.target, now=now
                )
            )
        ):
            # 2026-11-11: a done row this tick can already prove merged (the train's own executed merge or
            # settlement, or the port's fresh branch ancestry) is not decided ``merge`` again: the lifecycle
            # settles it as merged.  A still-open bus row is NOT skipped: its ``merge`` is what closes it.
            out.append(_already_merged_entry(row, lane_now, lane_now.target))
            continue
        decision = decide_retarget(merge_row(row, lanes, now=now), lanes)
        approval = approvals_mod.approval_at(approvals, decision.job_id, now=now)
        tier = decision.tier
        approved_by = None
        # The REVIEW evidence decides (orchestrator 2026-11-11 05:30Z): the child's verdict at the
        # delivered head (``merge_ready`` derives only from an exact-head non-author approve, so the
        # state covers a missing bookkeeping fact -- 2026-11-08).  The parent's ``final_verdict``
        # fact is the AUTHOR loop's verdict ("reviewer_unavailable" on most delivered rows), a
        # different thing: it no longer vetoes the child approve (the ``not_review_approved``
        # contradiction), and the approve must also meet the row's tier floor (``approvals_meet``).
        review_ok = _merge_review_evidence_ok(row)
        approvals_met = _merge_approvals_meet(row)
        is_merge = str(decision.action) == "merge"
        policy = normalise_policy(decision.policy) if decision.lane else None
        standing_refused: str | None = None
        if is_merge and needs_strong_review(row):
            # 05:30Z: a Gemma-strength approve on a heavy row must not merge -- the row goes back to
            # the reviewer loop for the strong review, not to the merge train (not even a click).
            standing_refused = "advisory_approve_needs_strong_review"
            tier = "automatic"
        elif is_merge and policy == "never":
            # the lane never merges through the train, not even with a click
            tier = "needs_approval"
        elif approval is not None and (is_merge or str(tier) == "needs_approval"):
            # a recorded, unexpired human approval (the 1 h window) lowers the tier on every lane but "never"
            tier = "automatic"
            approved_by = str(approval.get("approved_by") or "")
        elif is_merge:
            standing_refused = approvals_mod.standing_refusal(
                policy=policy or "approval",
                apply=decision.apply,
                review_ok=review_ok,
                head=row.get("head_sha"),
                verdict_head=row.get("verdict_head"),
                review_verdict=row.get("review_verdict"),
                verified_head=row.get("verified_head"),
                tests_base=row.get("tests_base"),
                tests_head=row.get("tests_head"),
                lane_b=bool(bus_client.exclusion_reason({"repo": decision.repo})),
                no_suite=bool(suite_gap(decision.repo)),
                approvals_meet=approvals_met,
            )
            if standing_refused is None:
                standing_refused = train.auto_merge_refusal(row, decision.target)
            if standing_refused is None and str(tier) != "automatic":
                standing_refused = "engine_needs_approval"
            if standing_refused is None:
                approved_by = AUTO_APPROVER
                tier = "automatic"
            else:
                tier = "needs_approval"
        entry = {
            "job_id": decision.job_id,
            "rule": f"{decision.rule}:{decision.outcome}",
            "action": decision.action,
            "tier": tier,
            "inputs": {
                "repo": decision.repo,
                "base_branch": decision.base_branch,
                "lane": decision.lane,
                # the live train's gates, recorded on the decision (INBOX 25)
                "apply": decision.apply,
                "approved_by": approved_by,
                "review_approved": review_ok,
                "merge_policy": policy,
                "standing_approval": approved_by == AUTO_APPROVER,
            },
            "outcome": {
                "target": decision.target,
                "reason": decision.reason,
                "human": decision.human,
                "question": decision.question,
            },
        }
        if approved_by == AUTO_APPROVER:
            entry["inputs"].update(
                {
                    key: row.get(key)
                    for key in (
                        "head_sha",
                        "verdict_head",
                        "review_child",
                        "review_model",
                        "verified_head",
                        "tests_base",
                        "tests_head",
                    )
                }
            )
        if entry["action"] == "merge":
            stale = await _stale_base_annotation(train, decision, row)
            if stale is not None:
                stale_mod = importlib.import_module("hive.cp.merge_train")
                entry["inputs"]["stale_base"] = stale
                if stale.get("decision") == stale_mod.STALE_FOREIGN_HISTORY:
                    # DOCTOR-RETIREMENT row 22: no refresh can fix foreign history; one owner question
                    entry["rule"], entry["action"], entry["tier"] = (
                        stale_mod.RULE_STALE_BASE_FOREIGN,
                        "ask_human",
                        "needs_approval",
                    )
                    entry["outcome"].update(
                        {
                            "reason": stale.get("why"),
                            "human": decision.human or "operator",
                            "question": stale_mod.foreign_history_question(
                                decision.repo, row.get("head_branch"), stale
                            ),
                        }
                    )
        if standing_refused is not None and (
            policy == "auto" or standing_refused == "advisory_approve_needs_strong_review"
        ):
            entry["inputs"]["standing_refused"] = standing_refused
        if is_merge and policy == "never":
            entry["rule"], entry["action"] = "merge_train:policy_never", "wait"
            entry["outcome"]["reason"] = f"lane {decision.lane!r} merge_policy=never: the train does not merge it"
        if standing_refused == "advisory_approve_needs_strong_review":
            # 05:30Z: back to the reviewer loop for the strong review, not to the merge train.
            entry["rule"], entry["action"] = "merge_train:needs_strong_review", "wait"
            entry["outcome"]["reason"] = (
                "the approve at the delivered head is below the row's tier review floor (or the author's "
                "own family): waiting for the strong review, not for a merge click"
            )
        elif (
            is_merge
            and policy == "auto"
            and standing_refused in train.AUTO_MERGE_REFUSALS
            and standing_refused in OWNED_STANDING_REFUSALS
        ):
            owner = OWNED_STANDING_REFUSALS[standing_refused]
            entry["rule"], entry["action"], entry["tier"] = (
                f"merge_train:standing_{standing_refused}",
                "wait",
                "automatic",
            )
            entry["outcome"]["reason"] = f"{standing_refused}: waiting for {owner}"
            entry["outcome"]["waiting_for"] = owner
        key = items.work_item_key(row)
        if key is not None and entry["action"] == "merge":
            past = history.get(key)
            entry["inputs"]["head_branch"] = key[1]
            entry["inputs"]["refreshes_24h"] = past.count if past is not None else 0
            holder = held.get(str(row["job_id"]))
            if holder is not None:
                entry["rule"], entry["action"] = f"merge_train:{holder.rule}", "wait"
                entry["outcome"].update({"reason": holder.reason(), "holder": holder.job_id})
            elif str(row["job_id"]) in expired_holders:
                expired_id = expired_holders[str(row["job_id"])]
                entry["outcome"].update(
                    {
                        "reason_code": "holder_expired",
                        "holder": expired_id,
                        "reason": f"delivered holder {expired_id} expired by age; branch may proceed",
                    }
                )
            elif past is not None and past.refused_at_cap and past.count >= train.REFRESH_CAP_PER_DAY:
                # The handler refused a refresh at the durable cap: the branch keeps falling behind its target.
                # ONE owner question instead of a new build row per target move.
                entry["rule"], entry["action"] = "merge_train:refresh_cap", "ask_human"
                entry["outcome"].update(
                    {
                        "reason": f"{past.count} refreshes in {train.REFRESH_CAP_WINDOW_S / 3600:.0f} h",
                        "human": decision.human or "operator",
                        "question": (
                            f"{key[0]} {key[1]}: {past.count} refreshes in "
                            f"{train.REFRESH_CAP_WINDOW_S / 3600:.0f} h and it is still not a fast-forward of "
                            f"{decision.target}. Rebase it by hand, or close the work item?"
                        ),
                    }
                )
        if entry["action"] == "merge" and policy == "auto":
            # merged-tree verifications this job already used (the handler refuses past the cap; past it the
            # owner is asked once instead of a new verification job per target move)
            used_v = None if verified_24h is None else verified_24h.get(str(decision.job_id), 0)
            entry["inputs"]["merged_verifications_24h"] = used_v
            if (
                used_v is not None
                and used_v >= verify_cap
                and await train.verification_cap_blocks(conn, decision.repo, decision.target, row)
            ):
                lane_key = str(decision.lane or decision.repo or "")
                capped = capped_by_lane.get(lane_key) or [str(row.get("head_branch") or decision.job_id)]
                hours = train.MERGED_VERIFY_WINDOW_S / 3600
                asked_on = cap_asked.get(lane_key)
                if asked_on is None:
                    # ONE question per lane (2026-11-11): the first capped row of the lane carries it and names
                    # every capped row; the others wait on it below.  Each verification counted a distinct
                    # target tip, so this is a target that moved under the lane's waiting rows.
                    cap_asked[lane_key] = str(decision.job_id)
                    entry["rule"], entry["action"] = RULE_VERIFICATION_CAP, "ask_human"
                    entry["outcome"].update(
                        {
                            "reason": f"{used_v} merged-tree verifications in {hours:.0f} h",
                            "human": decision.human or "operator",
                            "capped_rows": list(capped),
                            "question": (
                                f"{lane_key}: {len(capped)} merge-ready row(s) hit the merged-tree verification cap "
                                f"({verify_cap} per row in {hours:.0f} h) because {decision.target} "
                                f"kept moving under their clean candidates ({', '.join(capped[:8])}"
                                f"{', ...' if len(capped) > 8 else ''}). Each row waits for a free slot; nothing is lost. "
                                "Pause the lane's standing merges while they catch up, raise the cap, or merge them by hand?"
                            ),
                        }
                    )
                else:
                    entry["rule"], entry["action"] = RULE_VERIFICATION_CAP, "wait"
                    entry["outcome"].update(
                        {
                            "reason": (
                                f"{used_v} merged-tree verifications in {hours:.0f} h; the lane's question is on job "
                                f"{asked_on}, this row waits for a free slot"
                            ),
                            "asked_on": asked_on,
                        }
                    )
        if entry["action"] == "merge" and entry["inputs"].get("standing_approval"):
            # the per-lane hourly cap on standing merges, from the durable decisions table plus the merges this
            # tick already allotted (a held or waiting row takes no slot: this runs after those overrides)
            lane_key = str(decision.lane or decision.repo or "")
            cap = approvals_mod.lane_merge_cap(decision.merge_cap_per_hour)
            used = None if merged_1h is None else merged_1h.get(lane_key, 0) + allotted.get(lane_key, 0)
            entry["inputs"]["lane_merge_cap"] = cap
            entry["inputs"]["lane_merges_1h"] = used
            if used is None or used >= cap:
                if used is not None and allotted.get(lane_key, 0):
                    entry["_lane_candidate"] = {"rule": entry["rule"], "outcome": dict(entry["outcome"])}
                entry["rule"], entry["action"] = "merge_train:lane_merge_cap", "wait"
                entry["outcome"]["reason"] = (
                    f"lane {lane_key!r}: {used if used is not None else 'unknown'} standing merges in the last hour, "
                    f"cap {cap}"
                )
            else:
                allotted[lane_key] = allotted.get(lane_key, 0) + 1
        if standing_refused is not None and str(entry["rule"]).startswith(
            ("base_is_target:", "merge_train:standing_", "merge_train:needs_strong_review")
        ):
            owner, next_action = approvals_mod.standing_owner(standing_refused)
            entry["outcome"].setdefault("owner", owner)
            entry["outcome"].setdefault("next_action", next_action)
        out.append(entry)
    if train.tiered_enabled():
        from hive.cp import merge_queue

        out = merge_queue.group_entries(out, rows)
    return out, None


async def _asked_heads(conn, job_ids: list[str]) -> set[tuple[str, str]]:
    """``(job_id, head_sha)`` pairs the merge train already asked the one target-mismatch question for."""
    if not job_ids:
        return set()
    mismatch = importlib.import_module("hive.cp.target_mismatch")
    marks = ",".join("?" for _ in job_ids)
    try:
        cursor = await conn.execute(
            f"SELECT job_id, inputs_json FROM decisions WHERE loop = 'merge_train' AND action = 'ask_human' "
            f"AND rule = ? AND job_id IN ({marks})",
            (mismatch.RULE_ASK, *job_ids),
        )
        found = await _fetchall(cursor)
    except Exception as exc:  # noqa: BLE001 - an unread history may ask again; never fails the tick
        LOGGER.warning("merge_train asked-question history not read: %s", _error_text(exc))
        return set()
    out: set[tuple[str, str]] = set()
    for job_id, raw in found:
        try:
            inputs = json.loads(raw or "{}")
        except (TypeError, ValueError):
            inputs = {}
        out.add((str(job_id), str((inputs or {}).get("head_sha") or "")))
    return out


async def classify_mismatches(conn, rows, lanes, *, now: float) -> dict[str, dict[str, Any] | None]:
    """``job_id -> entry`` (or ``None``: already asked) for merge_ready rows whose base is not the lane target.

    Only rows of a lane with an exact target whose base is neither a target nor an alias: those used to get
    ``unknown_history:ask`` every dedup window.  The git reads run in a thread (``target_mismatch``).
    """
    mismatch = importlib.import_module("hive.cp.target_mismatch")
    train = importlib.import_module("hive.cp.live_mergetrain")
    candidates = []
    for row in rows:
        if str(row.get("state") or "") != "merge_ready":
            continue
        lane = lanes.get(str(row.get("repo") or ""))
        base = str(row.get("target_branch") or "")
        if lane is None or not base or lane.target.endswith("*") or lane.is_target(base) or lane.is_alias(base):
            continue
        if bus_client.exclusion_reason(row) or row.get("lane_b_excluded"):
            continue
        entered = float(row.get("entered_at") or now)
        _deadline, escalate = _deadlines("merge_ready", entered)
        candidates.append((row, lane, escalate))
    if not candidates:
        return {}
    # 2026-11-25: every candidate is answered here. A row the classifier did not reach (the per-tick git budget) or
    # could not classify (an exception) maps to ``None`` = emit nothing and keep its old decision. Returning it
    # absent sent it to ``decide_retarget``, which asked ``unknown_history`` every dedup window: with 97 such rows
    # and a budget of 10, 87 re-asked each tick.
    undecided: dict[str, dict[str, Any] | None] = {
        str(row.get("job_id") or row.get("id") or ""): None for row, _lane, _esc in candidates
    }
    try:
        decided = await asyncio.to_thread(mismatch.classify_rows, candidates, train.get_port(), now=now)
    except Exception as exc:  # noqa: BLE001 - an unclassified row keeps the old decision
        LOGGER.warning("merge_train target-mismatch classification failed: %s", _error_text(exc))
        return undecided
    asked = await _asked_heads(conn, [job for job, entry in decided.items() if entry.get("action") == "ask_human"])
    out: dict[str, dict[str, Any] | None] = dict(undecided)
    for job_id, entry in decided.items():
        head = str((entry.get("inputs") or {}).get("head_sha") or "")
        out[job_id] = None if entry.get("action") == "ask_human" and (job_id, head) in asked else entry
    return out


async def _stale_base_annotation(train: Any, decision: Any, row: Mapping[str, Any]) -> dict[str, Any] | None:
    """DOCTOR-RETIREMENT row 22: the doctor's stale-base verdict for a merge entry, when the port can answer it.

    ``None`` for a port without the ``stale_base`` read (production today), a
    row without a head or a target, or a failed read: the merge entry is then
    exactly what it was. The git reads run in a thread like ``classify_mismatches``.
    """
    stale_mod = importlib.import_module("hive.cp.merge_train")
    try:
        port = train.get_port()
    except Exception:  # noqa: BLE001 - no port, no verdict
        return None
    if not callable(getattr(port, "stale_base", None)):
        return None
    head = str(row.get("delivered_head") or row.get("head_sha") or "").strip()
    target = str(getattr(decision, "target", "") or "").strip()
    repo = str(getattr(decision, "repo", "") or "").strip()
    if not head or not target or not repo:
        return None
    try:
        tip = await asyncio.to_thread(port.current, repo, target)
        delivered = row.get("commits") if isinstance(row.get("commits"), list) else [head]
        check = await asyncio.to_thread(stale_mod.stale_base_check, port, repo, str(tip or ""), head, delivered)
    except Exception as exc:  # noqa: BLE001 - unknown is never stale
        LOGGER.warning("merge_train stale-base check failed for %s: %s", row.get("job_id"), _error_text(exc))
        return None
    if check is None:
        return None
    return stale_mod.stale_base_decision(check)


def merge_row(row: Mapping[str, Any], lanes: Mapping[str, Any], *, now: float) -> dict[str, Any]:
    """The job-row shape ``decide_retarget`` reads, from a lifecycle row."""
    entered = float(row.get("entered_at") or now)
    repo = str(row.get("repo") or "")
    job_row: dict[str, Any] = {
        "id": row["job_id"],
        "repo": repo,
        "base_branch": str(row.get("target_branch") or ""),
        "submitter": str(row.get("submitter") or "operator"),
        "age_min": max(now - entered, 0.0) / 60.0,
    }
    lane = lanes.get(repo)
    if lane is not None:
        job_row["repo_owner"] = lane.repo_owner
        if not job_row["base_branch"]:
            job_row["base_branch"] = lane.target
    return job_row


#: the triage classes whose rule is nobody's else: they are decided on rows
#: whose owner loop is another one, so the disposition loop records them too.
OWN_RULE_TRIAGE = frozenset(
    {
        "superseded_by_merged",
        "worker_daemon_fault",
        # 2026-11-05: the two rules that exist to stop a wrong re-run (a
        # delivered row carrying only cleanup chatter, and a route that
        # produced nothing) are decided on rows whose state belongs to the
        # reviewer or the worker loop, so the disposition loop records them.
        "delivered_with_cleanup_noise",
        "route_unproductive",
    }
)
#: decision rules (``Disposition.reason``) the disposition loop records whichever
#: loop owns the row's state: the freebuff lineage question (2026-11-05) is
#: decided from the result text, not from a triage class.
OWN_RULE_REASONS = frozenset({"freebuff_lineage"})


#: The engine owners that are control-plane loops with their own decide and
#: executor: an action they own is theirs to decide, never the disposition
#: loop's to record (2026-11-11). A WORKER re-run or a HUMAN question has no
#: such loop, so the disposition loop keeps recording those.
HANDOFF_OWNERS = frozenset({"deployer", "merge_train", "reviewer", "verifier", "placer"})


def handed_to_another_loop(engine: Any, disposition: Any) -> bool:
    """The engine's answer belongs to another loop and the disposition loop cannot execute it."""
    action = disposition.action.value
    if disposition.owner.value not in HANDOFF_OWNERS or disposition.action is engine.Action.ASK_HUMAN:
        return False
    from hive.cp import action_coverage

    if action in action_coverage.NON_ACTIONS:
        return False
    return live_registry.handler_for("disposition", action) is None


#: The per-tick v2-rules cap default, in ONE place (review 2026-11-10: the env
#: default and the parse-failure fallback must never drift apart).
V2_RULES_PER_TICK_DEFAULT = 3


def _v2_resubmits(base_kind: str, signature: str) -> int:
    """The doctor's durable resubmit count for one signature, read through the recorder (2026-11-12).

    It is store state outside the tick's rows (the doctor's durable counter): recorded with the tick, a
    replay answers it from the log instead of from an empty store.
    """
    return int(
        decision_inputs.read(
            decision_inputs.SOURCE_V2_RESUBMITS,
            f"{base_kind} {signature}",
            lambda: v2_rules.durable_resubmits(base_kind, signature),
        )
    )


async def _load_lanes_recorded(conn) -> dict[str, Any]:
    """The lane table the disposition walk reads, through the input journal (S3b, 2026-11-12).

    The rows go in as plain JSON (column names and values), so a replay rebuilds the same lanes from the log
    instead of from its own store copy. A store without the table has no lanes, as in :func:`_load_lanes`.
    """

    async def fetch() -> dict[str, Any]:
        try:
            cursor = await conn.execute(SELECT_LANES)
            fetched = await _fetchall(cursor)
        except Exception:  # noqa: BLE001 - a store without the lane table has no lanes
            return {"columns": [], "rows": []}
        return {
            "columns": [str(column[0]) for column in cursor.description or ()],
            "rows": [list(row) for row in fetched],
        }

    table = await decision_inputs.aread(decision_inputs.SOURCE_LANES, SELECT_LANES, fetch)
    return lanes_from_rows([(name,) for name in table.get("columns") or ()], table.get("rows") or ())


async def _port_superseded_facts(
    keys: list[tuple[str, str, str]], now: float
) -> tuple[dict[tuple[str, str, str], bool], dict[tuple[str, str, str], bool]]:
    """``(branch_merged, content_landed)`` from the merge port, through the input journal (S3b, 2026-11-12).

    The answer depends on the port and on this process's TTL caches (``_UNMERGED_CACHE``, ``_CONTENT_LANDED``),
    which a replay process does not have: the facts are journaled as the decide received them.
    """

    async def fetch() -> dict[str, Any]:
        verdicts = await asyncio.to_thread(_delivered_unmerged_sync, keys, now)
        return {
            "merged": [[*key, not unmerged] for key, (unmerged, _tip) in verdicts.items()],
            "landed": [list(key) for key in content_landed_facts(keys, now)],
        }

    facts = await decision_inputs.aread(decision_inputs.SOURCE_PORT_FACTS, json.dumps(keys), fetch)
    merged = {(str(r), str(b), str(t)): bool(flag) for r, b, t, flag in facts.get("merged") or ()}
    landed = {(str(r), str(b), str(t)): True for r, b, t in facts.get("landed") or ()}
    return merged, landed


def _recorded_branch_proof(proof: Callable[[Mapping[str, Any], str], Any]) -> Callable[[Mapping[str, Any], str], Any]:
    """The relabel's merge-port proof, each call through the input journal keyed by what it proves."""

    def recorded(job: Mapping[str, Any], sha: str) -> Any:
        key = json.dumps(
            [
                str(job.get("repo") or "").strip(),
                str(job.get("head_branch") or "").strip(),
                orphan_failures.proof_base_ref(job),
                str(sha or "").strip().lower(),
            ]
        )
        return decision_inputs.read(decision_inputs.SOURCE_BRANCH_PROOF, key, lambda: proof(job, sha))

    return recorded


async def decide_disposition(
    conn,
    rows: list[dict[str, Any]],
    *,
    now: float,
    ancestor_check: Callable[[str, str], bool] | None = None,
    bus: Any = None,
) -> tuple[list[dict], str | None]:
    """The disposition engine over the rows the disposition loop itself owns.

    With the tick's bus snapshot (``bus``) it also settles REPORT rows and
    expires stale review children (:func:`hive.cp.review_timers.report_decisions`,
    operator 2026-11-07): one ``close_with_evidence`` decision per row, with the
    evidence, lane B recorded as an observation only.

    States whose owner is another loop are that loop's decision; the engine is
    asked anyway (it is total) and its answer is only recorded when it is the
    disposition loop that must act -- or when the row's class is one of
    :data:`OWN_RULE_TRIAGE`, the two rules added 2026-11-04 that exist to stop
    a rework chain (superseded work, worker/daemon faults) whichever loop owns
    the state.

    ``ancestor_check`` supplies the one fact the store cannot answer (a
    proven head ancestry); the per-host worker/daemon fault count is folded
    from the same rows.
    """
    engine = _disposition()
    states = {s.value for s in engine.State}
    try:
        lanes = await _load_lanes_recorded(conn)
    except Exception as exc:  # noqa: BLE001 - no lane table: no class facts, the kernel/image rule is inert
        LOGGER.warning("disposition: merge_lanes not read: %s; kernel/image supersede inert", _error_text(exc))
        lanes = {}
    series_repos = {name for name, lane in lanes.items() if lane.repo_class in engine.SUPERSEDE_BY_NEWER_CLASSES}
    branch_merged: dict[tuple[str, str, str], bool] = {}
    content_landed: dict[tuple[str, str, str], bool] = {}
    if ancestor_check is None and os.environ.get(SUPERSEDED_FROM_PORT_ENV, "") == "1":
        keys = branch_merge_candidates(rows, any_status_repos=series_repos)
        if keys:
            branch_merged, content_landed = await _port_superseded_facts(keys, now)
    prepared = await with_superseded(
        rows, ancestor_check=ancestor_check, branch_merged=branch_merged, lanes=lanes, content_landed=content_landed
    )
    faults = daemon_fault_hosts(prepared, now=now, window_s=DAEMON_FAULT_WINDOW_S)
    out = []
    try:
        dead_cap = max(1, int(os.environ.get("HIVE_CP_DLQ_PER_TICK", "1")))
        redo_cap = max(1, int(os.environ.get("HIVE_CP_REDO_PER_TICK", "1")))
        s18_cap = max(1, int(os.environ.get("HIVE_CP_S18_PER_TICK", "1")))
        prot_cap = max(1, int(os.environ.get("HIVE_CP_PROTECTION_PER_TICK", "1")))
        v2_cap = max(1, int(os.environ.get("HIVE_CP_V2_RULES_PER_TICK", str(V2_RULES_PER_TICK_DEFAULT))))
    except (TypeError, ValueError):
        dead_cap = 1
        redo_cap = 1
        s18_cap = 1
        prot_cap = 1
        v2_cap = V2_RULES_PER_TICK_DEFAULT
    dead_done = 0
    redo_done = 0
    s18_done = 0
    prot_done = 0
    v2_done = 0
    orphan_done = 0
    orphan_cap = orphan_failures.per_tick()
    # the branch proof a false delivery_integrity failure needs (2026-11-12): the merge port, read the same
    # way the unmerged check reads it and gated by the same switch; unset (tests, a tick without the port)
    # proves nothing and the row keeps its R3 park
    branch_proof = (
        _recorded_branch_proof(orphan_failures.budgeted_branch_proof(now=now))
        if os.environ.get(SUPERSEDED_FROM_PORT_ENV, "") == "1"
        else None
    )
    # the tick's bus rows by id: the orphan classifier reads ``result.loop_result``,
    # which the lifecycle reconstruction does not keep
    bus_by_id = {str(job.get("id") or ""): job for job in _bus_jobs(bus) or [] if isinstance(job, Mapping)}
    # the worker kinds with an online agent (the doctor's ``_online_worker_kinds``, row 9, 2026-11-11): a
    # resubmit into a pool with no live worker of the row's eligible kinds is a named leave; unknown skips nothing
    agents_reader = getattr(bus, "agents", None)
    live_kinds = orphan_failures.live_worker_kinds(
        decision_inputs.read(decision_inputs.SOURCE_AGENTS, "/v1/agents", agents_reader)
        if callable(agents_reader)
        else None
    )
    # superseded failed attempts (2026-11-12): a failed attempt whose work an open row, a newer attempt or a
    # cancelled parent owns is closed with the evidence, so the failed queue keeps one row per orphaned work item
    supersede_index = failed_supersede.Index(prepared) if failed_supersede_enabled() else None
    supersede_cap = failed_supersede_per_tick()
    supersede_done = 0
    for row in prepared:
        if row.get("closure_reason") == ghost_rows.GONE_REASON:
            # a job the bus no longer has cannot be acted on (2026-11-07); the row is
            # settled once -- by the sweep's 404 or a live call's not_found (2026-11-12) --
            # and leaves every stage of this population, the dead-letter and
            # protection stages above the state filter included.
            continue
        if str(row.get("status") or "") == "dead-letter":
            # Dead-letter is lifecycle ``closed``; handle it before the state filter.
            if dead_done >= dead_cap:
                continue
            dead = engine.dead_letter_decision(row)
            if dead is None:
                continue
            dead_done += 1
            out.append(dead.as_entry())
            continue
        if prot_done < prot_cap:
            prot = engine.protection_violation_decision(row)
            if prot is not None:
                prot_done += 1
                out.append(prot.as_entry())
                continue
        if row.get("pushed") is False:
            redo = _disposition().unpushed_head_decision(row)
            if redo is not None and redo_done >= redo_cap:
                # a redo-shaped row past the per-tick cap is skipped this tick:
                # it must not fall through to a requeue rule that would strand
                # its local commits (the next tick redoes it)
                continue
            if redo is not None:
                redo_done += 1
                out.append(
                    {
                        "job_id": row["job_id"],
                        "rule": redo["rule"],
                        "action": redo["action"],
                        "tier": "automatic",
                        "inputs": {
                            "repo": row.get("repo") or None,
                            "head_branch": row.get("head_branch") or None,
                            # the structured identity of the state being redone:
                            # the redo's cap counts children BY THIS head, and
                            # the handler refuses a row whose head the decision
                            # cannot name (the description text is rewritable
                            # and proves nothing -- review 2026-11-08).
                            "redo_head": row.get("head_sha") or None,
                            "reason": redo["reason"],
                        },
                        # the lost-work supersede (row 23) carries its proof for close_with_evidence
                        "outcome": {
                            "unpushed_head": True,
                            **({"evidence": redo["evidence"]} if redo.get("evidence") else {}),
                        },
                    }
                )
                continue
        if (
            str(row.get("status") or "") in {"failed", "needs-review"}
            and row.get("has_commits") is True
            and s18_done < s18_cap
        ):
            s18 = _disposition().clobbered_branch_decision(row)
            if s18 is not None:
                s18_done += 1
                out.append(
                    {
                        "job_id": row["job_id"],
                        "rule": s18["rule"],
                        "action": s18["action"],
                        "tier": s18["tier"],
                        "inputs": {
                            "repo": row.get("repo") or None,
                            "head_branch": row.get("head_branch") or None,
                            "branch_head": row.get("branch_head"),
                            "target_sha": row.get("target_sha"),
                            "head_sha": row.get("head_sha"),
                        },
                        "outcome": {"question": s18["question"]},
                    }
                )
                continue
        if (
            supersede_index is not None
            and supersede_done < supersede_cap
            and str(row.get("status") or "") == "failed"
            # only a row the tick's bus listing carries as failed (the failed backlog lists every one): an old
            # lifecycle copy of a purged job is the ghost probe's, never a close (live 16:00Z, dep-0437)
            and str((bus_by_id.get(str(row.get("job_id") or "")) or {}).get("status") or "") == "failed"
        ):
            excluded = (
                bool(row.get("lane_b_excluded"))
                or bool(bus_client.exclusion_reason(row))
                or bool(engine.dlq_protected(row))
            )
            superseded = failed_supersede.decision(row, supersede_index, excluded=excluded)
            if superseded is not None:
                supersede_done += 1
                out.append(
                    {
                        "job_id": row["job_id"],
                        "rule": superseded["rule"],
                        "action": superseded["action"],
                        "tier": superseded["tier"],
                        "inputs": {
                            "repo": row.get("repo") or None,
                            "status": "failed",
                            "kind": row.get("kind") or None,
                            "head_branch": row.get("head_branch") or None,
                            "reason": superseded["reason"],
                        },
                        "outcome": {"evidence": dict(superseded["evidence"])},
                    }
                )
                continue
        state = str(row["state"])
        if state not in states:
            continue
        row["triage_class"] = triage_class(row)
        host = str(row.get("claimed_host") or "")
        if host and faults.get(host):
            row["host_faults_1h"] = len(faults[host])
        owner, _timeout = engine.OWNERSHIP[engine.State(state)]
        disposition = engine.decide(facts_for(row, now=now))
        # the v2 table ran on this row and matched nothing: the orphan-failure
        # stage below may classify it (retirement row 9)
        v2_unmatched = False
        if (
            v2_done < v2_cap
            and disposition.reason == "terminal"
            and disposition.action is engine.Action.WAIT
            and str(row.get("status") or "") in v2_rules.STATUSES
        ):
            # doctor_v2 R1-R10 as disposition rules (retirement row 29): the
            # deterministic failure table classifies the parked failures (the
            # engine's terminal-wait default) before any model call, first match
            # wins. Same ids (R1..R10); the mapped actions carry the v2 action in
            # the evidence. Every operator-tuned engine rule keeps its rows:
            # this overrides ONLY the park, never a real decision.
            try:
                v2 = v2_rules.decision_for(
                    row,
                    prior_actions=decision_inputs.read(
                        decision_inputs.SOURCE_V2_PRIOR,
                        row["job_id"],
                        lambda row=row: v2_rules.prior_actions_from(prepared, row),
                    ),
                    resubmit_stamps=_v2_resubmits,
                )
            except Exception:  # noqa: BLE001 - a broken table must not abort the tick; the park stands
                v2 = None
            if v2 is not None:
                if v2.action == engine.Action.WAIT.value:
                    # a v2 PARK yields to a proven relabel only (2026-11-12): the R3 park of a
                    # delivery_integrity row the remote proves was a real delivery becomes the
                    # stage's relabel_delivered; every other park, and every v2 release, stands
                    relabel = _orphan_failure_entry(
                        row,
                        disposition,
                        bus_by_id,
                        now=now,
                        v2_unmatched=True,
                        resubmit_room=False,
                        branch_proof=branch_proof,
                        only_action=orphan_failures.ACT_RELABEL,
                    )
                    if relabel is not None:
                        out.append(relabel)
                        continue
                # only a RELEASE spends the cap (2026-11-11): the backlog carried six
                # delivery_integrity rows whose R3 park matched first every tick, the cap
                # of three was spent on parks nothing would ever execute, and the orphan
                # stage below never ran for the rows behind them
                if v2.action != engine.Action.WAIT.value:
                    v2_done += 1
                out.append(v2.as_entry())
                continue
            v2_unmatched = True
        orphan_entry = _orphan_failure_entry(
            row,
            disposition,
            bus_by_id,
            now=now,
            v2_unmatched=v2_unmatched,
            resubmit_room=orphan_done < orphan_cap,
            branch_proof=branch_proof,
            live_kinds=live_kinds,
        )
        if orphan_entry is not None:
            if orphan_entry["action"] == orphan_failures.ACT_RESUBMIT:
                orphan_done += 1
            out.append(orphan_entry)
            continue
        own_rule = str(row.get("triage_class") or "") in OWN_RULE_TRIAGE or str(disposition.reason) in OWN_RULE_REASONS
        if (
            owner is not engine.Loop.DISPOSITION
            and disposition.owner is not engine.Loop.DISPOSITION
            and disposition.action is not engine.Action.ASK_HUMAN
            and not own_rule
        ):
            continue
        if handed_to_another_loop(engine, disposition):
            # 2026-11-11 audit: a merged row whose triage reads superseded_by_merged
            # passed the own-rule gate with the engine's "merged on primary; deploy
            # pending" answer -- owner DEPLOYER, action deploy -- and was recorded
            # here every tick (1287 decisions over 266 rows in 24 h, every one
            # refused action_not_allowed). The deploy is the deployer loop's
            # service-level decision; the disposition loop only records what it
            # can execute (or a non-action, or a question).
            continue
        # lane-B guard (operator 2026-11-05): a decision for an excluded repo is
        # recorded as an observation with its reason, never as an action, even
        # when the loop is live -- and whether the fact came from the backfill
        # (the bus row, including its description) or from what this row knows.
        blocked = bool(row.get("lane_b_excluded")) or bus_client.exclusion_reason(row) == bus_client.LANE_B_REASON
        entry = {
            "job_id": row["job_id"],
            "rule": disposition.reason,
            "action": disposition.action.value,
            "tier": disposition.tier.value,
            "inputs": {
                "state": state,
                "triage_class": row.get("triage_class"),
                "owner": disposition.owner.value,
            },
            "outcome": {
                "waiting_for": disposition.waiting_for,
                "human": disposition.human,
                "question": disposition.question,
                "evidence": dict(disposition.evidence or {}),
            },
        }
        if blocked:
            entry["mode_override"] = "dry_run"
            entry["outcome"]["lane_b_excluded"] = True
            entry["outcome"]["blocked_reason"] = bus_client.LANE_B_REASON
        # the claiming host, when the store knows it: a live requeue never
        # re-offers the row to the host whose daemon faulted this run.
        host = str(row.get("claimed_host") or "")
        if host:
            entry["outcome"]["failed_hosts"] = [host]
        out.append(entry)
    timed = report_and_timer_decisions(bus, rows, now=now)
    if timed:
        # a report row the review timers close (past the review TTL, or its parent settled) is theirs: the
        # failed-row stage keeps only the young report it may still resubmit (2026-11-11)
        owned = {str(entry.get("job_id") or "") for entry in timed}
        out = [
            entry
            for entry in out
            if not (
                str(entry.get("rule") or "").startswith(orphan_failures.RULE_PREFIX)
                and str(entry.get("job_id") or "") in owned
            )
        ]
    out.extend(timed)
    out.extend(supervisor_question_decisions(rows, now=now, already=out))
    checking_ids = {
        e["job_id"]
        for e in out
        if e.get("action") == "submit_verification" and str(e.get("rule") or "").startswith("checking:")
    }
    if checking_ids:
        # Reuse all verifier policy/ledger/cap checks, including sibling-head
        # deduplication, and its complete submission inputs.
        verifier_entries, _ = await decide_verifier_live(conn, rows, now=now, bus=bus, checking_ids=checking_ids)
        by_job = {e["job_id"]: e for e in verifier_entries if e.get("job_id") in checking_ids}
        for index, entry in enumerate(out):
            if entry.get("job_id") not in checking_ids:
                continue
            verified = by_job.get(entry["job_id"])
            if verified is None:
                out[index] = {**entry, "action": "wait"}
            elif verified.get("action") == "submit_verification":
                out[index] = {**entry, "inputs": {**verified["inputs"], "state": "checking"}}
            else:
                out[index] = verified
    return out, None


#: The superseded-attempt stage's switches (2026-11-12): ``HIVE_CP_FAILED_SUPERSEDE=0`` turns it off, and
#: ``HIVE_CP_FAILED_SUPERSEDE_PER_TICK`` (default 20) bounds the closes one tick proposes.
FAILED_SUPERSEDE_ENV = "HIVE_CP_FAILED_SUPERSEDE"
FAILED_SUPERSEDE_PER_TICK_ENV = "HIVE_CP_FAILED_SUPERSEDE_PER_TICK"
FAILED_SUPERSEDE_PER_TICK_DEFAULT = 20


def failed_supersede_enabled() -> bool:
    return os.environ.get(FAILED_SUPERSEDE_ENV, "1").strip().lower() not in {"0", "off", "false", "no"}


def failed_supersede_per_tick() -> int:
    try:
        return max(0, int(os.environ.get(FAILED_SUPERSEDE_PER_TICK_ENV, str(FAILED_SUPERSEDE_PER_TICK_DEFAULT))))
    except (TypeError, ValueError):
        return FAILED_SUPERSEDE_PER_TICK_DEFAULT


#: The engine waits a failed row's stage may classify as an orphan failure
#: (retirement row 9): the bare terminal park (after the v2 table matched
#: nothing) and the requeue rules' "not stuck" refusal of a FAILED row.
ORPHAN_NOT_STUCK_SUFFIX = "(not_stuck:failed)"


def _orphan_failure_entry(
    row: Mapping[str, Any],
    disposition: Any,
    bus_by_id: Mapping[str, Mapping[str, Any]],
    *,
    now: float,
    v2_unmatched: bool,
    resubmit_room: bool,
    branch_proof: Any = None,
    only_action: str | None = None,
    live_kinds: set[str] | None = None,
) -> dict[str, Any] | None:
    """The orphan-failure decision for one parked failed row, or None (the engine's own decision stands).

    Only an engine WAIT on a ``failed`` row: the terminal park once the v2 table
    has run and matched nothing (a row past the v2 cap was not classified by it,
    so it is not classified here either), or a requeue rule that refused the row
    only for being ``failed``. The bus row is required: the classifier reads its
    ``result``. A resubmit past the per-tick cap stays the engine's park this
    tick (the next tick decides it); a hold or a leave is never capped.
    ``branch_proof`` is the merge-port read a relabel needs (none = no relabel);
    ``only_action`` keeps just that decision (the v2 park's relabel look-ahead).
    """
    if not orphan_failures.enabled():
        return None
    if getattr(disposition, "action", None) is not _disposition().Action.WAIT:
        return None
    reason = str(getattr(disposition, "reason", "") or "")
    if not ((reason == "terminal" and v2_unmatched) or reason.endswith(ORPHAN_NOT_STUCK_SUFFIX)):
        return None
    job = bus_by_id.get(str(row.get("job_id") or ""))
    if job is None or row.get("lane_b_excluded"):
        return None
    parent = bus_by_id.get(str(job.get("parent_job_id") or "")) if job.get("parent_job_id") else None
    try:
        decision = orphan_failures.orphan_failure_decision(
            job, now=now, parent=parent, branch_proof=branch_proof, live_kinds=live_kinds
        )
    except Exception as exc:  # noqa: BLE001 - one unreadable row never stops the tick; the park stands
        LOGGER.warning("orphan failure not classified for %s: %s", row.get("job_id"), _error_text(exc))
        return None
    if decision is None:
        return None
    if only_action is not None and decision["action"] != only_action:
        return None
    if decision["action"] == orphan_failures.ACT_RESUBMIT and not resubmit_room:
        return None
    outcome: dict[str, Any] = {"evidence": dict(decision["evidence"]), "engine_reason": reason}
    if decision.get("failed_hosts"):
        outcome["failed_hosts"] = list(decision["failed_hosts"])
    if decision["action"] == orphan_failures.ACT_ASK:
        # the question and its owner ride the outcome like every engine question
        # (``decide_disposition`` below): the decision logic reads them there
        outcome["question"] = decision.get("question")
        outcome["human"] = decision.get("human")
    return {
        "job_id": row["job_id"],
        "rule": decision["rule"],
        "action": decision["action"],
        "tier": decision["tier"],
        "inputs": {
            "repo": row.get("repo") or None,
            "status": row.get("status") or None,
            "kind": row.get("kind") or None,
            "reason": decision["reason"],
            "loop_class": decision["evidence"]["loop_class"],
        },
        "outcome": outcome,
    }


#: The retired LLM supervisor's replacement (HCP-03, 2026-11-08): a row it would
#: have handed to a model becomes an ``ask_human`` question with its evidence.
#: ``HIVE_CP_SUPERVISOR_QUESTIONS=0`` is the kill switch (default on: a question is
#: a record, never an execution); the loop's mode, hourly budget and the
#: executor's per-row cooldown are the real gates.
SUPERVISOR_QUESTIONS_ENV = "HIVE_CP_SUPERVISOR_QUESTIONS"


def supervisor_question_decisions(
    rows: Iterable[Mapping[str, Any]], *, now: float, already: Iterable[Mapping[str, Any]] = ()
) -> list[dict[str, Any]]:
    """One ``ask_human`` question per row the retired supervisor would have escalated.

    Pure and independent of the disposition engine: the questions come from
    :func:`hive.cp.supervisor_questions.decide` (lane B, informational
    ``doctor_next`` and in-flight siblings are never asked), and a row the
    disposition loop already decided this tick is never asked twice. A failure
    in the port is logged and yields no question -- a question is never guessed.
    """
    if os.environ.get(SUPERVISOR_QUESTIONS_ENV, "1").strip().lower() in {"0", "off", "false", "no"}:
        return []
    # the ROW ids the tick's decisions were made for: a restart decision is
    # keyed ``restart:<host>:<service>`` and a deploy by its approval key, so
    # reading only ``job_id`` would ask a row the restart already decided.
    taken = {retirement.decision_row(entry) for entry in already if isinstance(entry, Mapping)} - {""}
    # a ghost (the bus has no row for the job) is settled, never asked about (2026-11-12)
    asked = [
        row for row in rows if not (isinstance(row, Mapping) and row.get("closure_reason") == ghost_rows.GONE_REASON)
    ]
    try:
        questions = supervisor_questions.decide(asked, now=now, stall_hours=supervisor_questions.stall_hours())
    except Exception as exc:  # noqa: BLE001 - one bad row must never stop the disposition tick
        LOGGER.warning("supervisor questions failed: %s", _error_text(exc))
        return []
    # both sides read the ROW: a question keys its row id, so comparing the
    # question's job_id against a decision_row() set is only correct by accident.
    return [entry for entry in questions if retirement.decision_row(entry) not in taken]


def report_and_timer_decisions(bus: Any, rows: Iterable[Mapping[str, Any]], *, now: float) -> list[dict]:
    """The review-timer and report closes over the tick's bus jobs (``[]`` when the jobs were not read).

    A parent is "gone" only when the store's ghost probe proved it (a 404); a
    parent that is merely outside the listing window is unknown.
    """
    jobs = _bus_jobs(bus)
    if not jobs:
        return []
    timers = importlib.import_module("hive.cp.review_timers")
    gone = [
        str(row.get("job_id"))
        for row in rows or ()
        if isinstance(row, Mapping) and row.get("closure_reason") == ghost_rows.GONE_REASON
    ]
    try:
        return timers.report_decisions(jobs, now=now, gone=gone)
    except Exception as exc:  # noqa: BLE001 - one bad row must never stop the disposition tick
        LOGGER.warning("report/timer decisions failed: %s", _error_text(exc))
        return []


#: A test seam: the judge the disposition tick's decision logic calls (``None`` = the HTTP judge).
DECISION_JUDGE: Callable[[Mapping[str, Any]], Any] | None = None


async def run_decision_logic(
    conn, loop: str, decisions: list[dict[str, Any]], rows: list[dict[str, Any]], *, bus: Any, now: float, entry: dict
) -> list[dict[str, Any]]:
    """``decision_logic.intake`` for every loop, and ``decision_logic.step`` for the disposition loop.

    A failure here never stops the tick and never drops a decision: the loop's own entries are recorded as
    they came (a question stays a question until the next tick decides it).
    """
    logic = importlib.import_module("hive.cp.decision_logic")
    cfg = logic.config()
    if cfg.off:
        return decisions
    original = decisions
    try:
        decisions, counts = await logic.intake(conn, loop, decisions, now=now, cfg=cfg)
        if any(counts.values()):
            entry["decision_intake"] = counts
        if loop == "disposition":
            routes: list[Any] = []
            if cfg.llm:
                try:
                    routes_mod = importlib.import_module("hive.cp.routes")
                    routes = routes_mod.merge_ledger(
                        routes_mod.routes_from_roster(), await routes_mod.ledger_rows(conn)
                    )
                except Exception as exc:  # noqa: BLE001 - no routes: the judge has nothing to dial this tick
                    LOGGER.warning("decision logic: routes not read: %s", _error_text(exc))
            try:
                decisions, entry["decision_logic"] = await asyncio.wait_for(
                    logic.step(
                        conn,
                        decisions,
                        rows,
                        jobs=_bus_jobs(bus),
                        now=now,
                        cfg=cfg,
                        judge=DECISION_JUDGE,
                        route_source=lambda: routes,
                    ),
                    timeout=max(0.05, float(cfg.tick_budget_s)),
                )
            except TimeoutError:
                # A slow decision pass must not hold the whole tick open (and read as stale): keep the
                # intake decisions, cut the pass at its budget, and let the next tick continue.
                await _rollback_quietly(conn)
                entry["decision_logic_budget_s"] = cfg.tick_budget_s
                LOGGER.warning(
                    "decision logic budget %.1fs exhausted for %s; continuing with the intake decisions",
                    cfg.tick_budget_s,
                    loop,
                )
    except Exception as exc:  # noqa: BLE001 - the loop's own decisions are recorded unchanged
        await _rollback_quietly(conn)
        LOGGER.warning("decision logic failed for %s, recording the loop as it was: %s", loop, _error_text(exc))
        entry["decision_logic_error"] = _error_text(exc)
        return original
    await conn.commit()
    return decisions


def _bus_jobs(bus: Any) -> list[Mapping[str, Any]] | None:
    """The job listing of the tick's bus snapshot, or None when it was not read (2026-11-06).

    The production snapshot keeps the listing in ``rows``; only test doubles had ``jobs``. Reading ``jobs`` alone
    found nothing live, so the reviewer's measured route load (and the routes ledger) never saw a running review.
    """
    if bus is None or not getattr(bus, "jobs_ok", False):
        return None
    rows = getattr(bus, "rows", None)
    if rows is None:
        rows = getattr(bus, "jobs", None)
    return list(rows) if rows is not None else None


#: a review child in one of these is running or about to: its parent is not asked for another review.
REVIEW_LIVE_STATUSES = frozenset({"queued", "offered", "claimed", "running"})


async def _reviewer_cooldown_ids(conn, now: float) -> set[str]:
    """The rows the reviewer loop submitted a review for, live, inside the live cooldown. Never raises."""
    try:
        return await live_executor.cooldown_jobs(
            conn, now=now, cooldown_s=bus_client.live_cooldown_s(), loop="reviewer"
        )
    except Exception as exc:  # noqa: BLE001 - an unread cooldown holds nothing back; the executor still gates
        LOGGER.warning("reviewer cooldown not read: %s", _error_text(exc))
        return set()


def _awaiting_age_key(row: Mapping[str, Any]) -> tuple[float, str]:
    """When the row entered its state (unknown sorts last), then its id: the reviewer's oldest-first order."""
    entered = _as_number(row.get("entered_at"))
    return (entered if entered is not None else float("inf"), str(row.get("job_id") or ""))


#: The verdict words that leave a ``review_changes_requested`` row with a fix round still to start.
_CHANGES_VERDICT_WORDS = frozenset({"request_changes", "changes_requested"})


#: A fix-round child that delivered a commit counts as a completed round. A FAILED one (a rate-limited author, a reviewer
#: that was unavailable) is an ATTEMPT: it delivered nothing, so it does not spend the round (live 2026-11-15, RV-HV-003
#: first tick: 18 of 28 round-1 children failed on a provider rate limit; counting them filed round 2 for the same rows).
_DELIVERED_FIX_STATUSES = frozenset({"done", "needs-review"})
FIX_ROUND_MAX_ATTEMPTS = 2
FIX_ROUND_RETRY_COOLDOWN_S = 900.0
FIX_ROUNDS_PER_TICK_ENV = "HIVE_CP_FIX_ROUNDS_PER_TICK"
DEFAULT_FIX_ROUNDS_PER_TICK = 6
_FIX_ROUND_NO = re.compile(r"FIX ROUND (\d+)/", re.IGNORECASE)


def _fix_rounds_per_tick(env: Mapping[str, str] | None = None) -> int:
    """How many NEW fix rounds the unowned-row path may file in one tick (default 6, oldest rows first).

    28 authors started in one burst on one route and exhausted its rate limit for everyone, reviews included.
    """
    source = os.environ if env is None else env
    try:
        value = int(str(source.get(FIX_ROUNDS_PER_TICK_ENV, DEFAULT_FIX_ROUNDS_PER_TICK)).strip())
    except ValueError:
        return DEFAULT_FIX_ROUNDS_PER_TICK
    return value if value >= 0 else DEFAULT_FIX_ROUNDS_PER_TICK


RULE_FIX_ROUND_TICK_LIMIT = "fix_round_tick_limit"


def _limit_fix_rounds(entries: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    """At most ``limit`` ``fix_round_same_branch`` decisions per tick, from EVERY path, oldest first (decision order).

    The first limit lived only on the unowned-row path, and the first live tick after it filed 23 rounds from the
    ordinary path (rows still ``awaiting_review`` with a request for changes): each round starts an author, and 28
    authors in one second exhausted a provider's rate limit for every route behind it (2026-11-15). A deferred round
    is recorded as a typed wait, never dropped silently; the row is decided again next tick.
    """
    kept = 0
    out: list[dict[str, Any]] = []
    for entry in entries:
        if entry.get("action") == "fix_round_same_branch":
            kept += 1
            if kept > limit:
                inputs = dict(entry.get("inputs") or {})
                inputs.update({"deferred_action": "fix_round_same_branch", "tick_limit": limit})
                out.append(
                    {
                        **entry,
                        "rule": RULE_FIX_ROUND_TICK_LIMIT,
                        "action": "wait",
                        "tier": "automatic",
                        "inputs": inputs,
                        "outcome": {},
                    }
                )
                continue
        out.append(entry)
    return out


def _fix_round_children(children: Iterable[Mapping[str, Any]] | None) -> list[Mapping[str, Any]]:
    reviewer_mod = importlib.import_module("hive.cp.reviewer")
    return [c for c in children or () if reviewer_mod._is_fix_round_child(c, None)]


def _fix_child_class(child: Mapping[str, Any]) -> str:
    """``live`` | ``delivered`` | ``attempt`` for one fix-round child.

    Two other loops retire these children AFTER the fact, so the status alone is not enough (live 2026-11-15): the
    reviewer's ``close_fix_round_child`` cancels a DELIVERED round as ``superseded`` (its parent carries the review),
    and the disposition loop cancels a FAILED one as ``failed_row_superseded`` (``orphan_failure:superseded``). A
    cancelled ``superseded`` child is therefore a completed round, and any other cancelled or failed child is an
    attempt that delivered nothing.
    """
    status = str(child.get("status") or "")
    if status in REVIEW_LIVE_STATUSES:
        return "live"
    if status in _DELIVERED_FIX_STATUSES:
        return "delivered"
    result = child.get("result")
    reason = str(result.get("failure_reason") or "").strip().lower() if isinstance(result, Mapping) else ""
    if status == "cancelled" and reason == "superseded":
        return "delivered"
    return "attempt"


def fix_round_attempts(children: Iterable[Mapping[str, Any]] | None, rounds: int) -> list[Mapping[str, Any]]:
    """The FAILED fix-round children of the round being filed (``rounds`` + 1): attempts that delivered nothing.

    A child whose brief names no round counts toward the current one. A cancelled child is an attempt unless the reviewer closed a delivered round (``superseded``).
    """
    out = []
    for child in _fix_round_children(children):
        if _fix_child_class(child) != "attempt":
            continue
        found = _FIX_ROUND_NO.search(str(child.get("description") or ""))
        if found is None or int(found.group(1)) == rounds + 1:
            out.append(child)
    return out


def unowned_fix_rounds(
    row: Mapping[str, Any], children: Iterable[Mapping[str, Any]] | None, *, now: float | None = None
) -> int | None:
    """Fix rounds DELIVERED for a ``review_changes_requested`` row nobody is fixing, else ``None`` (RV-HV-003).

    The lifecycle hands such a row to the worker ("a fix round on the same branch"), but the round only exists
    when the reviewer loop decided ``fix_round_same_branch`` while the row was still reviewable. A verdict that
    landed between two ticks moved the row to ``review_changes_requested`` first, and no loop looked at it again:
    live 2026-11-15, 18 of the 23 rows the verifier held at ``verify_awaiting_approval`` for 2-46 h were these,
    with no fix-round child. The escalation ladder would act (rung 3) but is dry_run.

    A number (completed fix rounds: the ``round`` argument of ``review_convergence``, whose next round is that plus
    one; the cap test below is its ``done < cap``) only for an EXACT-head request for changes (a stale verdict is the
    re-review path's), no lane-B exclusion, no live fix-round child, and rounds below the cap. Only a child that
    DELIVERED counts as a round. A failed child is an attempt: after :data:`FIX_ROUND_MAX_ATTEMPTS` of them the row is
    left to the reviewer's terminal question, and while the newest one is younger than
    :data:`FIX_ROUND_RETRY_COOLDOWN_S` the row waits (a provider's rate-limit window has to pass). At the cap the row
    is left to the same question: the loop never accepts a changes-requested head for want of listed findings.
    """
    if str(row.get("state") or "").strip() != "review_changes_requested" or row.get("lane_b_excluded"):
        return None
    facts = reviewer_row_facts(row)
    word = str(facts.get("review_verdict") or "").strip().lower().replace("-", "_").replace(" ", "_")
    if word not in _CHANGES_VERDICT_WORDS or facts.get("stale_approval"):
        return None
    if not facts.get("delivered_head") or not facts.get("reviewed_head"):
        return None
    kids = _fix_round_children(children)
    rounds = 0
    for child in kids:
        kind = _fix_child_class(child)
        if kind == "live":
            return None
        if kind == "delivered":
            rounds += 1
    reviewer_mod = importlib.import_module("hive.cp.reviewer")
    if rounds >= reviewer_mod.max_rounds():
        return None
    failed = fix_round_attempts(kids, rounds)
    if len(failed) >= FIX_ROUND_MAX_ATTEMPTS:
        return None
    if failed and now is not None:
        ended = [float(c["ended_at"]) for c in failed if isinstance(c.get("ended_at"), (int, float))]
        if ended and float(now) - max(ended) < FIX_ROUND_RETRY_COOLDOWN_S:
            return None
    return rounds


def _rounds_so_far(unowned: Mapping[str, int], row: Mapping[str, Any]) -> dict[str, int]:
    """``review_rounds`` for a row picked up by :func:`unowned_fix_rounds`, so the convergence rule reads its round."""
    job_id = str(row.get("job_id") or "")
    return {"review_rounds": unowned[job_id]} if job_id in unowned else {}


#: The states the reviewer loop acts on: a first review, the re-review an
#: approval for an older head earns (INBOX 40), and a blocked review -- the
#: OWNER is the reviewer in every one of them, so leaving one out would starve
#: the row for ever (a retry after the sandbox or merge base recovers is the
#: point; the executor's cooldown and the state's timeout bound it).
REVIEWABLE_STATES = frozenset({"awaiting_review", "in_review", "stale_approval", "blocked_infra"})


#: The parent statuses the review dispatch takes (``hive.bus.routers.admin``'s
#: ``REVIEWABLE_STATUSES``): named here so the loop's screen and the endpoint
#: cannot drift apart.
REVIEWABLE_PARENT_STATUSES = frozenset({"needs-review", "done"})

#: The rule a row the review dispatch will structurally refuse is recorded
#: under: one wait observation, no route slot, no budget unit.
RULE_REVIEW_NOT_ELIGIBLE = "review_not_eligible"


def not_reviewable_reason(parent_job: Mapping[str, Any], row: Mapping[str, Any], *, delivered_head: str = "") -> str:
    """Why the review dispatch will refuse a NEW review child for this row (``""``: it takes one).

    The screen is the dispatch's own refusals (orchestrator 2026-11-10 15:10Z:
    the local routes burned every pick on rows like these -- a review child, a
    triage report, a lane-B row, an empty delivery, a row that moved on, an
    approval covering the delivered head -- and the refused submit was recorded
    in the dry_run record shape): ``triage:`` reports, the doctor's shared
    ``never_reviewed_row`` / ``review_is_never_act``, ``is_empty_delivery``, and
    evidence that already covers the judged head. The shared predicates are the
    doctor's and the dispatch's own, so the callers cannot disagree; the tick's
    ``parent_job`` is preferred over the lifecycle row's stored facts, which can
    lag. Absence of proof is not proof: a fact neither source carries is not
    screened.
    """
    job = {
        "id": str(parent_job.get("id") or row.get("job_id") or ""),
        "kind": str(parent_job.get("kind") or row.get("kind") or ""),
        "status": str(parent_job.get("status") or row.get("status") or ""),
        "project": parent_job.get("project") or "",
        "repo": str(parent_job.get("repo") or row.get("repo") or ""),
        "head_branch": str(parent_job.get("head_branch") or row.get("head_branch") or ""),
        "result": dict(parent_job.get("result")) if isinstance(parent_job.get("result"), Mapping) else {},
    }
    try:
        declined = importlib.import_module("hive.workers.doctor_decline_paths")
        dispatch = importlib.import_module("hive.bus.domain.review_dispatch")
    except Exception as exc:  # noqa: BLE001 - fail OPEN: an unreadable predicate never blocks a pick
        LOGGER.warning("review screen not read: %s", _error_text(exc))
        return ""
    status = str(job["status"] or "").strip()
    if status and status not in REVIEWABLE_PARENT_STATUSES:
        return "moved_on"
    if job["kind"].startswith("triage:"):
        return "skipped_triage_row"
    reason = declined.never_reviewed_row(job)
    if reason:
        return reason
    if declined.review_is_never_act(job):
        return "skipped_protected"
    if review_queue.is_empty_delivery(job):
        return "skipped_empty_delivery"
    result = job["result"]
    if (result.get("review_evidence") or result.get("verdict")) and dispatch.stale_review_reason(
        result,
        judged_head=delivered_head or None,
        # the author's own family is not the row's review (2026-11-11): without
        # it a family approve read "already_reviewed" while the merge gate
        # refused it -- the row waited for a strong review for ever
        author_model=review_author(row, parent_job) or None,
        # the lifecycle row names the reviewer when the stored evidence does not (2026-11-11 drain)
        reviewer_model=str(row.get("review_model") or "").strip() or None,
    ) is None:
        return "already_reviewed"
    return ""


#: A test seam: the ``/v1/agents`` reader the freebuff feeder counts open slots
#: from (``None`` = the anonymous HTTP read).
FREEBUFF_AGENTS_FETCHER: Callable[[str], Any] | None = None

#: The worker kinds that claim freebuff jobs (hive/bus/domain/eligibility.py
#: aliases; the CLI Freebuff ships as registers kind=freebuff).
FREEBUFF_KINDS = frozenset({"freebuff", "freebuff-cli", "codebuff"})


def fetch_freebuff_agents(base_url: str, *, timeout: float = BUS_TIMEOUT) -> dict[str, Any]:
    """``GET {base_url}/v1/agents?status=online`` as JSON. Anonymous, GET only."""
    url = f"{base_url.rstrip('/')}/v1/agents?status=online"
    request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - http(s), GET only
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("agents"), list):
        raise ValueError("GET /v1/agents did not answer an {'agents': [...]} object")
    return payload


def _freebuff_open_slots(bus: Any) -> int:
    """Freebuff workers whose heartbeat is fresh (online): each pulls one queued job.

    The count comes from live heartbeats (the agents read), never a constant: the
    fill is the fleet's real freebuff headroom (operator 2026-11-08 18:10Z).
    """
    base_url = str(getattr(bus, "base_url", "") or "")
    if not base_url:
        return 0
    fetcher = FREEBUFF_AGENTS_FETCHER or fetch_freebuff_agents
    try:
        payload = fetcher(base_url)
    except Exception as exc:  # noqa: BLE001 - an unreadable heartbeat is zero slots, never a failed tick
        LOGGER.warning("freebuff agents not read: %s", _error_text(exc))
        return 0
    if not isinstance(payload, Mapping):
        return 0
    agents = payload.get("agents")
    if not isinstance(agents, list):
        return 0
    return sum(
        1 for a in agents if isinstance(a, Mapping) and str(a.get("kind") or "").strip().lower() in FREEBUFF_KINDS
    )


def _freebuff_claimable(job: Mapping[str, Any]) -> bool:
    """Whether a freebuff worker may claim this job (its own review kind or its eligibility)."""
    if str(job.get("kind") or "") == "review:freebuff":
        return True
    kinds = job.get("eligible_kinds")
    return isinstance(kinds, list) and any(str(k).lower() in FREEBUFF_KINDS for k in kinds)


def _freebuff_queue_counts(jobs: Iterable[Mapping[str, Any]] | None) -> tuple[int, int]:
    """``(queue_depth, authoring_pending)``: the open jobs freebuff can claim (18:10Z order).

    ``queue_depth`` is every open freebuff-claimable job (authoring and reviews);
    ``authoring_pending`` is the authoring half -- one non-zero pauses new review fills.
    """
    queue = authored = 0
    for job in jobs or []:
        if not isinstance(job, Mapping) or str(job.get("status") or "") not in REVIEW_LIVE_STATUSES:
            continue
        if not _freebuff_claimable(job):
            continue
        queue += 1
        if not str(job.get("kind") or "").startswith("review:"):
            authored += 1
    return queue, authored


def _freebuff_busy_parents(jobs: Iterable[Mapping[str, Any]] | None) -> set[str]:
    """Parents whose review child is running or about to: not fed again this tick."""
    busy: set[str] = set()
    for job in jobs or []:
        if not isinstance(job, Mapping) or not str(job.get("kind") or "").startswith("review:"):
            continue
        if str(job.get("status") or "") not in REVIEW_LIVE_STATUSES:
            continue
        parent = str(job.get("parent_job_id") or "").strip()
        if parent:
            busy.add(parent)
    return busy


def _freebuff_feed_decisions(
    rows: list[dict[str, Any]], jobs: Iterable[Mapping[str, Any]] | None, *, bus: Any = None
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The tick's freebuff queue fill (18:10Z): the pure plan, oldest rows first, never a fixed N.

    The agents read inside :func:`_freebuff_open_slots` is HTTP: the async
    caller runs this in a thread (``asyncio.to_thread``) so the tick never
    blocks its event loop on it.
    """
    plan_mod = importlib.import_module("hive.cp.freebuff_feed")
    queue_depth, authoring_pending = _freebuff_queue_counts(jobs)
    plan = plan_mod.plan(
        rows,
        queue_depth=queue_depth,
        open_slots=_freebuff_open_slots(bus),
        authoring_pending=authoring_pending,
        busy_parents=_freebuff_busy_parents(jobs),
    )
    counts = plan.counts()
    if counts.get("freebuff_idle_with_review_backlog"):
        # the SLO the operator named: freebuff idle while reviews wait
        LOGGER.warning("freebuff idle with a review backlog: %s", json.dumps(counts, sort_keys=True))
    return plan_mod.decisions(plan), counts


async def decide_reviewer(
    conn, rows: list[dict[str, Any]], *, now: float, bus: Any = None, **_kwargs: Any
) -> tuple[list[dict], str | None]:
    """The reviewer loop's pure ``decide``; needs the routes ledger to pick a route."""
    routes_mod = importlib.import_module("hive.cp.routes")
    reviewer = importlib.import_module("hive.cp.reviewer")
    ledger = await routes_mod.ledger_rows(conn)
    routes = routes_mod.merge_ledger(routes_mod.routes_from_roster(), ledger)
    live_by_model: dict[str, int] = {}
    jobs_now = _bus_jobs(bus)
    # Freebuff feeder (operator 2026-11-08 18:10Z): freebuff is pull-based and idles out of authoring
    # work while reviews wait.  Top its queue up from the oldest awaiting rows, up to its online
    # workers.  The fill needs no review route, so it is decided before the roster gate below and
    # survives an empty roster.  The agents read is HTTP: a thread, never the event loop.
    feed_out, feed_counts = await asyncio.to_thread(_freebuff_feed_decisions, rows, jobs_now, bus=bus)
    entry = _kwargs.get("entry")
    if isinstance(entry, dict) and feed_counts:
        entry["freebuff"] = feed_counts
    # Route load is MEASURED, not read from the ledger: ``routes.in_flight`` was 0 for every route while six
    # reviews were live on one of them (2026-11-06), so the pick ignored real load and every review piled
    # onto the first route.  Count the live review children by the model they are pinned to, and add each
    # review decided in this tick so one tick cannot send them all to the same route.
    from hive.core import route_select

    band_jobs = list(jobs_now or [])
    # Reviewer route circuit breaker (orchestrator 2026-11-08): three failures in the last ten outcomes, or
    # any rate limit, keeps a route out of the pick for ten minutes. A done review with a verdict counts as
    # a good outcome even though it made no commit.
    opened: dict[str, float] = {}
    if jobs_now:
        outcomes = []
        for job in jobs_now:
            if not str(job.get("kind") or "").startswith("review:"):
                continue
            pinned = job.get("preferred_models") or []
            key = str((pinned[0] if pinned else job.get("claimed_model")) or "").strip().lower()
            outcome = routes_mod.review_outcome(key, job, now)
            if outcome is not None:
                outcomes.append(outcome)
        # a breaker whose window lapsed inside the half-open window re-opens on ONE failure after the
        # lapse (the doctor's probe rule, DOCTOR-RETIREMENT.md row 34, 2026-11-11)
        try:
            half_open = await routes_mod.half_open_breakers(conn, now)
        except Exception as exc:  # noqa: BLE001 - an unreadable ledger means no half-open route this tick
            LOGGER.warning("half-open breakers not read: %s", _error_text(exc))
            half_open = {}
        opened = routes_mod.route_circuit(outcomes, now, half_open=half_open)
        # the per-route failure counts are durable (DOCTOR-RETIREMENT.md row 34): a circuit opened on this
        # tick's sample stays open for its window across a failed bus read or a runner restart
        try:
            await routes_mod.record_breakers(conn, routes_mod.route_failure_counts(outcomes, now), opened, now=now)
        except Exception as exc:  # noqa: BLE001 - a ledger write must never stop the reviewer loop
            LOGGER.warning("route breakers not recorded: %s", _error_text(exc))
    try:
        for key, until in (await routes_mod.open_breakers(conn, now)).items():
            opened[key] = max(float(opened.get(key) or 0.0), until)
    except Exception as exc:  # noqa: BLE001 - an unreadable ledger is this tick's sample alone
        LOGGER.warning("route breakers not read: %s", _error_text(exc))
    # a pin belongs to the route whose LAUNCH name it is (2026-11-12): the TokenLab DeepSeek-V4.1-Flash route and the
    # Freebuff seat share a lower-cased model id, and neither may read the other's load or circuit
    owners = routes_mod.launch_owners(routes)
    if opened:
        routes = [
            dataclasses.replace(
                route,
                saturated_until=max(
                    float(route.saturated_until or 0.0), routes_mod.breaker_until(route, opened, owners)
                ),
            )
            for route in routes
        ]
        LOGGER.warning("reviewer: route circuit open for %s", ", ".join(sorted(opened)))
    for job in jobs_now or []:
        if str(job.get("kind") or "").startswith("review:") and str(job.get("status") or "") in (
            "queued",
            "claimed",
            "running",
        ):
            pinned = job.get("preferred_models") or []
            if pinned:
                live_by_model[str(pinned[0]).lower()] = live_by_model.get(str(pinned[0]).lower(), 0) + 1
    if jobs_now is not None:
        # in-flight counts EVERY spelling a pin may use (the zoder launch name or
        # the model id, 2026-11-09 18:00Z item 1): a launch-aliased route counted
        # on its model id alone read 0 in flight and never looked saturated.
        routes = [routes_mod.with_in_flight(r, routes_mod.in_flight_for(r, live_by_model, owners)) for r in routes]
        # the board reads the ledger: persist what was measured (2026-11-06, routes said 0 while ~37 ran)
        try:
            await routes_mod.record_in_flight(conn, routes, now=now)
        except Exception as exc:  # noqa: BLE001 - a ledger write must never stop the reviewer loop
            LOGGER.warning("routes in_flight not recorded: %s", _error_text(exc))
    # STUDIO seat routes join the pick only while their daemon is live (2026-11-11): the tick's agent listing
    # names the seat capabilities an online daemon serves; no listing (or a test double) = no live seat.
    seat_reader = getattr(bus, "live_seat_capabilities", None)
    try:
        live_seats = seat_reader(now) if callable(seat_reader) else frozenset()
    except Exception as exc:  # noqa: BLE001 - an unread listing offers no seat; the rest of the pick is unchanged
        LOGGER.warning("seat daemons not read: %s", _error_text(exc))
        live_seats = frozenset()
    routes = routes_mod.gate_seat_routes(routes, live_seats)
    # the engine-gated rung is a review pool member only while its engine has
    # room after authoring (2026-11-09 18:00Z item 1); unreadable metrics fail open.
    gpu_slots = importlib.import_module("hive.cp.gpu_slots")
    try:
        engine_ok = await gpu_slots.engine_has_room()
    except Exception as exc:  # noqa: BLE001 - one failure never stops the tick
        LOGGER.warning("engine room not read: %s", _error_text(exc))
        engine_ok = True
    live_mode = (
        isinstance(entry, dict) and entry.get("mode") == "live"
        and (review_policy.paid_review.admission_enabled() or review_policy.require_unmetered_review())
    )
    loop = reviewer.ReviewerLoop(mode="live" if live_mode else "dry_run")
    out = []
    # The review timers (operator 2026-11-07, hive/cp/review_timers.py): the head budget, the routes away
    # from a timed-out model/host, and the stale-parent timer, all read from the tick's own bus jobs.
    timers_mod = importlib.import_module("hive.cp.review_timers")
    timer_cfg = timers_mod.config()
    by_job = {str(job.get("id") or ""): job for job in jobs_now or [] if isinstance(job, Mapping)}
    kids_by_parent = timers_mod.children_of(jobs_now or [])
    seat_ranges = {}
    host_by_route = _roster_hosts()
    # Cap questions are deduplicated independently of the optional age timers.
    asked = await _asked_review_heads(conn)
    grants = await _review_retry_grants(conn) if timer_cfg.timers else {}
    refused = await _review_refusals(conn) if timer_cfg.timers and timer_cfg.refused_max_s > 0 else {}
    timer_counts = {"ask_human": 0, "held": 0, "stale": 0, "avoided": 0}
    # Oldest first (operator 2026-11-07): the store hands rows over in ``job_id`` order, which for the fleet's
    # mixed uuid4/uuid7 ids is not age order, and the per-tick cap and the hourly budget are spent in decision
    # order. The row that has waited longest for its review is decided first. The states are the ones the
    # reviewer loop acts on (a first review, the re-review an approval for an older head earns, a blocked one).
    cooling = await _reviewer_cooldown_ids(conn, now)
    branch_holders = importlib.import_module("hive.cp.branch_items").holders(rows, now=now)
    expired_branch_holders = importlib.import_module("hive.cp.branch_items").expired_delivered_holders(rows, now=now)
    # ``needs_strong_review`` rows (05:30Z): a merge_ready row whose approve at the head is only
    # advisory comes BACK to this loop for the strong review -- the merge train refuses it.
    unowned: dict[str, int] = {}
    fix_limit = _fix_rounds_per_tick()
    for candidate in sorted(rows, key=_awaiting_age_key):
        if len(unowned) >= fix_limit:
            break
        cand_id = str(candidate.get("job_id") or "")
        cand_rounds = unowned_fix_rounds(candidate, kids_by_parent.get(cand_id, []), now=now)
        if cand_rounds is not None:
            unowned[cand_id] = cand_rounds
    reviewable = [
        row
        for row in rows
        if str(row["state"]) in REVIEWABLE_STATES | {"review_changes_requested"}
        or needs_strong_review(row)
        or str(row["job_id"]) in unowned
    ]
    live_reviewer = importlib.import_module("hive.cp.live_reviewer")
    allowed_actions = bus_client.live_actions(loop="reviewer")
    adopt_legacy = live_reviewer.adopt_enabled() and reviewer.ACT_ADOPT_LEGACY_REVIEW in allowed_actions
    observe_tail = live_reviewer.verdict_completion_enabled() and reviewer.ACT_COMPLETE_VERDICT in allowed_actions
    feed_parents = {str(decision["job_id"]) for decision in feed_out}
    for row in sorted(reviewable, key=_awaiting_age_key):
        if str(row["job_id"]) in feed_parents:
            continue
        facts = reviewer_row_facts(row)
        job_id = str(row["job_id"])
        parent_job = by_job.get(job_id) or {
            "id": job_id,
            "repo": row.get("repo"),
            "head_branch": row.get("head_branch"),
            "result": {"head_sha": facts.get("delivered_head") or row.get("head_sha")},
        }
        adoption = None
        if (
            (adopt_legacy or observe_tail)
            and job_id in by_job
            and parent_job.get("status") == "needs-review"
            and "result" in parent_job
            and not row.get("lane_b_excluded")
            and not bus_client.exclusion_reason(row)
        ):
            # The lifecycle projection lacks the result. Plan against the bus
            # snapshot and carry its preconditions into the eventual write.
            source = {**row, **parent_job, "state": row["state"]}
            if observe_tail:
                observation = reviewer.verdict_completion_decision(source, now=now)
                if observation:
                    out.append({"job_id": job_id, **observation})
            if adopt_legacy and not any(
                timers_mod.is_review(child) and child.get("status") in REVIEW_LIVE_STATUSES
                for child in kids_by_parent.get(job_id, [])
            ):
                adoption = reviewer.legacy_adoption_decision(source, now=now)
                if adoption and reviewer.ACT_SUBMIT_REVIEW not in allowed_actions:
                    out.append({"job_id": job_id, **adoption})
                    continue
        # A request for changes on an OLDER head than the delivered one is stale (a fix round already pushed a new
        # head): it is the re-review path's, below, never a fix round and never the exhausted-budget question
        # (2026-11-25: 6 rows parked for the operator with fix_budget_or_evidence_exhausted while their delivered head
        # had never been reviewed).
        # The re-review keeps the writer exclusion the fix-round branch applies.
        if (
            row.get("state") == "review_changes_requested"
            and facts.get("stale_approval")
            and (row.get("lane_b_excluded") or timers_mod.lane_b(parent_job) or timers_mod.lane_b(row))
        ):
            continue
        if row.get("state") == "review_changes_requested" and not facts.get("stale_approval"):
            # Authoring a fix does not consume a reviewer route or a review retry grant.
            # Keep writer exclusion, retry cooldown and both fix budgets authoritative.
            if row.get("lane_b_excluded") or timers_mod.lane_b(parent_job) or timers_mod.lane_b(row):
                continue
            skip = not_reviewable_reason(parent_job, row, delivered_head=str(facts.get("delivered_head") or ""))
            if skip and skip != "already_reviewed":
                out.append(
                    {
                        "job_id": job_id,
                        "rule": RULE_REVIEW_NOT_ELIGIBLE,
                        "action": "wait",
                        "tier": "automatic",
                        "inputs": {**facts, "skip_reason": skip},
                        "outcome": {},
                    }
                )
                continue
            children = kids_by_parent.get(job_id, [])
            fixes = _fix_round_children(children)
            if any(_fix_child_class(c) == "live" for c in fixes):
                continue  # the existing child owns this outcome
            holder = branch_holders.get(job_id)
            if holder is not None:
                out.append(
                    {
                        "job_id": job_id,
                        "rule": holder.rule,
                        "action": "wait",
                        "tier": "automatic",
                        "inputs": {**facts, "holder": holder.job_id},
                        "outcome": {},
                    }
                )
                continue
            rounds = unowned_fix_rounds(row, children, now=now)
            if rounds is None and unowned_fix_rounds(row, children) is not None:
                continue  # a failed attempt is still inside its retry cooldown
            problem = "fix_budget_or_evidence_exhausted"
            if rounds is not None:
                inputs = {
                    **facts,
                    "repo": row.get("repo"),
                    "branch": row.get("head_branch"),
                    "next_round": rounds + 1,
                    "max_rounds": reviewer.max_rounds(),
                    "attempt": len(fix_round_attempts(children, rounds)),
                }
                entry = {
                    "job_id": job_id,
                    "rule": reviewer.RULE_CONVERGENCE,
                    "action": reviewer.ACT_FIX_ROUND,
                    "tier": "automatic",
                    "inputs": inputs,
                    "outcome": {},
                }
                if jobs_now is None and not row.get("repo"):
                    # An incomplete snapshot cannot establish a permanent missing-repo refusal.
                    out.append(entry)
                    continue
                live = importlib.import_module("hive.cp.live_reviewer")
                try:
                    live.fix_round_spec(entry, row)
                except importlib.import_module("hive.cp.live_registry").Refused as exc:
                    problem = str(exc)
                else:
                    out.append(entry)
                    continue
            head = str(facts.get("delivered_head") or "").lower()
            if (job_id, head) not in asked:
                out.append(
                    {
                        "job_id": job_id,
                        "rule": RULE_REVIEW_CAP_EXHAUSTED,
                        "action": "ask_human",
                        "tier": "needs_approval",
                        "inputs": {**facts, "head": head, "reason": problem},
                        "outcome": {
                            "human": "operator",
                            "owner": "operator",
                            "question": f"{job_id}: changes requested; cannot submit a safe fix ({problem}). Repair, split or close?",
                        },
                    }
                )
            continue
        # A pick must be a pick the review dispatch will take (orchestrator 2026-11-10 15:10Z): rows the
        # dispatch structurally refuses burned every local-route pick and the refused submit was recorded
        # in the dry_run record shape. The screen shares the dispatch's own predicates; a screened row
        # gets one wait observation and takes no route slot.
        skip = not_reviewable_reason(
            parent_job, row, delivered_head=str(facts.get("delivered_head") or row.get("head_sha") or "")
        )
        if skip:
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_REVIEW_NOT_ELIGIBLE,
                    "action": "wait",
                    "tier": "automatic",
                    "inputs": {**facts, "skip_reason": skip},
                    "outcome": {},
                }
            )
            continue
        # A fix-round child (base_branch == head_branch, 2026-11-12) is settled, never picked: its delivery is its
        # parent's branch tip, the submit handler refuses it ``review_base_is_head`` on every tick, and while it
        # sits open its parent is held ``superseded_on_branch`` behind it.
        settle = reviewer.fix_round_settlement(
            row, parent_job, by_job.get(str((parent_job or {}).get("parent_job_id") or "")) if parent_job else None
        )
        if settle is not None:
            out.append({"job_id": job_id, **settle, "inputs": {**facts, **settle["inputs"]}})
            continue
        # Without the tick's job listing nothing proves a parent has no live review child: no timer fires.
        timers = (
            timers_mod.parent_timers(
                parent_job,
                kids_by_parent.get(job_id, []),
                now=now,
                cfg=timer_cfg,
                head=str(facts.get("delivered_head") or row.get("head_sha") or ""),
                entered_at=_as_number(row.get("entered_at")),
            )
            if jobs_now is not None
            else timers_mod.ParentTimers(head=str(facts.get("delivered_head") or row.get("head_sha") or ""))
        )
        granted = grants.get(job_id)
        if timers.exhausted and granted is not None:
            # the decision logic decided "retry": ONE more review of this head, unless a review started after
            # the grant already died (then the budget is spent again and the head is asked again)
            dead_after = [
                c
                for c in kids_by_parent.get(job_id, [])
                if str(c.get("id") or "") in timers.dead and (timers_mod.started_clock(c) or 0.0) > granted
            ]
            if not dead_after:
                timers = dataclasses.replace(timers, exhausted=False)
        # a decision-logic "retry" grant restarts the refusal clock: one more window before the head is asked again
        refused_at = max(refused.get(job_id) or 0.0, grants.get(job_id) or 0.0) if job_id in refused else None
        if (
            not timers.exhausted
            and not timers.live_child
            and jobs_now is not None
            and timers_mod.refused_stalled(refused_at, now, timer_cfg)
        ):
            # 2026-11-07: the bus refused every review for this row past the timer (its review cap): the review
            # capacity is gone, so the head budget is spent -- one question, the decision logic decides it
            timers = dataclasses.replace(timers, exhausted=True, refused_since=refused[job_id])
        if timers.exhausted and not timers.live_child:
            # The head budget is spent: ONE question per (row, head), then the row is held (no decision row
            # per tick, so the question stays the row's latest reviewer decision on /v1/cp/questions).
            asked_at = asked.get((job_id, timers.head))
            if asked_at is not None:
                timer_counts["held"] += 1
                continue
            if timers_mod.lane_b(parent_job) or timers_mod.lane_b(row):
                continue
            timer_counts["ask_human"] += 1
            out.append(
                {
                    "job_id": job_id,
                    "rule": timers_mod.RULE_EXHAUSTED,
                    "action": "ask_human",
                    "tier": "needs_approval",
                    "inputs": {
                        **timers.evidence(),
                        "attempts": len(timers.dead),
                        "budget": timer_cfg.head_attempts,
                        "revisit_at": now + timer_cfg.hold_s,
                    },
                    "outcome": {
                        "human": "operator",
                        "question": timers_mod.ask_human_question(job_id, timers),
                        "evidence": timers.evidence(),
                    },
                }
            )
            continue
        # A row whose review is already running, or that this loop asked for inside the live cooldown, is
        # not asked again -- the executor and the bus would refuse it (``cooldown``/``review_exists``) -- and
        # it must not take a route slot from a row nobody is reviewing (live 2026-11-07: those rows took the
        # slots in decision order, 176 rows an hour waited "no non-author route with headroom" while routes
        # had 34 free slots; the running review is already counted in the measured route load).
        # a review child the listing proves is past its TTL is being closed by the review timer this tick:
        # it holds nothing (any other live child, or no listing to prove it, still holds the row)
        expired_child = bool(
            jobs_now is not None
            and timer_cfg.timers
            and not timers.live_child
            and any(
                timers_mod.is_review(c) and timers_mod.ttl_expired(c, now, timer_cfg) is not None
                for c in kids_by_parent.get(job_id, [])
            )
        )
        in_flight = facts.get("review_child_status") in REVIEW_LIVE_STATUSES and not expired_child
        held = (
            "review_in_flight" if in_flight else ("review_cooldown" if job_id in cooling and not timers.stale else "")
        )
        # One open build row per work item (2026-11-07): a row whose branch another row is rewriting, or whose
        # tip a newer row carries, takes no route slot (nine rows of one branch each held review slots).
        holder = branch_holders.get(str(row["job_id"]))
        if not held and holder is not None:
            held = holder.rule
            facts = {**facts, "holder": holder.job_id, "reason": holder.reason()}
        elif not held and str(row.get("job_id") or "") in expired_branch_holders:
            expired_id = expired_branch_holders[str(row.get("job_id") or "")]
            facts = {
                **facts,
                "reason_code": "holder_expired",
                "expired_holder": expired_id,
                "reason": f"delivered holder {expired_id} expired by age; review may proceed",
            }
        if held:
            out.append(
                {
                    "job_id": row["job_id"],
                    "rule": held,
                    "action": "wait",
                    "tier": "automatic",
                    "inputs": facts,
                    "outcome": {},
                }
            )
            continue
        delivered = facts.get("delivered_head") or row.get("head_sha")
        dispatch = importlib.import_module("hive.bus.domain.review_dispatch")
        cap_kind = dispatch.review_cap_reached(kids_by_parent.get(job_id, []), str(delivered or ""))
        if (
            cap_kind
            and delivered
            and not row.get("approve_models_at_head")
            and (job_id, str(delivered).lower()) not in asked
        ):
            cap_children = [c for c in kids_by_parent.get(job_id, []) if str(c.get("kind") or "").startswith("review:")]
            counted = (
                [
                    c
                    for c in cap_children
                    if str(c.get("status") or "") != "cancelled" and not dispatch.gate_refused_check(c)
                ]
                if cap_kind == "row"
                else dispatch.reviews_for_head(cap_children, str(delivered))
            )
            verdicts: dict[str, int] = {}
            for child in counted:
                word = str(child_review_facts(parent_job, child).get("review_verdict") or "none")
                verdicts[word] = verdicts.get(word, 0) + 1
            evidence = {
                "head": str(delivered),
                "cap": cap_kind,
                "counted_children": [
                    {
                        "id": str(c.get("id") or ""),
                        "verdict": str(child_review_facts(parent_job, c).get("review_verdict") or "none"),
                    }
                    for c in counted
                ],
                "counted": len(counted),
                "verdicts": dict(sorted(verdicts.items())),
            }
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_REVIEW_CAP_EXHAUSTED,
                    "action": "ask_human",
                    "tier": "needs_approval",
                    "inputs": evidence,
                    "outcome": {
                        "owner": "operator",
                        "human": "operator",
                        "question": (
                            f"{job_id} reached the review {cap_kind} at head {delivered}: "
                            f"{len(counted)} counted children with verdicts {evidence['verdicts']}. "
                            "How should review proceed?"
                        ),
                        "evidence": evidence,
                    },
                }
            )
            continue
        # the verdict itself, when the child named its reviewer: the loop then
        # decides against the head that was ACTUALLY reviewed (INBOX 40(3))
        evidence: dict[str, Any] = {}
        if facts.get("review_verdict") and facts.get("review_model") and facts.get("reviewed_head"):
            evidence["review_evidence"] = {
                "reviewers": [{"model": facts["review_model"], "verdict": facts["review_verdict"]}],
                "head_sha": facts["reviewed_head"],
            }
        # 2026-11-11 (mark_merge_ready): the quorum is judged over EVERY exact-head approve the
        # backfill recorded (``approve_models_at_head``, all review children), the same list the
        # merge gate's ``_merge_approvals_meet`` reads -- not only the child that speaks for the
        # row, which is often a later cancelled one with no verdict.  A CRITICAL row thus meets
        # its quorum only with two families, exactly as the merge gate counts them.
        exact_models = [str(m or "").strip() for m in (row.get("approve_models_at_head") or []) if str(m or "").strip()]
        if delivered and exact_models:
            block = evidence.setdefault("review_evidence", {"reviewers": [], "head_sha": delivered})
            present = {
                str(r.get("model") or "").strip()
                for r in block["reviewers"]
                if review_queue.same_head(str(r.get("head_sha") or block.get("head_sha") or ""), delivered)
            }
            for model in exact_models:
                if model not in present:
                    block["reviewers"].append({"model": model, "verdict": "approve", "head_sha": delivered})
                    present.add(model)
        # RV-HV-001: every non-author model whose newest exact-head verdict is a request for changes blocks the
        # head, whichever child speaks for the row (the quorum reads one request_changes as a block, so a mixed
        # approve and reject at one head resolves to the block).
        kids_here = kids_by_parent.get(job_id, [])
        signed_credit = {
            proof[0].model
            for child in kids_here
            if (proof := review_policy.paid_review.verified_credit(child)) and proof[1] == delivered
        }
        if delivered and kids_here:
            author_text = review_author(row, parent_job)
            blockers = reject_models_at_head(
                parent_job,
                kids_here,
                head=str(delivered),
                exclude_families=(
                    reviewer.blocked_families([author_text] if author_text else [])
                    - {
                        review_queue.family_of(m)
                        for m in signed_credit
                        if review_policy.paid_review.independent(review_queue.family_of(m), [author_text])
                    }
                ),
            )
            if blockers:
                block = evidence.setdefault("review_evidence", {"reviewers": [], "head_sha": delivered})
                known = {(str(r.get("model") or "").strip(), str(r.get("verdict") or "")) for r in block["reviewers"]}
                for model in blockers:
                    if (model, "request_changes") not in known:
                        block["reviewers"].append({"model": model, "verdict": "request_changes", "head_sha": delivered})
        # The tier inputs: the row's stored facts first, the parent's result
        # behind them (a fact neither source carries is None, and tier_of reads
        # STANDARD -- see delivered_run_facts, 2026-11-11).
        parent_res = _result_dict(parent_job.get("result")) if isinstance(parent_job, Mapping) else {}
        review_row = reviewer.ReviewRow.from_job(
            {
                "id": row["job_id"],
                "repo": row.get("repo"),
                "head_branch": row.get("head_branch"),
                "head_sha": delivered,
                "claimed_model": review_author(row, parent_job) or None,
                # the row's tier travels with it (05:30Z): the advisory floor the loop applies to
                # the pick must be the same tier the merge gate refused the row at
                "complexity": row.get("complexity") or parent_res.get("complexity"),
                "files_changed": row.get("files_changed") or parent_res.get("files_changed"),
                "result": {"head_sha": delivered, **evidence, **_rounds_so_far(unowned, row)}
                if delivered
                else {**evidence, **_rounds_so_far(unowned, row)},
            }
        )
        if signed_credit:
            review_row = dataclasses.replace(review_row, signed_credit_models=frozenset(signed_credit))
        pool = timers_mod.avoid_routes(routes, timers, host_by_route)
        if len(pool) != len(routes):
            timer_counts["avoided"] += 1
        large_for_agy = (
            kids_here
            and any(r.id == review_seat_size.AGY for r in pool)
            and await asyncio.to_thread(
                review_seat_size.known_oversize,
                job_id,
                parent_job.get("repo"),
                parent_job.get("head_branch"),
                parent_job.get("base_branch"),
                delivered,
                kids_here,
                seat_ranges,
            )
        )
        if large_for_agy:
            pool = [r for r in pool if r.id != review_seat_size.AGY]
        fresh_pool = timers_mod.avoid_answered_families(pool, timers)
        band_args = {"jobs": band_jobs} if route_select.enabled() else {"jobs": [parent_job] if parent_job else []}
        decision = loop.decide(review_row, fresh_pool, now=now, engine_ok=engine_ok, **band_args)
        if len(fresh_pool) != len(pool) and decision.action != "submit_review":
            # every route at the row's floor is a family that already answered: ask again (the per-head cap bounds it)
            decision = loop.decide(review_row, pool, now=now, engine_ok=engine_ok, **band_args)
        if decision.rule == reviewer.RULE_REVIEWER_UNAVAILABLE:
            if adoption:
                # A dispatchable row gets its review this tick. Adopt only a
                # waiting row so the legacy repair and dispatch never race.
                out.append({"job_id": job_id, **adoption})
                continue
            reasons = dict((decision.outcome or {}).get("reasons") or {})
            offered = {r.id for r in pool}
            reasons.update({r.id: "review_retry_cooldown" for r in routes if r.id not in offered})
            if large_for_agy:
                reasons[review_seat_size.AGY] = "seat_diff_too_large"
            decision.outcome = {**(decision.outcome or {}), "reasons": dict(sorted(reasons.items()))}
            decision.inputs["route_reasons"] = dict(sorted(reasons.items()))
        if decision.action in reviewer.ROUTE_ACTIONS and not (decision.inputs or {}).get("review_floor"):
            # a floor-targeted ask (a reviewer that can close the row) still goes; a plain re-ask past half the
            # bus's per-head cap earns nothing the earlier reviews did not, and is recorded, not refused
            capped = review_cap_no_quorum(parent_job, kids_by_parent.get(job_id, []), str(delivered or ""))
            if capped is not None:
                out.append(
                    {
                        "job_id": row["job_id"],
                        "rule": RULE_REVIEW_CAP_NO_QUORUM,
                        "action": "wait",
                        "tier": "automatic",
                        "inputs": {**facts, **capped},
                        "outcome": {},
                    }
                )
                continue
        if timers.stale and decision.action == "submit_review":
            decision.rule = timers_mod.RULE_STALE  # the parent-level timer named on the decision row
            timer_counts["stale"] += 1
        picked_route = (decision.inputs or {}).get("route")
        if picked_route and decision.action == "submit_review":
            if route_select.enabled():
                picked = next((r for r in routes if r.id == picked_route), None)
                if picked:
                    band_jobs.append(
                        {"status": "claimed", "claimed_model": picked.model, "claimed_provider": picked.provider}
                    )
            routes = [routes_mod.with_in_flight(r, r.in_flight + 1) if r.id == picked_route else r for r in routes]
        # never overwrite what the loop itself proved: fill the blanks the
        # lifecycle facts answer (INBOX 40(3): reviewed_head, delivered_head)
        inputs = dict(decision.inputs)
        if job_id in unowned:
            attempts = len(fix_round_attempts(kids_by_parent.get(job_id, []), unowned[job_id]))
            if attempts:
                inputs["attempt"] = attempts
        for key, value in facts.items():
            if not inputs.get(key):
                inputs[key] = value
        if timers.dead or timers.stale or timers.avoid_families:
            inputs["review_timers"] = timers.evidence()
        out.append(
            {
                "job_id": row["job_id"],
                "rule": decision.rule,
                "action": decision.action,
                "tier": decision.tier,
                "inputs": inputs,
                "outcome": dict(decision.outcome or {}),
            }
        )
    out.extend(
        await asyncio.to_thread(
            reroute_stuck_reviews,
            bus,
            rows,
            routes,
            now=now,
            engine_ok=engine_ok,
            automatic=loop.mode == "live",
            seat_ranges=seat_ranges,
        )
    )
    out.extend(over_limit_review_child_decisions(bus))
    out.extend(review_overreach_decisions(rows, _bus_jobs(bus) or []))
    out.extend(review_writeback_decisions(jobs_now, now=now))
    out = _limit_fix_rounds(out, _fix_rounds_per_tick())
    if any(timer_counts.values()):
        LOGGER.info("review_timers: %s", json.dumps(timer_counts, sort_keys=True))
    return out + feed_out, None


def review_writeback_decisions(jobs: list[Mapping[str, Any]] | None, *, now: float) -> list[dict[str, Any]]:
    """DOCTOR-RETIREMENT rows 5/27/3: the review-queue write-back and the stuck-row question (bus jobs in).

    The decisions come from :mod:`hive.cp.review_writeback` (the doctor's
    ``process_awaiting_review_row`` transitions by import); a failure in the port
    is logged and yields nothing -- a write-back is never guessed.
    """
    if not jobs:
        return []
    try:
        return importlib.import_module("hive.cp.review_writeback").decisions(jobs, now=now)
    except Exception as exc:  # noqa: BLE001 - one failed rule never stops the reviewer tick
        LOGGER.warning("review write-back decisions not made: %s", _error_text(exc))
        return []


def review_overreach_decisions(rows: list[dict[str, Any]], jobs: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """S6: one question per row whose review child pushed code onto the author branch."""
    if not jobs:
        return []
    timers_mod = importlib.import_module("hive.cp.review_timers")
    reviewer = importlib.import_module("hive.cp.reviewer")
    by_parent = timers_mod.children_of(jobs)
    out: list[dict[str, Any]] = []
    for row in rows:
        job_id = str(row.get("job_id") or "")
        decision = reviewer.review_overreach_decision(row, by_parent.get(job_id, []))
        if decision is not None:
            out.append({"job_id": job_id, **decision})
    return out


def over_limit_review_child_decisions(bus: Any) -> list[dict[str, Any]]:
    """S15: cancel the live review children past the per-row limit (2026-11-07).

    A parent with more live children than the limit is stuck: the extras cannot
    add a distinct verdict. The parent and its branch are not touched; one
    decision per extra child asks the reviewer loop's executor to cancel it.
    """
    jobs = _bus_jobs(bus)
    if not jobs:
        return []
    try:
        limit = max(1, int(os.environ.get("HIVE_CP_REVIEW_CHILD_LIMIT", "2")))
    except (TypeError, ValueError):
        limit = 2
    timers_mod = importlib.import_module("hive.cp.review_timers")
    reviewer = importlib.import_module("hive.cp.reviewer")
    out: list[dict[str, Any]] = []
    try:
        cancel_cap = max(1, int(os.environ.get("HIVE_CP_REVIEW_CHILD_CANCEL_PER_TICK", "10")))
    except (TypeError, ValueError):
        cancel_cap = 10
    remaining = cancel_cap
    for parent_id, children in timers_mod.children_of(jobs).items():
        for child in reviewer.extra_review_children(children, limit)[:remaining]:
            remaining -= 1
            out.append(
                {
                    "job_id": str(child.get("id") or ""),
                    "rule": reviewer.RULE_CHILD_OVER_LIMIT,
                    "action": reviewer.ACT_CANCEL_REVIEW_CHILD,
                    "tier": "automatic",
                    "inputs": {
                        "kind": child.get("kind"),
                        "repo": child.get("repo"),
                        "parent_job_id": parent_id,
                    },
                    "outcome": {},
                }
            )
        if remaining <= 0:
            break
    return out


def _roster_hosts() -> dict[str, str]:
    """``route id -> host`` from the reviewer roster (``{}`` when it cannot be read)."""
    try:
        return {
            str(entry.get("id") or ""): str(entry.get("host") or "").lower()
            for entry in review_queue.load_roster()
            if isinstance(entry, Mapping) and str(entry.get("id") or "").strip()
        }
    except Exception as exc:  # noqa: BLE001 - no host map only means "avoid by model"
        LOGGER.warning("reviewer roster hosts not read: %s", _error_text(exc))
        return {}


async def _review_retry_grants(conn) -> dict[str, float]:
    """``job_id -> created_at`` of the decision logic's latest reviewer-loop ``retry`` (one more review). Never raises."""
    try:
        cursor = await conn.execute(
            "SELECT job_id, outcome_json, created_at FROM decisions WHERE loop = 'reviewer' AND rule LIKE ? "
            "AND action = 'decided'",
            ("decision_logic:%",),
        )
        rows = await _fetchall(cursor)
    except Exception as exc:  # noqa: BLE001 - no grants read: the head budget holds as before
        LOGGER.warning("review retry grants not read: %s", _error_text(exc))
        return {}
    out: dict[str, float] = {}
    for job_id, raw, created in rows:
        try:
            outcome = json.loads(raw or "{}")
        except (TypeError, ValueError):
            continue
        if isinstance(outcome, Mapping) and outcome.get("decision") == "retry":
            out[str(job_id)] = max(out.get(str(job_id), 0.0), float(created or 0.0))
    return out


def review_author(row: Mapping[str, Any], parent_job: Mapping[str, Any]) -> str:
    """The author model: the lifecycle's ``claimed_model``, else the legacy fallbacks on the bus row.

    Astra 2026-11-07: the adapter kept only ``claimed_model``, so a row whose author is recorded only as
    ``result.models.author`` / ``result.author_model`` / ``result.author`` had no author and no reviewer.
    """
    claimed = str(row.get("claimed_model") or "").strip()
    if claimed:
        return claimed
    job = dict(parent_job or {})
    return review_queue.legacy_author_model(job, _result_dict(job.get("result")))


async def _review_refusals(conn) -> dict[str, float]:
    """``job_id -> first review_exists refusal`` since its last executed review (``review_timers``). Never raises."""
    try:
        cursor = await conn.execute(
            "SELECT job_id, outcome_json, created_at FROM decisions WHERE loop = 'reviewer' AND action = 'submit_review'"
        )
        rows = await _fetchall(cursor)
    except Exception as exc:  # noqa: BLE001 - unread refusals: the head budget holds as before
        LOGGER.warning("review refusals not read: %s", _error_text(exc))
        return {}
    timers_mod = importlib.import_module("hive.cp.review_timers")
    return timers_mod.refused_since({"job_id": j, "outcome": o, "created_at": c} for j, o, c in rows)


async def _asked_review_heads(conn) -> dict[tuple[str, str], float]:
    """``(job_id, head) -> created_at`` of every head-budget question the reviewer loop recorded. Never raises."""
    try:
        cursor = await conn.execute(
            "SELECT job_id, inputs_json, created_at FROM decisions WHERE loop = 'reviewer' AND rule IN (?, ?) "
            "AND action IN ('ask_human', 'decision_pending')",
            ("review_attempts_exhausted", RULE_REVIEW_CAP_EXHAUSTED),
        )
        rows = await _fetchall(cursor)
    except Exception as exc:  # noqa: BLE001 - an unread store asks again at most once per dedup window
        LOGGER.warning("review head questions not read: %s", _error_text(exc))
        return {}
    out: dict[tuple[str, str], float] = {}
    for job_id, raw, created in rows:
        try:
            inputs = json.loads(raw or "{}")
        except (TypeError, ValueError):
            inputs = {}
        head = str((inputs or {}).get("head") or "").lower() if isinstance(inputs, Mapping) else ""
        try:
            stamp = float(created or 0.0)
        except (TypeError, ValueError):
            stamp = 0.0  # an unreadable stamp is still a recorded question: the head stays asked
        out[(str(job_id), head)] = stamp
    return out


#: A queued review child older than this on a route with no headroom moves to the next route.
REROUTE_AFTER_S = 180.0
#: ... and any queued review child this old moves whether or not its route reports saturation.
REROUTE_HARD_AFTER_S = 900.0


def _uuid7_age(job_id: str, now: float) -> float | None:
    try:
        return now - int(str(job_id).replace("-", "")[:12], 16) / 1000.0
    except ValueError:
        return None


def reroute_stuck_reviews(
    bus: Any,
    rows: list[dict[str, Any]],
    routes: list[Any],
    *,
    now: float,
    engine_ok: bool = True,
    automatic: bool = False,
    seat_ranges=None,
) -> list[dict]:
    """One ``reroute_review`` decision per queued review child stuck on a saturated route.

    Operator 2026-11-06: "we cannot bottleneck reviews beginning at GPT-OSS; escalate to a different
    reviewer if GPT-OSS has all slots filled."  A review is pinned to one route's model when it is
    submitted; if that route fills up, the queued child waits for it alone.  Pure over the tick's job
    rows: no bus write here, the live handler performs the re-pin.
    """
    reviewer = importlib.import_module("hive.cp.reviewer")
    jobs = _bus_jobs(bus)
    if not jobs:
        return []
    from hive.cp.review_timers import children_of

    children = children_of(jobs)
    seat_ranges = {} if seat_ranges is None else seat_ranges
    by_id = {str(r.get("job_id")): {**r, "id": r.get("job_id")} for r in rows}
    by_id.update({str(j["id"]): j for j in jobs if j.get("id")})
    # every spelling a pin may use (2026-11-09 18:00Z item 1): the queued child's
    # pin is the served launch name on aliased routes and the model id elsewhere
    routes_mod = importlib.import_module("hive.cp.routes")
    by_model: dict[str, Any] = {}
    _owners = routes_mod.launch_owners(routes)
    for _r in routes:
        for _name in routes_mod.route_pin_keys(_r, _owners):
            by_model.setdefault(_name, _r)
    out: list[dict] = []
    for job in jobs:
        kind = str(job.get("kind") or "")
        if not kind.startswith("review:") or str(job.get("status") or "") != "queued":
            continue
        pinned = job.get("preferred_models") or []
        current = str(pinned[0]).lower() if pinned else ""
        result = review_queue._result_dict(job.get("result"))
        parked_here = (
            automatic and (review_policy.paid_review.admission_enabled() or review_policy.require_unmetered_review())
            and review_policy.legacy_automatic_review(job)
            and (not current or (result.get("parked_review_route") == current
                                 and str(result.get("worker_error") or "").startswith("infra_release:")))
        )
        age = _uuid7_age(str(job.get("id") or ""), now)
        if age is None:
            continue
        # the clock restarts at every move (a reroute stamps last_update_at): a child just re-pinned
        # is never moved again until it has waited a full window on its new route (no ping-pong)
        updated = job.get("last_update_at")
        if isinstance(updated, (int, float)) and updated > 0:
            age = min(age, now - float(updated))
        if not parked_here and age < REROUTE_AFTER_S:
            continue
        route_now = by_model.get(current)
        # a seat whose daemon is not live (stopped, quota spent) serves nothing: its children move like a full route's
        saturated = route_now is not None and (
            route_now.headroom(now) <= 0 or (routes_mod.is_seat(route_now) and not routes_mod.seat_live(route_now))
        )
        if not (parked_here or saturated or age >= REROUTE_HARD_AFTER_S):
            continue
        parent = by_id.get(str(job.get("parent_job_id") or ""), {})
        parent_result = review_queue._result_dict(parent.get("result"))
        state = parent_result.get("review_state") or {}
        tried = review_queue.tried_route_names(state if isinstance(state, dict) else {}, review_queue.load_roster())
        authors = review_queue.author_models(parent.get("claimed_model"), parent_result)
        if parked_here:
            tried.update(review_policy.paid_review.recent_parks(result, now))
        # the pin may be the served launch name of a route whose model id differs: the
        # route it already sits on is excluded by every spelling, or the child "moves" onto its own route
        # (2026-11-09: 483 of 1012 live reroutes re-targeted the route the child already sat on)
        pool = [
            r
            for r in routes
            if current not in routes_mod.pin_names(getattr(r, "model", ""), getattr(r, "launch", None))
            and not (
                {
                    str(getattr(r, "id", "")).lower(),
                    *routes_mod.pin_names(getattr(r, "model", ""), getattr(r, "launch", None)),
                }
                & tried
            )
        ]
        if any(r.id == review_seat_size.AGY for r in pool) and review_seat_size.known_oversize(
            job.get("parent_job_id"),
            job.get("repo"),
            job.get("head_branch"),
            job.get("base_branch"),
            review_seat_size.dispatch_head(job.get("description")),
            children.get(job.get("parent_job_id"), []),
            seat_ranges,
        ):
            pool = [r for r in pool if r.id != review_seat_size.AGY]
        candidate = (
            reviewer.pick_route(
                pool,
                authors=authors,
                now=now,
                repo=job.get("repo"),
                engine_ok=engine_ok,
                automatic=automatic,
                tier=review_policy.tier_of(parent) if parked_here else None,
                strong_only=parked_here,
                jobs=[parent] if parent else [],
                job_id=str((parent or {}).get("id") or ""),
            )
            if authors
            else None
        )
        if candidate is None:
            continue
        out.append(
            {
                "job_id": str(job["id"]),
                "rule": "review_reroute",
                "action": "reroute_review",
                "tier": "automatic",
                "inputs": {
                    "route": candidate.id,
                    "route_family": candidate.family,
                    "route_model": candidate.model,
                    "from_model": current,
                    "age_s": round(age),
                    "parent_job_id": job.get("parent_job_id"),
                    "repo": job.get("repo") or job.get("project"),
                    "authors": authors,
                },
                "outcome": {},
            }
        )
    return out


# ---------------------------------------------------------------------------
# The placer and the pool manager (2026-11-05): the two loops that read hosts.
# ---------------------------------------------------------------------------

#: loop -> the job_id key its ``not_implemented`` observation is written under.
#: A loop-level observation has no job; ``None`` is the decisions column's own
#: "not about one job", and the rule's per-hour gap is what keeps it unique.
NOT_IMPLEMENTED_JOB_ID: None = None


def _without_excluded(
    rows: list[dict[str, Any]], lifecycle_rows: Iterable[Mapping[str, Any]] = ()
) -> list[dict[str, Any]]:
    """The rows a live action may touch: everything but an excluded repo's.

    The placer and the pool manager place and re-offer from these reads, so the
    lane-B guard belongs here as well as on the disposition loop: a
    ``riskyeats`` row never becomes an offer, a re-offer, a claim count or a
    host's load. A row is excluded by its own ``repo``/branch/description, or by
    the fact the backfill recorded on its lifecycle row (``lane_b_excluded``)
    for a bus row that does not name the repository itself.
    """
    facts = {
        str(row.get("job_id") or ""): row
        for row in lifecycle_rows
        if row.get("job_id") and bool(row.get("lane_b_excluded"))
    }
    kept: list[dict[str, Any]] = []
    for row in rows:
        if bus_client.exclusion_reason(row) == bus_client.LANE_B_REASON:
            continue
        if str(row.get("id") or row.get("job_id") or "") in facts:
            continue
        kept.append(row)
    return kept


def jobs_status(rows: Iterable[Mapping[str, Any]]) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
    """The (queued, claimed) job rows of one bus read, in bus order."""
    queued = [row for row in rows if str(row.get("status") or "") == QUEUED_STATUS]
    claimed = [row for row in rows if str(row.get("status") or "") in CLAIMED_STATUSES]
    return queued, claimed


def read_failure_decision(loop: str, what: str, exc: BaseException, *, now: float) -> dict[str, Any]:
    """The observation a loop records when one of its reads failed.

    Recorded like every other decision (``dry_run``, no job) so a dashboard
    and ``/v1/cp/decisions`` show the tick ran and what it could not read. The
    reason carries the error class and message, never a traceback.
    """
    return {
        "job_id": NOT_IMPLEMENTED_JOB_ID,
        "rule": f"{what}_read_failed",
        "action": "observe",
        "tier": "automatic",
        "inputs": {"loop": loop, "read": what},
        "outcome": {"error": f"{type(exc).__name__}: {exc}", "observed_at": now},
    }


#: how long the tick waits for ``/v1/jobs`` and ``/v1/hosts``. A read that
#: overruns is a recorded observation, never a tick that hangs.
READ_TIMEOUT_S = BUS_TIMEOUT


class BusReads:
    """The bus inputs one tick hands the placer and the pool manager.

    The job rows are the ones the tick already fetched (``GET /v1/jobs``); the
    host roster is one anonymous ``GET /v1/hosts`` on the same base URL, made
    lazily so a tick that only runs the merge loop never pays for it. Each read
    is remembered with its outcome: a failure is ``jobs_ok``/``hosts_ok`` false
    plus the exception, which the loops turn into an observation decision
    instead of letting it kill the tick.

    Nothing here writes: both calls are GETs and the results are only read.
    """

    def __init__(
        self,
        rows: Iterable[Any] = (),
        *,
        base_url: str = "",
        jobs_error: BaseException | None = None,
        hosts_fetcher: Callable[[str], dict[str, Any]] | None = None,
        host_caps_file: str | None = None,
        default_host_caps_file: bool = True,
        agents_fetcher: Callable[[str], list[dict[str, Any]]] | None = None,
    ):
        self.rows: list[dict[str, Any]] = [dict(row) for row in rows if isinstance(row, Mapping)]
        self.base_url = base_url
        self.jobs_error = jobs_error
        self._hosts_fetcher = hosts_fetcher or fetch_hosts
        self._agents_fetcher = agents_fetcher
        self._agents: list[dict[str, Any]] | None = None
        self._seat_caps: frozenset[str] | None = None
        self._hosts_payload: dict[str, Any] | None = None
        self.hosts_error: BaseException | None = None
        self._records: dict[str, dict[str, Any]] | None = None
        #: the lifecycle rows the tick refreshed (claimed-but-not-listed jobs):
        #: the whole ``lifecycle`` snapshot, never a decider's subset
        self.lifecycle_rows: list[Mapping[str, Any]] = []
        # ``None`` means "the env's HIVE_HOST_CAPS_FILE, if set"; a string is an
        # explicit path and "" means "no file" (the documented defaults).
        if host_caps_file is None and default_host_caps_file:
            self._caps_file: str | None = None
        else:
            self._caps_file = host_caps_file or ""

    # ------------------------------------------------------------- jobs
    @property
    def jobs_ok(self) -> bool:
        return self.jobs_error is None

    @property
    def bus_job_rows(self) -> list[Mapping[str, Any]] | None:
        """The tick's own ``GET /v1/jobs`` snapshot (``None`` when the read failed).

        The live handlers' port read (``hive.cp.bus_client.BusClient``): a tick
        whose jobs read failed answers nothing and the loops that need the
        snapshot (the unpushed-head redo's child lookup) refuse safely.
        """
        return self.rows if self.jobs_error is None else None

    def queued_rows(self) -> list[dict[str, Any]]:
        return _without_excluded(jobs_status(self.rows)[0], self.lifecycle_rows)

    def claimed_rows(self) -> list[dict[str, Any]]:
        """The claimed jobs: the bus rows' own, plus any the store says is claimed.

        A host runs the jobs the bus says it runs. The bus listing is the truth
        for that; the lifecycle store the tick already refreshed is the same
        truth one tick behind, and it catches a listing that has not caught up
        (or a test that seeds the store and not the bus).
        """
        claimed = jobs_status(self.rows)[1]
        seen = {str(row.get("id") or row.get("job_id") or "") for row in claimed}
        extra: list[dict[str, Any]] = []
        for row in self.lifecycle_rows:
            job_id = str(row.get("job_id") or row.get("id") or "")
            if not job_id or job_id in seen or str(row.get("state") or "") not in CLAIMED_STATES:
                continue
            extra.append(
                {
                    "id": job_id,
                    "status": str(row.get("state")),
                    "kind": row.get("kind"),
                    "repo": row.get("repo"),
                    "priority": row.get("priority"),
                    "claimed_host": row.get("claimed_host"),
                    "submitted_at": row.get("entered_at"),
                }
            )
        return _without_excluded(claimed + extra, self.lifecycle_rows)

    def host_names(self) -> list[str]:
        """The hosts the claimed jobs name (a host the roster has not listed yet)."""
        return sorted({host for host in (claimed_host(row) for row in self.claimed_rows()) if host})

    # ----------------------------------------------------------- agents
    def agents(self) -> list[dict[str, Any]]:
        """The tick's ``GET /v1/agents`` listing, read once (2026-11-11: the disk pass and the
        orphan stage's live worker kinds share it with the seat gate). A failed read is an
        empty listing, logged once; no seat, no disk fact, no kind is ever guessed from it."""
        if self._agents is None:
            try:
                self._agents = (self._agents_fetcher or fetch_agents)(self.base_url) if self.base_url else []
            except Exception as exc:  # noqa: BLE001 - a failed read is an empty listing
                LOGGER.warning("GET /v1/agents failed: %s", _error_text(exc))
                self._agents = []
        return list(self._agents)

    # ------------------------------------------------------------ seats
    def live_seat_capabilities(self, now: float) -> frozenset[str]:
        """The STUDIO seat capabilities a live seat daemon serves (``GET /v1/agents``, once per tick).

        A failed read offers no seat (the reviewer pick then works as before the seats joined it).
        """
        if self._seat_caps is None:
            routes_mod = importlib.import_module("hive.cp.routes")
            self._seat_caps = routes_mod.live_seat_capabilities(self.agents(), now)
        return self._seat_caps

    # ------------------------------------------------------------ hosts
    async def ensure_hosts(self, *, now: float, loop: str = "placer") -> dict[str, Any] | None:
        """Read ``/v1/hosts`` once per tick; return an observation on failure.

        ``loop`` is the caller that wanted the roster: the placer by default,
        ``pool_manager`` from the pool decider. A failure is filed against the
        loop that asked, so the pool manager's broken host read is not recorded
        as a placer observation.
        """
        if self._hosts_payload is not None or self.hosts_error is not None:
            return None
        if not self.base_url and self._hosts_fetcher is fetch_hosts:
            self.hosts_error = ValueError("no bus base URL for GET /v1/hosts")
            return read_failure_decision(loop, "hosts", self.hosts_error, now=now)
        try:
            payload = self._hosts_fetcher(self.base_url)
            if not isinstance(payload, Mapping) or not isinstance(payload.get("hosts"), list):
                raise ValueError("GET /v1/hosts did not answer a {'hosts': [...]} object")
        except Exception as exc:  # noqa: BLE001 - a failed read is an observation
            self.hosts_error = exc
            return read_failure_decision(loop, "hosts", exc, now=now)
        self._hosts_payload = dict(payload)
        return None

    @property
    def hosts_ok(self) -> bool:
        return self.hosts_error is None and self._hosts_payload is not None

    def host_rows(self, *, now: float) -> list[dict[str, Any]]:
        """The ``host_caps``-shaped row per host, merged with the caps file."""
        if self._records is None:
            payload = self._hosts_payload or {}
            caps_file = self._caps_file
            if caps_file is None:
                caps_file = _host_caps_file_path()
            rows = merged_host_rows(
                payload,
                now=now,
                caps_file=caps_file,
                extra_hosts=self.host_names(),
                ledger=getattr(self, "host_caps_ledger", None),
            )
            self._records = {str(row["host"]): row for row in rows}
        return [dict(row) for row in self._records.values()]

    def host_records(self, *, now: float) -> dict[str, dict[str, Any]]:
        """``{host: row}`` for the placer, which looks a claimed job's host up."""
        return {str(row["host"]): row for row in self.host_rows(now=now)}

    # ------------------------------------------------------------ times
    def submitted_at(self, row: Mapping[str, Any]) -> float:
        """When the job was submitted (epoch s), else when it entered its state.

        The scheduler sorts a tenant's jobs by this; a row that carries neither
        is treated as just submitted, which is the conservative choice for a
        dry-run report (it only affects the order inside one tenant).
        """
        for key in ("submitted_at", "created_at", "entered_at"):
            try:
                value = float(row.get(key))
            except (TypeError, ValueError):
                continue
            if value > 0:
                return value
        return 0.0


def _host_caps_file_path() -> str | None:
    """``HIVE_HOST_CAPS_FILE``, read at call time so a test can set it per tick."""
    host_caps = importlib.import_module("hive.cp.host_caps")
    return host_caps.caps_file_path()


def merged_host_rows(
    payload: Mapping[str, Any],
    *,
    now: float,
    caps_file: str | None = None,
    extra_hosts: Iterable[str] = (),
    ledger: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """One ``host_caps``-shaped row per host of a ``/v1/hosts`` answer.

    The bus listing already flattens the watcher's ``metadata.specs`` plus the
    heartbeat's ``load`` block (``load_1min``/``ram_used_pct``/``srv_free_gb``
    at the top level), so this is :func:`hive.cp.host_caps.caps_from_watcher`
    over the listed fields, merged with the optional ``HIVE_HOST_CAPS_FILE``
    (missing file: the documented default, amd64 / build+general / permanent).
    A claimed job naming a host the listing has not caught up with gets that
    host's declared default rather than vanishing from the placer's world.
    """
    host_caps = importlib.import_module("hive.cp.host_caps")
    watcher_rows = []
    for entry in payload.get("hosts") or []:
        if not isinstance(entry, Mapping):
            continue
        host = str(entry.get("host") or "").strip()
        if not host:
            continue
        specs = {
            "arch": entry.get("arch"),
            "cpu_threads": entry.get("cpu_threads"),
            "ram_gb": entry.get("ram_gb"),
            "gpus": entry.get("gpus") if isinstance(entry.get("gpus"), list) else [],
            "has_npu": entry.get("has_npu"),
        }
        last_heartbeat = entry.get("last_heartbeat")
        watcher_rows.append(
            host_caps.caps_from_watcher(
                host,
                specs,
                urn=str(entry.get("urn") or "") or None,
                last_heartbeat=float(last_heartbeat) if last_heartbeat is not None else None,
            )
        )
    # a host whose watcher row aged out of the listing still gets its declared
    # capabilities; the file is the only roster that can name it.
    overrides = host_caps.load_caps_file(caps_file)
    # The ledger carries the quarantine (consecutive_failures/quarantined_until).
    # Without it the placer's world believed a host the pool manager had just
    # quarantined was healthy (2026-11-05, item 16b).
    rows = host_caps.merge_host_caps(watcher_rows, overrides, worker_hosts=extra_hosts, now=now, ledger=ledger)
    # the listing's own load block, lifted onto the merged row keyed by host so
    # the pool manager reads the live number instead of the zero default.
    load_by_host = {}
    for entry in payload.get("hosts") or []:
        if isinstance(entry, Mapping) and entry.get("host"):
            load_by_host[str(entry["host"])] = entry
    for row in rows:
        entry = load_by_host.get(str(row["host"])) or {}
        row["load"] = {
            "load_1min": entry.get("load_1min"),
            "ram_used_pct": entry.get("ram_used_pct"),
            "disk_pct": entry.get("disk_pct"),
            "srv_free_gb": entry.get("srv_free_gb"),
            "build_busy": entry.get("build_busy"),
        }
    return rows


async def host_caps_ledger(conn) -> dict[str, dict[str, Any]]:
    """The control-plane store's host ledger (quarantine), keyed by host.

    An absent table is an empty ledger: a store that has never quarantined
    anything has nothing to say about any host. An UNREADABLE store is also an
    empty ledger -- no DB error may become a fleet-wide hold -- but it is not
    silent (INBOX 28(1)): "no quarantine" and "could not read the quarantine"
    look identical to the placer, and one of them is an incident.
    """
    host_caps = importlib.import_module("hive.cp.host_caps")
    try:
        rows = await host_caps.read_host_caps(conn)
    except Exception as exc:  # noqa: BLE001 - unreadable is empty, never a whole-fleet hold
        LOGGER.warning("host_caps ledger unreadable, treating hosts as unquarantined: %s", _error_text(exc))
        return {}
    return host_caps.ledger_of(rows)


#: The pool actions that change a HOST's state in the ledger (2026-11-05).
QUARANTINE_ACTIONS = frozenset({"quarantine", "release_quarantine"})


def seed_pool_quarantine(manager: Any, ledger: Mapping[str, Mapping[str, Any]], *, now: float) -> int:
    """Seed a fresh pool manager with the quarantine the store already holds.

    ``decide_pool_manager`` builds a manager per tick, so anything it keeps in
    memory dies with the tick. A quarantine that is not seeded back is a
    one-tick quarantine: the host returns to rotation and the backoff ladder
    never advances (2026-11-05).
    """
    seeded = 0
    for host, entry in (ledger or {}).items():
        name = str(host or "").strip()
        if not name or not isinstance(entry, Mapping):
            continue
        until = entry.get("quarantined_until")
        if not isinstance(until, (int, float)) or isinstance(until, bool) or float(until) <= now:
            continue
        failures = entry.get("consecutive_failures")
        level = failures if isinstance(failures, int) and not isinstance(failures, bool) else 1
        manager.restore_quarantine(name, quarantined_until=float(until), level=level)
        seeded += 1
    return seeded


async def apply_pool_quarantine(conn, decisions: Iterable[Any], *, now: float) -> int:
    """Mirror the pool manager's quarantine/release decisions into ``host_caps``.

    That table is the ledger the placer and ``merge_host_caps`` read, and until
    this existed nothing ever wrote it (2026-11-05): ``placer_bus``'s own ledger
    writer has no caller. Only a LIVE decision is applied -- a dry run must not
    touch a host's state.
    """
    applied = 0
    for decision in decisions or ():
        if str(getattr(decision, "mode", "")) != "live":
            continue
        host = str(getattr(decision, "host", "") or "").strip()
        action = str(getattr(decision, "action", "") or "")
        if not host or action not in QUARANTINE_ACTIONS:
            continue
        inputs = getattr(decision, "inputs", None) or {}
        if action == "quarantine":
            until = float((getattr(decision, "outcome", None) or {}).get("until") or 0.0)
            if until <= now:
                continue
            # the level the decision reports is this trip's level, so the stored
            # failures count the same thing (review 2026-11-05)
            level = inputs.get("level")
            failures = int(level) + 1 if isinstance(level, int) and not isinstance(level, bool) else 1
            await conn.execute(
                "UPDATE host_caps SET consecutive_failures=?, quarantined_until=?, state='quarantined', "
                "updated_at=? WHERE host=?",
                (failures, until, now, host),
            )
            applied += 1
        else:  # release_quarantine
            await conn.execute(
                "UPDATE host_caps SET consecutive_failures=0, quarantined_until=NULL, "
                "state=CASE WHEN draining=1 THEN 'draining' ELSE 'admitted' END, updated_at=? WHERE host=?",
                (now, host),
            )
            applied += 1
    return applied


def host_caps_summary(row: Mapping[str, Any]) -> dict[str, Any]:
    """The ``HostCapabilities`` a placer decision was made against, as the log sees it."""
    return {
        "arch": row.get("arch"),
        "cores": row.get("cores"),
        "ram_gb": row.get("ram_gb"),
        "gpu": row.get("gpu"),
        "npu": row.get("npu"),
        "classes": list(row.get("classes") or []),
        "temporary": bool(row.get("temporary")),
        "slots": row.get("slots"),
        "source": row.get("source"),
    }


def claim_counts(claimed: Sequence[Mapping[str, Any]], host_names: Iterable[str]) -> dict[str, int]:
    """host -> how many claimed jobs it is running (the placer's ``in_flight``)."""
    names = {str(name).lower(): str(name) for name in host_names}
    counts: dict[str, int] = {}
    for row in claimed:
        host = claimed_host(row)
        if not host:
            continue
        name = names.get(host.lower(), host)
        counts[name] = counts.get(name, 0) + 1
    return counts


def requirement_for(row: Mapping[str, Any]) -> tuple[Any, list[str], str]:
    """``(Requirement, derivation rows, provenance)`` for one queued bus row.

    A requirement the row already carries is taken as it stands
    (``requirements`` JSON, then the legacy ``eligible_hosts`` pin converted by
    :func:`hive.cp.placer.pin_to_requirement`). Otherwise it is derived from the
    row's own fields, conservatively: the submitter's ``preferred_models`` say
    nothing about the hardware (they name a model, not a machine) so they are
    logged, not turned into a constraint; the arch stays "any" and the host
    class "general" -- i.e. an empty requirement, which every host satisfies.
    """
    placer = importlib.import_module("hive.cp.placer")
    explicit = row.get("requirements")
    if explicit not in (None, "", {}):
        return placer.requirement_from_json(explicit), [], "row"
    pins = placer._json_list(row.get("eligible_hosts"))
    if pins:
        requirement, status = placer.pin_to_requirement(pins, {})
        if requirement is not None:
            return requirement, [], f"eligible_hosts:{status}"
        # a pin to hosts nothing knows: no fingerprint to convert it to, so the
        # pin itself is kept as the filter (the scheduler reports it unsatisfiable)
        requirement = placer.Requirement()
        return requirement, [], f"eligible_hosts:{status}"
    derivation = placer.derivation_rows(str(row.get("kind") or ""))
    return placer.derive_requirement(row.get("kind")), derivation, "kind" if derivation else "default"


def _requirement_hosts(
    rows: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Every queued row's requirement, the eligible-host pins, and the derivation log."""
    placer = importlib.import_module("hive.cp.placer")
    prepared: list[dict[str, Any]] = []
    derivation: dict[str, Any] = {}
    for row in rows:
        requirement, derivation_rows, provenance = requirement_for(row)
        job_id = str(row.get("id") or row.get("job_id") or "")
        pins = placer._json_list(row.get("eligible_hosts"))
        prepared.append(
            {
                "job_id": job_id,
                "row": row,
                "requirement": requirement,
                "eligible_hosts": set(pins) if pins and placer.PIN_WILDCARD not in pins else None,
                "preferred_models": placer._json_list(row.get("preferred_models")),
            }
        )
        derivation[job_id] = {
            "provenance": provenance,
            "rows": derivation_rows,
            "requirement": placer.requirement_to_json(requirement),
            "preferred_models": prepared[-1]["preferred_models"],
            # names a model, not a machine: recorded, never a hardware filter
            "models_do_not_constrain_hosts": bool(prepared[-1]["preferred_models"]),
        }
    return prepared, derivation


def _top_level_lists(row: Mapping[str, Any], *names: str) -> set[str]:
    for name in names:
        value = row.get(name)
        if isinstance(value, (list, tuple)):
            return {str(v).strip().lower() for v in value if str(v).strip()}
        if isinstance(value, str) and value.strip():
            try:
                parsed = json.loads(value)
            except (TypeError, ValueError):
                parsed = None
            if isinstance(parsed, list):
                return {str(v).strip().lower() for v in parsed if str(v).strip()}
            return {value.strip().lower()}
    return set()


def failed_hosts_of(row: Mapping[str, Any]) -> set[str]:
    """The hosts a job already failed on (row fields, then its result marker)."""
    hosts = _top_level_lists(row, "failed_hosts")
    result = row.get("result")
    if isinstance(result, Mapping):
        hosts |= _top_level_lists(result, "failed_hosts")
    return hosts


def _kind_pinned(row: Mapping[str, Any]) -> bool:
    """A job that names a worker kind other than zeroclaw (codex, opencode) belongs to that worker.

    The placer's host rows do not say which worker kinds a host runs, so offering such a job to a host
    would pin it where it can never be claimed (INBOX 38: a codex job offered to proteus).
    """
    kinds = row.get("eligible_kinds")
    if not isinstance(kinds, (list, tuple)):
        return False
    return any(str(kind).strip().lower() not in ("", "zeroclaw") for kind in kinds)


#: The placer's observation for a queued job with no hard requirement: any
#: worker may pull it, so the placer does not pin it (2026-11-11).
RULE_ANY_HOST = "any_host_may_claim"


async def decide_placer(
    conn,
    rows: list[dict[str, Any]],
    *,
    now: float,
    bus: Any = None,
) -> tuple[list[dict], str | None]:
    """What the placer would do with the bus's queued and claimed jobs.

    ``bus`` is the tick's :class:`BusReads`, which holds the jobs and the host
    rows it read. Every decision is an observation; the decide writes nothing
    itself -- the registered handlers (``offer``, ``requeue_elsewhere``) do,
    and only in live mode.
    """
    bus = bus if bus is not None else BusReads()
    # the tick's whole lifecycle snapshot, so a job the bus listing is one
    # tick behind on still counts as claimed against its host
    bus.lifecycle_rows = rows
    # jobs first: with no job rows there is nothing to place, whatever the hosts say
    if not bus.jobs_ok:
        return [read_failure_decision("placer", "jobs", bus.jobs_error, now=now)], None
    failure = await bus.ensure_hosts(now=now, loop="placer")
    if failure is not None or not bus.hosts_ok:
        return [read_failure_decision("placer", "hosts", bus.hosts_error, now=now)], None
    # the ledger (quarantine) is part of the host's state, so it is read from the
    # store before the rows are built (2026-11-05, item 16b)
    bus.host_caps_ledger = await host_caps_ledger(conn)
    placer = importlib.import_module("hive.cp.placer")
    host_caps = importlib.import_module("hive.cp.host_caps")
    records = bus.host_records(now=now)
    claimed_rows = bus.claimed_rows()
    queued_rows = bus.queued_rows()
    pinned_rows = [row for row in queued_rows if _kind_pinned(row)]
    queued_rows = [row for row in queued_rows if not _kind_pinned(row)]
    counts = claim_counts(claimed_rows, records)
    hosts = [host_caps.to_host_state(records[name], now=now, in_flight=counts.get(name, 0)) for name in sorted(records)]
    scheduler = placer.Scheduler(hosts)
    prepared, derivation = _requirement_hosts(queued_rows)
    queued_ids = {job["job_id"] for job in prepared}
    for job in prepared:
        scheduler.submit(
            placer.Job(
                id=job["job_id"],
                # fairness key: the repo (one busy repo cannot starve the rest)
                tenant=str(job["row"].get("repo") or job["row"].get("submitter") or "unknown"),
                priority=int(job["row"].get("priority") or 5),
                requirement=job["requirement"],
                submitted_at=bus.submitted_at(job["row"]),
                failed_hosts=failed_hosts_of(job["row"]),
                eligible_hosts=job["eligible_hosts"],
            )
        )
    offers = scheduler.place(now, max_offers=MAX_DECISIONS_PER_TICK)
    by_job = {job["job_id"]: job for job in prepared}
    out: list[dict] = []
    for offer in offers:
        job = by_job.get(offer.job_id)
        requirement = placer.requirement_to_json(job["requirement"]) if job else None
        if requirement is not None and not any(requirement.values()):
            # 2026-11-11: every one of 4030 offers in 24 h was for a job with no hard
            # requirement, and the live handler refuses each one
            # (unconstrained_any_host_may_claim, 2026-11-06): an offer writes
            # eligible_hosts, which would pin a job any worker may pull to one
            # machine. Recorded as the observation it is, never as an action
            # that can only be refused.
            out.append(
                {
                    "job_id": offer.job_id,
                    "rule": RULE_ANY_HOST,
                    "action": "withhold",
                    "tier": "automatic",
                    "inputs": {"reason": RULE_ANY_HOST, "scheduler_pick": offer.host, "requirement": requirement},
                    "outcome": {"would_offer": False},
                }
            )
            continue
        out.append(
            {
                "job_id": offer.job_id,
                "rule": f"placed:{offer.host}",
                "action": "offer",
                "tier": "automatic",
                "inputs": {
                    "host": offer.host,
                    "repo": job["row"].get("repo") if job else None,
                    # the requirement as JSON, the way the rest of the store
                    # spells it (a dataclass would not survive the decisions row)
                    "requirement": placer.requirement_to_json(job["requirement"]) if job else None,
                    "host_caps": host_caps_summary(records[offer.host]),
                    # the ledger facts a live offer must not act against: a host
                    # quarantined or draining after the decision is refused by
                    # the handler (INBOX 23). The scheduler already excludes
                    # them, so this is the decision-to-call race window.
                    "host_state": {
                        "draining": bool(records[offer.host].get("draining")),
                        "quarantined_until": float(records[offer.host].get("quarantined_until") or 0.0),
                    },
                    "derivation": derivation.get(offer.job_id),
                },
                "outcome": {"would_offer": True, "offered_at": now},
            }
        )
    for job_id, reason in sorted(scheduler.last_reasons.items()):
        if job_id not in queued_ids or reason.reason == placer.Reason.PLACED:
            continue
        out.append(
            {
                "job_id": job_id,
                "rule": str(reason.reason.value),
                "action": "withhold",
                "tier": "automatic",
                "inputs": {
                    "reason": reason.reason.value,
                    "detail": reason.detail,
                    "derivation": derivation.get(job_id),
                    "hosts": sorted(records),
                },
                "outcome": {"would_offer": False},
            }
        )
    for row in pinned_rows:
        out.append(
            {
                "job_id": str(row.get("id") or row.get("job_id") or ""),
                "rule": "kind_pinned",
                "action": "withhold",
                "tier": "automatic",
                "inputs": {"reason": "kind_pinned", "eligible_kinds": list(row.get("eligible_kinds") or [])},
                "outcome": {"would_offer": False},
            }
        )
    out.extend(_claimed_requeues(scheduler, records, counts, host_caps, claimed_rows, now=now))
    # the doctor's unclaimable-queued sweep (DOCTOR-RETIREMENT row 10, 2026-11-11): a stale queued row pinned
    # to hosts none of which runs a worker gets its pin converted to the requirement the hosts imply
    try:
        out.extend(pin_conversion.entries(bus, now=now))
    except Exception as exc:  # noqa: BLE001 - an unreadable pin never costs the placer its tick
        LOGGER.warning("pin conversion not decided: %s", _error_text(exc))
    return out, None


def _claimed_requeues(
    scheduler: Any,
    records: Mapping[str, Mapping[str, Any]],
    counts: Mapping[str, int],
    host_caps: Any,
    claimed_rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
) -> list[dict[str, Any]]:
    """``requeue_elsewhere`` for a claimed job whose host is unusable now.

    The host is unusable when it is in host backoff (its quarantine window has
    not elapsed) or draining/drained. The decision names the candidate hosts a
    re-offer would land on, never the host it left.
    """
    placer = importlib.import_module("hive.cp.placer")
    out: list[dict[str, Any]] = []
    for row in claimed_rows:
        job_id = str(row.get("id") or row.get("job_id") or "")
        host = claimed_host(row)
        record = records.get(host) if host else None
        if not job_id or record is None:
            continue
        state = host_caps.to_host_state(record, now=now, in_flight=counts.get(host, 0))
        if now < state.quarantined_until:
            reason = placer.Reason.HOSTS_QUARANTINED
        elif state.draining:
            reason = placer.Reason.HOSTS_DRAINING
        else:
            continue
        requirement, derivation_rows, provenance = requirement_for(row)
        job = placer.Job(
            id=job_id,
            tenant=str(row.get("repo") or row.get("submitter") or "unknown"),
            priority=int(row.get("priority") or 5),
            requirement=requirement,
            failed_hosts=failed_hosts_of(row) | {host},
            eligible_hosts=(
                set(pins)
                if (pins := placer._json_list(row.get("eligible_hosts"))) and placer.PIN_WILDCARD not in pins
                else None
            ),
        )
        others = placer.Scheduler([h for name, h in scheduler.hosts.items() if name != host])
        candidates, _reason, _detail = others._candidates(job, now)
        out.append(
            {
                "job_id": job_id,
                "rule": f"claimed_host_unavailable:{reason.value}",
                "action": "requeue_elsewhere",
                "tier": "automatic",
                "inputs": {
                    "host": host,
                    "reason": reason.value,
                    "candidate_hosts": sorted(h.caps.host for h in candidates),
                    "derivation": {"rows": derivation_rows, "requirement": placer.requirement_to_json(requirement)},
                    "provenance": provenance,
                    # A stuck claim never completed an attempt, so the release
                    # is not a retry and must not be blocked by the row's
                    # exhausted retry budget (06:07Z port 2). The bus audits
                    # every override it accepts.
                    "override_max_retries": True,
                    "override_reason": (f"stuck claim: {reason.value} on {host}; the claim never completed an attempt"),
                },
                "outcome": {"requeue": True, "failed_hosts": [host], "exclude_host": host},
            }
        )
    return out


def pool_records(rows: Iterable[Mapping[str, Any]], *, now: float) -> list[Any]:
    """``HostRecord`` inputs for the pool manager from the host rows.

    Live load comes from the bus listing's heartbeat block (``load_1min``,
    ``ram_used_pct``, ``srv_free_gb``); a host the listing did not give load
    for is at zero load, which is the pool's own default, not a guess.
    """
    pool = importlib.import_module("hive.cp.pool")
    host_caps = importlib.import_module("hive.cp.host_caps")
    out = []
    for row in rows:
        caps = host_caps.to_host_capabilities(row)
        load = row.get("load") if isinstance(row.get("load"), Mapping) else {}
        gpus = row.get("gpus")
        out.append(
            pool.HostRecord(
                host=caps.host,
                cpu_cores=caps.cores,
                ram_gb=caps.ram_gb,
                classes=tuple(sorted(c.value for c in caps.classes)),
                gpus=len(gpus) if isinstance(gpus, list) and gpus else (1 if caps.gpu else 0),
                temporary=caps.temporary,
                drain_at=float(row["drain_at"]) if row.get("drain_at") is not None else None,
                draining=bool(row.get("draining")),
                last_heartbeat=float(row.get("last_heartbeat") or 0.0),
                load=pool.HostLoad(
                    load_1min=float(load.get("load_1min") or 0.0),
                    ram_used_pct=float(load.get("ram_used_pct") or 0.0),
                    disk_pct=float(load.get("disk_pct") or 0.0),
                    build_busy=str(load.get("build_busy") or ""),
                ),
            )
        )
    return out


#: The pool manager's cross-tick capacity dwell facts (item 16a). One row per
#: host; created on demand, additive, and never read by a route listing.
POOL_LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS pool_host_ledger (
    host TEXT PRIMARY KEY,
    capacity_target INTEGER,
    capacity_decided_at REAL,
    updated_at REAL
)
"""


def _float_or_zero(value: Any) -> float:
    """A ledger timestamp as a float; anything unreadable counts as "not set".

    Item 16(c): a raw ``float()`` raised inside the tick on one bad row in the
    routes ledger, which loses the whole pool decision.
    """
    try:
        number = float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0
    return number if number == number else 0.0


def _int_or_zero(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def route_load_from_entry(entry: Mapping[str, Any]) -> Any:
    """One routes-ledger row as a ``pool.RouteLoad`` (None when it names no route)."""
    if not isinstance(entry, Mapping):
        return None
    name = str(entry.get("id") or "").strip()
    if not name:
        return None
    pool = importlib.import_module("hive.cp.pool")
    return pool.RouteLoad(
        name=name,
        concurrency=_int_or_zero(entry.get("concurrency")),
        in_flight=_int_or_zero(entry.get("in_flight")),
        saturated_until=max(_float_or_zero(entry.get("saturated_until")), _float_or_zero(entry.get("burned_until"))),
        available=True,
    )


async def pool_ledger_rows(conn) -> list[dict[str, Any]]:
    """The persisted capacity dwell facts (an absent table is an empty ledger).

    Each row also carries the APPLIED slot target when the ``set_slot_target``
    executor wrote one (``hive.cp.live_pool``, DOCTOR-RETIREMENT row 25), so the
    manager decides a slot target only when it differs from the applied one.
    """
    try:
        cursor = await conn.execute("SELECT host, capacity_target, capacity_decided_at FROM pool_host_ledger")
        rows = await _fetchall(cursor)
    except Exception:  # noqa: BLE001 - a store without the table has no dwell yet
        return []
    live_pool = importlib.import_module("hive.cp.live_pool")
    slots = await live_pool.read_slot_targets(conn)
    return [
        {"host": str(row[0]), "capacity_target": row[1], "capacity_decided_at": row[2], **slots.get(str(row[0]), {})}
        for row in rows
        if row and row[0]
    ]


async def save_pool_ledger(conn, snapshot: list[Mapping[str, Any]], *, now: float) -> int:
    """Write the manager's dwell facts back, one row per host."""
    rows = [row for row in (snapshot or []) if isinstance(row, Mapping) and row.get("host")]
    if not rows:
        return 0
    try:
        await conn.execute(POOL_LEDGER_DDL)
    except Exception:  # noqa: BLE001 - a store that cannot create it cannot keep the dwell
        return 0
    for row in rows:
        await conn.execute(
            "INSERT INTO pool_host_ledger (host, capacity_target, capacity_decided_at, updated_at) "
            "VALUES (?, ?, ?, ?) ON CONFLICT(host) DO UPDATE SET "
            "capacity_target=excluded.capacity_target, capacity_decided_at=excluded.capacity_decided_at, "
            "updated_at=excluded.updated_at",
            (str(row["host"]), row.get("capacity_target"), row.get("capacity_decided_at"), now),
        )
    return len(rows)


async def decide_pool_manager(
    conn,
    rows: list[dict[str, Any]],
    *,
    now: float,
    bus: Any = None,
) -> tuple[list[dict], str | None]:
    """What the pool manager would do: quarantine, re-offer, slot targets, reserve.

    Inputs: the host records (static caps merged with the listing's live load),
    the claimed jobs the bus rows name, and the routes ledger read through
    :func:`hive.cp.routes.ledger_rows` on the tick's own connection (an absent
    table is an empty ledger, which is the normal state before any signal).
    """
    bus = bus if bus is not None else BusReads()
    bus.lifecycle_rows = rows
    if not bus.jobs_ok:
        return [read_failure_decision("pool_manager", "jobs", bus.jobs_error, now=now)], None
    failure = await bus.ensure_hosts(now=now, loop="pool_manager")
    if failure is not None or not bus.hosts_ok:
        return [read_failure_decision("pool_manager", "hosts", bus.hosts_error, now=now)], None
    # the ledger (quarantine) is part of the host's state, so it is read from the
    # store before the rows are built (2026-11-05, item 16b)
    bus.host_caps_ledger = await host_caps_ledger(conn)
    pool = importlib.import_module("hive.cp.pool")
    routes_mod = importlib.import_module("hive.cp.routes")
    claimed_rows = bus.claimed_rows()
    host_rows = bus.host_rows(now=now)
    hosts = pool_records(host_rows, now=now)
    queued_count = len(bus.queued_rows())
    claimed = [
        pool.ClaimedJob(
            job_id=str(row.get("id") or row.get("job_id") or ""),
            host=claimed_host(row),
            started_at=bus.submitted_at(row),
            kind="review" if row.get("kind") == "review" else "author",
        )
        for row in claimed_rows
        if claimed_host(row)
    ]
    ledger = await routes_mod.ledger_rows(conn)  # empty is fine: no signals yet
    route_loads = [load for load in (route_load_from_entry(entry) for entry in ledger) if load is not None]
    # The pool config follows the LOOP's mode (item 16a): a pool manager wired
    # live while its config says dry_run decides on a fiction.
    mode = await loop_mode(conn, "pool_manager", now)
    config = pool.PoolConfig(mode=mode)
    manager = pool.PoolManager(config)
    # The capacity dwell spans ticks, and this manager lives for one tick, so its
    # ledger is read back before acting and written out afterwards (item 16a).
    manager.restore_ledger(await pool_ledger_rows(conn))

    # A quarantine lives in this manager's memory, and this manager lives for one
    # tick: seed it from the ledger the placer reads (2026-11-05).
    seed_pool_quarantine(manager, await host_caps_ledger(conn), now=now)
    # The capacity policy needs the live numbers per host. The host row's
    # ``load`` block carries the measured 1-minute load and the used-memory
    # percentage; free GB is derived from the host's own total, which is the
    # only RAM figure the control plane holds. A host with no load block is
    # absent from the mapping, which the policy reads as "no live load data"
    # and holds -- never a guessed target.
    capacity: dict[str, dict[str, Any]] = {}
    rows_by_host = {str(r.get("host") or r.get("name") or ""): r for r in host_rows}
    for record in hosts:
        row = rows_by_host.get(record.host) or {}
        load = row.get("load")
        if not isinstance(load, Mapping) or load.get("load_1min") is None:
            continue
        used_pct = load.get("ram_used_pct")
        mem_available = None
        if used_pct is not None and record.ram_gb:
            mem_available = max(0.0, float(record.ram_gb) * (1.0 - float(used_pct) / 100.0))
        declared = row.get("capacity_overrides")
        overrides: dict[str, Any] = dict(declared) if isinstance(declared, Mapping) else {}
        if str(row.get("state") or "") == "quarantined":
            # a quarantined host's announced state is the operator's wish too
            overrides["quarantined"] = True
        capacity[record.host] = {
            "load1": float(load["load_1min"]),
            "mem_available_gb": mem_available,
            "queue_pressure": int(queued_count),
            "overrides": overrides,
        }
    decisions = manager.act(now=now, hosts=hosts, claimed=claimed, routes=route_loads, capacity=capacity)
    # and write its verdict back, so the next tick and the placer can see it
    await apply_pool_quarantine(conn, decisions, now=now)
    await save_pool_ledger(conn, manager.ledger_snapshot(), now=now)
    out: list[dict[str, Any]] = []
    for decision in decisions:
        inputs = dict(decision.inputs)
        if decision.host is not None:
            # the host is the decision's subject: keep it where every other
            # host-scoped decision puts it, so a reader never has to know which
            # rule put it in ``inputs`` and which left it out
            inputs.setdefault("host", decision.host)
        out.append(
            {
                "job_id": decision.job_id,
                "rule": decision.rule,
                "action": decision.action,
                "tier": decision.tier,
                "inputs": inputs,
                "outcome": dict(decision.outcome),
            }
        )
    # the doctor's disk pass (DOCTOR-RETIREMENT row 24, 2026-11-11): reap / drain requests per host
    # from the tick's agent listing, the episode read from the executor's own records
    try:
        out.extend(await disk_pressure.tick_entries(conn, bus, now=now))
    except Exception as exc:  # noqa: BLE001 - an unreadable disk view never costs the pool its tick
        LOGGER.warning("disk pressure not decided: %s", _error_text(exc))
    return out, None


def not_implemented_decision(loop: str, *, now: float) -> dict[str, Any]:
    """The ``not_implemented`` observation a decider-less loop records hourly."""
    return {
        "job_id": NOT_IMPLEMENTED_JOB_ID,
        "rule": NOT_IMPLEMENTED_RULE,
        "action": NOT_IMPLEMENTED_ACTION,
        "tier": "automatic",
        "inputs": {"loop": loop},
        "outcome": {"not_implemented": True, "reason": NO_DECIDER.get(loop, "no decide function")},
    }


async def _verifier_mode(conn) -> str:
    """The verifier loop's stored mode, read-only (``off`` when absent or unreadable)."""
    try:
        cursor = await conn.execute("SELECT mode FROM loop_control WHERE loop = ?", ("verifier",))
        found = await _fetchall(cursor)
    except Exception:  # noqa: BLE001 - an unreadable mode never writes
        return "off"
    return str(found[0][0]) if found else "off"


async def _fresh_cache_row(conn, repo: str, head: str, *, now: float) -> tuple[str, float] | None:
    """``(failures_json, recorded_at)`` of a fresh, green ``base_suite_cache`` row for ``head``."""
    from hive.cp import merge_train as merge_train_mod

    try:
        cursor = await conn.execute(
            "SELECT failures_json, recorded_at FROM base_suite_cache WHERE repo = ? AND tip_sha = ?", (repo, head)
        )
        found = await _fetchall(cursor)
    except Exception:  # noqa: BLE001 - no table, no inheritance
        return None
    if not found:
        return None
    failures_raw, recorded_at = found[0]
    recorded = merge_train_mod.fresh_suite_timestamp(recorded_at, now=now)
    if recorded is None or merge_train_mod.decode_suite_failures(failures_raw) != []:
        return None
    return "[]", recorded


async def verifier_inheritance(conn, rows, *, now: float, policy: Any) -> dict[tuple[str, str], str]:
    """Heads that inherit a verification (verify policy item 3), written to the suite cache in live mode.

    The git checks are blocking ssh calls, so they run in a thread with a per-tick budget.  An inheritance
    counts only while the SOURCE head still has a fresh green ``base_suite_cache`` row: the merge gate reads
    that cache, and an inherited head it could not read green would otherwise be neither verified nor
    mergeable.  The copied row keeps the source's ``recorded_at`` (its freshness is the source's).  A
    dry_run verifier records the decision and writes nothing.
    """
    if not (getattr(policy, "enabled", False) and getattr(policy, "inherit", False)):
        return {}
    policy_mod = importlib.import_module("hive.cp.verify_policy")
    train = importlib.import_module("hive.cp.live_mergetrain")
    try:
        found = await asyncio.to_thread(policy_mod.inheritance_for_rows, list(rows), train.get_port(), now=now)
    except Exception as exc:  # noqa: BLE001 - no inheritance is the old behaviour
        LOGGER.warning("verifier inheritance not checked: %s", _error_text(exc))
        return {}
    if not found:
        return {}
    heads = {
        (str(row.get("repo") or ""), str(row.get("head_sha") or "").lower()[:12]): str(row.get("head_sha") or "")
        for row in rows
        if row.get("head_sha")
    }
    live = await _verifier_mode(conn) == "live"
    out: dict[tuple[str, str], str] = {}
    for key, source in found.items():
        repo = key[0]
        cached = await _fresh_cache_row(conn, repo, source, now=now)
        head = heads.get(key, "")
        if cached is None or not head:
            continue
        out[key] = source
        if live:
            await conn.execute(
                "INSERT OR REPLACE INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES (?, ?, ?, ?)",
                (repo, head, cached[0], cached[1]),
            )
    if live and out:
        await conn.commit()
    return out


async def decide_verifier_live(conn, rows, *, now, bus=None, **kwargs):
    """The verifier's live decision: a read-only build per delivered merge candidate (verify policy)."""
    verifier = importlib.import_module("hive.cp.live_verifier")
    # the build hosts come from the tick's host roster, which BusReads reads lazily: ask for it here
    # instead of relying on the placer or the pool manager having asked first (both off, or each loop
    # its own task, left every head waiting ``no_build_hosts``; tick-twice harness 2026-11-12)
    failure = await bus.ensure_hosts(now=now, loop="verifier") if hasattr(bus, "ensure_hosts") else None
    ledger = await verify_ledger.load(conn, now=now) if verify_ledger.enabled() else None
    policy = importlib.import_module("hive.cp.verify_policy").policy_from_env()
    inherited = await verifier_inheritance(conn, rows, now=now, policy=policy)
    entries, reason = verifier.decide_verifier(
        rows,
        now=now,
        bus=bus,
        ledger=ledger,
        policy=policy,
        inherited=inherited,
        merge_blocked=merge_blocked_reason,
        checking_ids=kwargs.get("checking_ids"),
    )
    observed = [failure] if failure is not None else []
    if kwargs.get("checking_ids") is not None:
        return observed + list(entries), reason
    from hive.cp import live_mergetrain

    if live_mergetrain.tiered_enabled():
        from hive.cp import merge_queue

        observed += await merge_queue.post_decisions(conn, now=now)
    return observed + list(entries) + await verify_fix_decisions(conn, rows, now=now), reason


def merge_blocked_reason(row: Mapping[str, Any]) -> str:
    """Why the merge gate refuses a ``merge_ready`` row for a reason no verification can change (``""`` = none).

    The same readings, in the same order, as ``approvals.standing_refusal`` before its verification checks: a reject
    word, a verdict for another head, an approve that does not meet the row's tier.
    """
    if not _merge_review_evidence_ok(row):
        return "not_review_approved"
    head = str(row.get("delivered_head") or row.get("head_sha") or "").strip()
    verdict_head = str(row.get("verdict_head") or "").strip()
    if verdict_head and head and not review_verdict.same_sha(verdict_head, head):
        return "review_not_at_head"
    if needs_strong_review(row) or not _merge_approvals_meet(row):
        return "advisory_approve_needs_strong_review"
    return ""


def _verify_fix_approved(row: Mapping[str, Any]) -> bool:
    """The merge gate's own approval reading for one ``merge_ready`` row (review evidence, tier quorum)."""
    return _merge_review_evidence_ok(row) and _merge_approvals_meet(row) and not needs_strong_review(row)


async def verify_fix_decisions(conn, rows: list[Mapping[str, Any]], *, now: float) -> list[dict[str, Any]]:
    """``hive.cp.live_verify_fix.decide`` over the tick's rows (2026-11-11). Never raises: an unread history
    or a failed decide records no fix decision this tick, and the verification decisions still stand."""
    try:
        fix = importlib.import_module("hive.cp.live_verify_fix")
        if not fix.enabled():
            return []
        history = await fix.load_history(conn, now=now)
        terminal = fix.terminal_children(history, rows)
        held = importlib.import_module("hive.cp.branch_items").holders(
            [r for r in rows if str(r.get("job_id") or "") not in terminal], now=now
        )
        return fix.decide(
            rows, now=now, history=history, approved=_verify_fix_approved, holders=held, terminal_children=terminal
        )
    except Exception as exc:  # noqa: BLE001 - one failed rule never stops the verifier tick
        LOGGER.warning("verify fix decisions not made: %s", _error_text(exc))
        return []


escalation.register_handlers()  # the ladder's live handlers (the existing ones, behind its own switch)

DECIDERS: dict[str, Callable[..., Any]] = {
    "merge_train": decide_merge_lanes,
    "disposition": decide_disposition,
    "reviewer": decide_reviewer,
    "placer": decide_placer,
    "pool_manager": decide_pool_manager,
    "verifier": decide_verifier_live,
    "dlq_sweep": dlq_sweep.decide,
    "closure_sweep": closure_sweep.decide,
    "continuation_sweep": continuation_sweep.decide,
    "author_gap": author_gap.decide,
    "triage": triage.decide,
    "bus_retention": bus_retention.decide,
    "escalation": escalation.decide,
}


def _tick_deciders(
    *,
    deploy_facts: Callable[[], Mapping[str, Any]] | None = None,
    delivery_facts: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
    ancestor_check: Callable[[str, str], bool] | None = None,
) -> dict[str, Callable[..., Any]]:
    """Keep registered loop deciders and add deploy proposals when facts exist.

    The verifier always keeps its read-only build decider. Deployment proposals
    acquire a scoped job id and may lower their tier only through the approval
    store; the live adapter has independent enable and execution-time gates.
    """
    table = dict(DECIDERS)
    if deploy_facts is None:
        return table

    async def _deployer(conn, rows, *, now, bus=None, **kwargs):
        from hive.cp import live_deployer

        # a row that asks for a restart becomes a restart_service decision here (HCP-03, 2026-11-08). The
        # request is the JOB row's ``result.restart``: the tick's ``rows`` are lifecycle rows, which carry no
        # ``result``, so the restarts are decided over the bus rows the tick read (2026-11-12, plan question
        # 15); without a bus read (a failed listing) no request is seen, and nothing is restarted.
        bus_rows = getattr(bus, "rows", None) if bus is not None else None
        restart_rows = list(bus_rows) if bus_rows is not None else rows
        # what the deployer reads besides its rows -- the deploy facts and the ancestry check -- goes through the
        # input journal, so a deployer tick replays offline (S3b, 2026-11-12); the bus rows the restarts are
        # read from are the tick's ``tick.bus_rows`` record
        decision_inputs.mark_wired(["deploy_facts", *(["ancestor_check"] if ancestor_check is not None else [])])

        def facts() -> Mapping[str, Any]:
            return decision_inputs.read(decision_inputs.SOURCE_DEPLOY_FACTS, "facts", deploy_facts)

        entries, reason = verify_deploy.decide_deployer(
            rows,
            now=now,
            deploy_facts=facts,
            ancestor_check=decision_inputs.recorded_call(decision_inputs.SOURCE_ANCESTOR, ancestor_check),
            restart_rows=restart_rows,
        )
        return await live_deployer.prepare(conn, entries, now=now, rows=rows), reason

    _deployer.reads_bus_rows = True  # decider_kwargs hands it the tick's bus reads

    # The verifier keeps its live decider (a read-only build per delivered head):
    # replacing it with verify_deploy's needs_approval proposal left the live
    # handler with nothing it may execute (2026-11-06, 54 refusals, 0 builds).
    table.setdefault(verify_deploy.LOOP_VERIFIER, decide_verifier_live)
    table[verify_deploy.LOOP_DEPLOYER] = _deployer
    return table


#: Loops whose skip reason covers PART of their work, so the entries they return with it still go through the
#: tick (2026-11-12, plan question 15): the deployer's reason is about the deploy proposal (incomplete facts, a
#: tip with nothing new, a failed ancestor check), while its restart decisions are per row and were dropped with
#: it. Every other loop keeps the rule that a reason skips the loop.
PARTIAL_REASON_LOOPS = frozenset({verify_deploy.LOOP_DEPLOYER})


def _undecided(deciders: Mapping[str, Any]) -> dict[str, str]:
    """The NO_DECIDER reasons that still apply to this tick's table."""
    return {loop: reason for loop, reason in NO_DECIDER.items() if loop not in deciders}


# ---------------------------------------------------------------------------
# The tick.
# ---------------------------------------------------------------------------


def decider_kwargs(
    decider: Any,
    *,
    bus: Any,
    backlog_get: Callable[[str], Any] | None,
    ancestor_check: Callable[[str, str], bool] | None = None,
    git_proof: Callable[[str, str, str], Mapping[str, Any] | None] | None = None,
) -> dict[str, Any]:
    """The keyword arguments one loop's decide takes from the tick (one table: the tick and the replay).

    ``scripts/cp_replay_log.py`` re-runs the logged ticks through this same wiring, so a replay can
    never hand a decider different inputs than the tick that logged it.
    """
    if decider is decide_disposition:
        return {"ancestor_check": ancestor_check, "bus": bus}
    if decider is continuation_sweep.decide:
        # the settle grind reads the needs-review listing the tick's newest-500 window cannot carry;
        # each row is settled by the doctor's shared core
        return {"get": backlog_get}
    if decider in (dlq_sweep.decide, author_gap.decide, triage.decide, bus_retention.decide):
        # the whole-queue sweeps read their backlogs through the bus's own status filter (the tick's
        # newest-500 window cannot carry old queued/terminal rows); tests inject ``get`` or pass rows
        return {"bus": bus, "get": backlog_get}
    if decider is escalation.decide:
        # the ladder reads the tick's bus rows (fix children) and, for a refresh rung, the merge port's target tip
        return {"bus": bus, "git_proof": git_proof}
    if decider is closure_sweep.decide:
        # the closure reads the needs-review listing and each row's children the same way; a truncated
        # children listing must never advance a row. ``git_proof`` re-proves an empty-diff claim on the
        # repository (03:30Z): unset, every claim is recorded and nothing is closed on it
        kwargs: dict[str, Any] = {"get": backlog_get, "git_proof": git_proof}
        # the report settle's parent / sample reads: strict about what a 404 means (2026-11-14, lane B). Only over
        # the real HTTP read (a test's injected ``get`` keeps answering for itself).
        if isinstance(backlog_get, functools.partial) and backlog_get.func is bus_get and len(backlog_get.args) == 1:
            timeout = backlog_get.keywords.get("timeout", BUS_TIMEOUT)
            kwargs["parent_get"] = functools.partial(bus_get_job, backlog_get.args[0], timeout=timeout)
        return kwargs
    if decider in (decide_placer, decide_pool_manager, decide_verifier_live, decide_reviewer):
        return {"bus": bus}
    if getattr(decider, "reads_bus_rows", False):
        # the deployer reads restart requests off the bus rows (2026-11-12)
        return {"bus": bus}
    return {}


def _live_bus_client(loop: str, mode: str, bus_url: str, client: Any = None, *, bus_job_rows=None) -> Any:
    """The bus client a live tick acts through, or ``None`` for a dry run.

    Only the ``disposition`` loop has an executor
    (:mod:`hive.cp.live_executor`), and only when its mode is ``live`` AND
    ``HIVE_CP_ACTOR_URN`` is set. Without that, no client is built and the tick
    makes no HTTP write at all: a missing URN is the dry run, not a degraded
    live mode. An injected ``client`` is used as given (tests); the default is
    :class:`hive.cp.bus_client.HttpBusClient` over ``bus_url``.
    """
    # ANY loop with a registered handler may act live (2026-11-05, INBOX 20);
    # a loop with no handler keeps exactly today's behaviour: no client, so the
    # tick records dry-run observations.
    if not live_registry.has_handlers(loop) or not live_executor.is_live(mode, bus_client.actor_urn()):
        return None
    if client is not None:
        return client
    return bus_client.HttpBusClient(base_url=bus_url, actor_urn=bus_client.actor_urn(), bus_job_rows=bus_job_rows)


async def _log_tick(conn: Any, loop: str, rows: Any, decisions: Any, now: float, *, inputs: Any = None) -> None:
    """Write this tick's decided effects (and what the decide read, ``inputs``) to the decision log, fail-safe.

    A broken log is never the tick's business (review 2026-11-10's lesson,
    applied from the start): the write is swallowed with a warning and the
    tick decides exactly what it decided without it.
    """
    try:
        from hive.cp import decision_log

        await decision_log.record_tick(conn, loop, rows, decisions, now=now, inputs=inputs)
    except Exception as exc:  # noqa: BLE001 - the log is never the tick's business
        LOGGER.warning("decision log write failed (%s); tick continues", exc)


def _note_tick_inputs(reads: Any, loop: str, rows: Any, bus: Any, remedy_entries: Any) -> None:
    """The tick-level inputs a loop's decide is handed, recorded before it runs (plan question 14, S3b).

    The lifecycle rows for the sweeps and the disposition walk; the bus job rows (or the failed read) for the
    deployer and the disposition walk; and, for the disposition loop, the class-remedy and operator-answer
    entries the tick joins to its own (:func:`transient_and_remedies`), which come from the store.
    """
    if loop in decision_inputs.ROW_INPUT_LOOPS:
        reads.note(decision_inputs.SOURCE_ROWS, "rows", rows)
    if loop in decision_inputs.BUS_ROW_INPUT_LOOPS:
        failed = getattr(bus, "jobs_error", None)
        if failed is not None:
            reads.note(decision_inputs.SOURCE_BUS_ROWS, "rows", {decision_inputs.ERROR_KEY: _error_text(failed)[:300]})
        else:
            reads.note(decision_inputs.SOURCE_BUS_ROWS, "rows", list(getattr(bus, "rows", None) or []))
    if loop == "disposition":
        reads.note(decision_inputs.SOURCE_REMEDIES, "entries", list(remedy_entries or []))


async def tick_async(
    *,
    connection,
    bus_url: str,
    fetcher: Callable[[], dict] | None = None,
    hosts_fetcher: Callable[..., dict] | None = None,
    now: float | None = None,
    ancestor_check: Callable[[str, str], bool] | None = None,
    git_proof: Callable[[str, str, str], Mapping[str, Any] | None] | None = None,
    bus_port: Any = None,
    deploy_facts: Callable[[], Mapping[str, Any]] | None = None,
    delivery_facts: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
    backlog_fetcher: Callable[[str], Any] | None = None,
    job_probe: Callable[[str], tuple[int | None, Mapping[str, Any] | None]] | None = None,
):
    """One tick over the store opened by ``connection`` and the bus at ``bus_url``.

    ``connection`` is a ``cp_connection()`` factory or an already-open async
    context manager (``--db`` opens the file once per tick); the bus is read
    with ``fetcher`` when a test injects one, else over HTTP. ``hosts_fetcher``
    overrides the ``GET /v1/hosts`` read the placer and the pool manager make.
    ``backlog_fetcher(path)`` answers the review-backlog GETs
    (:func:`read_review_backlog`); unset, they go over HTTP to ``bus_url``
    unless a test injected ``fetcher`` alone.
    ``bus_port`` is the write port a live disposition tick acts through (a
    :class:`hive.cp.bus_client.BusClient`); ``None`` builds the HTTP one when
    the loop is live and an actor URN is configured.

    A failed ``/v1/jobs`` read does not end the tick: the loops still run, see
    the failure in their :class:`BusReads`, and record it as an observation.
    The lifecycle half of the tick is skipped in that case -- the rows on disk
    are last tick's snapshot, not an empty one.

    It is deliberately NOT named ``bus_client``: that would shadow the imported
    :mod:`hive.cp.bus_client` module inside this function, so a later
    ``bus_client.actor_urn()`` here would read the injected port instead of the
    module and silently change the live gate.
    """
    stamp = time.time() if now is None else float(now)
    deciders = _tick_deciders(deploy_facts=deploy_facts, delivery_facts=delivery_facts, ancestor_check=ancestor_check)
    undecided = _undecided(deciders)
    report: dict[str, Any] = {"tick_at": stamp, "loops": {}, "decisions": 0, "skipped": dict(undecided)}
    jobs, jobs_error = await _read_jobs(fetcher, bus_url)
    bus = BusReads(jobs, base_url=bus_url, jobs_error=jobs_error, hosts_fetcher=hosts_fetcher)
    if jobs_error is not None:
        report["jobs"] = {"ok": False, "error": _error_text(jobs_error)}
        LOGGER.warning("GET /v1/jobs failed: %s", _error_text(jobs_error))
    else:
        report["jobs"] = {"ok": True, "count": len(jobs)}
    tick_ledger: verify_ledger.Ledger | None = None
    async with connection as conn:
        await ensure_schema(conn)
        await conn.commit()
        # START: the tick's shared reads and each loop's own step can take longer
        # than HEARTBEAT_STALE_AFTER; refresh every loop now so none reads stale
        # while the work is still in progress.
        await _touch_heartbeats(conn, KNOWN_LOOPS, stamp)
        await conn.commit()
        # A committed remote action can outlive both the HTTP connection and the job's
        # appearance in this tick's decisions. This is a read-only receipt lookup.
        if bus_url and fetcher is None and bus_client.actor_urn():
            from hive.cp import effect_journal

            try:
                reader = bus_client.HttpBusClient(base_url=bus_url, actor_urn=bus_client.actor_urn())
                recovered = await effect_journal.reconcile_bus(conn, reader)
                refs = await effect_journal.reconcile_git(conn)
                if recovered or refs:
                    report["operation_recovery"] = {"bus": recovered, "git": refs}
            except Exception as exc:
                LOGGER.warning("control-plane receipt lookup deferred: %s", _error_text(exc))
        report["store"] = await _store_housekeeping(conn, now=stamp)
        # the prune above opened a write transaction; close it here so the
        # per-loop tick (and the failed-read path, which commits nothing else)
        # starts from a clean one
        await conn.commit()
        backlog_get = backlog_fetcher
        if backlog_get is None and fetcher is None and bus_url:
            backlog_get = functools.partial(bus_get, bus_url, timeout=READ_TIMEOUT_S)
        backlog: list[dict[str, Any]] = []
        if backlog_get is None:
            # a test that injects only the base listing keeps its exact reads
            report["review_backlog"] = {"skipped": "no_backlog_reader"}
        else:
            stale = await stale_awaiting_ids(conn)
            backlog, report["review_backlog"] = await asyncio.to_thread(
                read_review_backlog,
                backlog_get,
                jobs,
                stale,
                refresh_cap=review_refresh_per_tick(),
                child_readers=4 if backlog_fetcher is None else 1,
            )
            if report["review_backlog"]["errors"]:
                LOGGER.warning("review backlog read: %s", "; ".join(report["review_backlog"]["errors"][:5]))
            if failed_backlog_enabled():
                # the failed rows outside the newest-first window (2026-11-12): one listing, merged like the
                # review backlog, so the failed-row stage decides every failed row and not only the newest
                failed_rows, report["failed_backlog"] = await asyncio.to_thread(
                    read_failed_backlog, backlog_get, jobs, backlog
                )
                if report["failed_backlog"]["errors"]:
                    LOGGER.warning("failed backlog read: %s", "; ".join(report["failed_backlog"]["errors"][:5]))
                backlog = backlog + failed_rows
            else:
                report["failed_backlog"] = {"skipped": "disabled"}
        if jobs_error is not None:
            # an empty list is not a fact: ``backfill_lifecycle`` would insert
            # nothing but ``lifecycle_rows`` would hand the loops an empty
            # snapshot, and a claimed job missing from it reads as lost. Keep
            # last tick's rows and say so. The review backlog was read on its
            # own and is still refreshed: a failed base read must not hide it.
            report["backfill"] = {"skipped": "jobs_read_failed"}
            if backlog:
                report["backfill_backlog"] = await backfill_lifecycle(conn, backlog, now=stamp)
                await conn.commit()
        else:
            jobs = merge_job_listings(jobs, backlog)
            # the snapshot the loops read is the merged one (the reviewer's route load, the reroutes)
            bus.rows = [dict(row) for row in jobs]
            report["jobs"]["count_with_backlog"] = len(jobs)
            # rows still outside the merged listing (2026-11-07): a by-id 404 closes the row (the job is gone from
            # the bus), a 200 refreshes it; a test that injects the listing and no probe makes no HTTP call
            refreshed: list[dict[str, Any]] = []
            probe = job_probe or (ghost_rows.http_probe(bus_url) if fetcher is None else None)
            if probe is not None and ghost_close_enabled():
                report["ghosts"], refreshed = await ghost_rows.reconcile_absent_rows(
                    conn, jobs, now=stamp, probe=probe, to_thread=asyncio.to_thread
                )
                await conn.commit()
            # the verify-once ledger is an observation of the listing, written in dry run too; recorded BEFORE the
            # backfill so a measurement this listing carries is the one the backfill's reuse facts read (2026-11-11)
            report["verify_ledger"] = await verify_ledger.record_children(conn, jobs, now=stamp)
            # the ledger is read ONCE per tick: the backfill's reuse facts and the suite-cache refresh below share it
            # (nothing writes the ledger between them)
            tick_ledger = await _reuse_ledger(conn, now=stamp)
            report["backfill"] = await backfill_lifecycle(conn, jobs + refreshed, now=stamp, ledger=tick_ledger)
            report["suite_cache"] = await record_suite_cache(conn, jobs, now=stamp)
            await conn.commit()
        rows = await lifecycle_rows(conn)
        await importlib.import_module("hive.cp.branch_items").observe_first_seen(conn, rows, now=stamp)
        await conn.commit()
        if jobs_error is None:
            # the ledger's measurements at the current target tip, written into the cache the merge gate reads
            # (the verify-once / suite-cache deadlock, 2026-11-13); an observation derived from facts, so any mode
            try:
                report["suite_ledger"] = await refresh_suite_cache_from_ledger(
                    conn, rows, now=stamp, ledger=tick_ledger
                )
                await conn.commit()
            except Exception as exc:  # noqa: BLE001 - a refresh failure never halts the tick
                await _rollback_quietly(conn)
                report["suite_ledger"] = {"error": _error_text(exc)}
                LOGGER.warning("suite cache refresh from the ledger failed: %s", _error_text(exc))
        # HCP-04/05/07/08 (2026-11-07): the class-remedy sweep over this tick's rows (hive/cp/remedy_tick.py)
        remedy_entries = await class_remedy_step(conn, rows, now=stamp, report=report)
        beat = time.time() if now is None else stamp
        await _touch_heartbeats(conn, KNOWN_LOOPS, beat)
        await conn.commit()
        for loop in KNOWN_LOOPS:
            try:
                mode = await loop_mode(conn, loop, stamp)
                entry: dict[str, Any] = {"mode": mode}
                if mode == "off":
                    entry["skipped"] = "off"
                    # nothing is written for an off loop; the count says so rather
                    # than being absent from the tick log
                    if loop in ALIVE_LOOPS:
                        entry["not_implemented_recorded"] = 0
                    report["loops"][loop] = entry
                    continue
                client = _live_bus_client(loop, mode, bus_url, bus_port, bus_job_rows=bus.bus_job_rows)
                if mode == "live" and client is None:
                    if loop not in _LIVE_NOT_ENABLED_LOGGED:
                        _LIVE_NOT_ENABLED_LOGGED.add(loop)
                        LOGGER.warning("loop %s: live not enabled; running as dry_run", loop)
                    entry["live_not_enabled"] = True
                decider = deciders.get(loop)
                if decider is None:
                    entry["skipped"] = undecided.get(loop, "no decide function")
                    if loop in ALIVE_LOOPS:
                        recorded = await record_not_implemented(conn, loop, now=stamp, mode=mode)
                        # a flag for the dashboard, and the rows the heartbeat
                        # wrote beside it: ``alive`` answers "is the loop there",
                        # not "how many decisions did it add this tick"
                        entry["alive"] = True
                        entry["not_implemented_recorded"] = recorded
                        await _heartbeat(conn, loop, 0, stamp, stamp)
                        await conn.commit()
                        report["decisions"] += recorded
                    report["loops"][loop] = entry
                    continue
                kwargs = decider_kwargs(
                    decider, bus=bus, backlog_get=backlog_get, ancestor_check=ancestor_check, git_proof=git_proof
                )
                if decider is decide_reviewer:
                    # the reviewer loop reports its freebuff feed counts on the tick entry (18:10Z SLO)
                    kwargs["entry"] = entry
                # what the decide READS through its seams (the sweeps' bus listings, the doctor core's GETs,
                # git proofs, the v2 rules' priors) is recorded and logged with the tick, so the tick replays
                # offline (hive/cp/decision_inputs.py, plan question 14)
                reads = (
                    decision_inputs.Reads(env=loop in decision_inputs.ENV_INPUT_LOOPS)
                    if decision_inputs.enabled()
                    else None
                )
                if reads is not None:
                    _note_tick_inputs(reads, loop, rows, bus, remedy_entries)
                kwargs = decision_inputs.recording_kwargs(kwargs, reads)
                with decision_inputs.active(reads):
                    decisions, reason = await decider(conn, rows, now=stamp, **kwargs)
                if decider in (decide_placer, decide_pool_manager):
                    # captured AFTER the decider: the placer is the first loop
                    # that reads the host roster, so a capture above the call
                    # reported "skipped" for the loop that had just read it
                    # (INBOX 36, PYTHIA 2026-11-05).
                    entry["jobs"] = report["jobs"]
                    entry["hosts"] = _hosts_report(bus)
                # a decider may have left writes open (the pool dwell ledger, the placer ledger): close them
                # before the recorder or the executor starts its own transaction (INBOX 34)
                await conn.commit()
                if loop == "disposition":
                    await _touch_heartbeat(conn, loop, time.time() if now is None else stamp)
                    await conn.commit()
                if reason and not (decisions and loop in PARTIAL_REASON_LOOPS):
                    entry["skipped"] = reason
                    # nothing to decide is still alive: beat so the dashboard does not read it as stale
                    await _heartbeat(conn, loop, 0, stamp, stamp)
                    await conn.commit()
                    report["loops"][loop] = entry
                    continue
                if reason:
                    # the reason covers part of the loop only; its entries go through (PARTIAL_REASON_LOOPS)
                    entry["partial_reason"] = reason
                # HCP-04: a transient failure is retried on the backoff schedule, never asked; a live class
                # remedy joins the disposition loop's entries, where that loop's executor gates it
                with decision_inputs.active(reads):  # its configuration reads are the loop's too (the replay runs it)
                    decisions, deferred = await importlib.import_module(
                        "hive.cp.remedy_tick"
                    ).defer_transient_asks_durable(conn, list(decisions), rows, now=stamp)
                    if deferred:
                        entry["transient_asks_deferred"] = deferred
                    if loop == "disposition" and remedy_entries:
                        entry["class_remedy_entries"] = len(remedy_entries)
                        decisions = list(decisions) + list(remedy_entries)
                    await conn.commit()
                # the decision logic (operator 2026-11-07): no question is recorded as a resting state; the
                # disposition tick decides the open ones (hive/cp/decision_logic.py)
                decisions = await run_decision_logic(conn, loop, decisions, rows, bus=bus, now=stamp, entry=entry)
                # the decision log (LOOP-ARCHITECTURE-20261110 step 2): every
                # decision with its inputs and the candidate row it answered,
                # kept 48 h; a deterministic replay of the same candidate set
                # is the equivalence test for the sweep kit and the engines
                # after it. Fail-safe: a broken log never changes the tick.
                await _log_tick(conn, loop, rows, decisions, stamp, inputs=reads)
                if loop == "disposition":
                    await _touch_heartbeat(conn, loop, time.time() if now is None else stamp)
                    await conn.commit()
                if client is not None:
                    entry["live_not_enabled"] = False
                    try:
                        entry.update(await execute_live(conn, loop, decisions, rows, client=client, now=stamp))
                    except Exception as exc:  # noqa: BLE001 - a loop's failure never halts the tick
                        # execute_live contains per-entry failures, but its own
                        # scaffolding (the cooldown query, the heartbeat, a bug) can
                        # still raise. Contain it here: this loop reports the error
                        # and the other loops still get their tick.
                        await _rollback_quietly(conn)
                        entry.update(
                            {
                                "recorded": 0,
                                "live_executed": 0,
                                "live_failed": 0,
                                "live_refused": 0,
                                "live_refusals": {},
                                "live_skipped": 0,
                                "new_decisions": 0,
                                "budget_exhausted": False,
                                "live_error": f"{type(exc).__name__}: {exc}",
                            }
                        )
                        LOGGER.warning("loop %s: live execution failed, tick continues: %s", loop, entry["live_error"])
                    # the live executor recorded every entry itself, once each
                    report["decisions"] += entry["recorded"]
                else:
                    entry.update(await record_decisions(conn, loop, decisions, now=stamp))
                    report["decisions"] += entry["recorded"]
                report["loops"][loop] = entry
            except Exception as exc:  # noqa: BLE001 - one loop's failure never halts the tick (INBOX 34)
                await _rollback_quietly(conn)
                LOGGER.warning(
                    "loop %s: tick step failed, the other loops continue: %s: %s", loop, type(exc).__name__, exc
                )
                report["loops"][loop] = {
                    "mode": report["loops"].get(loop, {}).get("mode", "unknown"),
                    "error": f"{type(exc).__name__}: {exc}",
                }
        # HCP-05: a clean rebase the merge train performed live moves the row onto the lane target
        report["rebased"] = await rebase_step(conn, now=stamp)
        # HCP-07/08: re-notify open questions and compute the alerts, in the tick (no new daemon)
        report["alerts"] = await alerts_step(
            conn, report, rows, now=stamp, bus_rows=(jobs if jobs_error is None else None)
        )
    # what the placer and the pool manager read this tick; the loop entries
    # beside it say what they did with it
    report["reads"] = {"jobs": report["jobs"], "hosts": _hosts_report(bus)}
    return report


# ---------------------------------------------------------------------------
# HCP-04/05/07/08 (2026-11-07): tick steps that live in their own modules.
# Each one is contained: a failure is reported in the tick log and rolled back,
# never raised, so the loops and the other steps still run.
# ---------------------------------------------------------------------------


async def class_remedy_step(conn, rows: list[dict[str, Any]], *, now: float, report: dict[str, Any]) -> list[dict]:
    """The extra disposition entries of this tick: live class remedies (HCP-04) and operator answers (HCP-14)."""
    entries: list[dict] = []
    remedy_tick = importlib.import_module("hive.cp.remedy_tick")
    try:
        report["class_remedy"], found = await remedy_tick.run(conn, rows, now=now)
        await conn.commit()
        entries += found
    except Exception as exc:  # noqa: BLE001 - the sweep never halts the tick
        await _rollback_quietly(conn)
        report["class_remedy"] = {"error": _error_text(exc)}
        LOGGER.warning("class remedy sweep failed, the loops continue: %s", _error_text(exc))
    try:
        answered = await importlib.import_module("hive.cp.answers").disposition_entries(conn, rows, now=now)
        if answered:
            report["operator_answers"] = len(answered)
        entries += answered
    except Exception as exc:  # noqa: BLE001
        await _rollback_quietly(conn)
        report["operator_answers"] = {"error": _error_text(exc)}
        LOGGER.warning("operator answers not read: %s", _error_text(exc))
    return entries


def transient_and_remedies(
    loop: str,
    decisions: list[dict[str, Any]],
    rows: list[dict[str, Any]],
    remedy_entries: list[dict[str, Any]],
    *,
    now: float,
    entry: dict[str, Any],
) -> list[dict[str, Any]]:
    """Defer every transient ``ask_human`` (all loops) and add the class remedies (disposition) (HCP-04)."""
    remedy_tick = importlib.import_module("hive.cp.remedy_tick")
    decisions, deferred = remedy_tick.defer_transient_asks(list(decisions), rows, now=now)
    if deferred:
        entry["transient_asks_deferred"] = deferred
    if loop == remedy_tick.LOOP and remedy_entries:
        entry["class_remedy_entries"] = len(remedy_entries)
        decisions = list(decisions) + list(remedy_entries)
    return decisions


async def rebase_step(conn, *, now: float) -> dict[str, Any]:
    """Move rows the merge train rebased live onto their lane target (HCP-05)."""
    try:
        out = await importlib.import_module("hive.cp.live_rebase").apply_rebased(conn, now=now)
        await conn.commit()
        return out
    except Exception as exc:  # noqa: BLE001
        await _rollback_quietly(conn)
        LOGGER.warning("rebase step failed: %s", _error_text(exc))
        return {"error": _error_text(exc)}


async def alerts_step(
    conn,
    report: Mapping[str, Any],
    rows: list[dict[str, Any]],
    *,
    now: float,
    bus_rows: list[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Re-notify open questions and record this tick's alerts (HCP-07, HCP-08, P1 step 3)."""
    try:
        out = await importlib.import_module("hive.cp.alerts").tick(conn, report, rows, now=now, bus_rows=bus_rows)
        await conn.commit()
        return out
    except Exception as exc:  # noqa: BLE001
        await _rollback_quietly(conn)
        LOGGER.warning("alerts step failed: %s", _error_text(exc))
        return {"error": _error_text(exc)}


async def _rollback_quietly(conn) -> None:
    """Drop a half-done live write so the next loop starts from a clean transaction.

    A live executor that failed mid-way may have left uncommitted writes, or a
    transaction that a driver has already poisoned. Rolling back is best effort:
    if the connection is gone there is nothing to salvage and the next loop's
    own failure reporting is more useful than a second exception here.
    """
    with contextlib.suppress(Exception):
        await conn.rollback()


async def execute_live(
    conn,
    loop: str,
    decisions: list[dict[str, Any]],
    rows: list[dict[str, Any]],
    *,
    client: Any,
    now: float,
    budget: int | None = None,
) -> dict[str, Any]:
    """Run a live loop's decisions through its executor; one failure never aborts.

    Only the disposition loop has an executor (:mod:`hive.cp.live_executor`);
    the budget and its window come from ``loop_control`` exactly as the dry-run
    recorder reads them, so the two paths account for the same hour.

    The executor writes a row only for an entry it ATTEMPTED; the rest are
    recorded by :func:`record_decisions`, the dry-run recorder, which this
    passes in rather than letting the executor import it.
    """
    mode, budget, used, window_start = await _begin_tick(conn, loop, now)
    if mode != "live":
        return {
            "recorded": 0,
            "live_executed": 0,
            "live_failed": 0,
            "live_refused": 0,
            "live_refusals": {},
            "live_skipped": 0,
        }
    by_job = {str(row.get("job_id") or ""): row for row in rows if isinstance(row, Mapping)}
    # One transaction for the whole tick: the executor's own rows, the
    # observations it delegates to record_decisions and its heartbeat are
    # committed here, together, once. Every step that matters to the bus
    # (calling it, then recording that we did) finishes inside this call, so a
    # death before this line loses the bookkeeping, never the record of an
    # action the bus already took.
    # Shared durable store for the merge queue and missing base-suite enqueue
    # dedup/rate state.
    # Lightweight callers may pass an immutable sentinel client; paths
    # needing base-suite enqueueing will refuse cleanly when unavailable.
    with contextlib.suppress(AttributeError):
        client.merge_queue_connection = conn
    out = await live_executor.execute(
        conn,
        decisions,
        loop=loop,
        client=client,
        rows=by_job,
        budget=budget,
        used=used,
        window_start=window_start if window_start is not None else now,
        now=now,
        cooldown_s=bus_client.live_cooldown_s(),
        # the SAME recorder a dry-run tick uses: the executor records only the
        # entries it attempted, and every observation goes through here, so
        # the dedup and the per-tick cap cannot drift between the two paths
        record_decisions=record_decisions,
        fail_cooldown_s_value=live_executor.fail_cooldown_s(),
    )
    await conn.commit()
    return out


def _error_text(exc: BaseException | None) -> str:
    return "" if exc is None else f"{type(exc).__name__}: {exc}"


def _hosts_report(bus: BusReads) -> dict[str, Any]:
    """What the ``/v1/hosts`` read came to, for the tick log. Never raises.

    Three outcomes, so a log reader can tell them apart: ``ok`` (read and
    parsed), ``error`` (the read failed, with the exception), and ``skipped``
    (no loop asked for the hosts -- the jobs read failed first, on a tick where
    no decidable loop was on).
    """
    if bus.hosts_error is not None:
        return {"ok": False, "error": _error_text(bus.hosts_error)}
    if not bus.hosts_ok:
        return {"ok": False, "skipped": True}
    return {"ok": True}


async def _read_jobs(
    fetcher: Callable[[], dict] | None, bus_url: str
) -> tuple[list[dict[str, Any]], BaseException | None]:
    """The bus's job rows, or the exception the read raised (never a dead tick)."""
    read = fetcher or (lambda: fetch_jobs(bus_url, timeout=READ_TIMEOUT_S))
    try:
        payload = read()
    except Exception as exc:  # noqa: BLE001 - a failed read is an observation
        return [], exc
    if not isinstance(payload, Mapping) or not isinstance(payload.get("jobs"), list):
        return [], ValueError("GET /v1/jobs did not answer a {'jobs': [...]} object")
    return [dict(row) for row in payload.get("jobs") or [] if isinstance(row, Mapping)], None


async def record_not_implemented(conn, loop: str, *, now: float, mode: str = "dry_run") -> int:
    """Record the loop's ``not_implemented`` observation if the last is an hour old.

    A decider-less loop still has to show a heartbeat on the dashboard, but one
    row per tick would be 1440 identical rows a day. The gap is measured on the
    loop's own decisions, not the runner's clock, so a restarted process keeps
    the hourly cadence.

    A loop whose mode is ``off`` writes nothing at all -- no row and no
    heartbeat: RUNNER.md says the hourly observation belongs to a loop that is
    not ``off``, and an off loop is not ours to keep alive.

    ``mode`` is keyword-only and defaults to ``dry_run``, so a caller written
    before the gate (or one that only wants the hourly row) needs no change:
    the default records, as the function always did, and only an explicit
    ``off`` silences it.
    """
    if str(mode) == "off":
        return 0
    cursor = await conn.execute(
        "SELECT MAX(created_at) FROM decisions WHERE loop = ? AND rule = ?",
        (loop, NOT_IMPLEMENTED_RULE),
    )
    fetched = await _fetchall(cursor)
    last = fetched[0][0] if fetched else None
    if last is not None and float(last) > now - NOT_IMPLEMENTED_INTERVAL_S:
        return 0
    await _insert_decision(
        conn,
        job_id=NOT_IMPLEMENTED_JOB_ID,
        loop=loop,
        rule=NOT_IMPLEMENTED_RULE,
        action=NOT_IMPLEMENTED_ACTION,
        tier="automatic",
        mode="dry_run",
        inputs={"loop": loop},
        outcome={"dry_run": True, **not_implemented_decision(loop, now=now)["outcome"]},
        timestamp=now,
    )
    await _heartbeat(conn, loop, 0, now, now)
    await conn.commit()
    return 1


def tick(
    *,
    connection,
    bus_url: str = "",
    fetcher: Callable[[], dict] | None = None,
    hosts_fetcher: Callable[..., dict] | None = None,
    now: float | None = None,
    ancestor_check: Callable[[str, str], bool] | None = None,
    git_proof: Callable[[str, str, str], Mapping[str, Any] | None] | None = None,
    bus_port: Any = None,
    deploy_facts: Callable[[], Mapping[str, Any]] | None = None,
    delivery_facts: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
    backlog_fetcher: Callable[[str], Any] | None = None,
) -> dict[str, Any]:
    """Blocking wrapper around :func:`tick_async`."""
    return asyncio.run(
        tick_async(
            connection=connection,
            bus_url=bus_url,
            fetcher=fetcher,
            hosts_fetcher=hosts_fetcher,
            now=now,
            ancestor_check=ancestor_check,
            git_proof=git_proof,
            bus_port=bus_port,
            deploy_facts=deploy_facts,
            delivery_facts=delivery_facts,
            backlog_fetcher=backlog_fetcher,
        )
    )


# ---------------------------------------------------------------------------
# Signals and the command line.
# ---------------------------------------------------------------------------

_stop = False


def _request_stop(_signum, _frame) -> None:
    global _stop
    _stop = True


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


def _connection_factory(db_path: str | None) -> Any:
    """``cp_connection()`` by default; an explicit SQLite file for ``--db``.

    Both are async context managers yielding the same aiosqlite-style
    connection, which is what :func:`tick_async` requires.
    """
    return cp_connection() if db_path is None else sqlite_connection(db_path)


def main(argv: list[str] | None = None) -> int:
    global _stop
    parser = argparse.ArgumentParser(prog="python -m hive.cp.runner", description="Run the control-plane loops.")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--once", action="store_true", help="run one tick and exit")
    group.add_argument(
        "--interval", type=float, default=None, help=f"seconds between ticks (default {DEFAULT_INTERVAL:.0f})"
    )
    parser.add_argument("--bus-url", default=None, help=f"bus base URL (default {URL_ENV})")
    parser.add_argument("--db", default=None, help="SQLite control-plane store (default: cp_connection())")
    args = parser.parse_args(argv)
    from hive.cp import deploy_facts as _deploy_facts  # local: the module-level import line is pinned by a test
    from hive.cp.live_mergetrain import SshMergePort

    configure_logging()
    _log_unknown_hive_env()
    _stop = False
    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)
    interval = None if args.once else (args.interval if args.interval is not None else DEFAULT_INTERVAL)
    bus_url = (args.bus_url or os.environ.get(URL_ENV) or "").strip()
    if not bus_url:
        LOGGER.error("%s is not set and --bus-url was not given; refusing to run", URL_ENV)
        return 2
    _log_doctor_state()
    code = 0
    while not _stop:
        try:
            report = tick(
                connection=_connection_factory(args.db),
                bus_url=bus_url,
                deploy_facts=_deploy_facts.file_reader(),
                # the empty-diff re-proof runs against the bare repos on the
                # repository host (03:30Z); unconfigured, the fact stays
                # unknown and the sweep records instead of closing
                git_proof=closure_sweep.git_proof_via(SshMergePort()),
            )
        except Exception as exc:  # noqa: BLE001 - one failed tick must not kill the service
            LOGGER.error("tick failed: %s: %s", type(exc).__name__, exc)
            code = 1
            if interval is None or _stop:
                break
        else:
            LOGGER.info(
                "tick %s: %d decisions recorded; backfill %s",
                _iso(report["tick_at"]),
                report["decisions"],
                json.dumps(report["backfill"], sort_keys=True),
            )
            for loop, entry in report["loops"].items():
                LOGGER.info("  %s %s", loop, json.dumps(entry, sort_keys=True))
        if interval is None or _stop:
            break
        _sleep(interval)
    LOGGER.info("stopped")
    return code


def _log_doctor_state() -> None:
    """One startup line naming the doctor's durable state file, and the cause when it cannot be written.

    The triage, continuation_sweep and author_gap loops refuse every action
    while that store is not durable, so the path and its writability are
    stated once, at startup, where the operator reads them -- not discovered
    from a day of per-tick refusals (2026-11-11).
    """
    from hive.core import doctor_core  # local, like the old import: the store is built at first import

    path = doctor_state_path.in_force(doctor_core.STATE)
    LOGGER.info("doctor durable state: %s (%s)", path or "<none>", doctor_state_path.source(path))
    problem = doctor_state_path.prepare(path)
    if problem:
        LOGGER.error(
            "doctor durable state at %s cannot be written: %s. The triage, continuation_sweep and author_gap "
            "loops refuse every action until %s names a writable file",
            path or "<none>",
            problem,
            doctor_state_path.ENV,
        )


def _log_unknown_hive_env() -> None:
    """One startup warning naming ``HIVE_*`` variables the registry does not know.

    Same purpose as the bus's startup check (``hive/bus/app.py``): the runner
    reads many environment variables (see ``hive/core/env_registry.py``), and
    an unknown one is usually a typo. Never fatal: the runner proceeds.
    """
    from hive.core import env_registry

    unknown = env_registry.unknown_hive_env()
    if unknown:
        LOGGER.warning("unknown HIVE_ env: %s (not in hive/core/env_registry.py)", ", ".join(unknown))


def _iso(stamp: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(stamp))


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
