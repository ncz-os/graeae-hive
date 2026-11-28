"""Shared bus dependencies (Phase 1c extraction).

Moved verbatim out of agent_bus.py so routers (`hive/bus/routers/*`) can import
the DB connection and the small shared helpers WITHOUT a cycle back into the
monolith. Behavior-preserving: same env config, same singletons, same code.

The config values are re-derived here from the same env vars agent_bus.py reads,
so the two stay in step (the live deploy sets them once per process).
"""

from __future__ import annotations

import asyncio
import hmac
import json
import os
import sys
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, Header, HTTPException

from hive.bus import multiproc
from hive.core.ids import uuidv7 as uuidv7
from hive.core.roles import ORCHESTRATOR_RUNTIMES, WORKER_ONLY_RUNTIMES
from hive.persistence.factory import get_hive_repository
from hive.persistence.sqlite import EVENT_INSERT_SQL

# ---- repository ---------------------------------------------------------
# The bus does NOT choose a backend or carry a DSN. `get_hive_repository()`
# resolves HIVE_BACKEND / AGENT_BUS_DB / ORACLE_DSN / DB2_DSN from the
# environment in hive.persistence.factory — the single place backend+dialect
# knowledge lives. The bus layer only ever touches the HiveMindRepository ABC.

ACTIVE_AGENT_STATUSES = {"online", "idle"}
HEARTBEAT_STALE_AFTER = 90.0
VALID_AGENT_STATUSES = {"online", "idle", "stale", "offline", "error"}
AUTONOMY_LEVELS = {"autonomous", "confirm-risky", "interactive", "unknown"}
AUTH_METHODS = {"subscription", "api", "free", "unknown"}
DEFAULT_PLAN_CAPS = {
    "subscription": 200.0,
    "api": 1000.0,
    "free": 0.0,
    "unknown": 50.0,
}
HOST_DENYLIST: set[str] = {h.strip().lower() for h in os.environ.get("HIVE_HOST_DENYLIST", "").split(",") if h.strip()}

#: The public surface of this module (routers import these by name). Listing the
#: SSE constants makes them part of the documented contract rather than an
#: incidental module attribute: ``hive.bus.routers.events`` imports
#: ``LOCAL_MAX_EVENT_SUBSCRIBERS``, so removing or renaming it here is a
#: deliberate, visible change instead of a silent ImportError at bus startup.
__all__ = [
    "ACTIVE_AGENT_STATUSES",
    "CLAIM_SCAN_WINDOW",
    "DEP_PURGED_STATUS",
    "EVENT_QUEUE",
    "LOCAL_MAX_EVENT_SUBSCRIBERS",
    "MAX_EVENT_SUBSCRIBERS",
    "SSE_PING_INTERVAL",
    "bound_emit_event",
    "commit_events",
    "connect_db",
    "dispatch_event",
    "emit_event",
    "hive_repo",
    "repo",
]


def make_urn(kind: str, host: str, session_id: str) -> str:
    return f"urn:agent:{kind}:{host}:{session_id}"


# subscriber_id -> queue (shared object; agent_bus imports THIS dict)
EVENT_QUEUE: dict[str, asyncio.Queue] = {}
#: SSE stream knobs (used by the events router).
SSE_PING_INTERVAL = 15.0
#: Fleet-wide subscriber ceiling (``AGENT_BUS_MAX_EVENT_SUBSCRIBERS``). Under N
#: processes each process admits ``aggregate_subscriber_limit(...)`` of it, so
#: the summed cap is still this number (see hive.bus.multiproc).
MAX_EVENT_SUBSCRIBERS = int(os.environ.get("AGENT_BUS_MAX_EVENT_SUBSCRIBERS", "100"))
#: This PROCESS's share of the ceiling (== MAX_EVENT_SUBSCRIBERS in one process).
#: Defined here — and exported below in ``__all__`` — because
#: ``hive.bus.routers.events`` imports it: in a single process the two are the
#: same number, so the deployed 503 body and cap are unchanged.
LOCAL_MAX_EVENT_SUBSCRIBERS = multiproc.aggregate_subscriber_limit(MAX_EVENT_SUBSCRIBERS, multiproc.worker_count())

_HIVE_REPO = None
#: The `deps.emit_event` callable last resolved by :func:`hive_repo` — a test that
#: swaps `_HIVE_REPO` (plus this) keeps every domain module that captured the
#: function *object* (e.g. hive.bus.domain.review_dispatch) pointing at the fake.
_HIVE_REPO_EMIT = None


def hive_repo():
    from hive.bus.operation_receipts import current

    if (operation := current.get()) is not None:
        return operation
    global _HIVE_REPO, _HIVE_REPO_EMIT
    if _HIVE_REPO is None:
        _HIVE_REPO = get_hive_repository()
        _HIVE_REPO_EMIT = emit_event
    return _HIVE_REPO


def bound_emit_event():
    """The ``emit_event`` bound to the repository this process resolved.

    A domain module that captures an ``emit_event`` function object at import
    time (``hive.bus.domain.review_dispatch``) would keep the real one after a
    test swapped ``_HIVE_REPO`` for a fake. Callers that pass a publisher
    around ask for it HERE instead, so the fake's emitter is what they get.
    In the normal single-process bus this is exactly :func:`emit_event`.
    """
    hive_repo()
    return _HIVE_REPO_EMIT or emit_event


def repo() -> object:
    """The shared HiveMindRepository ABC instance (storage facade)."""
    return hive_repo()


@asynccontextmanager
async def connect_db():
    async with hive_repo().connection() as db:
        yield db


async def _insert_event(db, kind: str, payload: dict) -> dict:
    ts = time.time()
    payload_json = json.dumps(payload, separators=(",", ":"))
    agent_urn = payload.get("urn") or payload.get("agent_urn")
    owner = getattr(db, "_repo", None)
    if owner is None:
        # Legacy callers supply a raw SQLite transaction, independent of the process's configured repository.
        cursor = await db.execute(EVENT_INSERT_SQL, (ts, kind, payload_json, agent_urn))
        event_id = getattr(cursor, "lastrowid", None)
    else:
        event_id = await owner.emit_event(db, ts=ts, kind=kind, payload_json=payload_json, agent_urn=agent_urn)
    return {"id": event_id, "kind": kind, "ts": ts, "payload": payload}


async def commit_events(db, events: list[tuple[str, dict]]) -> None:
    """Commit the caller's writes and their lifecycle events together, then notify local subscribers."""
    from hive.bus import event_relay

    frames = [await _insert_event(db, kind, payload) for kind, payload in events]
    from hive.bus.operation_receipts import current

    op = current.get()
    if op is not None and op.tx is db:
        op.frames.extend(frames)
        return
    with event_relay.pending_inline(frames):
        await db.commit()
        for frame in frames:
            await event_relay.publish_inline(frame)


async def emit_event(db, kind: str, payload: dict, *, commit: bool = True) -> None:
    if commit:
        await commit_events(db, [(kind, payload)])
    else:
        # The caller owns the transaction. Its durable event is visible to replay only after commit.
        frame = await _insert_event(db, kind, payload)
        from hive.bus.operation_receipts import current

        op = current.get()
        if op is not None and op.tx is db:
            op.frames.append(frame)


async def dispatch_event(kind: str, payload: dict, *, ts: float | None = None) -> None:
    """Publish an event with no caller transaction of its own (commit right away).

    The in-transaction form is still ``emit_event(db, ...)``. This one is for
    code that must publish AFTER its own transaction committed (a held row lock
    is the last thing N polling processes want) and for the command-line
    publisher used by the smoke script. Same row, same fanout: the durable
    event log is the cross-process transport in both cases.
    """
    async with connect_db() as db:
        await emit_event(db, kind, payload if ts is None else {**payload, "ts": ts}, commit=True)


# The generator lives in hive/core/ids.py (stdlib only) so a domain module can
# use it without importing this module's FastAPI and repository dependencies.
# Re-exported here: every router that already imports it from deps is unchanged.


def clamp_limit(value: int, *, default: int = 100, max_limit: int = 1000) -> int:
    try:
        limit = int(value)
    except (TypeError, ValueError):
        return default
    if limit < 1:
        return default
    return min(limit, max_limit)


async def require_registered_agent(urn: str, *, active_only: bool = False) -> tuple[str, str]:
    if not urn or not urn.strip():
        raise HTTPException(422, "agent urn is required")
    async with (
        connect_db() as db,
        db.execute(
            "SELECT runtime, status FROM agents WHERE urn=?",
            (urn,),
        ) as cur,
    ):
        row = await cur.fetchone()
    if not row:
        raise HTTPException(403, f"agent is not registered: {urn}")
    runtime = (row[0] or "unknown").lower()
    status = (row[1] or "unknown").lower()
    if active_only and status not in ACTIVE_AGENT_STATUSES:
        raise HTTPException(403, f"agent {urn} is not active; current status={status!r}")
    return runtime, status


async def require_orchestrator_submitter(submitter_urn: str) -> str:
    runtime, _status = await require_registered_agent(submitter_urn, active_only=True)
    if runtime in WORKER_ONLY_RUNTIMES or runtime not in ORCHESTRATOR_RUNTIMES:
        raise HTTPException(
            status_code=403,
            detail=(
                f"role-violation: runtime={runtime!r} is not an orchestrator. "
                f"Workers CLAIM jobs via POST /v1/jobs/next; only registered active "
                f"orchestrators may SUBMIT jobs. Orchestrators: {sorted(ORCHESTRATOR_RUNTIMES)}."
            ),
        )
    return runtime


ACTIVE_JOB_STATUSES = ("queued", "offered", "claimed", "running", "needs-review")
#: Dequeue candidate scan depth (bounded on both sides so a huge queue cannot
#: turn a claim into a full scan). See the dequeue route comment.
CLAIM_SCAN_WINDOW = int(os.environ.get("CLAIM_SCAN_WINDOW", "10000"))
VALID_JOB_STATUSES = {
    "queued",
    "offered",
    "claimed",
    "running",
    "done",
    "failed",
    "failed_completion",
    "cancelled",
    "dead-letter",
    "needs-review",
}
TERMINAL_JOB_STATUSES = {"done", "failed", "cancelled", "dead-letter"}

#: Statuses that still have a LIVE worker attached — the only ones the delete
#: cascade must refuse without ``force``/``include_active``. This is
#: ACTIVE_JOB_STATUSES minus ``needs-review``: a needs-review job is a
#: QUARANTINE state (its worker has already stopped, the completion was
#: rejected for missing evidence), so no worker can be orphaned by deleting it.
#: It stays out of TERMINAL_JOB_STATUSES on purpose — it is still PROMOTABLE
#: (needs-review -> done/failed/cancelled) and a human-attention queue, not
#: finished work.
IN_FLIGHT_JOB_STATUSES = ("queued", "offered", "claimed", "running")

#: Terminal statuses a job's dependents can NEVER satisfy: when a job enters
#: one of these, every queued/offered job listing it in ``depends_on`` is
#: cancelled with reason ``dependency_failed`` (see :func:`release_dependencies`;
#: 2026-11-07, previously the id was stripped and the dependent ran). ``done``
#: is deliberately absent — a completed dep satisfies its dependents the normal
#: way and the edge is kept for provenance.
DEP_DEAD_STATUSES = frozenset({"failed", "failed_completion", "dead-letter", "cancelled"})
#: The ``dep_status`` a PURGED dep reports when its pre-delete status is not
#: known (the purge paths pass the status read before the DELETE when they can).
DEP_PURGED_STATUS = "purged"


async def release_dependencies(db, dep_id: str, dep_status: str, *, emit_event=None) -> list[dict[str, Any]]:
    """Settle dependents after a dependency dies or is purged.

    Incident 2026-10-27: a dep that failed was purged and its dependent sat
    ``queued`` forever. Incident 2026-11-07: the first fix released such a
    dependent as RUNNABLE (its dead id stripped), so lane B's share-card job ran
    after the badge job it needed had failed without pushing its head branch.

    Now (see ``SqliteHiveRepository.release_dependents``): a queued/offered
    dependent of a dep that failed / dead-lettered / was cancelled / was purged
    with an unknown status is CANCELLED with reason ``dependency_failed``
    (evidence: dependency id and status), and the cancel cascades; a dep
    cancelled-by-supersede with an existing replacement re-points the edge; a
    dep purged while ``done`` drops the edge. Claimed/running dependents are
    never touched.

    Runs in the CALLER's transaction (``db`` is the tx handle), in the same
    transaction as the status write or the DELETE, so no intermediate state is
    observable.

    Events, in this same transaction, per settled dependent:
    ``job.dependency_failed`` + ``job.cancelled`` (cancelled),
    ``job.dependency_repointed`` (re-pointed) or ``job.dependency_released``
    (edge dropped). The payload is the release record
    ``{"dependent_id", "failed_dep_id", "dep_status", "remaining", "action"}``.

    ``dep_status`` is the dep's final status (one of :data:`DEP_DEAD_STATUSES`,
    ``done`` on a purge of a finished row) or :data:`DEP_PURGED_STATUS` when the
    status is unknown. Returns the records; empty when nothing was settled.
    """
    # ``db`` is the caller's OPEN tx handle, so the dialect method that runs
    # on it is looked up on the backend that OWNS the connection (``db._repo``
    # is set when the backend yields the handle) — not via hive_repo(), which
    # is the singleton a router may have mocked to a different (temp)
    # repository for the whole transaction. A test spy wrapping the tx keeps
    # the real connection under ``_inner``; a ``mock.patch.object(repo, ...)``
    # patch survives on the owning backend, so resolving through it keeps the
    # patch in effect while the work runs on the wrapped handle. Falls back
    # to the shared singleton when the handle carries no back-ref (legacy
    # backends / connections opened outside the sqlite factory).
    conn = db
    while hasattr(conn, "_inner"):
        conn = conn._inner
    owner = getattr(conn, "_repo", None)
    if owner is None or not hasattr(owner, "release_dependents"):
        owner = repo()

    released = await owner.release_dependents(db, dep_id=dep_id, dep_status=dep_status)
    # One ``job.dependency_released`` event per released dependent, in this
    # same transaction (before the caller's commit) — never a second
    # connection here, or the release would commit on its own and the status
    # write could commit without it. The event goes through the caller's own
    # ``emit_event`` (passed by the router) so a test patching the ROUTER's
    # binding observes exactly the events this path emits; callers that omit
    # it fall back to this module's emitter, resolved from the CURRENT module
    # namespace at call time (never a def-time default, which would freeze
    # the binding and hide a test's patch of this module's emit_event).
    if emit_event is not None:
        _emit = emit_event
    else:
        _module = sys.modules[__name__]
        _emit = _module.emit_event if _module is not None else emit_event
    for record in released:
        action = record.get("action")
        if action == "cancelled":
            # Fail closed (2026-11-07): the dependent was cancelled, never
            # released as runnable. Both events carry the evidence.
            await _emit(db, "job.dependency_failed", record, commit=False)
            await _emit(
                db,
                "job.cancelled",
                {
                    "id": record["dependent_id"],
                    "reason": record.get("reason") or "dependency_failed",
                    "dependency_id": record["failed_dep_id"],
                    "dependency_status": record["dep_status"],
                },
                commit=False,
            )
        elif action == "repointed":
            await _emit(db, "job.dependency_repointed", record, commit=False)
        else:
            await _emit(db, "job.dependency_released", record, commit=False)
    return released


async def job_statuses(db, job_ids: list[str]) -> dict[str, str]:
    """The current status of each id (read in the caller's transaction).

    The purge paths call this BEFORE their DELETE so the dependency settlement
    knows what the row was: a ``done`` row releases its dependents, anything
    else fails them (:func:`release_dependencies`)."""
    out: dict[str, str] = {}
    for jid in job_ids:
        async with db.execute("SELECT status FROM jobs WHERE id=?", (jid,)) as cur:
            row = await cur.fetchone()
        if row is not None:
            out[jid] = row[0]
    return out


async def require_mutation_actor(
    x_hive_actor: str | None = Header(default=None, alias="X-Hive-Actor"),
    x_hive_token: str | None = Header(default=None, alias="X-Hive-Token"),
) -> str:
    """Gate mutating endpoints that previously had NO guard at all.

    Two layers: (1) if HIVE_SHARED_SECRET is set, a matching X-Hive-Token is
    required; (2) X-Hive-Actor must name a REGISTERED, ACTIVE agent. (Moved
    verbatim from agent_bus.py, Phase 1c.)
    """
    secret = os.environ.get("HIVE_SHARED_SECRET")
    if secret and (not x_hive_token or not hmac.compare_digest(str(x_hive_token), str(secret))):
        raise HTTPException(401, "missing or incorrect X-Hive-Token")
    if not x_hive_actor or not str(x_hive_actor).strip():
        raise HTTPException(401, "X-Hive-Actor header is required for mutating calls")
    await require_registered_agent(str(x_hive_actor).strip(), active_only=True)
    return str(x_hive_actor).strip()


#: Env var naming the agent KINDS allowed on the admin / control-plane tier.
ORCHESTRATOR_KINDS_ENV = "HIVE_ORCHESTRATOR_KINDS"
#: Default orchestrator kinds (operator 2026-11-06: "only the orchestrators
#: should have [admin tools], such as Claude, codex, and opencode lieutenants").
#: ``human`` is the dashboard/operator, ``doctor`` the retired triage daemon's
#: kind (kept so its remaining legacy actors still pass), ``system`` the
#: control-plane runner and per-host system agents.
DEFAULT_ORCHESTRATOR_KINDS: frozenset[str] = frozenset(
    {"claude-code", "codex", "opencode", "human", "doctor", "system"}
)


def orchestrator_kinds(env: dict[str, str] | None = None) -> frozenset[str]:
    """The orchestrator kinds: ``HIVE_ORCHESTRATOR_KINDS`` (comma list) or the default.

    Read per call so a test or a restart-free env change applies; a blank or
    all-separator value falls back to the default rather than locking everyone out.
    """
    raw = (os.environ if env is None else env).get(ORCHESTRATOR_KINDS_ENV, "")
    kinds = frozenset(k.strip().lower() for k in raw.split(",") if k.strip())
    return kinds or DEFAULT_ORCHESTRATOR_KINDS


def is_orchestrator_kind(kind: str | None, env: dict[str, str] | None = None) -> bool:
    """True when ``kind`` may use the admin / control-plane tier (shared with the MCP bridge)."""
    name = str(kind or "").strip().lower()
    return bool(name) and name in orchestrator_kinds(env)


def urn_kind(urn: str | None) -> str:
    """The ``<kind>`` segment of ``urn:agent:<kind>:...`` (lower case), or ``""``."""
    parts = str(urn or "").strip().split(":")
    if len(parts) < 3 or parts[0] != "urn" or parts[1] != "agent":
        return ""
    return parts[2].strip().lower()


async def registered_agent_kind(urn: str) -> str:
    """The registered agent's ``kind`` column, else its URN segment (``""`` when unknown)."""
    async with connect_db() as db, db.execute("SELECT kind FROM agents WHERE urn=?", (urn,)) as cur:
        row = await cur.fetchone()
    kind = str(row[0] or "").strip().lower() if row else ""
    return kind or urn_kind(urn)


async def require_orchestrator_actor(actor: str = Depends(require_mutation_actor)) -> str:
    """Gate the admin / control-plane tier to orchestrator kinds.

    Runs :func:`require_mutation_actor` first (token + registered ACTIVE actor),
    then requires the actor's registered kind to be in
    :func:`orchestrator_kinds`. Workers (zeroclaw, freebuff, verifier, ...) get
    403 ``orchestrator_only``.
    """
    kind = await registered_agent_kind(actor)
    if not is_orchestrator_kind(kind):
        raise HTTPException(
            403,
            f"orchestrator_only: actor kind {kind or 'unknown'!r} may not use the admin / control-plane tier; "
            f"allowed kinds: {sorted(orchestrator_kinds())} (env {ORCHESTRATOR_KINDS_ENV})",
        )
    return actor


def is_admin_tier(authorization: str | None) -> bool:
    """True when the request carries the bus ADMIN-tier bearer token.

    The admin token is ``HIVE_BUS_ADMIN_TOKEN`` (the same variable the doctor and
    the MCP bridge send as ``Authorization: Bearer`` for admin calls). Fail
    closed: when the variable is unset nobody is admin-tier, so only an agent's
    own identity (X-Hive-Actor) can use an admin-or-self route.
    """
    admin_token = os.environ.get("HIVE_BUS_ADMIN_TOKEN", "")
    if not admin_token or not authorization:
        return False
    scheme, _, supplied = authorization.partition(" ")
    if scheme.lower() != "bearer" or not supplied.strip():
        return False
    return hmac.compare_digest(supplied.strip(), admin_token)


_JOB_ARTIFACT_TABLES = ("job_audit_log", "job_result_history", "job_codex_authorizations")


async def _cascade_delete_jobs(db, job_ids: list[str], *, allow_active: bool = False) -> list[str]:
    """Delete the given jobs and their job-owned artifact rows.

    ATOMIC active-job guard.

    (Moved verbatim from agent_bus.py, Phase 1c — see the original for the full
    codex-review #3 rationale on the compare-and-delete predicate.)
    """
    if not job_ids:
        return []
    rows = [(jid,) for jid in job_ids]
    if allow_active:
        await db.executemany("DELETE FROM jobs WHERE id=?", rows)
    else:
        active_ph = ",".join("?" for _ in IN_FLIGHT_JOB_STATUSES)
        await db.executemany(
            f"DELETE FROM jobs WHERE id=? AND status NOT IN ({active_ph})",
            [(jid, *IN_FLIGHT_JOB_STATUSES) for jid in job_ids],
        )
    survivors: set[str] = set()
    for jid in job_ids:
        async with db.execute("SELECT 1 FROM jobs WHERE id=?", (jid,)) as cur:
            if await cur.fetchone() is not None:
                survivors.add(jid)
    deleted = [jid for jid in job_ids if jid not in survivors]
    if deleted:
        deleted_rows = [(jid,) for jid in deleted]
        for table in _JOB_ARTIFACT_TABLES:
            await db.executemany(f"DELETE FROM {table} WHERE job_id=?", deleted_rows)
    return deleted


async def verify_purged_jobs(db, job_ids: list[str]) -> None:
    """Check persisted cleanup and dependency settlement in the purge transaction."""
    if not job_ids:
        return
    purged = set(job_ids)
    artifact_queries = " UNION ALL ".join(
        f"SELECT 1 FROM {table} WHERE job_id=?" for table in _JOB_ARTIFACT_TABLES
    )
    for jid in job_ids:
        async with db.execute(
            f"SELECT 1 FROM jobs WHERE id=? UNION ALL {artifact_queries}",
            (jid,) * (1 + len(_JOB_ARTIFACT_TABLES)),
        ) as cur:
            if await cur.fetchone() is not None:
                raise RuntimeError(f"job retention invariant: purged job {jid} still has rows")

    async with db.execute(
        "SELECT id, depends_on FROM jobs WHERE status IN ('queued','offered') AND depends_on IS NOT NULL"
    ) as cur:
        async for jid, raw_deps in cur:
            try:
                deps = json.loads(raw_deps)
            except (TypeError, ValueError):
                continue
            if isinstance(deps, list) and any(isinstance(dep, str) and dep in purged for dep in deps):
                raise RuntimeError(f"job retention invariant: job {jid} still waits on a purged dependency")
