"""Control-plane decision log and loop state: ``GET /v1/cp/decisions``, ``GET /v1/cp/loops``.

Both are anonymous reads served next to the other control-plane listings
(``/v1/cp/routes``, ``/v1/cp/hosts``, ``/v1/cp/replay``). Neither creates a
table: an absent table is the normal state before the runner has ever ticked,
so the answer is an empty listing with ``store_present: false``, never a 500
(and never ``ORA-00942`` on a non-SQLite back end — the store is asked for, and
a back end that cannot answer reports ``store_present: false`` with the reason).
"""

from __future__ import annotations

import inspect
import json
import os
import time
from typing import Any

from fastapi import APIRouter, Query

from hive.cp import feed_meta
from hive.cp.loops import KNOWN_LOOPS, MODES
from hive.cp.store import cp_backend, cp_connection
from hive.cp.work_items import branch_root

router = APIRouter()

SCHEMA_VERSION = 1
MAX_LIMIT = 500
DEFAULT_LIMIT = 100

_DECISION_COLUMNS = (
    "id",
    "job_id",
    "loop",
    "rule",
    "action",
    "tier",
    "mode",
    "inputs_json",
    "outcome_json",
    "created_at",
)
_SELECT_DECISIONS = f"SELECT {', '.join(_DECISION_COLUMNS)} FROM decisions"
_SELECT_LOOPS = (
    "SELECT loop, mode, actions_per_hour, actions_in_window, window_started_at, heartbeat_at, updated_at, "
    "changed_by, changed_at FROM loop_control ORDER BY loop"
)


async def _fetchall(cursor) -> list[Any]:
    """The cursor's rows, as a list.

    The store connection is aiosqlite, whose ``fetchall()`` is a coroutine; a
    driver that answers synchronously is still accepted.
    """
    rows = cursor.fetchall()
    if inspect.isawaitable(rows):
        rows = await rows
    return list(rows or [])


def _unconfigured(loop: str) -> dict[str, Any]:
    """A loop with no ``loop_control`` row: off, no budget, no heartbeat."""
    return {
        "loop": loop,
        "mode": "off",
        "actions_per_hour": 0,
        "actions_in_window": 0,
        "window_started_at": None,
        "heartbeat_at": None,
        "updated_at": None,
        "changed_by": None,
        "changed_at": None,
        "configured": False,
        "heartbeat_age_s": None,
    }


def _last_tick(top: list[Any]) -> float | None:
    """``MAX(created_at)`` from its result row; ``None`` for an empty table.

    An aggregate always answers one row (``[(None,)]`` on an empty table), but a
    back end that answers none must not IndexError the whole listing.
    """
    if not top or top[0] is None:
        return None
    row = tuple(top[0])
    if not row or row[0] is None:
        return None
    return float(row[0])


def _store_unavailable() -> bool:
    """True when the control-plane store cannot be read on this back end.

    The store is the bus database on SQLite and the dedicated control-plane
    file (``hive.cp.store``) on every other back end. Only an explicit
    ``HIVE_CP_STORE=bus`` on a translated back end leaves no readable store;
    that answers "no store" instead of a 500.
    """
    backend = (os.environ.get("HIVE_BACKEND") or "sqlite").strip().lower()
    return backend != "sqlite" and cp_backend() != "file"


def _decode(decision: dict[str, Any]) -> dict[str, Any]:
    for source, target in (("inputs_json", "inputs"), ("outcome_json", "outcome")):
        raw = decision.pop(source, None)
        try:
            decision[target] = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            decision[target] = None
    return decision


@router.get("/v1/cp/decisions")
async def list_cp_decisions(
    loop: str | None = None,
    job_id: str | None = None,
    limit: int = Query(default=DEFAULT_LIMIT, ge=1, le=MAX_LIMIT),
):
    """Recorded loop decisions, newest first.

    ``loop`` and ``job_id`` filter; ``limit`` is 1..500 (default 100). Answers
    ``{"v", "count", "store_present", "loops", "last_tick", "decisions"}``.
    """
    if _store_unavailable():
        return {
            "v": SCHEMA_VERSION,
            "count": 0,
            "store_present": False,
            "reason": "the control-plane store is not readable on this bus back end",
            "loops": [],
            "last_tick": None,
            "decisions": [],
        }
    where, params = [], []
    if loop is not None:
        where.append("loop = ?")
        params.append(loop)
    if job_id is not None:
        where.append("job_id = ?")
        params.append(job_id)
    clause = f" WHERE {' AND '.join(where)}" if where else ""
    async with cp_connection(read_only=True) as db:
        try:
            cursor = await db.execute(
                f"{_SELECT_DECISIONS}{clause} ORDER BY created_at DESC, id DESC LIMIT ?", (*params, limit)
            )
            rows = await _fetchall(cursor)
            cursor = await db.execute("SELECT DISTINCT loop FROM decisions ORDER BY loop")
            loops = [str(row[0]) for row in await _fetchall(cursor)]
            cursor = await db.execute("SELECT MAX(created_at) FROM decisions")
            top = await _fetchall(cursor)
            cursor = await db.execute(f"SELECT COUNT(*) FROM decisions{clause}", tuple(params))
            total = _last_tick(await _fetchall(cursor))
        except Exception:  # noqa: BLE001 - an absent table (any back end's spelling) is "no store"
            return {
                "v": SCHEMA_VERSION,
                "count": 0,
                "store_present": False,
                "loops": [],
                "last_tick": None,
                "decisions": [],
            }
    decisions = [_decode(dict(zip(_DECISION_COLUMNS, tuple(row), strict=True))) for row in rows]
    return {
        "v": SCHEMA_VERSION,
        "generated_at": time.time(),
        "count": len(decisions),
        # ``count`` is this page; ``page.total`` is every decision the filters match (retention-bounded)
        "page": feed_meta.page(len(decisions), limit=limit, total=None if total is None else int(total)),
        "store_present": True,
        "loops": loops,
        "last_tick": _last_tick(top),
        "decisions": decisions,
    }


#: a loop heartbeat older than this reads as stale (the dashboard's ``stale_after_sec``)
LOOP_STALE_AFTER_SEC = 600
ACTIVITY_WINDOW_SEC = 3600
#: decisions that are not an action: the loop looked and left the row alone
_NON_ACTIONS = ("wait", "skipped", "would_run", "withhold")
_ACTIVITY_SQL = (
    "SELECT loop, COUNT(*), "
    f"SUM(CASE WHEN action NOT IN ({', '.join(repr(a) for a in _NON_ACTIONS)}) AND action NOT IN ('failed', 'set_mode') "
    "THEN 1 ELSE 0 END), "
    "SUM(CASE WHEN action = 'failed' OR outcome_json LIKE '%\"error\"%' THEN 1 ELSE 0 END) "
    "FROM decisions WHERE created_at >= ? GROUP BY loop"
)
_CURRENT_SQL = (
    "SELECT loop, job_id, rule, action, inputs_json, created_at FROM ("
    " SELECT *, ROW_NUMBER() OVER (PARTITION BY loop ORDER BY created_at DESC, rowid DESC) AS rank"
    f" FROM decisions WHERE created_at >= ? AND action NOT IN ({', '.join(repr(a) for a in _NON_ACTIONS)})"
    " AND action NOT IN ('failed', 'set_mode')) WHERE rank = 1"
)


def loops_writable() -> bool:
    """``HIVE_CP_LOOPS_WRITABLE=0`` hides the dashboard's mode control (the PUT still needs admin tier)."""
    return (os.environ.get("HIVE_CP_LOOPS_WRITABLE") or "1").strip().lower() not in {"0", "false", "off", "no"}


def loop_phase(mode: str, heartbeat_age: float | None, decisions_1h: int, actions_1h: int) -> str:
    """One word for what a loop is doing: off · never_ran · stale · acting · deciding · idle."""
    if mode == "off":
        return "off"
    if heartbeat_age is None:
        return "never_ran"
    if heartbeat_age > LOOP_STALE_AFTER_SEC:
        return "stale"
    if actions_1h:
        return "acting"
    return "deciding" if decisions_1h else "idle"


async def _loop_activity(db, now: float) -> tuple[dict[str, tuple[int, int, int]], dict[str, dict[str, Any]]]:
    """Per loop ``(decisions_1h, actions_1h, errors_1h)`` and the newest action decision of the last hour."""
    since = now - ACTIVITY_WINDOW_SEC
    counts: dict[str, tuple[int, int, int]] = {}
    for loop, total, acted, errors in await _fetchall(await db.execute(_ACTIVITY_SQL, (since,))):
        counts[str(loop)] = (int(total or 0), int(acted or 0), int(errors or 0))
    current: dict[str, dict[str, Any]] = {}
    for loop, job, rule, action, raw_inputs, created in await _fetchall(await db.execute(_CURRENT_SQL, (since,))):
        inputs = _json_object(raw_inputs)
        current[str(loop)] = {
            "job": job,
            "repo": inputs.get("repo"),
            "branch": inputs.get("head_branch"),
            "step": f"{action}: {rule}",
            "at": created,
        }
    return counts, current


async def _apply_lanes(db) -> list[str] | None:
    """Names of the merge lanes with ``apply`` on; ``None`` without a lane table."""
    from hive.cp.lifecycle_view import read_lanes

    try:
        lanes = await read_lanes(db)
    except Exception:  # noqa: BLE001 - no lane table: unknown
        return None
    return sorted(name for name, lane in lanes.items() if getattr(lane, "apply", False))


@router.get("/v1/cp/loops")
async def list_cp_loops():
    """Every known loop with its mode, hourly budget, heartbeat, activity in the last hour and the last tick.

    A loop with no ``loop_control`` row is listed with ``mode: off`` and no
    heartbeat: that is the runtime default the runner applies. Each loop also
    carries what the dashboard's Control loops panel reads (DSH-03, Astra
    finding d): ``stale_after_sec``, ``phase`` (:func:`loop_phase`), ``current``
    (the newest action decision of the hour), ``since`` (when its mode was set),
    ``actions_1h`` / ``errors_1h`` / ``decisions_1h``, ``host`` and ``why``. The
    top-level ``writable`` says whether the dashboard may show the mode control.
    """
    return await _build_loops(time.time())


def _with_defaults(loop: dict[str, Any]) -> dict[str, Any]:
    loop.setdefault("stale_after_sec", LOOP_STALE_AFTER_SEC)
    loop.setdefault("phase", "off" if loop.get("mode") == "off" else "never_ran")
    for key in ("current", "since"):
        loop.setdefault(key, None)
    for key in ("actions_1h", "errors_1h", "decisions_1h"):
        loop.setdefault(key, None)
    loop.setdefault("host", os.environ.get("HIVE_CP_RUNNER_HOST") or "")
    loop.setdefault("why", "")
    return loop


async def _build_loops(now: float) -> dict[str, Any]:
    empty = {loop: _unconfigured(loop) for loop in KNOWN_LOOPS}
    if _store_unavailable():
        return {
            "v": SCHEMA_VERSION,
            "generated_at": now,
            "store_present": False,
            "writable": False,
            "reason": "the control-plane store is not readable on this bus back end",
            "known_loops": list(KNOWN_LOOPS),
            "modes": sorted(MODES),
            "last_tick": None,
            "loops": [_with_defaults(dict(v)) for v in empty.values()],
        }
    async with cp_connection(read_only=True) as db:
        try:
            cursor = await db.execute(_SELECT_LOOPS)
            rows = await _fetchall(cursor)
            cursor = await db.execute("SELECT MAX(created_at) FROM decisions")
            top = await _fetchall(cursor)
        except Exception:  # noqa: BLE001 - absent table: every loop is unconfigured (off)
            return {
                "v": SCHEMA_VERSION,
                "generated_at": now,
                "store_present": False,
                "writable": False,
                "known_loops": list(KNOWN_LOOPS),
                "modes": sorted(MODES),
                "last_tick": None,
                "loops": [_with_defaults(dict(v)) for v in empty.values()],
            }
        try:
            activity, current = await _loop_activity(db, now)
        except Exception:  # noqa: BLE001 - a back end without window functions: activity unknown, never a 500
            activity, current = None, {}
        apply_lanes = await _apply_lanes(db)
    stored = {str(row[0]): row for row in rows}
    loops = []
    for loop in KNOWN_LOOPS:
        row = stored.get(loop)
        if row is None:
            entry = dict(empty[loop])
        else:
            heartbeat = row[5]
            entry = {
                "loop": loop,
                "mode": row[1],
                "actions_per_hour": row[2],
                "actions_in_window": row[3],
                "window_started_at": row[4],
                "heartbeat_at": heartbeat,
                "updated_at": row[6],
                "changed_by": row[7],
                "changed_at": row[8],
                "configured": True,
                "heartbeat_age_s": None if heartbeat is None else max(now - float(heartbeat), 0.0),
            }
        decided, acted, errors = (activity or {}).get(loop, (0, 0, 0))
        if activity is not None:
            entry.update(decisions_1h=decided, actions_1h=acted, errors_1h=errors)
        entry["since"] = entry.get("changed_at")
        entry["current"] = current.get(loop)
        entry["phase"] = loop_phase(str(entry["mode"]), entry["heartbeat_age_s"], decided, acted)
        if loop == "merge_train":
            entry["apply_lanes"] = apply_lanes
            if entry["mode"] == "live" and apply_lanes == []:
                entry["why"] = "live, but no merge lane has apply on: nothing merges"
        loops.append(_with_defaults(entry))
    return {
        "v": SCHEMA_VERSION,
        "generated_at": now,
        "store_present": True,
        "writable": loops_writable(),
        "write_requires": "admin bearer token HIVE_BUS_ADMIN_TOKEN and an orchestrator actor (PUT /v1/cp/loops/{loop})",
        "activity_window_s": ACTIVITY_WINDOW_SEC,
        "known_loops": list(KNOWN_LOOPS),
        "modes": sorted(MODES),
        "last_tick": _last_tick(top),
        "loops": loops,
    }


_QUESTION_SQL = (
    "SELECT id, job_id, loop, rule, inputs_json, outcome_json, created_at FROM ("
    " SELECT *, ROW_NUMBER() OVER (PARTITION BY loop, job_id ORDER BY created_at DESC, rowid DESC) AS rank"
    " FROM decisions) WHERE rank = 1 AND action = 'ask_human'"
)


def _json_object(raw: Any) -> dict[str, Any]:
    try:
        value = json.loads(raw or "{}")
    except (ValueError, TypeError):
        return {}
    return value if isinstance(value, dict) else {}


@router.get("/v1/cp/questions")
async def list_cp_questions(limit: int = Query(default=DEFAULT_LIMIT, ge=1, le=MAX_LIMIT)):
    """Unresolved questions from each loop's latest decision for a job.

    Reading this endpoint never grants approval or changes a job. A subsequent
    decision from the same loop supersedes its question; other loops cannot
    silently resolve it. Questions remain subject to decision-log retention.

    Each question names its job twice (``job_id`` and the dashboard's ``job``)
    and its work item (``repo``, ``head_branch``, ``work_item`` = ``[repo,
    branch root]``) from the decision's inputs, so a card can attach it even when
    the asking loop decided on a review or verify child rather than the row the
    Triage Queue lists (DSH-01). ``page`` says how many open questions exist.
    """
    if _store_unavailable():
        return {"v": SCHEMA_VERSION, "store_present": False, "questions": [], "count": 0}
    async with cp_connection(read_only=True) as db:
        try:
            cursor = await db.execute(f"{_QUESTION_SQL} ORDER BY created_at LIMIT ?", (limit,))
            rows = await _fetchall(cursor)
            cursor = await db.execute(f"SELECT COUNT(*) FROM ({_QUESTION_SQL})")
            total = _last_tick(await _fetchall(cursor))
        except Exception:  # absent control-plane store before the first tick
            return {"v": SCHEMA_VERSION, "store_present": False, "questions": [], "count": 0}
    questions = []
    for identifier, job, loop, rule, raw_inputs, raw, created in rows:
        outcome = _json_object(raw)
        inputs = _json_object(raw_inputs)
        question = outcome.get("question") or outcome.get("human") or f"Resolve {rule} for {job or loop}?"
        repo = str(inputs.get("repo") or "")
        head = str(inputs.get("head_branch") or "")
        root = branch_root(head)
        item = {
            "id": identifier,
            "job_id": job,
            "job": job,
            "owner": loop,
            "rule": rule,
            "question": question,
            "created_at": created,
            "asked_at": created,
            "repo": repo or None,
            "head_branch": head or None,
            "work_item": [repo, root] if repo and root else None,
            "evidence": outcome.get("evidence", {}),
        }
        # an escalation by the decision logic (hive/cp/decision_logic.py) names the person, the deadline and
        # the default action taken at the deadline; anything else is a question the logic has not reached yet
        escalation = outcome.get("escalation") if isinstance(outcome.get("escalation"), dict) else None
        item["escalated"] = bool(escalation)
        if escalation:
            item.update(
                {
                    "human": escalation.get("human"),
                    "to": escalation.get("human"),
                    "deadline_at": escalation.get("deadline_at"),
                    "default_action": escalation.get("default_action"),
                }
            )
        questions.append(item)
    return {
        "v": SCHEMA_VERSION,
        "generated_at": time.time(),
        "store_present": True,
        "questions": questions,
        "count": len(questions),
        "page": feed_meta.page(len(questions), limit=limit, total=None if total is None else int(total)),
    }
