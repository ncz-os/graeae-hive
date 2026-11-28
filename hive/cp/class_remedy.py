"""Class-level remedies for stuck lifecycle classes.

A class is (state, triage_class, repo). It is stuck when at least
``MIN_ROWS`` rows of it have sat past the state's timeout. The sweep picks
the first remedy from a data catalogue (``REMEDIES`` + ``LADDERS``), records
it in ``class_remedy`` with ``rows_before``, and one window later measures
``rows_after``: drained, or not, in which case the next remedy is tried and,
when the ladder is exhausted, the class is escalated with one question.

Behind ``HIVE_CLASS_REMEDY_MODE`` (off | dry_run | live), default off. In
dry_run the sweep records the remedy and writes a decision but changes no
row; in live it additionally returns the per-row actions for the loop runner
to execute. This module never writes a lifecycle row in either mode.

Transient classes retry with growing backoff (``HIVE_CP_REMEDY_BACKOFF_S``:
5 min, 15 min, 1 h, then every 4 h). ``HIVE_CP_TRANSIENT_RETRY_MAX`` bounds
an episode to twelve retries by default, then records an operator question.
``HIVE_CP_TRANSIENT_RETRY=off`` restores the old ladders.

:func:`sweep` takes a sync ``sqlite3`` connection and reads the rows itself;
:func:`sweep_async` takes the runner's aiosqlite-style connection and the rows
the tick already built (``hive.cp.runner.lifecycle_rows``). Both run the same
:func:`_sweep_core`.

Safe to run live (retirement row 18, 2026-11-11). The doctor's cluster scan
(``scan_for_failure_clusters`` + ``submit_auto_triage``) is retired, so this
sweep is the only class-level remedy left. Before it may run live:

* lane B is never part of a class: a row of the owner's lane
  (:func:`hive.cp.disposition._lane_b_row`, the runtime
  ``HIVE_CP_LIVE_EXCLUDE_REPOS`` list, the backfill's ``lane_b_excluded``
  fact) is dropped at detection, so it is never counted, remedied or asked;
* a remedy that issues live row actions
  (:data:`LIVE_ROW_ACTIONS`, the re-offers ``hive.cp.remedy_tick`` hands to
  the disposition executor) is applied at most
  ``HIVE_CP_CLASS_REMEDY_PER_CLASS_HOUR`` times (default 1) per class per
  rolling hour, for at most ``HIVE_CP_CLASS_REMEDY_ROWS_PER_REMEDY`` rows
  (default 5, oldest job ids first); a throttled class waits and its ladder
  does not advance;
* at most ``HIVE_CP_CLASS_REMEDY_CLASSES_PER_TICK`` classes (default 5,
  the largest first) are remedied per tick;
* an escalated class is held only while it is still stuck: once it drains
  the hold is released (outcome ``escalate_cleared``) and a later re-stick
  starts a new episode instead of staying silent for ever;
* every applied remedy says whether it executes (``executes_live``): only
  the re-offers do; every other rung is a record for the loop that owns it.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from hive.cp import bus_client, disposition

MODE_ENV = "HIVE_CLASS_REMEDY_MODE"
MODES = ("off", "dry_run", "live")
MIN_ROWS = 3
LOOP_NAME = "class_remedy"

#: Owner timeouts per lifecycle state in minutes (ARCHITECTURE.md, state
#: machine table). ``tests/cp`` asserts this equals the engine's OWNERSHIP.
STATE_TIMEOUT_MIN: dict[str, float] = {
    "queued": 30,
    "placing": 15,
    "authoring": 120,
    "verifying": 90,
    "checking": 90,
    "awaiting_review": 180,
    # INBOX 41 (the triage states): mirrors disposition.OWNERSHIP exactly
    "stale_approval": 120,
    "blocked_infra": 180,
    "stale_base": 24 * 60,
    "empty_delivery_wip": 120,
    "lane_b_hold": 24 * 60,
    "in_review": 180,
    "review_changes_requested": 120,
    "merge_ready": 60,
    "merging": 90,
    "merged": 240,
    "deploying": 30,
    "deployed": 0,
    "needs_human": 24 * 60,
    "closed": 0,
}

DDL = """
CREATE TABLE IF NOT EXISTS class_remedy (
  id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  triage_class TEXT NOT NULL,
  repo TEXT,
  remedy TEXT NOT NULL,
  tier TEXT,
  mode TEXT,
  attempt INTEGER,
  rows_before INTEGER,
  rows_after INTEGER,
  job_ids_json TEXT,
  question TEXT,
  reason TEXT,
  applied_at REAL,
  measured_at REAL,
  drained INTEGER,
  outcome TEXT
);
CREATE INDEX IF NOT EXISTS idx_class_remedy_class ON class_remedy(state, triage_class, repo, applied_at);
CREATE INDEX IF NOT EXISTS idx_class_remedy_pending ON class_remedy(measured_at, applied_at);
"""

# ---- the catalogue: data, not branches -------------------------------------------

#: remedy name -> tier, the per-row disposition action it issues, description.
REMEDIES: dict[str, dict[str, str]] = {
    "retarget_all": {
        "tier": "automatic",
        "row_action": "retarget_to_configured_branch",
        "description": "rebase every row of the class onto its configured target; verdict kept when the tree diff is identical",
    },
    "rebase_all_by_cherry_pick": {
        "tier": "automatic",
        "row_action": "rebase_onto_target",
        "description": "cherry-pick the existing commits onto the moved target instead of an author redo",
    },
    "reoffer_elsewhere": {
        "tier": "automatic",
        "row_action": "place_on_other_host",
        "description": "re-offer every row to a different capable host, excluding the hosts already tried",
    },
    "switch_route_family": {
        "tier": "automatic",
        "row_action": "rerun_with_other_model_family",
        "description": "rerun or re-review on a different, non-author model family",
    },
    "close_with_evidence": {
        "tier": "automatic",
        "row_action": "close_with_evidence",
        "description": "close every row with the attempts, families and hosts as evidence; nothing lost",
    },
    "ask_one_question": {
        "tier": "needs_approval",
        "row_action": "ask_human",
        "description": "one question for the whole class, not one per row",
    },
}

#: triage class -> ordered remedies. The last rung is always a human or a close.
LADDERS: dict[str, tuple[str, ...]] = {
    "target_mismatch": ("retarget_all", "ask_one_question"),
    "stale_base": ("rebase_all_by_cherry_pick", "ask_one_question"),
    "repo_not_configured": ("ask_one_question",),
    "host_pin_unsatisfiable": ("reoffer_elsewhere", "ask_one_question"),
    "empty_delivery": ("switch_route_family", "reoffer_elsewhere", "close_with_evidence"),
    "fix_exhausted": ("switch_route_family", "ask_one_question"),
    "reviewer_unavailable": ("switch_route_family", "ask_one_question"),
    "weak_approval_no_quorum": ("switch_route_family", "ask_one_question"),
    "awaiting_review": ("switch_route_family", "ask_one_question"),
    "review_head_mismatch": ("switch_route_family", "ask_one_question"),
    "loop_timeout": ("reoffer_elsewhere", "ask_one_question"),
    "loop_crash": ("reoffer_elsewhere", "ask_one_question"),
    "clone_failed": ("reoffer_elsewhere", "ask_one_question"),
    "stale": ("close_with_evidence",),
    "completion_evidence_missing": ("close_with_evidence",),
}

#: state -> ladder when the triage class says nothing (actionable / unknown).
STATE_LADDERS: dict[str, tuple[str, ...]] = {
    "queued": ("reoffer_elsewhere", "ask_one_question"),
    "placing": ("reoffer_elsewhere", "ask_one_question"),
    "authoring": ("reoffer_elsewhere", "switch_route_family", "ask_one_question"),
    "review_changes_requested": ("switch_route_family", "ask_one_question"),
}
DEFAULT_LADDER: tuple[str, ...] = ("ask_one_question",)
UNINFORMATIVE_TRIAGE = ("actionable", "unknown", None, "")

# ---- transient classes (HCP-04) ---------------------------------------------------

#: Kill switch: 0/off/false/no puts the transient classes back on their LADDERS entry.
TRANSIENT_ENV = "HIVE_CP_TRANSIENT_RETRY"
#: Comma-separated retry delays in seconds, by attempt; the last one repeats.
BACKOFF_ENV = "HIVE_CP_REMEDY_BACKOFF_S"
DEFAULT_BACKOFF_S: tuple[float, ...] = (300.0, 900.0, 3600.0, 14400.0)

#: The failure classes that clear on their own: the reviewer could not answer (the doctor's S1 kinds) or a
#: provider rate-limited the call. They retry within the budget before an operator question.
TRANSIENT_CLASSES = frozenset(
    {
        "reviewer_unavailable",
        "review_busy",
        "review_http_503",
        "review_empty",
        "review_prose_only",
        "review_truncated",
        "rate_limited",
        "review_rate_limited",
    }
)
TRANSIENT_REMEDY = "retry_with_backoff"
#: Separate from the ordinary ladders; the sweep bounds its retries before escalation.
TRANSIENT_SPEC: dict[str, str] = {
    "tier": "automatic",
    "row_action": "retry_after_backoff",
    "description": "transient failure (reviewer could not answer, or rate limited): retry after a growing delay; "
    "operator handoff when the retry budget is exhausted",
}
#: Row facts that may name the failure kind when the triage class itself is uninformative.
FAILURE_FACT_KEYS = ("failure_class", "failure_kind", "failure_reason", "final_verdict")

# ---- live bounds (retirement row 18, 2026-11-11) -----------------------------------

#: The row actions ``hive.cp.remedy_tick`` turns into live disposition entries (re-offers only).
LIVE_ROW_ACTIONS = frozenset({"rerun_on_other_host", "place_on_other_host"})
PER_CLASS_HOUR_ENV = "HIVE_CP_CLASS_REMEDY_PER_CLASS_HOUR"
ROWS_PER_REMEDY_ENV = "HIVE_CP_CLASS_REMEDY_ROWS_PER_REMEDY"
CLASSES_PER_TICK_ENV = "HIVE_CP_CLASS_REMEDY_CLASSES_PER_TICK"
DEFAULT_PER_CLASS_HOUR = 1
DEFAULT_ROWS_PER_REMEDY = 5
DEFAULT_CLASSES_PER_TICK = 5
HOUR_S = 3600.0
#: outcomes that close an episode: the next remedy starts the ladder again
EPISODE_ENDS = ("drained", "escalate", "escalate_cleared")


def _bound(environ: Mapping[str, str] | None, name: str, default: int) -> int:
    raw = (os.environ if environ is None else environ).get(name)
    try:
        return max(0, int(str(raw).strip())) if raw not in (None, "") else default
    except ValueError:
        return default


def bounds(environ: Mapping[str, str] | None = None) -> dict[str, int]:
    """The live bounds: per class per hour, rows per remedy, classes per tick (garbage keeps the default)."""
    return {
        "per_class_hour": _bound(environ, PER_CLASS_HOUR_ENV, DEFAULT_PER_CLASS_HOUR),
        "rows_per_remedy": _bound(environ, ROWS_PER_REMEDY_ENV, DEFAULT_ROWS_PER_REMEDY),
        "classes_per_tick": _bound(environ, CLASSES_PER_TICK_ENV, DEFAULT_CLASSES_PER_TICK),
    }


def is_lane_b(row: Mapping[str, Any]) -> bool:
    """The owner's lane: never part of a class.

    The disposition rule (the backfill's ``lane_b_excluded`` fact, the runtime
    ``HIVE_CP_LIVE_EXCLUDE_REPOS`` list over the whole row, the repo name in any
    written form), plus the runtime list over the repo alone.
    """
    return disposition._lane_b_row(row) or bool(bus_client.exclusion_reason({"repo": row.get("repo")}))


def _off(value: Any) -> bool:
    return str(value or "").strip().lower() in ("0", "off", "false", "no")


def transient_retry_max(environ=None) -> int:
    """Positive retry budget; malformed/zero values retain the bounded default."""
    env = os.environ if environ is None else environ
    try:
        value = int(env.get("HIVE_CP_TRANSIENT_RETRY_MAX", "12"))
        return value if value > 0 else 12
    except (TypeError, ValueError):
        return 12


def transient_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """On unless ``HIVE_CP_TRANSIENT_RETRY`` is 0/off/false/no."""
    return not _off((os.environ if environ is None else environ).get(TRANSIENT_ENV, "on"))


def backoff_schedule(environ: Mapping[str, str] | None = None) -> tuple[float, ...]:
    """The retry delays; an unreadable or empty value keeps the default."""
    raw = str((os.environ if environ is None else environ).get(BACKOFF_ENV) or "").strip()
    if not raw:
        return DEFAULT_BACKOFF_S
    try:
        values = tuple(float(part) for part in raw.split(",") if part.strip())
    except ValueError:
        return DEFAULT_BACKOFF_S
    return values if values and all(v > 0 for v in values) else DEFAULT_BACKOFF_S


def backoff_delay(attempt: int, schedule: tuple[float, ...] | None = None) -> float:
    """Seconds to wait after the ``attempt``-th retry (1-based) before the next one; the last delay repeats."""
    delays = schedule or DEFAULT_BACKOFF_S
    index = min(max(int(attempt or 1), 1), len(delays)) - 1
    return float(delays[index])


def failure_class(row: Mapping[str, Any]) -> str:
    """The class a row is grouped by: its triage class, or the failure kind its facts name when that is uninformative."""
    triage = row.get("triage_class")
    if triage in UNINFORMATIVE_TRIAGE:
        for key in FAILURE_FACT_KEYS:
            value = str(row.get(key) or "").strip().lower()
            if value in TRANSIENT_CLASSES:
                return value
    return _norm_triage(triage)


def is_transient(name: Any, environ: Mapping[str, str] | None = None) -> bool:
    """Whether a failure class is transient (and the kill switch is on)."""
    return str(name or "") in TRANSIENT_CLASSES and transient_enabled(environ)


#: state -> the action the per-row remedy maps to when it differs from the
#: remedy's default (re-offering an authoring row is a rerun, not a placement).
ROW_ACTION_BY_STATE: dict[tuple[str, str], str] = {
    ("reoffer_elsewhere", "authoring"): "rerun_on_other_host",
    ("reoffer_elsewhere", "review_changes_requested"): "rerun_on_other_host",
    ("switch_route_family", "awaiting_review"): "submit_review",
}


def ladder_for(state: str, triage_class: str | None, catalogue: Mapping[str, Any] | None = None) -> tuple[str, ...]:
    """The ordered remedies for a class; ``catalogue`` may override any table."""
    cat = catalogue or {}
    ladders = cat.get("ladders", LADDERS)
    state_ladders = cat.get("state_ladders", STATE_LADDERS)
    default = tuple(cat.get("default", DEFAULT_LADDER))
    if triage_class not in UNINFORMATIVE_TRIAGE and triage_class in ladders:
        return tuple(ladders[triage_class])
    if triage_class in UNINFORMATIVE_TRIAGE and state in state_ladders:
        return tuple(state_ladders[state])
    return default


def remedy_spec(name: str, catalogue: Mapping[str, Any] | None = None) -> dict[str, str]:
    remedies = (catalogue or {}).get("remedies", REMEDIES)
    return dict(remedies[name])


def mode_from_env(environ: Mapping[str, str] | None = None) -> str:
    raw = (os.environ if environ is None else environ).get(MODE_ENV, "off").strip().lower()
    return raw if raw in MODES else "off"


def create_schema(connection: sqlite3.Connection) -> None:
    connection.executescript(DDL)


# ---- detection -------------------------------------------------------------------


@dataclass(frozen=True)
class StuckClass:
    state: str
    triage_class: str
    repo: str | None
    job_ids: tuple[str, ...]

    @property
    def key(self) -> tuple[str, str, str | None]:
        return (self.state, self.triage_class, self.repo)

    @property
    def label(self) -> str:
        return f"{self.state}/{self.triage_class}/{self.repo or '-'}"


def _norm_triage(value: Any) -> str:
    return str(value) if value not in (None, "") else "unknown"


def detect_stuck_classes(
    rows: Iterable[Mapping[str, Any]],
    now: float,
    *,
    min_rows: int = MIN_ROWS,
    timeouts: Mapping[str, float] | None = None,
) -> list[StuckClass]:
    """Group rows past their state timeout by (state, triage_class, repo); keep groups of >= min_rows."""
    timeouts = timeouts or STATE_TIMEOUT_MIN
    groups: dict[tuple[str, str, str | None], list[str]] = {}
    for row in rows:
        if is_lane_b(row):
            continue  # the owner's lane: never counted, remedied or asked (row 18)
        state = row.get("state")
        if state == "awaiting_review" and failure_class(row) in {"awaiting_review", "unknown"}:
            # operator 2026-11-08: plain awaiting review is never an age-stuck class; a FAILED review
            # (reviewer_unavailable, review_truncated, ...) still climbs its own ladder.
            continue
        if state not in timeouts or float(timeouts[state]) <= 0:
            continue  # a zero timeout marks a terminal state: never stuck
        entered = row.get("entered_at")
        if entered is None:
            continue
        age_min = (float(now) - float(entered)) / 60.0
        if age_min <= float(timeouts[state]):
            continue
        key = (str(state), failure_class(row), row.get("repo"))
        groups.setdefault(key, []).append(str(row["job_id"]))
    out = [
        StuckClass(state, triage, repo, tuple(sorted(job_ids)))
        for (state, triage, repo), job_ids in groups.items()
        if len(job_ids) >= min_rows
    ]
    return sorted(out, key=lambda s: (s.state, s.triage_class, s.repo or ""))


# ---- picking ---------------------------------------------------------------------


def _episode(history: list[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Rows since the last drained/escalate outcome (the current attempt run)."""
    start = 0
    for i, row in enumerate(history):
        if row.get("outcome") in EPISODE_ENDS:
            start = i + 1
    return list(history[start:])


def pick_remedy(ladder: tuple[str, ...], history: list[Mapping[str, Any]]) -> str | None:
    """First untried remedy of the current episode; what drained last goes first; None when exhausted."""
    tried = {row.get("remedy") for row in _episode(history)}
    order = list(ladder)
    for row in reversed(history):
        if row.get("outcome") == "drained" and row.get("remedy") in order:
            order.remove(row["remedy"])
            order.insert(0, row["remedy"])
            break
    for name in order:
        if name not in tried:
            return name
    return None


# ---- sweep -----------------------------------------------------------------------


def _lifecycle_rows(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    cur = conn.execute(
        "SELECT l.job_id AS job_id, l.state AS state, l.triage_class AS triage_class, l.entered_at AS entered_at, "
        "j.repo AS repo FROM lifecycle l LEFT JOIN jobs j ON j.id = l.job_id"
    )
    names = [c[0] for c in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


class _SyncDb:
    """A ``sqlite3`` connection behind the async interface :func:`_sweep_core` uses (it never suspends)."""

    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    async def query(self, sql: str, params: Iterable[Any] = ()) -> list[dict[str, Any]]:
        cur = self.conn.execute(sql, tuple(params))
        names = [c[0] for c in cur.description]
        return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]

    async def execute(self, sql: str, params: Iterable[Any] = ()) -> None:
        self.conn.execute(sql, tuple(params))

    async def script(self, ddl: str) -> None:
        self.conn.executescript(ddl)


class _AsyncDb:
    """An aiosqlite-style connection (``await conn.execute``) behind the same interface."""

    def __init__(self, conn: Any):
        self.conn = conn

    async def query(self, sql: str, params: Iterable[Any] = ()) -> list[dict[str, Any]]:
        cur = await self.conn.execute(sql, tuple(params))
        names = [c[0] for c in cur.description]
        fetched = cur.fetchall()
        if hasattr(fetched, "__await__"):
            fetched = await fetched
        return [dict(zip(names, tuple(row), strict=True)) for row in fetched]

    async def execute(self, sql: str, params: Iterable[Any] = ()) -> None:
        await self.conn.execute(sql, tuple(params))

    async def script(self, ddl: str) -> None:
        for statement in (part.strip() for part in ddl.split(";")):
            if statement:
                await self.conn.execute(statement)


def _run_sync(coro: Any) -> Any:
    """Drive a coroutine that never suspends (every await is a :class:`_SyncDb` call) to its result."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return stop.value
    coro.close()
    raise RuntimeError("the sync class remedy sweep suspended; it must only await _SyncDb calls")


async def _history_async(db: Any, key: tuple[str, str, str | None]) -> list[dict[str, Any]]:
    return await db.query(
        "SELECT * FROM class_remedy WHERE state = ? AND triage_class = ? AND repo IS ? ORDER BY applied_at, attempt",
        key,
    )


def _count_stuck(rows, key, now, min_rows) -> int:
    for stuck in detect_stuck_classes(rows, now, min_rows=1):
        if stuck.key == key:
            return len(stuck.job_ids)
    return 0


def _question(stuck: StuckClass, tried: list[str]) -> str:
    tried_text = ", ".join(tried) if tried else "none"
    return (
        f"class {stuck.label}: {len(stuck.job_ids)} rows past the {stuck.state} timeout; "
        f"remedies tried: {tried_text}. Retarget, re-plan, or close the class?"
    )


async def _record_async(
    db,
    stuck,
    remedy,
    tier,
    mode,
    attempt,
    now,
    *,
    question=None,
    reason=None,
    outcome="pending",
    measured_at=None,
    drained=None,
    rows_after=None,
    extra_outcome: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    row_id = str(uuid.uuid4())
    await db.execute(
        "INSERT INTO class_remedy (id, state, triage_class, repo, remedy, tier, mode, attempt, rows_before, rows_after, "
        "job_ids_json, question, reason, applied_at, measured_at, drained, outcome) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            row_id,
            stuck.state,
            stuck.triage_class,
            stuck.repo,
            remedy,
            tier,
            mode,
            attempt,
            len(stuck.job_ids),
            rows_after,
            json.dumps(list(stuck.job_ids)),
            question,
            reason,
            now,
            measured_at,
            None if drained is None else int(drained),
            outcome,
        ),
    )
    await db.execute(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
        "VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            str(uuid.uuid4()),
            LOOP_NAME,
            remedy,
            remedy,
            tier,
            mode,
            json.dumps({"class": stuck.label, "job_ids": list(stuck.job_ids), "attempt": attempt}),
            json.dumps(
                {"class_remedy_id": row_id, "outcome": outcome, "question": question, **dict(extra_outcome or {})}
            ),
            now,
        ),
    )
    return {
        "id": row_id,
        "class": stuck.label,
        "state": stuck.state,
        "triage_class": stuck.triage_class,
        "repo": stuck.repo,
        "remedy": remedy,
        "tier": tier,
        "mode": mode,
        "attempt": attempt,
        "rows_before": len(stuck.job_ids),
        "question": question,
        "reason": reason,
        "outcome": outcome,
        **dict(extra_outcome or {}),
    }


def _history(conn: sqlite3.Connection, key: tuple[str, str, str | None]) -> list[dict[str, Any]]:
    """The class's remedy rows, oldest first (sync form of :func:`_history_async`)."""
    return _run_sync(_history_async(_SyncDb(conn), key))


def _record(conn: sqlite3.Connection, stuck, remedy, tier, mode, attempt, now, **kwargs) -> dict[str, Any]:
    """Write one remedy row and its decision (sync form of :func:`_record_async`)."""
    return _run_sync(_record_async(_SyncDb(conn), stuck, remedy, tier, mode, attempt, now, **kwargs))


def _measure_window_s(pending: Mapping[str, Any], measure_after_min: float | None, schedule) -> float:
    """How long after it was applied a remedy is measured: a transient retry waits its backoff delay."""
    if measure_after_min is not None:
        return float(measure_after_min) * 60.0
    if pending.get("remedy") == TRANSIENT_REMEDY:
        return backoff_delay(int(pending.get("attempt") or 1), schedule)
    return float(STATE_TIMEOUT_MIN.get(pending["state"], 60.0)) * 60.0


async def _sweep_core(
    db: Any,
    rows: list[Mapping[str, Any]],
    *,
    now: float,
    mode: str,
    min_rows: int,
    measure_after_min: float | None,
    catalogue: Mapping[str, Any] | None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    report: dict[str, Any] = {
        "v": 1,
        "mode": mode,
        "dry_run": mode != "live",
        "now": now,
        "stuck_classes": [],
        "measured": [],
        "applied": [],
        "escalated": [],
    }
    schedule = backoff_schedule(environ)
    transient_on = transient_enabled(environ)
    limits = bounds(environ)
    report["throttled"] = []
    report["escalations_cleared"] = []
    await db.script(DDL)

    # 1. measure remedies whose window has passed
    pendings = await db.query(
        "SELECT * FROM class_remedy WHERE measured_at IS NULL AND outcome = 'pending' ORDER BY applied_at"
    )
    for pending in pendings:
        if now - float(pending["applied_at"]) < _measure_window_s(pending, measure_after_min, schedule):
            continue
        key = (pending["state"], pending["triage_class"], pending["repo"])
        rows_after = _count_stuck(rows, key, now, min_rows)
        drained = rows_after < min_rows
        outcome = "drained" if drained else "next_remedy"
        await db.execute(
            "UPDATE class_remedy SET rows_after = ?, measured_at = ?, drained = ?, outcome = ? WHERE id = ?",
            (rows_after, now, int(drained), outcome, pending["id"]),
        )
        report["measured"].append(
            {
                "id": pending["id"],
                "class": f"{key[0]}/{key[1]}/{key[2] or '-'}",
                "remedy": pending["remedy"],
                "rows_before": pending["rows_before"],
                "rows_after": rows_after,
                "drained": drained,
                "outcome": outcome,
            }
        )

    stuck_now = detect_stuck_classes(rows, now, min_rows=min_rows)
    stuck_keys = {stuck.key for stuck in stuck_now}

    # 1b. release the hold of an escalated class that is no longer stuck: a later
    #     re-stick is a new episode, never silence for ever (row 18)
    for held in await db.query("SELECT * FROM class_remedy WHERE outcome = 'escalate' ORDER BY applied_at"):
        key = (held["state"], held["triage_class"], held["repo"])
        if key in stuck_keys:
            continue
        await db.execute("UPDATE class_remedy SET outcome = 'escalate_cleared' WHERE id = ?", (held["id"],))
        report["escalations_cleared"].append({"id": held["id"], "class": f"{key[0]}/{key[1]}/{key[2] or '-'}"})

    # 2. remedy or escalate the classes that are stuck now, the largest first,
    #    at most ``classes_per_tick`` of them
    applied_classes = 0
    for stuck in sorted(stuck_now, key=lambda s: (-len(s.job_ids), s.label)):
        report["stuck_classes"].append({"class": stuck.label, "rows": len(stuck.job_ids)})
        history = await _history_async(db, stuck.key)
        if history and history[-1]["outcome"] in ("pending", "escalate"):
            continue  # a remedy is in flight, or a human already holds the class
        if applied_classes >= limits["classes_per_tick"]:
            report["throttled"].append({"class": stuck.label, "reason": "classes_per_tick"})
            continue
        episode = _episode(history)
        attempt = len(episode) + 1
        if transient_on and stuck.triage_class in TRANSIENT_CLASSES:
            if attempt > transient_retry_max(environ):
                report["escalated"].append(await _record_async(
                    db, stuck, "escalate", "needs_approval", mode, attempt, now,
                    question=_question(stuck, [h["remedy"] for h in episode]),
                    reason="transient retry budget exhausted; operator owns recovery",
                    outcome="escalate", measured_at=now, drained=False,
                    rows_after=len(stuck.job_ids)))
                applied_classes += 1
                continue
            # Retry only within the bounded episode budget.
            retried = await _record_async(
                db,
                stuck,
                TRANSIENT_REMEDY,
                TRANSIENT_SPEC["tier"],
                mode,
                attempt,
                now,
                reason=TRANSIENT_SPEC["description"],
                extra_outcome={"transient": True, "next_retry_at": now + backoff_delay(attempt, schedule)},
            )
            retried["row_action"] = TRANSIENT_SPEC["row_action"]
            retried["row_actions"] = (
                [{"job_id": j, "action": TRANSIENT_SPEC["row_action"]} for j in stuck.job_ids] if mode == "live" else []
            )
            retried["executes_live"] = False  # the reviewer loop re-routes; this is the class's record
            report["applied"].append(retried)
            applied_classes += 1
            continue
        ladder = ladder_for(stuck.state, stuck.triage_class, catalogue)
        remedy = pick_remedy(ladder, history)
        if remedy is None:
            tried = [h["remedy"] for h in episode]
            report["escalated"].append(
                await _record_async(
                    db,
                    stuck,
                    "escalate",
                    "needs_approval",
                    mode,
                    attempt,
                    now,
                    question=_question(stuck, tried),
                    reason="catalogue exhausted",
                    outcome="escalate",
                    measured_at=now,
                    drained=False,
                    rows_after=len(stuck.job_ids),
                )
            )
            continue
        spec = remedy_spec(remedy, catalogue)
        row_action = ROW_ACTION_BY_STATE.get((remedy, stuck.state), spec["row_action"])
        executes = row_action in LIVE_ROW_ACTIONS
        if executes and mode == "live":
            recent = await _live_applications_since(db, stuck.key, now - HOUR_S)
            if recent >= limits["per_class_hour"]:
                # the class waits: its ladder does not advance on a remedy that never ran
                report["throttled"].append({"class": stuck.label, "reason": "per_class_hour", "recent": recent})
                continue
        question = _question(stuck, [h["remedy"] for h in episode]) if remedy == "ask_one_question" else None
        acted = list(stuck.job_ids[: limits["rows_per_remedy"]]) if executes else list(stuck.job_ids)
        applied = await _record_async(
            db,
            stuck,
            remedy,
            spec["tier"],
            mode,
            attempt,
            now,
            question=question,
            reason=spec["description"],
            extra_outcome={"executes_live": executes, "row_action": row_action, "rows_acted": len(acted)}
            if executes
            else {"executes_live": False, "row_action": row_action},
        )
        applied["row_action"] = row_action
        applied["row_actions"] = [{"job_id": j, "action": row_action} for j in acted] if mode == "live" else []
        if executes and len(acted) < len(stuck.job_ids):
            applied["rows_capped"] = len(stuck.job_ids) - len(acted)
        report["applied"].append(applied)
        applied_classes += 1
    return report


async def _live_applications_since(db: Any, key: tuple[str, str, str | None], since: float) -> int:
    """How many LIVE remedies that issue row actions this class had since ``since`` (the per-hour bound)."""
    remedies = sorted(name for name, spec in REMEDIES.items() if spec["row_action"] in LIVE_ROW_ACTIONS)
    remedies += sorted(name for (name, _state), action in ROW_ACTION_BY_STATE.items() if action in LIVE_ROW_ACTIONS)
    names = sorted(set(remedies))
    marks = ", ".join("?" for _ in names)
    found = await db.query(
        f"SELECT COUNT(*) AS n FROM class_remedy WHERE state = ? AND triage_class = ? AND repo IS ? "
        f"AND mode = 'live' AND applied_at >= ? AND remedy IN ({marks})",
        (*key, since, *names),
    )
    return int((found[0] or {}).get("n") or 0) if found else 0


def _empty_report(mode: str, now: float) -> dict[str, Any]:
    return {
        "v": 1,
        "mode": mode,
        "dry_run": mode != "live",
        "now": now,
        "stuck_classes": [],
        "measured": [],
        "applied": [],
        "escalated": [],
    }


def sweep(
    conn: sqlite3.Connection,
    *,
    now: float | None = None,
    mode: str | None = None,
    min_rows: int = MIN_ROWS,
    measure_after_min: float | None = None,
    catalogue: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """One tick: measure pending remedies, then remedy or escalate stuck classes.

    ``mode`` None reads ``HIVE_CLASS_REMEDY_MODE`` (default off). Off returns
    without creating or writing anything.
    """
    mode = mode_from_env() if mode is None else mode
    if mode not in MODES:
        raise ValueError(f"unknown class remedy mode: {mode!r}")
    now = time.time() if now is None else float(now)
    if mode == "off":
        return _empty_report(mode, now)
    create_schema(conn)
    rows = _lifecycle_rows(conn)
    report = _run_sync(
        _sweep_core(
            _SyncDb(conn),
            rows,
            now=now,
            mode=mode,
            min_rows=min_rows,
            measure_after_min=measure_after_min,
            catalogue=catalogue,
        )
    )
    conn.commit()
    return report


async def sweep_async(
    conn: Any,
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    mode: str | None = None,
    min_rows: int = MIN_ROWS,
    measure_after_min: float | None = None,
    catalogue: Mapping[str, Any] | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """The runner's sweep: the tick's own rows, the tick's connection; the caller commits."""
    mode = mode_from_env(environ) if mode is None else mode
    if mode not in MODES:
        raise ValueError(f"unknown class remedy mode: {mode!r}")
    if mode == "off":
        return _empty_report(mode, float(now))
    return await _sweep_core(
        _AsyncDb(conn),
        [dict(row) for row in rows],
        now=float(now),
        mode=mode,
        min_rows=min_rows,
        measure_after_min=measure_after_min,
        catalogue=catalogue,
        environ=environ,
    )
