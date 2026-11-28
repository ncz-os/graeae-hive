"""Control-plane alerts and question re-notification, computed in the runner tick (HCP-07, HCP-08; 2026-11-07).

No new daemon: :func:`tick` runs at the end of every runner tick, after the
loops, on the tick's own connection.

**Alerts** (HCP-08). Five kinds, each one row in ``cp_alerts`` per
``(kind, key)`` while it holds; ``cleared_at`` is set on the first tick it no
longer holds, and a later recurrence opens a new row:

* ``silent_loop`` -- a loop whose mode is ``dry_run`` or ``live`` has not
  heartbeated for ``HIVE_CP_ALERT_SILENT_LOOP_S`` (default 900 s). The feed
  (``GET /v1/cp/alerts``) also derives this on read, so a runner that stopped
  ticking altogether is still reported;
* ``question_unanswered`` -- an open question (the latest ``ask_human`` or
  ``decision_pending`` of a loop for a job, escalations included) or a
  ``needs_human`` lifecycle row older than ``HIVE_CP_ALERT_QUESTION_S``
  (default 24 h);
* ``lane_under_floor`` -- a lane with a floor in ``HIVE_CP_LANE_FLOORS``
  (``lane=merges_per_hour,...``; unset means no floors) that has merge_ready
  rows waiting but landed fewer than ``floor x window`` merges in the last
  ``HIVE_CP_ALERT_LANE_WINDOW_S`` (default 3 h);
* ``class_out_of_remedies`` -- a stuck class whose latest class-remedy row is
  ``escalate`` (the ladder is exhausted);
* ``failure_class`` -- a closed-failure class (the
  :mod:`hive.cp.failure_classes` taxonomy over the tick's ``/v1/jobs``
  listing) that exceeds a rate threshold (``HIVE_CP_ALERT_CLASS_RATE``
  arrivals of one class within ``HIVE_CP_ALERT_CLASS_WINDOW_S``, defaults 5
  per hour) or an age threshold (``HIVE_CP_ALERT_CLASS_AGE_S``, default 24 h
  since the failure ended). The alert carries the remedy state: the
  deterministic remedy per row (``failure_classes.remedy``, the parent assumed
  unresolved) tallied over the class. A failed ``/v1/jobs`` read holds the
  open failure-class alerts instead of clearing them. The same computation
  writes the class status table (class -> count -> remedy -> outcome) to
  ``failure_class_status``, which the feed serves as ``classes``.
* ``freebuff_idle_with_review_backlog`` -- the freebuff workers are idle (its queue
  below its online workers) while ``awaiting_review`` has rows (operator
  2026-11-08 18:10Z); the reviewer loop measures it on its tick entry
  (``loops.reviewer.freebuff``) and this alert reports it.

**Re-notification** (HCP-07). An open question that names a person (a
decision-logic escalation carries ``human``, ``deadline_at`` and
``default_action``) and every ``needs_human`` row is re-notified once every
``HIVE_CP_RENOTIFY_S`` (default 24 h) while it stays open. Re-notifying is a
``renotify`` row under the ``cp_notify`` pseudo-loop (a different loop, so it
never supersedes the question) plus one notification. This module never
closes, answers or changes a question: the decision logic's own deadline and
default action are untouched. Lane B rows are never re-notified.

**Notifications.** A new alert and each re-notification go to
``HIVE_CP_ALERT_NTFY_URL`` when set (one plain-text ``POST`` per message,
5 s timeout), AFTER the tick's rows are committed, so no network call ever
holds the store's write lock. Unset, the feed is the only channel.

Kill switches: ``HIVE_CP_ALERTS`` (on | off, default on) and
``HIVE_CP_RENOTIFY`` (on | off, default on). Every clock is the tick's ``now``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import urllib.request
import uuid
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from hive.cp import bus_client
from hive.cp import failure_classes as fc

LOGGER = logging.getLogger("hive.cp.alerts")

ALERTS_ENV = "HIVE_CP_ALERTS"
RENOTIFY_ENV = "HIVE_CP_RENOTIFY"
RENOTIFY_S_ENV = "HIVE_CP_RENOTIFY_S"
SILENT_ENV = "HIVE_CP_ALERT_SILENT_LOOP_S"
QUESTION_ENV = "HIVE_CP_ALERT_QUESTION_S"
LANE_WINDOW_ENV = "HIVE_CP_ALERT_LANE_WINDOW_S"
LANE_FLOORS_ENV = "HIVE_CP_LANE_FLOORS"
NTFY_ENV = "HIVE_CP_ALERT_NTFY_URL"
CLASS_RATE_ENV = "HIVE_CP_ALERT_CLASS_RATE"
CLASS_WINDOW_ENV = "HIVE_CP_ALERT_CLASS_WINDOW_S"
CLASS_AGE_ENV = "HIVE_CP_ALERT_CLASS_AGE_S"

DEFAULT_RENOTIFY_S = 86400.0
DEFAULT_SILENT_S = 900.0
DEFAULT_QUESTION_S = 86400.0
DEFAULT_LANE_WINDOW_S = 3 * 3600.0
DEFAULT_CLASS_RATE = 5
DEFAULT_CLASS_WINDOW_S = 3600.0
DEFAULT_CLASS_AGE_S = 86400.0
NTFY_TIMEOUT_S = 5.0

NOTIFY_LOOP = "cp_notify"
ACT_RENOTIFY = "renotify"
QUESTION_ACTIONS = ("ask_human", "decision_pending")
LANE_B_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})

KINDS = (
    "silent_loop",
    "question_unanswered",
    "lane_under_floor",
    "class_out_of_remedies",
    "failure_class",
    "backlog_slo",
    "escalation_policy_invalid",
    "freebuff_idle_with_review_backlog",
)

DDL = """
CREATE TABLE IF NOT EXISTS cp_alerts (
  id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  key TEXT NOT NULL,
  severity TEXT,
  message TEXT,
  details_json TEXT,
  first_seen_at REAL NOT NULL,
  last_seen_at REAL NOT NULL,
  cleared_at REAL,
  notified_at REAL
);
CREATE INDEX IF NOT EXISTS idx_cp_alerts_open ON cp_alerts(cleared_at, kind, key);
CREATE TABLE IF NOT EXISTS failure_class_status (
  class TEXT PRIMARY KEY,
  rows_count INTEGER NOT NULL,
  remedy_json TEXT NOT NULL,
  outcome_json TEXT NOT NULL,
  oldest_age_s REAL NOT NULL,
  computed_at REAL NOT NULL
)
"""

_OFF = ("0", "off", "false", "no")


def _env(environ: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def _on(name: str, environ: Mapping[str, str] | None) -> bool:
    return str(_env(environ).get(name, "on")).strip().lower() not in _OFF


def alerts_enabled(environ: Mapping[str, str] | None = None) -> bool:
    return _on(ALERTS_ENV, environ)


def renotify_enabled(environ: Mapping[str, str] | None = None) -> bool:
    return _on(RENOTIFY_ENV, environ)


def _seconds(name: str, default: float, environ: Mapping[str, str] | None) -> float:
    raw = str(_env(environ).get(name) or "").strip()
    try:
        value = float(raw) if raw else default
    except ValueError:
        return default
    return value if value > 0 else default


def lane_floors(environ: Mapping[str, str] | None = None) -> dict[str, float]:
    """``{lane: merges per hour}`` from ``HIVE_CP_LANE_FLOORS``; an unreadable pair is skipped."""
    out: dict[str, float] = {}
    for part in str(_env(environ).get(LANE_FLOORS_ENV) or "").split(","):
        name, _, value = part.partition("=")
        try:
            floor = float(value)
        except ValueError:
            continue
        if name.strip() and floor > 0:
            out[name.strip()] = floor
    return out


async def _fetch(conn, sql: str, params: Iterable[Any] = ()) -> list[tuple]:
    cursor = await conn.execute(sql, tuple(params))
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return [tuple(row) for row in rows or []]


async def ensure_schema(conn) -> None:
    for statement in (part.strip() for part in DDL.split(";")):
        if statement:
            await conn.execute(statement)


def _loads(raw: Any) -> dict[str, Any]:
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _repo_of(row: Mapping[str, Any]) -> str:
    return str(row.get("repo") or "").strip().lower().rsplit("/", 1)[-1].removesuffix(".git")


def _lane_b(*rows: Mapping[str, Any]) -> bool:
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        if row.get("lane_b_excluded") or _repo_of(row) in LANE_B_REPOS or bus_client.exclusion_reason(row):
            return True
    return False


# ---------------------------------------------------------------------------
# What is open.
# ---------------------------------------------------------------------------


async def open_questions(conn) -> list[dict[str, Any]]:
    """The latest decision per ``(loop, job)`` when it is a question, with its escalation fields."""
    rows = await _fetch(
        conn,
        "SELECT id, job_id, loop, rule, action, inputs_json, outcome_json, created_at FROM ("
        " SELECT *, ROW_NUMBER() OVER (PARTITION BY loop, job_id ORDER BY created_at DESC, rowid DESC) AS rank"
        " FROM decisions WHERE loop NOT IN ('decision_logic', ?)) WHERE rank = 1 AND action IN (?, ?)"
        " ORDER BY created_at",
        (NOTIFY_LOOP, *QUESTION_ACTIONS),
    )
    out = []
    for ident, job, loop, rule, action, inputs, outcome, created in rows:
        facts = _loads(outcome)
        escalation = facts.get("escalation") if isinstance(facts.get("escalation"), Mapping) else {}
        question = escalation.get("question") or facts.get("question") or facts.get("human") or ""
        out.append(
            {
                "id": str(ident),
                "job_id": job,
                "loop": str(loop),
                "rule": str(rule or ""),
                "action": str(action or ""),
                "question": str(question) if " " in str(question) else f"Resolve {rule} for {job or loop}?",
                "human": escalation.get("human") or facts.get("to") or "",
                "deadline_at": escalation.get("deadline_at"),
                "default_action": escalation.get("default_action"),
                "escalated": bool(escalation),
                "created_at": float(created or 0.0),
                "inputs": _loads(inputs),
            }
        )
    return out


async def first_asked(conn, keys: Iterable[tuple[str, Any]]) -> dict[tuple[str, Any], float]:
    """When each ``(loop, job)`` question run started: the earliest question row after the last non-question."""
    out: dict[tuple[str, Any], float] = {}
    for loop, job in keys:
        rows = await _fetch(
            conn,
            "SELECT action, created_at FROM decisions WHERE loop = ? AND job_id IS ? ORDER BY created_at DESC, "
            "rowid DESC LIMIT 200",
            (loop, job),
        )
        start = None
        for action, created in rows:
            if str(action) not in QUESTION_ACTIONS:
                break
            start = float(created or 0.0)
        if start is not None:
            out[(loop, job)] = start
    return out


async def last_notified(conn) -> dict[tuple[str, Any], tuple[float, int]]:
    """``{(loop, job): (last renotify time, count)}`` from the ``cp_notify`` rows."""
    rows = await _fetch(
        conn,
        "SELECT job_id, inputs_json, created_at FROM decisions WHERE loop = ? AND action = ? ORDER BY created_at",
        (NOTIFY_LOOP, ACT_RENOTIFY),
    )
    out: dict[tuple[str, Any], tuple[float, int]] = {}
    for job, inputs, created in rows:
        loop = str(_loads(inputs).get("question_loop") or "")
        previous = out.get((loop, job), (0.0, 0))
        out[(loop, job)] = (float(created or 0.0), previous[1] + 1)
    return out


# ---------------------------------------------------------------------------
# HCP-07: re-notify.
# ---------------------------------------------------------------------------


def _needs_human_questions(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for row in rows:
        if str(row.get("state") or "") != "needs_human":
            continue
        out.append(
            {
                "id": "",
                "job_id": row.get("job_id"),
                "loop": "lifecycle",
                "rule": "needs_human",
                "action": "needs_human",
                "question": f"{row.get('job_id')}: {row.get('triage_class') or 'needs a person'} ({row.get('repo') or '-'})",
                "human": row.get("owner") or "",
                "deadline_at": None,
                "default_action": None,
                "escalated": False,
                "created_at": float(row.get("entered_at") or 0.0),
                "inputs": {"repo": row.get("repo")},
                "row": row,
            }
        )
    return out


async def renotify(
    conn,
    questions: list[dict[str, Any]],
    rows_by_job: Mapping[str, Mapping[str, Any]],
    *,
    now: float,
    every_s: float,
) -> list[dict[str, Any]]:
    """Record one ``renotify`` row per question due; return the messages to send."""
    from hive.cp.loops import _insert_decision

    sent = await last_notified(conn)
    due: list[dict[str, Any]] = []
    for q in questions:
        if not (q["escalated"] or q["loop"] == "lifecycle"):
            continue  # only a question that names (or waits on) a person is re-notified
        row = q.get("row") or rows_by_job.get(str(q.get("job_id") or "")) or {}
        if _lane_b(row, q.get("inputs") or {}):
            continue
        key = (q["loop"], q["job_id"])
        last, count = sent.get(key, (0.0, 0))
        since = last or float(q["created_at"] or now)
        if now - since < every_s:
            continue
        await _insert_decision(
            conn,
            job_id=q["job_id"],
            loop=NOTIFY_LOOP,
            rule="renotify",
            action=ACT_RENOTIFY,
            tier="automatic",
            mode="live",
            inputs={"question_loop": q["loop"], "question_id": q["id"] or None, "question_rule": q["rule"]},
            outcome={
                "human": q["human"] or None,
                "question": q["question"][:300],
                "deadline_at": q["deadline_at"],
                "default_action": q["default_action"],
                "count": count + 1,
                "open_since": q["created_at"],
                "never_auto_close": True,
            },
            timestamp=now,
        )
        hours = (now - float(q["created_at"] or now)) / 3600.0
        to = f"{q['human']}: " if q["human"] else ""
        due.append(
            {
                "kind": "renotify",
                "title": f"Hive question open {hours:.0f} h",
                "message": f"{to}{q['question'][:300]} (reminder {count + 1}; job {q['job_id'] or '-'})",
            }
        )
    return due


# ---------------------------------------------------------------------------
# HCP-08: alerts.
# ---------------------------------------------------------------------------


async def silent_loops(conn, *, now: float, silent_s: float) -> list[dict[str, Any]]:
    rows = await _fetch(conn, "SELECT loop, mode, heartbeat_at FROM loop_control WHERE mode IN ('dry_run', 'live')")
    out = []
    for loop, mode, heartbeat in rows:
        age = now - float(heartbeat or 0.0)
        if age > silent_s:
            out.append(
                {
                    "kind": "silent_loop",
                    "key": str(loop),
                    "severity": "high" if mode == "live" else "medium",
                    "message": f"loop {loop} ({mode}) has not ticked for {int(age)} s",
                    "details": {"loop": loop, "mode": mode, "heartbeat_at": heartbeat, "age_s": age},
                }
            )
    return out


def unanswered(questions: list[dict[str, Any]], *, now: float, question_s: float) -> list[dict[str, Any]]:
    out = []
    for q in questions:
        age = now - float(q["created_at"] or now)
        if age <= question_s:
            continue
        out.append(
            {
                "kind": "question_unanswered",
                "key": f"{q['loop']}:{q['job_id'] or '-'}",
                "severity": "medium",
                "message": f"question open {age / 3600:.0f} h: {q['question'][:200]}",
                "details": {
                    "loop": q["loop"],
                    "job_id": q["job_id"],
                    "question_id": q["id"] or None,
                    "human": q["human"] or None,
                    "age_s": age,
                    "deadline_at": q["deadline_at"],
                },
            }
        )
    return out


async def lanes_under_floor(
    conn, rows: Iterable[Mapping[str, Any]], *, now: float, floors: Mapping[str, float], window_s: float
) -> list[dict[str, Any]]:
    if not floors:
        return []
    from hive.cp.runner import lane_merges_last_hour

    merges = await lane_merges_last_hour(conn, now=now, window_s=window_s)
    waiting: dict[str, int] = {}
    for row in rows:
        if str(row.get("state") or "") == "merge_ready":
            name = str(row.get("repo") or "")
            waiting[name] = waiting.get(name, 0) + 1
    out = []
    for lane, floor in sorted(floors.items()):
        want = floor * window_s / 3600.0
        got = merges.get(lane, 0)
        if waiting.get(lane, 0) and got < want:
            out.append(
                {
                    "kind": "lane_under_floor",
                    "key": lane,
                    "severity": "medium",
                    "message": f"lane {lane}: {got} merges in {window_s / 3600:.0f} h, floor {want:g}, "
                    f"{waiting[lane]} merge_ready rows waiting",
                    "details": {"lane": lane, "merges": got, "floor": want, "waiting": waiting[lane]},
                }
            )
    return out


async def escalation_policy_alerts(conn, *, now: float) -> list[dict[str, Any]]:
    """The escalation ladder's policy table is invalid and its built-in defaults are in force (it says so each tick)."""
    try:
        rows = await _fetch(
            conn,
            "SELECT outcome_json, created_at FROM decisions WHERE loop = 'escalation' AND rule = 'escalation:summary' "
            "AND created_at >= ? ORDER BY created_at DESC LIMIT 1",
            (float(now) - 6 * 3600.0,),
        )
    except Exception:  # noqa: BLE001 - no decisions table yet: no ladder summary
        return []
    if not rows:
        return []
    outcome = _loads(rows[0][0])
    error = str(outcome.get("policy_error") or "").strip()
    if not error:
        return []
    return [
        {
            "kind": "escalation_policy_invalid",
            "key": "policy",
            "severity": "high",
            "message": f"escalation policy invalid, built-in defaults in force: {error[:200]}",
            "details": {"policy_error": error, "recorded_at": rows[0][1]},
        }
    ]


async def classes_out_of_remedies(conn) -> list[dict[str, Any]]:
    try:
        rows = await _fetch(
            conn,
            "SELECT state, triage_class, repo, outcome, question, rows_before, applied_at FROM ("
            " SELECT *, ROW_NUMBER() OVER (PARTITION BY state, triage_class, repo ORDER BY applied_at DESC, attempt DESC)"
            " AS rank FROM class_remedy) WHERE rank = 1 AND outcome = 'escalate'",
        )
    except Exception:  # noqa: BLE001 - no class_remedy table: no class was ever swept
        return []
    out = []
    for state, triage, repo, _outcome, question, rows_before, applied in rows:
        label = f"{state}/{triage}/{repo or '-'}"
        out.append(
            {
                "kind": "class_out_of_remedies",
                "key": label,
                "severity": "high",
                "message": f"class {label}: no remedy left ({rows_before} rows); {question or ''}".strip(),
                "details": {"class": label, "rows": rows_before, "escalated_at": applied},
            }
        )
    return out


# ---------------------------------------------------------------------------
# The doctor's backlog SLO (DOCTOR-RETIREMENT row 16, 2026-11-11).
# ---------------------------------------------------------------------------

#: The lifecycle states that are the needs-review backlog: the delivered rows a loop or a person still owes
#: an answer (the doctor counted the bus's needs-review listing). Queued/placing/authoring/verifying rows
#: are the placer's and the worker's; merged/closed are terminal.
BACKLOG_STATES = frozenset(
    {
        "awaiting_review",
        "stale_approval",
        "blocked_infra",
        "stale_base",
        "empty_delivery_wip",
        "lane_b_hold",
        "review_changes_requested",
        "checking",
        "in_review",
        "merge_ready",
        "needs_human",
    }
)
#: States owned by a person or the author (the lifecycle table): counted in the size, never aging the SLO --
#: the doctor's ``WAITING_OWNERS`` rule.
WAITING_STATES = frozenset({"stale_base", "lane_b_hold", "needs_human", "review_changes_requested"})
#: Report rows (review / verify / triage children) are not backlog (the doctor's ``is_report``).
REPORT_KIND_PREFIXES = ("review:", "verify:", "triage:")


def backlog_slo(
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    max_rows: int | None = None,
    max_age_s: float | None = None,
) -> list[dict[str, Any]]:
    """The doctor's backlog SLO line (``doctor_closure.backlog_stats`` + ``slo_check``) as one alert.

    Breaches, with the doctor's thresholds by import (``HIVE_DOCTOR_SLO_MAX_ROWS`` 20,
    ``HIVE_DOCTOR_SLO_MAX_AGE_HOURS`` 4): ``backlog_size`` when more backlog rows than
    the cap are open, ``backlog_age`` when the oldest row nobody else owns has
    waited longer than the cap. Lane B and report rows are never counted. The
    doctor's other two breaches have cp owners of their own: ``merge_pass_silent``
    is the ``silent_loop`` alert on ``merge_train``, ``needs_human`` is
    ``question_unanswered`` plus the re-notify. The alert store's open/clear
    dedup replaces the doctor's ``SLO_ALARM_INTERVAL_SEC`` rate limit.
    """
    from hive.workers import doctor_closure as dc

    cap_rows = dc.SLO_MAX_ROWS if max_rows is None else int(max_rows)
    cap_age = dc.SLO_MAX_AGE_SEC if max_age_s is None else float(max_age_s)
    states: dict[str, int] = {}
    reports = waiting = 0
    oldest: tuple[float, str] = (0.0, "")
    for row in rows:
        if not isinstance(row, Mapping) or str(row.get("state") or "") not in BACKLOG_STATES:
            continue
        if _lane_b(row):
            continue
        if str(row.get("kind") or "").lower().startswith(REPORT_KIND_PREFIXES):
            reports += 1
            continue
        state = str(row.get("state") or "")
        states[state] = states.get(state, 0) + 1
        if state in WAITING_STATES:
            waiting += 1
            continue
        entered = row.get("entered_at")
        if isinstance(entered, (int, float)) and not isinstance(entered, bool) and entered > 0:
            age = max(0.0, float(now) - float(entered))
            if age > oldest[0]:
                oldest = (age, str(row.get("job_id") or ""))
    size = sum(states.values())
    breaches = []
    if size > cap_rows:
        breaches.append("backlog_size")
    if oldest[0] > cap_age:
        breaches.append("backlog_age")
    if not breaches:
        return []
    return [
        {
            "kind": "backlog_slo",
            "key": "needs_review_backlog",
            "severity": "high" if len(breaches) > 1 else "medium",
            "message": (
                f"needs-review backlog {size} rows (max {cap_rows}); oldest {oldest[0] / 3600:.1f} h"
                f"{(' (' + oldest[1][:13] + ')') if oldest[1] else ''} (max {cap_age / 3600:.1f} h); "
                f"breaches {', '.join(breaches)}"
            ),
            "details": {
                "breaches": breaches,
                "size": size,
                "max_rows": cap_rows,
                "oldest_age_s": oldest[0],
                "oldest_job": oldest[1] or None,
                "max_age_s": cap_age,
                "states": dict(sorted(states.items())),
                "waiting": waiting,
                "reports": reports,
            },
        }
    ]


# ---------------------------------------------------------------------------
# Failure classes (P1 step 3, operator 2026-11-08 17:15Z): the rate/age alert
# and the class status table (class -> count -> remedy -> outcome).
# ---------------------------------------------------------------------------


def _when(row: Mapping[str, Any]) -> float:
    """When the row's run ended (``ended_at``, else ``started_at``); a row with neither reads as just arrived.

    ``0.0`` is the "no timestamp" sentinel: callers must treat such a row as
    age 0 (never an age alert), not as age ``now`` (which would fire every age
    threshold on the planet).
    """
    for key in ("ended_at", "started_at", "created_at"):
        value = row.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
    return 0.0


def _class_rate(environ: Mapping[str, str] | None) -> int:
    """``HIVE_CP_ALERT_CLASS_RATE``: arrivals of one class per window that read as hot (default 5).

    An integer count: a non-integer value falls back to the default rather
    than silently truncating.
    """
    raw = str(_env(environ).get(CLASS_RATE_ENV) or "").strip()
    try:
        value = int(raw) if raw else DEFAULT_CLASS_RATE
    except ValueError:
        return DEFAULT_CLASS_RATE
    return value if value > 0 else DEFAULT_CLASS_RATE


def failure_class_summary(
    jobs: Iterable[Mapping[str, Any]], *, now: float, window_s: float
) -> dict[str, dict[str, Any]]:
    """Per closed-failure class over the tick's job listing: count, arrivals in the window, oldest age, remedy state.

    Only terminal rows count (the failures that used to sink into ``closed``)
    and never lane B. The remedy state is ``failure_classes.remedy`` (the
    parent assumed unresolved -- the actionable case) tallied over the class,
    the same column ``tools/failure_inventory.py`` reports.
    """
    out: dict[str, dict[str, Any]] = {}
    for row in jobs:
        if not isinstance(row, Mapping):
            continue
        if str(row.get("status") or "") not in fc.TERMINAL_STATUSES:
            continue
        if _lane_b(row):
            continue
        failure = fc.failure_of(row)
        when = _when(row)
        # No timestamp is "just arrived" (age 0), never age ``now``.
        age = max(0.0, float(now) - when) if when else 0.0
        bucket = out.setdefault(
            failure.cls, {"count": 0, "recent": 0, "oldest_age_s": 0.0, "remedy": {}, "outcome": {}}
        )
        bucket["count"] += 1
        if age <= window_s:
            bucket["recent"] += 1
        bucket["oldest_age_s"] = max(bucket["oldest_age_s"], age)
        remedy = fc.remedy(failure, parent_unresolved=True).action
        bucket["remedy"][remedy] = bucket["remedy"].get(remedy, 0) + 1
        status = str(row.get("status") or "")
        bucket["outcome"][status] = bucket["outcome"].get(status, 0) + 1
    return out


def failure_class_alerts(
    summary: Mapping[str, Mapping[str, Any]], *, now: float, rate: int, window_s: float, age_s: float
) -> list[dict[str, Any]]:
    """One alert per class that exceeds the rate threshold or the age threshold, carrying the remedy state.

    A non-event class (:data:`hive.cp.failure_classes.NON_FAILURE_CLASSES`,
    e.g. ``empty_diff_review``: nothing to review) is never counted as a
    failure here -- it never raises an alert whatever its rate or age. The
    class status table still records it (inventory, not SLO).
    """
    out = []
    for cls, bucket in sorted(summary.items()):
        if cls in fc.NON_FAILURE_CLASSES:
            continue
        old = bucket["oldest_age_s"] >= age_s
        if not old and bucket["recent"] < rate:
            continue
        remedy = ", ".join(f"{name} {count}" for name, count in sorted(bucket["remedy"].items()))
        out.append(
            {
                "kind": "failure_class",
                "key": cls,
                "severity": "high" if old else "medium",
                "message": f"failure class {cls}: {bucket['count']} rows, {bucket['recent']} in the last "
                f"{window_s / 3600:.1f} h (rate {rate}); oldest {bucket['oldest_age_s'] / 3600:.1f} h; "
                f"remedy {remedy}",
                "details": {
                    "class": cls,
                    "count": bucket["count"],
                    "recent": bucket["recent"],
                    "rate": rate,
                    "window_s": window_s,
                    "oldest_age_s": bucket["oldest_age_s"],
                    "remedy": dict(bucket["remedy"]),
                    "outcome": dict(bucket["outcome"]),
                },
            }
        )
    return out


async def record_class_status(conn, summary: Mapping[str, Mapping[str, Any]], *, now: float) -> int:
    """Snapshot the class status table; a class that drained leaves it."""
    await conn.execute("DELETE FROM failure_class_status")
    for cls, bucket in sorted(summary.items()):
        await conn.execute(
            "INSERT INTO failure_class_status (class, rows_count, remedy_json, outcome_json, oldest_age_s, "
            "computed_at) VALUES (?, ?, ?, ?, ?, ?)",
            (
                cls,
                int(bucket["count"]),
                json.dumps(bucket["remedy"], sort_keys=True),
                json.dumps(bucket["outcome"], sort_keys=True),
                float(bucket["oldest_age_s"]),
                float(now),
            ),
        )
    return len(summary)


def _missing_table(exc: BaseException) -> bool:
    """Only the 'table not there yet' fault is swallowed (no tick ever carried job rows); a real DB error raises."""
    return "no such table" in str(exc).lower()


async def status_table(conn) -> list[dict[str, Any]]:
    """The doctor status table: class -> count -> remedy -> outcome, the fullest class first."""
    try:
        rows = await _fetch(
            conn,
            "SELECT class, rows_count, remedy_json, outcome_json, oldest_age_s, computed_at "
            "FROM failure_class_status ORDER BY rows_count DESC, class",
        )
    except Exception as exc:  # noqa: BLE001
        if not _missing_table(exc):
            raise
        return []
    return [
        {
            "class": cls,
            "count": count,
            "remedy": _loads(remedy),
            "outcome": _loads(outcome),
            "oldest_age_s": age,
            "computed_at": computed,
        }
        for cls, count, remedy, outcome, age, computed in rows
    ]


async def held_failure_class_alerts(conn) -> list[dict[str, Any]]:
    """The open failure-class alerts, re-materialised so a failed ``/v1/jobs`` read holds them instead of clearing."""
    try:
        rows = await _fetch(
            conn,
            "SELECT key, severity, message, details_json FROM cp_alerts "
            "WHERE kind = 'failure_class' AND cleared_at IS NULL",
        )
    except Exception as exc:  # noqa: BLE001
        if not _missing_table(exc):
            raise
        return []
    return [
        {"kind": "failure_class", "key": key, "severity": severity, "message": message, "details": _loads(details)}
        for key, severity, message, details in rows
    ]


def freebuff_idle_with_review_backlog(report: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Freebuff idle while reviews wait (operator 2026-11-08 18:10Z).

    The reviewer loop measures the fill on its own tick (``loops.reviewer.freebuff``);
    this reports the SLO while it holds and nothing when freebuff is fed or there is
    no backlog to feed.
    """
    loops = report.get("loops") if isinstance(report, Mapping) else None
    facts = ((loops or {}).get("reviewer") or {}).get("freebuff") or {}
    if not isinstance(facts, Mapping) or not facts.get("freebuff_idle_with_review_backlog"):
        return []
    return [
        {
            "kind": "freebuff_idle_with_review_backlog",
            "key": "freebuff",
            "severity": "medium",
            "message": (
                f"freebuff idle with {facts.get('awaiting_review_before', 0)} awaiting reviews "
                f"(queue {facts.get('freebuff_queue_depth', 0)}, "
                f"{facts.get('freebuff_open_slots', 0)} workers online)"
            ),
            "details": dict(facts),
        }
    ]


async def record_alerts(conn, current: list[dict[str, Any]], *, now: float) -> tuple[dict[str, int], list[dict]]:
    """Open new alerts, refresh held ones, clear the rest; return counts and the new alerts to send."""
    stored = await _fetch(conn, "SELECT id, kind, key FROM cp_alerts WHERE cleared_at IS NULL")
    open_by_key = {(str(kind), str(key)): str(ident) for ident, kind, key in stored}
    seen: set[tuple[str, str]] = set()
    new: list[dict[str, Any]] = []
    for alert in current:
        key = (alert["kind"], str(alert["key"]))
        if key in seen:
            continue
        seen.add(key)
        details = json.dumps(alert.get("details") or {}, default=str, sort_keys=True)
        if key in open_by_key:
            await conn.execute(
                "UPDATE cp_alerts SET last_seen_at = ?, message = ?, details_json = ? WHERE id = ?",
                (now, alert["message"], details, open_by_key[key]),
            )
            continue
        await conn.execute(
            "INSERT INTO cp_alerts (id, kind, key, severity, message, details_json, first_seen_at, last_seen_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (str(uuid.uuid4()), key[0], key[1], alert.get("severity"), alert["message"], details, now, now),
        )
        new.append(
            {"kind": key[0], "title": f"Hive alert: {key[0]}", "message": alert["message"], "alert": key}
        )  # alert = (kind, key), the cp_alerts identity
    cleared = 0
    for key, ident in open_by_key.items():
        if key not in seen:
            await conn.execute("UPDATE cp_alerts SET cleared_at = ? WHERE id = ?", (now, ident))
            cleared += 1
    return {"open": len(seen), "new": len(new), "cleared": cleared}, new


# ---------------------------------------------------------------------------
# Notifications.
# ---------------------------------------------------------------------------


def ntfy_notifier(environ: Mapping[str, str] | None = None) -> Callable[[Mapping[str, Any]], None] | None:
    """A notifier that POSTs plain text to ``HIVE_CP_ALERT_NTFY_URL``, or ``None`` when it is unset."""
    url = str(_env(environ).get(NTFY_ENV) or "").strip()
    if not url:
        return None

    def send(message: Mapping[str, Any]) -> None:
        request = urllib.request.Request(  # noqa: S310 - the operator's configured ntfy topic
            url,
            data=str(message.get("message") or "").encode("utf-8"),
            method="POST",
            headers={"Title": str(message.get("title") or "Hive")[:120], "Tags": str(message.get("kind") or "")},
        )
        with urllib.request.urlopen(request, timeout=NTFY_TIMEOUT_S):  # noqa: S310
            pass

    return send


async def _send_all(notifier, messages: list[dict[str, Any]]) -> tuple[int, int]:
    sent = failed = 0
    for message in messages:
        try:
            result = await asyncio.to_thread(notifier, message)
            if hasattr(result, "__await__"):
                await result
            sent += 1
        except Exception as exc:  # noqa: BLE001 - a notification never fails the tick
            failed += 1
            LOGGER.warning("alert notification failed: %s: %s", type(exc).__name__, exc)
    return sent, failed


# ---------------------------------------------------------------------------
# The tick step.
# ---------------------------------------------------------------------------


async def tick(
    conn,
    report: Mapping[str, Any],
    rows: list[Mapping[str, Any]],
    *,
    now: float,
    environ: Mapping[str, str] | None = None,
    notifier: Callable[[Mapping[str, Any]], Any] | None = None,
    bus_rows: list[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Re-notify, compute and record the alerts, commit, THEN send (no network call inside a transaction)."""
    want_alerts, want_renotify = alerts_enabled(environ), renotify_enabled(environ)
    if not want_alerts and not want_renotify:
        return {"alerts": "off", "renotify": "off"}
    await ensure_schema(conn)
    rows_by_job = {str(row.get("job_id") or ""): row for row in rows if isinstance(row, Mapping)}
    questions = await open_questions(conn)
    starts = await first_asked(conn, [(q["loop"], q["job_id"]) for q in questions])
    for q in questions:
        q["created_at"] = starts.get((q["loop"], q["job_id"]), q["created_at"])
    questions += _needs_human_questions(rows)
    out: dict[str, Any] = {}
    messages: list[dict[str, Any]] = []
    # The failure-class computation wants the tick's own /v1/jobs listing; a
    # failed read is not a fact (bus_rows=None) and holds the open alerts.
    summary = (
        failure_class_summary(bus_rows, now=now, window_s=_seconds(CLASS_WINDOW_ENV, DEFAULT_CLASS_WINDOW_S, environ))
        if bus_rows is not None
        else None
    )
    if summary is not None:
        out["failure_class_rows"] = await record_class_status(conn, summary, now=now)
        out["failure_classes"] = dict(summary)
    if want_renotify:
        due = await renotify(
            conn, questions, rows_by_job, now=now, every_s=_seconds(RENOTIFY_S_ENV, DEFAULT_RENOTIFY_S, environ)
        )
        out["renotified"] = len(due)
        messages += due
    else:
        out["renotify"] = "off"
    if want_alerts:
        current = await silent_loops(conn, now=now, silent_s=_seconds(SILENT_ENV, DEFAULT_SILENT_S, environ))
        current += unanswered(
            [q for q in questions if not _lane_b(q.get("row") or {}, q.get("inputs") or {})],
            now=now,
            question_s=_seconds(QUESTION_ENV, DEFAULT_QUESTION_S, environ),
        )
        current += await lanes_under_floor(
            conn,
            rows,
            now=now,
            floors=lane_floors(environ),
            window_s=_seconds(LANE_WINDOW_ENV, DEFAULT_LANE_WINDOW_S, environ),
        )
        current += await classes_out_of_remedies(conn)
        current += await escalation_policy_alerts(conn, now=now)
        current += backlog_slo(rows, now=now)
        if summary is not None:
            current += failure_class_alerts(
                summary,
                now=now,
                rate=_class_rate(environ),
                window_s=_seconds(CLASS_WINDOW_ENV, DEFAULT_CLASS_WINDOW_S, environ),
                age_s=_seconds(CLASS_AGE_ENV, DEFAULT_CLASS_AGE_S, environ),
            )
            out["failure_class_held"] = 0
        else:
            held = await held_failure_class_alerts(conn)
            current += held
            out["failure_class_held"] = len(held)
        current += freebuff_idle_with_review_backlog(report)
        counts, new = await record_alerts(conn, current, now=now)
        out.update(counts)
        messages += new
    else:
        out["alerts"] = "off"
    await conn.commit()
    send = notifier if notifier is not None else ntfy_notifier(environ)
    if send is not None and messages:
        out["sent"], out["send_failed"] = await _send_all(send, messages)
        sent_alerts = [m["alert"] for m in messages if m.get("alert")]  # (kind, key) tuples
        if sent_alerts and out["send_failed"] == 0:
            for kind, key in sent_alerts:
                with contextlib.suppress(Exception):
                    await conn.execute(
                        "UPDATE cp_alerts SET notified_at = ? WHERE kind = ? AND key = ? AND cleared_at IS NULL",
                        (now, kind, key),
                    )
            await conn.commit()
    return out


# ---------------------------------------------------------------------------
# The feed (read side; the router calls these).
# ---------------------------------------------------------------------------


async def feed(conn, *, now: float, include_cleared: bool = False, environ: Mapping[str, str] | None = None) -> dict:
    """Open alerts (and, when asked, cleared ones), plus a silent-loop check derived at read time."""
    present = bool(await _fetch(conn, "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'cp_alerts'"))
    stored: list[dict[str, Any]] = []
    if present:
        where = "" if include_cleared else "WHERE cleared_at IS NULL"
        for ident, kind, key, severity, message, details, first, last, cleared, notified in await _fetch(
            conn,
            "SELECT id, kind, key, severity, message, details_json, first_seen_at, last_seen_at, cleared_at, "
            f"notified_at FROM cp_alerts {where} ORDER BY first_seen_at DESC LIMIT 500",
        ):
            stored.append(
                {
                    "id": ident,
                    "kind": kind,
                    "key": key,
                    "severity": severity,
                    "message": message,
                    "details": _loads(details),
                    "first_seen_at": first,
                    "last_seen_at": last,
                    "cleared_at": cleared,
                    "notified_at": notified,
                    "source": "runner",
                }
            )
    derived: list[dict[str, Any]] = []
    try:
        has_loops = bool(
            await _fetch(conn, "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'loop_control'")
        )
        silent = (
            await silent_loops(conn, now=now, silent_s=_seconds(SILENT_ENV, DEFAULT_SILENT_S, environ))
            if has_loops
            else []
        )
    except Exception:  # noqa: BLE001
        silent = []
    held = {(a["kind"], a["key"]) for a in stored if a["cleared_at"] is None}
    for alert in silent:
        if (alert["kind"], alert["key"]) not in held:
            derived.append({**alert, "source": "feed", "first_seen_at": None, "cleared_at": None})
    return {
        "store_present": present,
        "enabled": alerts_enabled(environ),
        "alerts": derived + stored,
        "count": len(derived) + len([a for a in stored if a["cleared_at"] is None]),
        # the doctor status table (P1 step 3): class -> count -> remedy -> outcome
        "classes": await status_table(conn),
    }
