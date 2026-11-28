"""The legacy LLM supervisor, replaced by loop questions (HCP-03, 2026-11-08).

The legacy doctor's supervisor (``hive/workers/doctor_supervisor.py``) was an
autonomous LLM actor: it selected rows that had stalled, asked a model for a
JSON plan over a playbook, validated the plan and -- in ``live`` mode --
executed the plan's safe-write steps itself. It never completed a pass in
production (``supervisor pass failed (doctor continues): job listing truncated
(1000 of 3681)``) and the architecture lists "LLM supervisor live" as never
automatic. The operator retired it on 2026-11-08.

What replaces it is the loop's existing question channel: a row the supervisor
*would* have handed to a model is instead asked as a ``ask_human`` decision
whose ``outcome.evidence`` carries the same facts the supervisor's trigger read
(the trigger, its ``doctor_next`` reason and owner, the row's age, the
``doctor_next`` stall, the sibling rows still in flight, the class guess).

Design rules, the same as every other loop action:

* **decided in the loop** -- :func:`decide` is pure: rows in, decisions out. No
  I/O, no clock of its own (``now`` is passed), no model call, no bus call.
* **executed through the port** -- a question is not an executable action (it
  is in :data:`hive.cp.live_executor.OBSERVATION_ACTIONS`); the runner records
  it like every other ``ask_human``, so there is no handler to register and no
  action for an operator to allow-list.
* **double-guarded** -- a lane-B row is never a candidate here (it is also
  refused by the runner's lane-B guard and by ``bus_client.exclusion_reason``),
  and a row whose ``doctor_next`` is informational or whose work is in flight
  is never asked.
* **subject to the allow-list env and cooldown** -- the loop's own switches
  (``HIVE_CP_SUPERVISOR_QUESTIONS`` is a kill switch only; the loop mode, its
  hourly budget and the executor's per-row cooldown are the real gates).
* **dry_run by default** -- the module decides; the runner's loop mode decides
  whether anything happens at all, and ``ask_human`` is a record either way.
* **every decision carries evidence** -- :func:`decide` never returns an entry
  without ``outcome.evidence``.

What is intentionally dropped (documented in ``docs/control-plane/MIGRATION.md``):

* the model call (route, profile, conformance probe, daily spend cap, call
  rate) -- there is no LLM actor left to bound;
* the playbook retrieval and ``playbook_draft`` learning loop;
* ``supervisor_tools.validate_plan`` / plan execution (safe-write steps) -- an
  LLM-authored plan is never executed;
* cluster invocations (one question per cluster) -- a cluster is asked as one
  question per stalled row, which is what an operator reads anyway;
* the durable per-row seen-cooldown the supervisor kept in ``doctor_state`` --
  the runner's decision dedup (``(job_id, rule, action)`` within the latest run)
  and the executor's cooldown window are the loop's own guards.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from collections.abc import Iterable, Mapping
from typing import Any

LOGGER = logging.getLogger(__name__)

#: The rule every question this module raises carries (``ask_human`` is a record).
RULE_NEEDS_HUMAN = "supervisor_needs_human"
RULE_NO_NEXT = "supervisor_no_doctor_next"
RULE_STALLED = "supervisor_stalled"
ACT_ASK = "ask_human"
TIER_APPROVAL = "needs_approval"

#: Candidates carry one of these statuses (the supervisor's own list).
CANDIDATE_STATUSES = frozenset({"needs-review", "failed"})
#: Owners that mean "a person must look", and owners whose ``doctor_next`` reason is standing policy.
HUMAN_OWNERS = frozenset({"orchestrator", "operator"})
INFORMATIONAL = frozenset({"upstream_pr_queue", "triage_report"})
#: ``doctor_next`` reasons that mean the doctor was already doing something on the row.
WORKING = frozenset(
    {"fix_in_flight", "awaiting_strong_review", "review_in_flight", "direct_review_started", "grind_grace"}
)
#: ``doctor_next`` reasons that are already a question to a person.
ASKING = frozenset({"unknown", "unexplained", "needs_human"})
#: Statuses of a sibling row that mean work is still in flight.
IN_FLIGHT = ("queued", "claimed", "running")
#: The legacy default (``HIVE_DOCTOR_SUPERVISOR_STALL_HOURS``); the loop's own switch defaults alike.
DEFAULT_STALL_HOURS = 2.0

#: The retired supervisor's most recent stall threshold, carried over as the loop's default.
STALL_HOURS_ENV = "HIVE_CP_SUPERVISOR_STALL_HOURS"


def stall_hours(env: Mapping[str, str] | None = None) -> float:
    """``HIVE_CP_SUPERVISOR_STALL_HOURS`` as hours; unset, blank or unusable keeps 2.0."""
    source = os.environ if env is None else env
    try:
        value = float(str(source.get(STALL_HOURS_ENV) or "").strip())
    except (TypeError, ValueError):
        return DEFAULT_STALL_HOURS
    return value if value > 0 else DEFAULT_STALL_HOURS


def _result(row: Mapping[str, Any]) -> dict[str, Any]:
    """The row's ``result`` mapping (a JSON string is parsed; anything else is ``{}``)."""
    value = row.get("result")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return {}
    return dict(value) if isinstance(value, Mapping) else {}


def _row_started(row: Mapping[str, Any]) -> float | None:
    """When the row was created: the UUIDv7 timestamp of its id, else its oldest time field.

    The same reading ``doctor_closure.row_started_at`` uses; copied rather than
    imported so this module does not drag the doctor's closure in for one key.
    A UUIDv7 id carries its own creation time, which is what makes a row's age
    readable without a clock field the bus does not send.
    """
    jid = str(row.get("id") or row.get("job_id") or "").replace("-", "")
    # the version nibble is the 13th hex digit (0-based 12); only a v7 id carries a time
    if len(jid) == 32 and jid[12] == "7":
        try:
            return int(jid[:12], 16) / 1000.0
        except ValueError:
            pass
    times = [row.get(key) for key in ("started_at", "claimed_at", "ended_at")]
    nums = [float(t) for t in times if isinstance(t, (int, float)) and not isinstance(t, bool) and t > 0]
    return min(nums) if nums else None


def _task_slug(row: Mapping[str, Any]) -> str:
    """repo + head branch without its date / ``-rN`` / ``-rebase`` suffixes (the closure's sibling rule)."""
    branch = str(row.get("head_branch") or _result(row).get("branch") or "")
    branch = re.sub(r"-20\d{6}", "", branch)
    branch = re.sub(r"(-r\d+|-rebase)+(?=-|$)", "", branch)
    return f"{row.get('repo') or row.get('project') or ''}:{branch}"


def _slug_branch(slug: str) -> str:
    """The branch half of a slug, or ``""`` when it has none (a slug is ``repo:branch``)."""
    return slug.split(":", 1)[1] if ":" in slug else ""


def signature(row: Mapping[str, Any]) -> str:
    """Stable per-row signature: the ``doctor_next`` reason, the failure reason and the short head.

    The supervisor keyed its durable per-row cooldown on a class guess; without
    a playbook there is no class guess, so the signature is the remaining
    evidence. Kept public because the question's evidence carries it, which is
    what lets an operator tell two questions about one row apart.
    """
    res = _result(row)
    nxt = res.get("doctor_next") if isinstance(res.get("doctor_next"), Mapping) else {}
    basis = "|".join(
        (
            str(nxt.get("reason") or ""),
            str(row.get("failure_reason") or res.get("failure_reason") or ""),
            str(res.get("head_sha") or res.get("remote_sha") or "")[:12],
        )
    )
    return hashlib.sha256(basis.encode()).hexdigest()[:16]


def in_flight(row: Mapping[str, Any], board: Mapping[str, Mapping[str, Any]]) -> str:
    """The id of a child or same-task row still queued/claimed/running (``""`` when none)."""
    rid = str(row.get("id") or row.get("job_id") or "")
    slug = _task_slug(row)
    for other in board.values():
        oid = str(other.get("id") or other.get("job_id") or "")
        if oid == rid or str(other.get("status") or "") not in IN_FLIGHT:
            continue
        if str(other.get("parent_job_id") or "") == rid or (_slug_branch(slug) and _task_slug(other) == slug):
            return oid
    return ""


def lane_b(row: Mapping[str, Any]) -> bool:
    """Whether the row is lane B (never a question either: it is never touched)."""
    from hive.cp import bus_client

    return bool(row.get("lane_b_excluded")) or bus_client.exclusion_reason(row) == bus_client.LANE_B_REASON


def trigger_for(
    row: Mapping[str, Any],
    *,
    now: float,
    stall_hours: float = DEFAULT_STALL_HOURS,
    board: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[str, dict[str, Any]] | None:
    """``(rule, evidence)`` when this row deserves a question, else ``None``.

    The three triggers the supervisor's ``trigger_for`` read, ported verbatim:
    a ``needs_human`` owner, a ``doctor_next`` reason that is itself a question,
    and a stalled row (a ``doctor_next`` reason that is not working, not
    informational and older than ``stall_hours`` with nothing in flight).
    """
    if lane_b(row) or str(row.get("status") or "") not in CANDIDATE_STATUSES:
        return None
    res = _result(row)
    nxt = res.get("doctor_next") if isinstance(res.get("doctor_next"), Mapping) else None
    started = _row_started(row)
    age_h = round((now - started) / 3600.0, 2) if started is not None else None
    base = {
        "row_id": str(row.get("id") or row.get("job_id") or ""),
        "status": str(row.get("status") or ""),
        "signature": signature(row),
        "age_hours": age_h,
        "repo": str(row.get("repo") or row.get("project") or ""),
        "head_branch": str(row.get("head_branch") or _result(row).get("branch") or ""),
        "head_sha": str(res.get("head_sha") or res.get("remote_sha") or ""),
        "failure_reason": str(row.get("failure_reason") or res.get("failure_reason") or ""),
    }
    if not nxt or not nxt.get("reason"):
        if age_h is not None and age_h >= stall_hours:
            # a sibling still queued/claimed/running is the work in progress the
            # row is waiting on: asking a human would be asking about a job that
            # is already moving, exactly what the stalled branch refuses to do.
            if in_flight(row, board or {}):
                return None
            return RULE_NO_NEXT, {**base, "trigger": "no_doctor_next", "doctor_next": None}
        return None
    reason = str(nxt.get("reason") or "")
    owner = str(nxt.get("owner") or "")
    since = nxt.get("since")
    waited_h = round((now - float(since)) / 3600.0, 2) if isinstance(since, (int, float)) and not isinstance(since, bool) and since > 1e9 else None
    carried = {
        **base,
        "doctor_next": {"reason": reason, "owner": owner, "since": since},
        "doctor_next_age_hours": waited_h,
    }
    if owner in HUMAN_OWNERS and reason not in INFORMATIONAL:
        return RULE_NEEDS_HUMAN, {**carried, "trigger": "needs_human", "why": f"owner {owner}: {reason}"}
    if reason in ASKING:
        return RULE_NEEDS_HUMAN, {**carried, "trigger": "needs_human", "why": f"doctor_next reason {reason}"}
    if reason in WORKING or reason in INFORMATIONAL:
        return None
    if waited_h is not None and waited_h >= stall_hours:
        busy = in_flight(row, board or {})
        if busy:
            return None
        # ``busy`` is "" here (a busy sibling returns None above), carried anyway
        # so the evidence always names the fact the trigger read.
        return RULE_STALLED, {
            **carried,
            "trigger": "stalled",
            "why": f"{reason} ({owner}) for {waited_h:.1f}h with no progress",
            "in_flight": busy,
        }
    return None


def _question(rule: str, row: Mapping[str, Any], evidence: Mapping[str, Any]) -> str:
    """One sentence a person can act on, naming the row and what to decide."""
    rid = str(row.get("id") or row.get("job_id") or "row")
    ref = f"{evidence.get('repo') or 'repo'}:{evidence.get('head_branch') or 'branch'}"
    if rule == RULE_NO_NEXT:
        return (
            f"{rid[:13]} ({ref}) is {evidence.get('status')} and {evidence.get('age_hours')}h old with no "
            "doctor_next: decide whether to rework, requeue or close it."
        )
    why = str(evidence.get("why") or "")
    return f"{rid[:13]} ({ref}) needs a decision: {why}. Decide the next step (rework, requeue or close)."


def decide(
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    stall_hours: float = DEFAULT_STALL_HOURS,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """One ``ask_human`` question per stalled row (pure; lane B is never asked).

    ``limit`` bounds how many questions one tick raises (the loop's ``MAX_PER_TICK``
    equivalent); rows are ranked the way the supervisor ranked them -- the
    ``needs_human`` owner first, then no-``doctor_next``, then stalled -- and
    oldest first inside a rank, so the same backlog raises the same questions.
    """
    # the board maps a row id to one row (``in_flight`` looks siblings up by id);
    # it is NOT the iteration source, because two rows sharing an id -- or two
    # rows with none -- would collapse into one question. Every mapping row is
    # considered exactly once, in the order it arrived.
    ordered = [r for r in rows if isinstance(r, Mapping)]
    board: dict[str, Mapping[str, Any]] = {}
    for row in ordered:
        key = _row_id(row)
        if key:  # a blank id is not a sibling of every other blank id
            board.setdefault(key, row)
    found: list[tuple[int, float, dict[str, Any]]] = []
    rank = {RULE_NEEDS_HUMAN: 0, RULE_NO_NEXT: 1, RULE_STALLED: 2}
    for row in ordered:
        hit = trigger_for(row, now=now, stall_hours=stall_hours, board=board)
        if hit is None:
            continue
        rule, evidence = hit
        started = _row_started(row) or now
        found.append((rank.get(rule, 3), started, _entry(rule, row, evidence)))
    found.sort(key=lambda item: (item[0], item[1], str(item[2].get("job_id") or "")))
    out = [entry for _rank, _started, entry in found]
    if limit is not None:
        out = out[: max(int(limit), 0)]
    return out


def _row_id(row: Mapping[str, Any]) -> str:
    """The row's id as a string, or ``""`` when it has none."""
    return str(row.get("id") or row.get("job_id") or "").strip() if isinstance(row, Mapping) else ""


def _entry(rule: str, row: Mapping[str, Any], evidence: Mapping[str, Any]) -> dict[str, Any]:
    """The decision record: one ``ask_human`` question, needs_approval, with its evidence.

    ``rule`` is passed in (it is the trigger that fired: :data:`RULE_NEEDS_HUMAN`,
    :data:`RULE_NO_NEXT` or :data:`RULE_STALLED`), so every question names why it
    was asked and no entry can be built without one.
    """
    if not rule:
        raise ValueError("a supervisor question needs the rule that fired")
    res = _result(row)
    head_sha = str(res.get("head_sha") or res.get("remote_sha") or "")
    return {
        "job_id": str(row.get("id") or row.get("job_id") or ""),
        "rule": rule,
        "action": ACT_ASK,
        "tier": TIER_APPROVAL,
        "inputs": {
            "state": str(row.get("status") or ""),
            "head_sha": head_sha,
            "head_branch": str(row.get("head_branch") or res.get("branch") or ""),
        },
        "outcome": {
            "waiting_for": "human decision",
            "human": str((evidence.get("doctor_next") or {}).get("owner") or "operator"),
            "question": _question(rule, row, evidence),
            "evidence": dict(evidence),
        },
    }


def prepare(entries: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop a question that lost its evidence (defence in depth; ``decide`` never emits one).

    The port the runner calls after :func:`decide` when the deployer-shaped
    ``prepare`` hook is used: a question with no ``outcome.evidence`` or no
    ``outcome.question`` is not a question, and is silently omitted rather than
    recorded as a bare ``ask_human`` an operator cannot act on.
    """
    out: list[dict[str, Any]] = []
    for entry in entries:
        outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
        evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
        if not evidence or not str(outcome.get("question") or "").strip():
            LOGGER.warning(
                "supervisor question dropped: %s (%s) has no %s",
                entry.get("job_id") or "?",
                entry.get("rule") or "?",
                "evidence" if not evidence else "question",
            )
            continue
        out.append(entry)
    return out
