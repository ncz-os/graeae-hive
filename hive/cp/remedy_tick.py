"""The class-remedy sweep inside the runner tick (HCP-04, 2026-11-07).

:mod:`hive.cp.class_remedy` had a ``sweep()`` with no caller. This module is
the step the runner calls once per tick, after the lifecycle rows are built:

* :func:`run` sweeps the tick's own rows (``HIVE_CLASS_REMEDY_MODE``: ``off``
  by default, ``dry_run`` records, ``live`` also returns per-row actions) and
  turns the live per-row actions it can safely perform into disposition-loop
  entries. Those entries go through the disposition executor like any other:
  tier, allow-list, lane B, cooldowns and the hourly budget all apply, and a
  dry-run disposition loop only records them.
* :func:`defer_transient_asks` keeps a transient failure away from a person.
  A reviewer that could not answer (``reviewer_unavailable``, ``review_busy``,
  a 503 ...) or a provider that rate-limited the call clears on its own, so a
  loop's ``ask_human`` for such a row becomes a ``wait`` with the next retry
  time on the class backoff schedule. The runner's durable wrapper bounds
  these deferrals per job/rule, then restores the owned question. ``HIVE_CP_TRANSIENT_RETRY=off``
  turns this off (the same switch as the sweep's transient path).

Only one per-row action is mapped to a live action: re-running a row on
another host is the disposition loop's ``requeue_elsewhere``, and only for a
row whose bus status is ``failed`` or ``needs-review`` (a queued, offered,
claimed or running job is never requeued). Every other row action (retarget,
rebase, switch family, close) belongs to the loop that owns it and is
recorded by the sweep, not executed here.
"""

from __future__ import annotations

import logging
import math
import os
from collections.abc import Iterable, Mapping
from typing import Any

from hive.cp import bus_client, class_remedy, matrix

LOGGER = logging.getLogger("hive.cp.remedy_tick")

#: the loop whose executor performs the mapped row actions
LOOP = "disposition"
#: class-remedy row action -> disposition live action (its keys are ``class_remedy.LIVE_ROW_ACTIONS``:
#: the row actions the sweep bounds per class per hour are exactly the ones executed here)
LIVE_ROW_ACTIONS = dict.fromkeys(sorted(class_remedy.LIVE_ROW_ACTIONS), "requeue_elsewhere")
#: the only bus statuses a remedy may requeue
REQUEUEABLE_STATUSES = frozenset({"failed", "needs-review"})
RULE_PREFIX = "class_remedy:"
TRANSIENT_RULE_PREFIX = "transient_retry:"
ASK = "ask_human"
#: Ask rules that are never deferred as transient whatever the row's failure class says (2026-11-11): the
#: S6 pushed commit and the S18 moved ref are git state a reviewer's recovery never clears, and the stuck-row
#: question is raised BECAUSE the review queue gave up on that class. Live: 50 of 500 reviewer decisions were
#: S6 questions cycling as ``transient_retry:reviewer_unavailable`` on rows whose failure_reason was stale.
NON_TRANSIENT_ASK_RULES = frozenset({"review_overreach", "clobbered_branch", "needs_review_stuck"})

#: ``off`` (the default) | ``on``: stop reading the author loop's stale ``failure_reason`` label as a live reviewer
#: outage (2026-11-14: 91 of 164 chain rows carried ``failure_reason == "reviewer_unavailable"`` on a row that
#: had since been delivered, so every ask about them became ``transient_retry:reviewer_unavailable`` / wait and
#: nobody was ever asked). ``on`` surfaces those asks, so it is operator-flipped: the first tick meets the whole
#: backlog (~100), hence the per-tick cap below.
STALE_LABEL_ENV = "HIVE_CP_STALE_LABEL_ASKS"
#: how many asks the switch may newly surface per tick (the rest stay deferred this tick and are let through on
#: the following ticks); an ask already surfaced by this process is never counted again
STALE_LABEL_PER_TICK_ENV = "HIVE_CP_STALE_LABEL_ASKS_PER_TICK"
DEFAULT_STALE_LABEL_PER_TICK = 10
#: a label on a row that entered its state this recently, with nothing delivered, may still be the live failure
STALE_LABEL_WINDOW_ENV = "HIVE_CP_STALE_LABEL_WINDOW_S"
DEFAULT_STALE_LABEL_WINDOW_S = 3600.0
#: the bus statuses of a row whose author turn ended in a delivery: a transient ``failure_reason`` on it is a
#: leftover of an earlier attempt (the delivery is the later successful author turn), never a pending retry
STALE_LABEL_STATUSES = frozenset({"needs-review", "done"})
#: Ask rules (a rule's first ``:`` segment, or its first two for the ``<rule>:<detail>`` names) that a person must
#: answer whatever the row's facts say, enforced with the switch ``on`` (2026-11-14, the deferred asks by distinct
#: job: verification_exhausted 34, supervisor_no_doctor_next 50, unknown 20, repo_not_configured:ask 2,
#: target_mismatch:ask 2, no_exact_target:ask 1, merge_train:refresh_cap 1). A safety net beside the stale-label
#: rule: a mislabelled fact of another kind must not park them either.
EXTENDED_NON_TRANSIENT_ASK_RULES = frozenset(
    {
        "verification_exhausted",
        "supervisor_no_doctor_next",
        "unknown",
        "repo_not_configured",
        "repo_not_configured:ask",
        "target_mismatch",
        "target_mismatch:ask",
        "no_exact_target",
        "no_exact_target:ask",
        "merge_train:refresh_cap",
    }
)
#: ``(job_id, rule class)`` of the asks this process already let through (the dedupe), oldest first
_SURFACED: dict[tuple[str, str], float] = {}
_SURFACED_MAX = 5000


def stale_label_asks(environ: Mapping[str, str] | None = None) -> bool:
    """Whether ``HIVE_CP_STALE_LABEL_ASKS`` is ``on`` (anything else, the default included, is ``off``)."""
    env = os.environ if environ is None else environ
    return str(env.get(STALE_LABEL_ENV) or "").strip().lower() in {"on", "1", "true", "yes"}


def _env_number(name: str, default: float, environ: Mapping[str, str] | None) -> float:
    env = os.environ if environ is None else environ
    try:
        value = float(str(env.get(name) or "").strip() or default)
    except (TypeError, ValueError):
        return default
    return value if value >= 0 else default


def _rows_by_job(rows: Iterable[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    return {str(row.get("job_id") or ""): row for row in rows if isinstance(row, Mapping)}


def live_row_entries(report: Mapping[str, Any], rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The disposition entries for a live sweep's per-row actions this module may hand to the executor."""
    by_job = _rows_by_job(rows)
    out: list[dict[str, Any]] = []
    for applied in report.get("applied") or ():
        for item in applied.get("row_actions") or ():
            action = LIVE_ROW_ACTIONS.get(str(item.get("action") or ""))
            job_id = str(item.get("job_id") or "")
            row = by_job.get(job_id) or {}
            if not action or not job_id:
                continue
            if str(row.get("status") or "") not in REQUEUEABLE_STATUSES:
                continue
            if row.get("lane_b_excluded") or bus_client.exclusion_reason(row):
                continue
            out.append(
                {
                    "job_id": job_id,
                    "rule": f"{RULE_PREFIX}{applied.get('remedy')}",
                    "action": action,
                    "tier": str(applied.get("tier") or "automatic"),
                    "inputs": {
                        "class": applied.get("class"),
                        "attempt": applied.get("attempt"),
                        "class_remedy_id": applied.get("id"),
                        "repo": row.get("repo"),
                    },
                    "outcome": {"reason": applied.get("reason"), "row_action": item.get("action")},
                }
            )
    return out


async def run(
    conn: Any, rows: list[Mapping[str, Any]], *, now: float, environ: Mapping[str, str] | None = None
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """One sweep over the tick's rows: ``(summary for the tick log, live disposition entries)``.

    Off writes nothing and returns no entries. The caller commits.
    """
    mode = class_remedy.mode_from_env(environ)
    if mode == "off":
        return {"mode": "off"}, []
    report = await class_remedy.sweep_async(conn, rows, now=now, mode=mode, environ=environ)
    entries = live_row_entries(report, rows) if mode == "live" else []
    summary = {
        "mode": mode,
        "stuck_classes": len(report["stuck_classes"]),
        "measured": len(report["measured"]),
        "applied": len(report["applied"]),
        "transient_retries": sum(1 for a in report["applied"] if a.get("transient")),
        "escalated": len(report["escalated"]),
        "throttled": len(report.get("throttled") or ()),
        "escalations_cleared": len(report.get("escalations_cleared") or ()),
        "live_entries": len(entries),
    }
    return summary, entries


#: the bus statuses of a finished failure: the worker's generic ``final_verdict`` label on such a row is
#: not a reviewer outage (2026-11-12); mirrors :data:`hive.cp.failure_classes.TERMINAL_STATUSES`
TERMINAL_STATUSES = frozenset({"failed", "failed_completion", "cancelled", "dead-letter"})
#: the failed-row stage's question prefix (``hive.cp.orphan_failures.RULE_PREFIX``): its class is the authority
ORPHAN_RULE_PREFIX = "orphan_failure:"


def _row_facts(row: Mapping[str, Any]) -> Mapping[str, Any]:
    """The facts the class is read from; a terminal row's ``final_verdict`` is dropped.

    The worker writes ``final_verdict = reviewer_unavailable`` on every failed build ("the loop stopped before
    a verdict"): on a failed, cancelled or dead-letter row it names no reviewer that will answer later. Its
    ``failure_reason`` (or triage class) still counts.
    """
    if str(row.get("status") or "") in TERMINAL_STATUSES and "final_verdict" in row:
        return {k: v for k, v in row.items() if k != "final_verdict"}
    return row


def _delivered(row: Mapping[str, Any]) -> bool:
    """Whether the row carries a delivery (a head the author's last turn pushed)."""
    return bool(str(row.get("head_sha") or "").strip()) or row.get("delivered_remote_verified") is True


def label_is_stale(row: Mapping[str, Any], *, now: float, window_s: float) -> bool:
    """Whether a transient ``failure_reason`` on this row is the author loop's leftover, not a live failure.

    A row the bus holds as ``needs-review`` or ``done`` has had its author turn end in a delivery: the label is
    from an earlier attempt, and the delivery is the later successful author turn. It is current only on a row
    with nothing delivered that entered its state inside ``window_s`` (the failure and the label are then the
    same event). Terminal rows are not this rule's: a failed row's label is its own failure.
    """
    if str(row.get("status") or "") not in STALE_LABEL_STATUSES:
        return False
    if _delivered(row):
        return True
    try:
        entered = float(row.get("entered_at"))
    except (TypeError, ValueError):
        return True  # no time of the failure: nothing says it is current
    return float(now) - entered > float(window_s)


def _without_label(facts: Mapping[str, Any]) -> Mapping[str, Any]:
    return {k: v for k, v in facts.items() if k != "failure_reason"}


def _failure_class(
    entry: Mapping[str, Any],
    row: Mapping[str, Any],
    *,
    stale_aware: bool = False,
    now: float = 0.0,
    window_s: float = DEFAULT_STALE_LABEL_WINDOW_S,
) -> str:
    """The transient class an entry is about, from its row or its own inputs, or ``""``.

    ``stale_aware`` (the switch ``on``) drops the author loop's stale ``failure_reason`` label from both sources.
    """
    rule = str(entry.get("rule") or "")
    if rule.startswith(ORPHAN_RULE_PREFIX):
        # the failed-row stage classified the row from its bus record: only its own class may defer it
        name = rule[len(ORPHAN_RULE_PREFIX) :].split(":", 1)[0].strip().lower()
        return name if name in class_remedy.TRANSIENT_CLASSES else ""
    stale = stale_aware and label_is_stale(row, now=now, window_s=window_s)
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    for source in (_row_facts(row), inputs):
        if stale:
            source = _without_label(source)
        name = class_remedy.failure_class(source)
        if name in class_remedy.TRANSIENT_CLASSES:
            return name
    return ""


def next_retry_at(entered_at: Any, *, now: float, schedule: tuple[float, ...]) -> float:
    """The next retry time on the backoff schedule, counted from when the row entered its state."""
    try:
        start = float(entered_at)
    except (TypeError, ValueError):
        start = float(now)
    if not math.isfinite(start):
        start = float(now)
    # Only the finite prefix varies. Walking the repeating tail once per elapsed
    # retry lets a single old row monopolize the runner's single-threaded tick.
    delays = schedule or class_remedy.DEFAULT_BACKOFF_S
    at = start
    for delay in delays:
        at += delay
        if at > now:
            return at
    delay = delays[-1]
    return at + (math.floor((now - at) / delay) + 1) * delay


def _extended_exempt(rule: Any) -> bool:
    """Whether the rule is one of :data:`EXTENDED_NON_TRANSIENT_ASK_RULES` (class name, or ``<rule>:<detail>``)."""
    text = str(rule or "").strip().lower()
    head = matrix.rule_class(text)
    if head in EXTENDED_NON_TRANSIENT_ASK_RULES:
        return True
    two = ":".join(text.split(":")[:2])
    return two in EXTENDED_NON_TRANSIENT_ASK_RULES


def _remember_surfaced(key: tuple[str, str], now: float) -> None:
    _SURFACED[key] = float(now)
    while len(_SURFACED) > _SURFACED_MAX:
        _SURFACED.pop(next(iter(_SURFACED)))


def defer_transient_asks(
    decisions: list[dict[str, Any]],
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    environ: Mapping[str, str] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Turn every ``ask_human`` about a transient failure into a ``wait`` with its next retry time.

    With ``HIVE_CP_STALE_LABEL_ASKS=on`` the author loop's stale ``failure_reason`` label on a delivered row no
    longer counts as a transient failure, and the rules of :data:`EXTENDED_NON_TRANSIENT_ASK_RULES` are never
    deferred: those asks reach a person. Because that surfaces the whole backlog at once, at most
    ``HIVE_CP_STALE_LABEL_ASKS_PER_TICK`` asks are newly surfaced per tick (the others stay deferred, with the
    ``stale_label_throttled`` mark, until a later tick); an ask this process already surfaced is not counted
    again and one ``(job, rule class)`` is counted once however often it is emitted.
    """
    if not class_remedy.transient_enabled(environ) or not any(
        str(d.get("action") or "") == ASK for d in decisions if isinstance(d, Mapping)
    ):
        return decisions, 0
    by_job = _rows_by_job(rows)
    schedule = class_remedy.backoff_schedule(environ)
    stale_on = stale_label_asks(environ)
    window_s = _env_number(STALE_LABEL_WINDOW_ENV, DEFAULT_STALE_LABEL_WINDOW_S, environ)
    room = int(_env_number(STALE_LABEL_PER_TICK_ENV, DEFAULT_STALE_LABEL_PER_TICK, environ))
    surfaced_now = 0
    out: list[dict[str, Any]] = []
    deferred = 0
    for entry in decisions:
        if not isinstance(entry, Mapping) or str(entry.get("action") or "") != ASK:
            out.append(entry)
            continue
        row = by_job.get(str(entry.get("job_id") or "")) or {}
        if matrix.rule_class(entry.get("rule")) in NON_TRANSIENT_ASK_RULES:
            out.append(entry)
            continue
        name = _failure_class(entry, row)
        if not name:
            out.append(entry)
            continue
        throttled = False
        if stale_on:
            live = (
                ""
                if _extended_exempt(entry.get("rule"))
                else _failure_class(entry, row, stale_aware=True, now=now, window_s=window_s)
            )
            if live:
                name = live
            else:
                # this change surfaces the ask: through while the tick's room lasts, deferred (as before) after
                key = (str(entry.get("job_id") or ""), matrix.rule_class(entry.get("rule")))
                if key in _SURFACED:
                    out.append(entry)
                    continue
                if surfaced_now < room:
                    surfaced_now += 1
                    _remember_surfaced(key, now)
                    out.append(entry)
                    continue
                throttled = True
        deferred += 1
        outcome = dict(entry.get("outcome") or {}) if isinstance(entry.get("outcome"), Mapping) else {}
        extra = {"stale_label_throttled": True} if throttled else {}
        out.append(
            {
                **dict(entry),
                "rule": f"{TRANSIENT_RULE_PREFIX}{name}",
                "action": "wait",
                "tier": "automatic",
                "outcome": {
                    **{k: v for k, v in outcome.items() if k not in ("human", "question")},
                    "transient": name,
                    "deferred_ask": str(entry.get("rule") or ""),
                    "retry_at": next_retry_at(row.get("entered_at"), now=now, schedule=schedule),
                    "reason": f"{name} clears on its own: retried on the backoff schedule, never asked",
                    **extra,
                },
            }
        )
    return out, deferred


async def defer_transient_asks_durable(conn, decisions, rows, *, now, environ=None, repository=None):
    """Apply the per-job/rule budget after the existing terminal and stale-label rules.

    Repeated ticks before the deadline spend nothing. State survives restarts and
    decision-log retention; a changed rule has its own budget. The caller commits.
    """
    from hive.persistence import get_hive_repository

    repository = repository or get_hive_repository()
    out, deferred = defer_transient_asks(decisions, rows, now=now, environ=environ)
    schedule = class_remedy.backoff_schedule(environ)
    limit = class_remedy.transient_retry_max(environ)
    for index, (original, result) in enumerate(zip(decisions, out, strict=True)):
        outcome = result.get("outcome") or {}
        if result.get("action") != "wait" or not outcome.get("deferred_ask"):
            continue
        # A rollout throttle is not an outage attempt and keeps its existing cap.
        if outcome.get("stale_label_throttled"):
            continue
        job = str(original.get("job_id") or "")
        rule = "transient:" + matrix.rule_class(original.get("rule"))
        _, attempts, retry_at = await repository.cp_blocker_observe(conn, job, rule, now)
        if attempts >= limit and now >= retry_at:
            out[index] = {**original, "outcome": {
                **(original.get("outcome") or {}),
                "human": (original.get("outcome") or {}).get("human") or "operator",
                "question": (original.get("outcome") or {}).get("question") or
                    f"{job}: transient retry budget exhausted for {rule}; repair the route or close the row.",
                "transient_retry_exhausted": True, "retry_attempts": attempts,
            }}
            deferred -= 1
            continue
        if now >= retry_at:
            _, attempts, retry_at = await repository.cp_blocker_retry(
                conn, job, rule, now=now,
                retry_at=now + class_remedy.backoff_delay(attempts + 1, schedule),
                expected_attempts=attempts)
        result["outcome"] = {**outcome, "retry_at": retry_at, "retry_attempts": attempts,
                             "reason": "transient failure: bounded retry before operator handoff"}
    return out, deferred
