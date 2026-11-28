"""The dead-letter sweep as a control-plane loop (operator 2026-11-10 01:30Z).

"Fix the sweep it was supposed to go into control plane replacing old doctor":
:func:`hive.workers.doctor.run_dead_letter_sweep` (the 2026-11-09 21:20Z item-4
sweep) ran nowhere once zc-doctor was retired ("nothing runs doctor.py",
INBOX 2026-11-10). This module is the move: a ``hive-cp-runner`` loop named
``dlq_sweep`` that sweeps the WHOLE dead-letter queue per pass and leaves every
row ACTED (routed to a live action) or EXPLAINED -- ``unexplained == []`` by
construction, the item-4 guarantee. ``decide_disposition`` drains
``HIVE_CP_DLQ_PER_TICK`` = 1 row per tick; a queue cannot wait for that.

The loop reuses the disposition engine's action vocabulary and its registered
live handlers (``resubmit_dead_letter``, ``remove_dead_letter``,
``dlq_needs_review``, ``remediate_protection_violation``) so the two paths can
never disagree about what an action DOES. Classification keeps the doctor
sweep's exact semantics and reason strings -- the shared :func:`classify` is
the single implementation, and ``hive.workers.doctor`` keeps thin wrappers for
the names its tests and the remediation manifest still reference.

Modes and switches (the loop's own ``loop_control`` row -- ``off``/``dry_run``/
``live`` -- is the normal control, like every other loop):

* ``HIVE_CP_DLQ_SWEEP=off`` silences the sweep entirely (the kill switch);
* ``HIVE_CP_DLQ_SWEEP=dry_run``, or the legacy ``DLQ_SWEEP_DRY_RUN=1``, keeps
  the sweep deciding but refuses every live action -- the env can only
  RESTRICT, never enable (a ``live`` value is a no-op passthrough);
* live actions are gated by ``HIVE_CP_LIVE_ACTIONS_DLQ_SWEEP`` like every loop.

Start the loop in ``dry_run``, read the first sweep's decisions in
``/v1/cp/decisions``, then flip it live.
"""

from __future__ import annotations

import functools
import json
import logging
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from hive.cp import disposition, dlq_resubmit, ghost_rows, live_registry, sweep_kit

LOGGER = logging.getLogger("hive.cp.dlq_sweep")

#: The loop this module decides and executes for (``/v1/cp/loops``, heartbeat).
LOOP = "dlq_sweep"

#: The bus's own dead-letter filter. The tick's base window is the newest 500
#: rows; the DLQ is old terminal rows, so the sweep reads the queue the way the
#: doctor's fetch did -- server-side filter, at the bus's cap.
DLQ_LISTING_PATH = "/v1/jobs?status=dead-letter&limit=1000"

#: The decision vocabulary is the disposition engine's (``dead_letter_decision``
#: / ``protection_violation_decision``): the same rule and action names, so the
#: registered handlers serve both loops and an executed action reads the same
#: on the bus row whatever path routed it.
RULE_DEAD_LETTER = disposition.RULE_DEAD_LETTER
RULE_PROTECTION_VIOLATION = disposition.RULE_PROTECTION_VIOLATION
ACT_RESUBMIT_DEAD_LETTER = disposition.ACT_RESUBMIT_DEAD_LETTER
ACT_REMOVE_DEAD_LETTER = disposition.ACT_REMOVE_DEAD_LETTER
ACT_DLQ_NEEDS_REVIEW = disposition.ACT_DLQ_NEEDS_REVIEW
ACT_REMEDIATE_PROTECTION = disposition.ACT_REMEDIATE_PROTECTION

#: The sweep's own observation rules. Their action is :data:`ACTION_EXPLAINED`
#: -- a NON_ACTION the recorder always keeps (it never spends the hourly
#: budget), so the report cannot be starved by the action gate.
RULE_SUMMARY = "dlq_sweep:summary"
RULE_MALFORMED = "dlq_sweep:malformed"
RULE_PROTECTED = "dlq_sweep:protected"
RULE_ALREADY_DECIDED = "dlq_sweep:already_decided"
RULE_LANE_B = "dlq_sweep:lane_b"
RULE_ERROR = "dlq_sweep:error"
#: a lifecycle copy the bus's dead-letter listing does not carry (2026-11-12): reported, never acted on
RULE_NOT_ON_BUS = "dlq_sweep:not_on_bus"
ACTION_EXPLAINED = "decided"

#: How long an executed live decision explains its row away from later sweeps
#: (the doctor's ``DLQ_SEEN_TTL``: a row acted on does not need re-deciding).
SEEN_TTL_ENV = "HIVE_CP_DLQ_SEEN_TTL"
DEFAULT_SEEN_TTL = 21600.0

#: Kill switch / forced mode env names (see the module docstring).
MODE_ENV = "HIVE_CP_DLQ_SWEEP"
LEGACY_DRY_RUN_ENV = "DLQ_SWEEP_DRY_RUN"

#: Job-level "permanently unschedulable" decline reasons -> remove. The
#: doctor's list, moved verbatim (its reason string keeps the WHOLE decline
#: reason, and its tests characterise that spelling).
UNSCHEDULABLE_PREFIXES = (
    "no_workspace_for_kind",
    "no_workspace_for_repo",
    "no_repo_mapping",
    "malformed_job_id",
    "invalid_head_branch",
    "invalid_base_branch",
    "branch_not_found",
)
#: Transient / infrastructure failure signatures -> safe to resubmit. The
#: doctor's pattern, moved verbatim.
TRANSIENT_RE = re.compile(
    r"timed?\s*out|timeout|rate.?limit|\b429\b|too many requests|"
    r"oom|out of memory|killed|signal\s*9|\b137\b|"
    r"connection (reset|refused|aborted)|broken pipe|"
    r"temporar|unavailable|\b50[0-9]\b|bad gateway|gateway time",
    re.IGNORECASE,
)
PROTECTION_FAILURE_REASON = "protection_violation"

#: The free-text keys the classifier reads a dead-letter row's failure from --
#: exactly the doctor's join, so a row it removed is a row this removes.
_TEXT_KEYS = ("error", "note", "stderr", "stdout", "last_decline_reason", "raw")


def _result_dict(job: Mapping[str, Any]) -> dict:
    """The row's ``result`` as a dict, tolerating a JSON string column."""
    value = (job or {}).get("result")
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def retry_budget_exhausted(job: Mapping[str, Any]) -> bool:
    """True when the submitter's own retry budget forbids a re-run.

    The doctor's fail-closed semantics, moved verbatim: a job submitted with
    ``max_retries`` 0, or whose ``retry_count`` reached ``max_retries``, is not
    ours to re-run -- it is tagged for a human instead. An unreadable budget
    fails closed (every job record the bus returns carries both fields, so a
    record without them is not one we can safely act on).
    """
    max_retries = job.get("max_retries")
    retry_count = job.get("retry_count")
    if isinstance(max_retries, bool) or isinstance(retry_count, bool):
        return True
    try:
        max_retries = int(max_retries)
        retry_count = 0 if retry_count is None else int(retry_count)
    except (TypeError, ValueError):
        return True
    return max_retries <= 0 or retry_count >= max_retries


def retry_budget_note(job: Mapping[str, Any]) -> str:
    """The retry budget spelled out for a reason string (the doctor's format)."""
    return f"max_retries={job.get('max_retries')} retry_count={job.get('retry_count')}"


def classify(
    job: Mapping[str, Any],
    *,
    result: Mapping[str, Any] | None = None,
    unschedulable: Sequence[str] = UNSCHEDULABLE_PREFIXES,
    transient: re.Pattern = TRANSIENT_RE,
    budget_exhausted: Any = None,
    budget_note: Any = None,
) -> tuple[str, str]:
    """Decide remediation for one dead-letter row: ``(decision, reason)``.

    The doctor's ``classify_dead_letter`` semantics, moved verbatim:

    * a permanently unschedulable decline reason -> ``remove`` (the row can
      never run anywhere; the reason keeps the WHOLE decline reason);
    * a transient/infrastructure failure -> ``resubmit`` while the submitter's
      retry budget allows another attempt, else ``needs-review``;
    * anything else -> ``needs-review`` ("unclassified"): re-tagged for a human
      rather than guessed at.

    ``result`` overrides the row's own ``result`` mapping (the doctor's thin
    wrapper passes its own reader); ``budget_exhausted``/``budget_note`` are
    call seams the wrapper threads its monkeypatchable globals through.
    """
    res = _result_dict(job) if result is None else dict(result)
    decline_reason = str(res.get("last_decline_reason") or "").strip()
    if decline_reason.startswith(tuple(unschedulable)):
        return "remove", f"unschedulable:{decline_reason}"
    blob = " ".join(str(res.get(k) or "") for k in _TEXT_KEYS)
    blob += " " + json.dumps(res.get("last_decline_result") or "")
    if transient.search(blob):
        exhausted = budget_exhausted if budget_exhausted is not None else retry_budget_exhausted
        note = budget_note if budget_note is not None else retry_budget_note
        if exhausted(job):
            return "needs-review", f"retry-budget-exhausted ({note(job)})"
        return "resubmit", "transient-infra-failure"
    return "needs-review", "unclassified"


def protected(
    job: Mapping[str, Any],
    *,
    kind_prefixes: Sequence[str] | None = None,
    projects: Iterable[str] | None = None,
) -> bool:
    """Whether the row belongs to an owner who handles it themselves.

    The doctor's ``dlq_protected``: a kind under an owner's prefix
    (``DLQ_PROTECT_KIND_PREFIXES``) or a project an owner named
    (``DLQ_PROTECT_PROJECTS``). Such a row is REPORTED and never remediated.
    The lists default to the environment (the control-plane way); the doctor's
    wrapper passes its own module globals, which its tests patch.
    """
    if kind_prefixes is None:
        kind_prefixes = tuple(
            p.strip() for p in str(os.environ.get("DLQ_PROTECT_KIND_PREFIXES") or "").split(",") if p.strip()
        )
    if projects is None:
        projects = frozenset(
            p.strip() for p in str(os.environ.get("DLQ_PROTECT_PROJECTS") or "").split(",") if p.strip()
        )
    kind = str(job.get("kind") or "")
    if kind_prefixes and kind.startswith(tuple(kind_prefixes)):
        return True
    return str(job.get("project") or "") in frozenset(projects)


def is_protection_violation(job: Mapping[str, Any]) -> bool:
    """Whether the row is the deterministic protection-violation case.

    The doctor's predicate, moved verbatim: ``failure_reason ==
    "protection_violation"`` anywhere on the row (top-level or in result) OR
    any error-ish text contains the token. Row-level, no model call.
    """
    res = _result_dict(job)
    for value in (job.get("failure_reason"), res.get("failure_reason")):
        if str(value or "").strip().lower() == PROTECTION_FAILURE_REASON:
            return True
    blob = " ".join(str(job.get(k) or "") for k in ("error", "failure_reason"))
    blob += " " + " ".join(str(res.get(k) or "") for k in ("error", "note", "stderr", "stdout", "failure_reason"))
    return PROTECTION_FAILURE_REASON in blob.lower()


def forced_mode(environ: Mapping[str, str] | None = None) -> str | None:
    """The env-forced mode (``off``/``dry_run``/``live``) or ``None``.

    The env switch may only RESTRICT: ``off`` silences the sweep, ``dry_run``
    (or the legacy ``DLQ_SWEEP_DRY_RUN=1``) refuses every live action, and
    ``live`` is a passthrough -- the loop's own ``loop_control`` mode stays the
    authority on what runs.
    """
    env = os.environ if environ is None else environ
    raw = str(env.get(MODE_ENV) or "").strip().lower()
    if raw in {"off", "dry_run", "live"}:
        return raw
    if str(env.get(LEGACY_DRY_RUN_ENV) or "").strip().lower() in {"1", "true", "yes", "on"}:
        return "dry_run"
    return None


def seen_ttl(environ: Mapping[str, str] | None = None) -> float:
    """How long an executed decision explains a row away (``HIVE_CP_DLQ_SEEN_TTL``)."""
    env = os.environ if environ is None else environ
    try:
        value = float(str(env.get(SEEN_TTL_ENV) or "").strip() or DEFAULT_SEEN_TTL)
    except (TypeError, ValueError):
        return DEFAULT_SEEN_TTL
    return value if value > 0 else DEFAULT_SEEN_TTL


# ---------------------------------------------------------------------------
# The sweep.
# ---------------------------------------------------------------------------


def _job_id(row: Mapping[str, Any]) -> str:
    """A bus row's id whether it is raw (``id``) or lifecycle-shaped (``job_id``)."""
    return str(row.get("id") or row.get("job_id") or "").strip()


def _as_job(row: Mapping[str, Any]) -> dict:
    """A raw-shape job dict from a possibly lifecycle-shaped row.

    Classification reads the ``result`` mapping (the doctor's reader); a
    lifecycle row carries the failure text top-level, so it is folded into one.
    """
    if "result" in row:
        return dict(row)
    result = {k: row.get(k) for k in _TEXT_KEYS if row.get(k) is not None}
    for k in ("failure_reason", "last_decline_reason", "last_decline_result"):
        if row.get(k) is not None:
            result[k] = row.get(k)
    return {
        "id": _job_id(row),
        "kind": row.get("kind"),
        "project": row.get("project"),
        "status": row.get("status"),
        "max_retries": row.get("max_retries"),
        "retry_count": row.get("retry_count"),
        "result": result,
    }


def _queue(
    rows: Sequence[Mapping[str, Any]], listing: Sequence[Mapping[str, Any]], *, listing_read: bool = False
) -> tuple[list[dict], list[str]]:
    """The sweep's queue, and the stale lifecycle copies left out of it: ``(queue, not_on_bus ids)``.

    A row the ghost settle marked gone (``closure_reason = job_gone_from_bus``: the bus purged the job) is
    never queued (2026-11-12: 27 such copies were re-tagged every pass). When the bus listing was READ it is
    the queue: a lifecycle copy it does not carry is no longer a dead letter on the bus (moved, or purged and
    not yet probed), so it is reported, never acted on. Without a listing the dead-letter copies are the
    queue, as before.
    """
    by_id: dict[str, dict] = {}
    listed: set[str] = set()
    for row in listing:
        if isinstance(row, Mapping):
            jid = _job_id(row)
            listed.add(jid)
            by_id[jid or f"malformed-{len(by_id)}"] = _as_job(row)
    stale: list[str] = []
    for row in rows:
        if not isinstance(row, Mapping) or str(row.get("status") or "") != "dead-letter":
            continue
        if str(row.get("closure_reason") or "") == ghost_rows.GONE_REASON:
            continue
        jid = _job_id(row)
        if jid and jid in listed:
            continue  # the listing copy is the fresher one
        if listing_read and jid:
            if jid not in stale:
                stale.append(jid)
            continue
        by_id[jid or f"malformed-{len(by_id)}"] = _as_job(row)
    return list(by_id.values()), stale


async def _live_decided(conn: Any, job_ids: Sequence[str], *, since: float) -> set[str]:
    """The job ids an EXECUTED live decision already explains (any loop).

    Only ``mode='live'`` rows whose outcome records ``executed`` -- the exact
    semantic the executor's own cooldown read uses. A dry-run observation and
    a refusal are NOT decisions (the item-4 rule: flipping the switch after a
    dry-run pass must still sweep the queue), and a row executed by the
    disposition loop's capped path is just as decided as one of ours.
    """
    ids = [str(j) for j in job_ids if str(j or "").strip()]
    if not ids:
        return set()
    marks = ",".join("?" for _ in ids)
    sql = (
        f"SELECT job_id, rule, outcome_json FROM decisions "
        f"WHERE job_id IN ({marks}) AND mode = 'live' AND created_at >= ?"
    )
    cursor = await conn.execute(sql, (*ids, float(since)))
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    decided: set[str] = set()
    rules = (RULE_DEAD_LETTER, RULE_PROTECTION_VIOLATION)
    for job_id, rule, outcome_json in rows or ():
        if str(rule) not in rules:
            continue
        if isinstance(outcome_json, Mapping):
            outcome = outcome_json
        else:
            try:
                outcome = json.loads(outcome_json or "{}")
            except (TypeError, ValueError):
                continue
        if isinstance(outcome, Mapping) and outcome.get("executed") is True:
            decided.add(str(job_id))
    return decided


@dataclass(frozen=True)
class _ResubmitSanitized(sweep_kit.Resubmit):
    """Row 31's one sanitized resubmit: the evidence the old entry carried rides the outcome.

    The fork's :class:`~hive.cp.sweep_kit.Resubmit` has no evidence slot (the
    copies line adds one upstream); this sweep-local subclass keeps the old
    action entry's ``outcome.evidence`` without touching the shared schema.
    """

    evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class _ParkSanitized(sweep_kit.Park):
    """Row 31's "wait" observation: the child-status evidence rides the outcome (the old explained entry spread it there)."""

    evidence: Mapping[str, Any] = field(default_factory=dict)


#: decision actions that are observations, never executed (the sanitized-resubmit "wait" among them)
OBSERVATION_ACTIONS = frozenset({"wait", ACTION_EXPLAINED})


def _children_of(get: Any, job_id: str) -> list[dict] | None:
    """The bus children of ``job_id`` through the sweep's GET seam; ``None`` when there is no seam or it failed."""
    if get is None or not job_id:
        return None
    try:
        payload = get(f"/v1/jobs?parent_job_id={job_id}&limit=200")
    except Exception as exc:  # noqa: BLE001 - an unread listing is unknown; the handler enforces "once"
        LOGGER.warning("dlq_sweep: children listing for %s failed: %s", job_id[:12], exc)
        return None
    jobs = payload.get("jobs") if isinstance(payload, Mapping) else None
    if not isinstance(jobs, list):
        return None
    return [dict(j) for j in jobs if isinstance(j, Mapping)]


def _explained_entry(job_id: str | None, rule: str, reason: str, **outcome: Any) -> dict:
    return {
        "job_id": job_id,
        "rule": rule,
        "action": ACTION_EXPLAINED,
        "tier": "automatic",
        "inputs": {"reason": reason},
        "outcome": {"reason": reason, **outcome},
    }


def decisions_for(
    queue: Sequence[Mapping[str, Any]], decided: Iterable[str], *, get: Any = None
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    """The kit-shaped decide: one typed :class:`sweep_kit.Decision` per row.

    Pure (22:26Z item 4 -- the sweep is ON ``hive/cp/sweep_kit.py``): the same
    candidates and seen-set answer the same decisions and the same accounting,
    and the decision-log replay harness (``decision_log.effects`` over
    ``as_entry()``) is the equivalence proof for every later change. The typed
    effect is the WHAT -- ``Resubmit`` back on the bus, ``Close`` for the
    remove's settle, ``WriteFields`` for the needs-review retag, ``Requeue``
    for the protection re-dispatch, ``Park`` for every explanation -- never
    the doing. The entries' ``inputs`` keep their exact identity (the live
    handlers read them and the recorder dedupes on them); the outcome payload
    is the typed effect.
    """
    seen = {str(j) for j in decided or ()}
    decisions: list[sweep_kit.Decision] = []
    counts: dict[str, Any] = {
        "scanned": len(queue),
        "acted": 0,
        "explained": 0,
        "already_decided": 0,
        "protected": 0,
        "malformed": 0,
        "errors": 0,
        "by_decision": {},
        "acted_or_explained": 0,
        "unexplained": [],
    }

    def park(
        job: Mapping[str, Any], rule: str, reason: str, note: str = "", evidence: Mapping[str, Any] | None = None
    ) -> None:
        counts["explained"] += 1
        counts["acted_or_explained"] += 1
        text = f"{reason} ({note})" if note else reason
        effect = (
            _ParkSanitized(action=ACTION_EXPLAINED, reason=text, evidence=dict(evidence))
            if evidence
            else sweep_kit.Park(action=ACTION_EXPLAINED, reason=text)
        )
        decisions.append(
            sweep_kit.Decision(
                loop=LOOP, rule=rule, action=effect.action, row=job, inputs={"reason": reason}, effect=effect
            )
        )

    def act(
        job: Mapping[str, Any],
        *,
        rule: str,
        effect: sweep_kit.Effect,
        reason: str,
        evidence: Mapping[str, Any] | None = None,
    ) -> None:
        counts["acted"] += 1
        counts["acted_or_explained"] += 1
        decisions.append(
            sweep_kit.Decision(
                loop=LOOP,
                rule=rule,
                action=effect.action,
                row=job,
                inputs={
                    "repo": job.get("repo") or None,
                    "status": job.get("status") or "dead-letter",
                    "reason": reason,
                    "evidence": {
                        "original_job_id": _job_id(job),
                        "kind": job.get("kind") or None,
                        **(evidence or {}),
                    },
                },
                effect=effect,
            )
        )

    for job in queue:
        jid = _job_id(job)
        if not jid:
            counts["malformed"] += 1
            park(job, RULE_MALFORMED, "dead-letter row has no id", note="left in place")
            continue
        if jid in seen:
            counts["already_decided"] += 1
            park(job, RULE_ALREADY_DECIDED, "executed live decision within the seen window")
            continue
        if is_protection_violation(job):
            # The deterministic path, routed BEFORE the classifier (the
            # per-tick disposition wiring reaches protection only for
            # non-dead-letter rows): purge the empty failed row and re-dispatch
            # once, never to the offending host. No model in it.
            act(
                job,
                rule=RULE_PROTECTION_VIOLATION,
                reason="protection_violation",
                effect=sweep_kit.Requeue(action=ACT_REMEDIATE_PROTECTION, reason="protection_violation"),
            )
            continue
        if protected(job):
            reason = f"owner-protected kind={job.get('kind') or '?'} project={job.get('project') or '-'}"
            counts["protected"] += 1
            park(job, RULE_PROTECTED, reason, note="left for its owner")
            continue
        if disposition._lane_b_row(job):
            park(job, RULE_LANE_B, "lane-B row: the lane-B session owns it")
            continue
        if dlq_resubmit.sanitized_decision(job) is not None:
            # Row 31 (2026-11-11): an ``invalid_head_branch`` decline is resubmitted once with the sanitized
            # head, then removed once that resubmit declined again; the classifier below would remove it
            # outright. The children listing says which of the two this tick decides.
            sanitized = dlq_resubmit.decision(job, _children_of(get, jid))
            if sanitized is not None:
                counts["by_decision"][sanitized["action"]] = counts["by_decision"].get(sanitized["action"], 0) + 1
                if sanitized["action"] in OBSERVATION_ACTIONS:
                    # a live or delivered sanitized child parks the row ("wait"): an observation
                    park(job, sanitized["rule"], sanitized["reason"], evidence=dict(sanitized["evidence"]))
                else:
                    effect = (
                        sweep_kit.Close(action=sanitized["action"], evidence=dict(sanitized["evidence"]))
                        if sanitized["action"] == ACT_REMOVE_DEAD_LETTER
                        else _ResubmitSanitized(
                            action=sanitized["action"],
                            reason=sanitized["reason"],
                            evidence=dict(sanitized["evidence"]),
                        )
                    )
                    act(
                        job,
                        rule=sanitized["rule"],
                        effect=effect,
                        reason=sanitized["reason"],
                        evidence=dict(sanitized["evidence"]),
                    )
                continue
        try:
            decision, reason = classify(job)
        except Exception as exc:  # noqa: BLE001 - one bad row must not abort the sweep
            counts["errors"] += 1
            park(job, RULE_ERROR, f"classify raised {type(exc).__name__}", note=str(exc)[:300])
            LOGGER.warning("dlq_sweep: classify %s raised %s: %s", jid[:12], type(exc).__name__, exc)
            continue
        counts["by_decision"][decision] = counts["by_decision"].get(decision, 0) + 1
        if decision == "resubmit":
            effect = sweep_kit.Resubmit(action=ACT_RESUBMIT_DEAD_LETTER, reason=reason)
        elif decision == "remove":
            effect = sweep_kit.Close(
                action=ACT_REMOVE_DEAD_LETTER, evidence={"reason": reason, "dead_letter_reason": reason}
            )
        else:  # "needs-review": the retag hands the row back to a human
            effect = sweep_kit.WriteFields(
                action=ACT_DLQ_NEEDS_REVIEW,
                updates={
                    "status": live_registry.DLQ_NEEDS_REVIEW_STATUS,
                    "reason": reason,
                    "dead_letter_reason": reason,
                },
            )
        act(job, rule=RULE_DEAD_LETTER, effect=effect, reason=reason)
    return decisions, counts


async def decide(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    get: Any = None,
    **_kwargs: Any,
) -> tuple[list[dict], str | None]:
    """One whole-queue dead-letter sweep: ``(entries, skip_reason)``.

    Every scanned row leaves as an action entry (the disposition handlers'
    vocabulary) or an explanation entry; the summary entry carries the
    accounting and the ``unexplained == []`` proof. The caller (the runner
    tick) records the entries -- dry-run as observations, live through this
    loop's registered handlers -- so this function never writes to the bus.

    ``get(path)`` answers a bus GET (``None`` for a 404, an exception for a
    failed read): the dead-letter listing the tick's newest-500 window cannot
    carry. Without it (tests) the queue is exactly the dead-letter rows in
    ``rows``.
    """
    forced = forced_mode()
    if forced == "off":
        return [], f"kill switch {MODE_ENV}=off: the {LOOP} sweep is silent"
    listing: list[dict] = []
    listing_error = ""
    listing_read = False
    if get is not None:
        try:
            payload = get(DLQ_LISTING_PATH)
            if isinstance(payload, Mapping) and isinstance(payload.get("jobs"), list):
                listing = [dict(r) for r in payload["jobs"] if isinstance(r, Mapping)]
                listing_read = True
            elif payload is not None:
                listing_error = f"{DLQ_LISTING_PATH} did not answer a {{{'jobs': [...]}}} object"
        except Exception as exc:  # noqa: BLE001 - a failed read costs only the listing
            listing_error = f"{type(exc).__name__}: {exc}"
            LOGGER.warning("dlq_sweep: dead-letter listing failed: %s", listing_error)
    raw_queue, not_on_bus = _queue(rows, listing, listing_read=listing_read)
    queue = sweep_kit.candidates(raw_queue, cap=None)
    decided = await _live_decided(conn, [_job_id(j) for j in queue], since=float(now) - seen_ttl())
    decisions, summary = decisions_for(queue, decided, get=get)
    summary["not_on_bus"] = len(not_on_bus)
    entries: list[dict] = [
        _explained_entry(
            jid,
            RULE_NOT_ON_BUS,
            "the bus dead-letter listing does not carry this lifecycle copy; nothing to remediate",
            outcome="left in place",
        )
        for jid in not_on_bus
    ]
    entries.extend(d.as_entry() for d in decisions)

    if listing_error:
        summary["listing_error"] = listing_error
    # The rollup's counts are in INPUTS as well as the outcome: a loop-level
    # decision's identity is (rule, action, inputs), so a changed count must
    # record a new observation instead of being deduped away.
    counts = {
        k: summary[k]
        for k in ("scanned", "not_on_bus", "acted", "explained", "already_decided", "protected", "malformed", "errors")
    }
    entries.append(
        {
            "job_id": None,
            "rule": RULE_SUMMARY,
            "action": ACTION_EXPLAINED,
            "tier": "automatic",
            "inputs": {"kill_switch": forced, **counts},
            "outcome": {"kill_switch": forced, **summary},
        }
    )
    return entries, None


# ---------------------------------------------------------------------------
# Live execution: the disposition handlers, behind the kill switch.
# ---------------------------------------------------------------------------


def _guarded(handler: Any) -> Any:
    """Wrap a live handler so the env kill switch can refuse it."""

    @functools.wraps(handler)
    def wrapper(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
        forced = forced_mode()
        if forced is not None and forced != "live":
            raise live_registry.Refused(f"kill_switch:{forced}")
        return handler(client, entry, row)

    return wrapper


live_registry.register(LOOP, ACT_RESUBMIT_DEAD_LETTER, _guarded(live_registry.resubmit_dead_letter))
live_registry.register(LOOP, ACT_REMOVE_DEAD_LETTER, _guarded(live_registry.remove_dead_letter))
live_registry.register(LOOP, ACT_DLQ_NEEDS_REVIEW, _guarded(live_registry.mark_dead_letter_needs_review))
live_registry.register(LOOP, ACT_REMEDIATE_PROTECTION, _guarded(live_registry.remediate_protection_violation))
