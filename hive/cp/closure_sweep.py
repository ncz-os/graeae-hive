"""The strong-approval close as a control-plane loop (operator 2026-11-10 06:07Z).

``hive.workers.doctor.run_closure_sweep`` ran nowhere once zc-doctor was
retired (INBOX 2026-11-10, "nothing runs doctor.py"): a needs-review row with
a strong approve of its exact delivered head never recorded
``approved_mergeable``/``merge_ready``, so the merge train refused it forever.
This is the first port of ``docs/control-plane/DOCTOR-RETIREMENT.md``'s order:
the closure's strong-approval close and its capped strong-review dispatch, as
the ``hive-cp-runner`` loop ``closure_sweep``.

The decision core is NOT reimplemented here: every row is advanced by
:func:`hive.workers.doctor_closure.closure_one` (the doctor's own shared
implementation, single source of the outcomes and the review_state shape).
What this module adds is the runner integration the doctor sweep used to do:

* the candidates (the status-filtered needs-review listing -- the tick's
  newest-500 window cannot carry old rows) and each row's review children;
* the write set per row (:func:`updates_for`): ``review_state`` on a change,
  ``merge_ready`` on a strong approve of the exact head (cleared when the head
  moved), ``doctor_next`` when the "who acts next" label changed -- one entry,
  one guarded write;
* the dispatch cap the doctor knob names
  (``HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP``, default 3 strong reviews per sweep);
* live handlers behind ``HIVE_CP_CLOSURE_SWEEP`` (``off`` silences the sweep,
  ``dry_run`` refuses every live action) and the per-loop allow-list
  ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP``.

Two safety rules are pinned here because they are what make the port safe to
run next to the bus's own reconcilers:

* **never advance on a truncated children listing** -- a review child the
  listing did not return looks exactly like "no review yet", and the sweep
  would dispatch a duplicate review at the row's expense;
* **compare-and-set on the decision basis** -- every write carries
  ``expected_result_fields`` for the six fields a closure decision is made
  from (``review_state``, ``head_sha``, ``commits``, ``merge_ready``,
  ``doctor_next``, ``remote_verified``) plus ``expected_status``: the bus
  refuses (``skipped_conflict``) a row that moved between the listing and the
  write, and the next sweep decides again on the current row.

The state write rides the bus admin ``reclassify`` field-repair path
(``fields`` merges into the result in the write's own transaction), the same
one ``hive.cp.live_reviewer.adopt_legacy_review`` uses; the strong review is
submitted through the doctor's own builder (:func:`_strong_submit` ->
``doctor_core.closure_submit``, the ``strong-review`` idempotency family), so
there is one review dispatch and one idempotency key per attempt.

2026-11-13: the sweep also runs the supersession proofs and hard age limits of :mod:`hive.cp.supersede` over the
lifecycle's review-chain phases (``docs/control-plane/SUPERSEDE-AND-AGE-LIMITS-20261113.md``): ``HIVE_CP_SUPERSEDE``
``off|dry_run|on`` (default ``dry_run``), its four actions (``close_superseded_by_proof``,
``cancel_superseded_review_child``, ``request_refresh``, ``submit_review``) behind the same
``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP`` allow-list, and only when the runner hands the sweep its git port.

2026-11-14: the doctor's ``settle_reports`` is ported for unowned ``review:`` / ``triage:`` report rows
(``close_settled_report``, same allow-list, inert until listed): a review child of a parent that is terminal (never
``done``: a delivered row's chain may still wait on it) or gone, past the settle age and passing the doctor's own
``superseded_child_reason`` guards, or a parentless triage report whose sampled failure has left ``failed`` /
``dead-letter`` (or was purged), is cancelled with its evidence.

Deliberately OUT of this first port (the rest of the retirement order):
proactive/empty-delivery requeues, the SLO alarm and its
stats, author_gap/autonomy/advance labels, failed-row labels, and the
doctor-owned direct reviewer (``direct=None``: the Hive review job is the
fallback, as in the doctor's own delegated mode).
"""

from __future__ import annotations

import dataclasses
import functools
import json
import logging
import os
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from hive import review_policy, review_queue
from hive.core import doctor_core
from hive.cp import bus_client, failure_classes, live_registry, supersede, sweep_kit
from hive.workers import doctor_author_gap as dag
from hive.workers import doctor_closure as dc

LOGGER = logging.getLogger("hive.cp.closure_sweep")

LOOP = "closure_sweep"
MODE_ENV = "HIVE_CP_CLOSURE_SWEEP"
#: The doctor's own knob, kept so an operator's cap means the same everywhere.
CAP_ENV = "HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP"
DEFAULT_CAP = 3
SEEN_TTL_ENV = "HIVE_CP_CLOSURE_SEEN_TTL"
DEFAULT_SEEN_TTL = 21600.0
#: The candidates: needs-review rows (the closure never moves a row's status).
LISTING_PATH = "/v1/jobs?status=needs-review&limit=1000"

#: The result fields a closure decision is made from (doctor.py's
#: ``_CLOSURE_GUARDED_FIELDS``): any change since the listing voids it.
GUARDED_FIELDS = ("review_state", "head_sha", "commits", "merge_ready", "doctor_next", "remote_verified")

RULE_CLOSURE = "closure"
#: This sweep's observation rules; their action is a NON-action the recorder
#: always keeps (:data:`ACTION_EXPLAINED`), never a live call.
RULE_SUMMARY = "closure_sweep:summary"
RULE_MALFORMED = "closure_sweep:malformed"
RULE_ALREADY_DECIDED = "closure_sweep:already_decided"
RULE_LANE_B = "closure_sweep:lane_b"
RULE_ERROR = "closure_sweep:error"
RULE_WAIT = "closure_sweep:wait"
#: Row 16's tail (DOCTOR-RETIREMENT): the doctor_next annotation for rows the
#: lifecycle does not map -- standing decisions + the age rule.
RULE_ANNOTATE = "closure_sweep:annotate"
#: The label pass' own switch: ``off`` silences it. The loop's own mode
#: (``HIVE_CP_CLOSURE_SWEEP``) still gates every write as before.
ANNOTATE_MODE_ENV = "HIVE_CP_CLOSURE_ANNOTATE"
ACTION_EXPLAINED = "decided"

ACT_SUBMIT_STRONG_REVIEW = "submit_strong_review"
ACT_RECORD_CLOSURE_STATE = "record_closure_state"
#: The 03:30Z empty-diff settle: close the parent with git-proven evidence.
#: INERT until the action joins ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP``.
ACT_CLOSE_EMPTY_DIFF_PARENT = "close_empty_diff_parent"

#: The empty-diff settle's observation rule (a record, never a live call).
RULE_EMPTY_DIFF = "closure_sweep:empty_diff"
#: The two git proofs of "the content is already in the target" (03:30Z):
#: ``git merge-base --is-ancestor <head> <base>`` and ``git diff --quiet``.
PROVEN_HEAD_IN_BASE = "head is ancestor of base"
PROVEN_TREE_EQUAL = "tree-equal"

#: The 2026-11-11 superseded settle: a needs-review row whose branch moved on, its head an ancestor of the tip a
#: NEWER open row on the same branch delivers. That row's merge carries this row's commits; this row can never
#: verify (the verifier measures the tip: ``verification_head_moved``) nor merge on its own, so it sat in
#: merge_ready for ever (drain 2026-11-11: 41 of 118 merge_ready rows). INERT until the action joins
#: ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP``.
ACT_CLOSE_SUPERSEDED = "close_superseded_on_branch"
RULE_SUPERSEDED = "closure_sweep:superseded"
#: ``git merge-base --is-ancestor <head> <tip>`` with ``<tip>`` = ``refs/heads/<branch>`` on the repository host.
PROVEN_HEAD_IN_TIP = "head is ancestor of branch tip"
#: Each proof is two git calls on the repository host; a tick proves at most this many rows.
SUPERSEDED_PROOFS_PER_TICK = 20
#: A proof answer is reused for this long, so the per-tick budget reaches the rows behind the oldest ones
#: (live 10:40Z: the same 20 oldest, mostly unprovable rows were re-proved every tick; 40 provable rows behind
#: them never were).
SUPERSEDED_PROOF_TTL_S = 1800.0
#: The same settle for a ``done`` row (2026-11-11): the bus row is finished but the lifecycle still holds it in a
#: review/merge phase at a head the branch moved past, a newer open row delivering the tip. The bus never reclassifies
#: a done row except this proven close (``hive.bus.routers.admin._superseded_done_close``), so it is its own action.
#: INERT until it joins ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP``.
ACT_CLOSE_SUPERSEDED_DONE = "close_superseded_done_on_branch"
RULE_SUPERSEDED_DONE = "closure_sweep:superseded_done"
#: The lifecycle phases a done row can still be "delivered, unmerged" in (lane_b_hold is never touched).
DONE_DELIVERED_STATES = frozenset(
    {
        "merge_ready",
        "awaiting_review",
        "review_changes_requested",
        "stale_approval",
        "in_review",
        "checking",
        "stale_base",
        "needs_human",
        "blocked_infra",
    }
)
#: ``git merge-base --is-ancestor <tip> refs/heads/<target>`` exits 1: the tip (and the row's head) is not merged.
#: A merged tip means the row is merged, not superseded: the lifecycle settles it, this sweep never cancels it.
PROVEN_TIP_UNMERGED = "branch tip not in target"
#: ``(repo, branch, head) -> (proved_at, fragment)``; process memory only (a restart re-proves).
_TIP_PROOFS: dict[tuple[str, str, str], tuple[float, dict]] = {}
#: A newer row that can still deliver or merge (a terminal failed/cancelled row carries nothing).
_OWNER_STATUSES = frozenset({"needs-review", "done"})

#: The settle of report rows nobody owns (2026-11-14 triage: 11 of 53 ``WAITING FOR REVIEW`` jobs, the oldest 167 h).
#: A ``review:*`` / ``triage:*`` row is never reviewable; it settles with what it reported on
#: (:func:`hive.workers.doctor_closure.settle_reports`, ported EXACTLY after lane B's revise):
#:
#: * a ``review:`` child of a TERMINAL parent (``failed`` / ``cancelled`` / ``dead-letter`` / ``failed_completion``;
#:   never ``done``, which is a delivered in-chain status that may still wait on the child) when the doctor's
#:   ``superseded_child_reason`` allows it (the child is not the parent's review / strong-review / unconsumed auto
#:   review job and holds no unconsumed structured verdict), or of a parent the bus no longer has (a ``job not found``
#:   404);
#: * a PARENTLESS ``triage:`` row whose sampled failure (the id in its description) has left ``failed`` /
#:   ``dead-letter`` or was purged. A triage row with a parent, a parentless review row, a triage whose sample is
#:   still failing: never.
#:
#: Every branch waits for the doctor's own age (``HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS``, 6 h). The row is
#: CANCELLED with the evidence (the row is kept). INERT until the action joins ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP``.
ACT_CLOSE_SETTLED_REPORT = "close_settled_report"
RULE_SETTLE_REPORT = "closure_sweep:settle_report"
SETTLE_HOURS_ENV = "HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS"
DEFAULT_SETTLE_HOURS = 6.0
#: Reports one tick may close (a burst guard: the first live tick meets the whole backlog at once).
SETTLE_CAP_ENV = "HIVE_CP_SETTLE_REPORTS_PER_TICK"
DEFAULT_SETTLE_CAP = 25
#: Reports this loop may close in any rolling hour (its own cap, beside the executor's hourly budget).
SETTLE_HOURLY_CAP_ENV = "HIVE_CP_SETTLE_REPORTS_PER_HOUR"
DEFAULT_SETTLE_HOURLY_CAP = 60
#: The most the hourly cap may be set to: ``HIVE_CP_SETTLE_REPORTS_PER_HOUR=1e9`` is a typo, not a policy.
MAX_SETTLE_HOURLY_CAP = 600
SETTLE_KINDS = ("review:", "triage:")
SETTLED_PARENT_TERMINAL = "settled_report:parent_terminal"
SETTLED_PARENT_MISSING = "settled_report:parent_missing"
SETTLED_TRIAGE_SAMPLE_GONE = "settled_report:triage_sample_purged"
SETTLED_TRIAGE_SAMPLE_LEFT = "settled_report:triage_sample_left_failed"
SETTLE_REASONS = frozenset(
    {SETTLED_PARENT_TERMINAL, SETTLED_PARENT_MISSING, SETTLED_TRIAGE_SAMPLE_GONE, SETTLED_TRIAGE_SAMPLE_LEFT}
)
#: Parent states in which nothing will ever adopt a report of it. ``done`` is NOT one: on this bus it is a
#: delivered in-chain status (``admin.SUPERSEDING_STATUSES``, ``supersede.DELIVERED_STATUSES``) whose review chain may
#: still wait on the child. A CHILD of the report row in ``done`` is not settled either (it may still carry a verdict).
_SETTLED_TERMINAL = frozenset(failure_classes.TERMINAL_STATUSES)
#: The sampled failure of a triage report is still failing: the report is a live escalation.
_TRIAGE_STILL_FAILING = frozenset({"failed", "dead-letter"})
#: Rolling record of this process's own settles (monotonic wall-clock stamps): the loop's hourly cap.
_SETTLE_STAMPS: list[float] = []


def forced_mode(environ: Mapping[str, str] | None = None) -> str | None:
    """The env-forced mode (``off``/``dry_run``/``live``) or ``None``.

    The env switch may only RESTRICT: ``off`` silences the sweep, ``dry_run``
    refuses every live action, ``live`` is a passthrough -- the loop's own
    ``loop_control`` mode stays the authority on what runs.
    """
    env = os.environ if environ is None else environ
    raw = str(env.get(MODE_ENV) or "").strip().lower()
    return raw if raw in {"off", "dry_run", "live"} else None


def submission_cap(environ: Mapping[str, str] | None = None) -> int:
    """Strong reviews one sweep may submit (``HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP``)."""
    env = os.environ if environ is None else environ
    try:
        value = int(float(str(env.get(CAP_ENV) or "").strip() or DEFAULT_CAP))
    except (TypeError, ValueError):
        return DEFAULT_CAP
    return value if value >= 0 else DEFAULT_CAP


def seen_ttl(environ: Mapping[str, str] | None = None) -> float:
    """How long an executed decision explains a row away (``HIVE_CP_CLOSURE_SEEN_TTL``)."""
    env = os.environ if environ is None else environ
    try:
        value = float(str(env.get(SEEN_TTL_ENV) or "").strip() or DEFAULT_SEEN_TTL)
    except (TypeError, ValueError):
        return DEFAULT_SEEN_TTL
    return value if value > 0 else DEFAULT_SEEN_TTL


def settle_hours(environ: Mapping[str, str] | None = None) -> float:
    """Age (hours) past which a report row with no parent settles (``HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS``)."""
    env = os.environ if environ is None else environ
    try:
        value = float(str(env.get(SETTLE_HOURS_ENV) or "").strip() or DEFAULT_SETTLE_HOURS)
    except (TypeError, ValueError):
        return DEFAULT_SETTLE_HOURS
    return value if value > 0 else DEFAULT_SETTLE_HOURS


def settle_cap(environ: Mapping[str, str] | None = None) -> int:
    """Report rows one sweep may close (``HIVE_CP_SETTLE_REPORTS_PER_TICK``; 0 closes none)."""
    env = os.environ if environ is None else environ
    try:
        value = int(float(str(env.get(SETTLE_CAP_ENV) or "").strip() or DEFAULT_SETTLE_CAP))
    except (TypeError, ValueError):
        return DEFAULT_SETTLE_CAP
    return value if value >= 0 else DEFAULT_SETTLE_CAP


#: Hourly-cap values already warned about (one WARNING per distinct bad value per process).
_SETTLE_CAP_WARNED: set[str] = set()


def settle_hourly_cap(environ: Mapping[str, str] | None = None) -> int:
    """Report rows this loop may close in a rolling hour (``HIVE_CP_SETTLE_REPORTS_PER_HOUR``).

    Unset = ``DEFAULT_SETTLE_HOURLY_CAP``. A value that is SET is a deliberate budget, so one that cannot be read
    (``abc``, empty, negative, ``inf``, ``nan``) fails CLOSED: ``0`` closes nothing, with one WARNING per value. A
    readable value is capped at ``MAX_SETTLE_HOURLY_CAP`` (``1e9`` is a typo, not a budget).
    """
    env = os.environ if environ is None else environ
    raw = env.get(SETTLE_HOURLY_CAP_ENV)
    if raw is None:
        return DEFAULT_SETTLE_HOURLY_CAP
    text = str(raw).strip()
    try:
        number = float(text)
        value = int(number) if number >= 0 else -1  # nan fails ``>= 0``; inf raises in ``int``
    except (TypeError, ValueError, OverflowError):
        value = -1
    if value < 0:
        if text not in _SETTLE_CAP_WARNED:
            _SETTLE_CAP_WARNED.add(text)
            LOGGER.warning(
                "closure_sweep: %s=%r is not a count: no report rows are settled until it is fixed",
                SETTLE_HOURLY_CAP_ENV,
                text,
            )
        return 0
    return min(value, MAX_SETTLE_HOURLY_CAP)


def _settled_in_last_hour(now: float) -> int:
    """This process's settles in the hour before ``now`` (only stamps a full hour old or more are dropped).

    A stamp NEWER than ``now`` (a replayed or older ``now``, a clock that stepped back) is kept and counted: dropping
    it forgot real settles and let the cap be spent again.
    """
    _SETTLE_STAMPS[:] = [t for t in _SETTLE_STAMPS if float(now) - t < 3600.0]
    return len(_SETTLE_STAMPS)


# ---------------------------------------------------------------------------
# The sweep.
# ---------------------------------------------------------------------------


def _job_id(row: Mapping[str, Any]) -> str:
    """A bus row's id whether it is raw (``id``) or lifecycle-shaped (``job_id``)."""
    return str(row.get("id") or row.get("job_id") or "").strip()


def _result(row: Mapping[str, Any]) -> dict[str, Any]:
    return dc.result_of(dict(row))


def _queue(rows: Sequence[Mapping[str, Any]], listing: Sequence[Mapping[str, Any]]) -> list[dict]:
    """The sweep's queue: the needs-review rows, the LISTING copy winning, by id.

    The listing is the bus row itself (``result`` included): the decision and its compare-and-set snapshot are made
    from it. The tick's ``rows`` are lifecycle rows in production -- no ``result`` at all -- and overlaying them on
    the listing copy made every snapshot ``{field: None}``, so the bus refused every guarded write ``row_moved``
    (2026-11-11: 976 of 976 refusals in 6 h carried an all-null snapshot). A tick row only fills an id the listing
    did not carry; a lifecycle copy there is explained, never written (:func:`_bus_copy`).
    """
    by_id: dict[str, dict] = {}
    for row in listing:
        if isinstance(row, Mapping) and str(row.get("status") or "") == "needs-review":
            by_id[_job_id(row) or f"malformed-{len(by_id)}"] = dict(row)
    listed = set(by_id)
    for row in rows:
        if isinstance(row, Mapping) and str(row.get("status") or "") == "needs-review":
            key = _job_id(row) or f"malformed-{len(by_id)}"
            if key not in listed:
                by_id[key] = dict(row)
    return [by_id[key] for key in sorted(by_id, key=lambda k: (_row_started(by_id[k]), k))]


def _bus_copy(row: Mapping[str, Any]) -> bool:
    """Whether ``row`` is a bus row (it carries ``result``, maybe ``None``) and not a lifecycle copy.

    A lifecycle row has no result: a decision and a compare-and-set snapshot made from it describe nothing the bus
    holds (and its status may be stale: the bus answered ``skipped_done``/``not_found`` to such writes), so the sweep
    explains such a row and writes nothing to it.
    """
    return "result" in row


def _row_started(row: Mapping[str, Any]) -> float:
    # a lifecycle row names its id ``job_id``: the UUIDv7 time is read from it as from a bus row's ``id``
    return float(dc.row_started_at({**row, "id": _job_id(row)}) or 0.0)


async def _live_decided(conn: Any, jobs: Sequence[Mapping[str, Any]], *, since: float) -> set[str]:
    """The job ids an EXECUTED live decision already explains (this loop's rule).

    Only ``mode='live'`` rows whose outcome records ``executed`` -- the exact
    semantic the executor's own cooldown read uses. A dry-run observation and
    a refusal are NOT decisions (flipping the switch after a dry-run pass must
    still sweep the row).
    """
    current = {_job_id(j): _delivered(j) for j in jobs if _job_id(j)}
    ids = list(current)
    if not ids:
        return set()
    marks = ",".join("?" for _ in ids)
    sql = (
        f"SELECT job_id, rule, outcome_json, inputs_json FROM decisions "
        f"WHERE job_id IN ({marks}) AND mode = 'live' AND created_at >= ?"
    )
    cursor = await conn.execute(sql, (*ids, float(since)))
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    decided: set[str] = set()
    for job_id, rule, outcome_json, inputs_json in rows or ():
        if str(rule) != RULE_CLOSURE:
            continue
        if isinstance(outcome_json, Mapping):
            outcome = outcome_json
        else:
            try:
                outcome = json.loads(outcome_json or "{}")
            except (TypeError, ValueError):
                continue
        if isinstance(outcome, Mapping) and outcome.get("executed") is True:
            try:
                inputs = inputs_json if isinstance(inputs_json, Mapping) else json.loads(inputs_json or "{}")
            except (TypeError, ValueError):
                inputs = {}
            expected = inputs.get("expected") if isinstance(inputs, Mapping) else None
            old = str(expected.get("head_sha") or "").strip().lower() if isinstance(expected, Mapping) else ""
            head = current.get(str(job_id), "")
            if old and head and not (old.startswith(head) or head.startswith(old)):
                continue
            decided.add(str(job_id))
    return decided


def _explained_entry(job_id: str | None, rule: str, reason: str, **evidence: Any) -> dict:
    """One parked observation, through the kit (22:26Z item 5).

    The entry's shape is built in one place (:func:`hive.cp.sweep_kit.explained_entry`);
    this wrapper only names the loop and the explained action. The audit extras
    ride ``Park.evidence`` (the outcome's ``evidence`` key), the inputs and the
    ``(job_id, rule, action)`` identity unchanged.
    """
    return sweep_kit.explained_entry(job_id, rule, reason, loop=LOOP, action=ACTION_EXPLAINED, **evidence)


def _park_decision(job_id: str | None, rule: str, reason: str, **evidence: Any) -> sweep_kit.Decision:
    """The parked observation as a kit decision (the :func:`_explained_entry` twin).

    Same record the entry wrapper builds -- one Decision schema, the audit
    extras in ``Park.evidence`` -- so a sweep can carry the decision itself to
    the recorder.
    """
    return sweep_kit.Decision(
        loop=LOOP,
        rule=rule,
        action=ACTION_EXPLAINED,
        row={"job_id": job_id},
        inputs={"reason": reason},
        effect=sweep_kit.Park(action=ACTION_EXPLAINED, reason=reason, evidence=dict(evidence)),
    )


def _state_decision(job: Mapping[str, Any], *, outcome: str, updates: dict, expected: dict) -> sweep_kit.Decision:
    """The guarded state repair as a kit decision (22:26Z item 4, sweep 2).

    ``WriteFields`` is the WHAT; the inputs are byte-stable -- the
    ``record_closure_state`` handler reads ``updates``/``expected`` and the
    recorder dedupes on this exact identity.
    """
    return sweep_kit.Decision(
        loop=LOOP,
        rule=RULE_CLOSURE,
        action=ACT_RECORD_CLOSURE_STATE,
        row=dict(job),
        inputs={
            "repo": job.get("repo") or None,
            "status": job.get("status") or "needs-review",
            "reason": outcome,
            "updates": updates,
            "expected": expected,
        },
        effect=sweep_kit.WriteFields(action=ACT_RECORD_CLOSURE_STATE, updates=updates, expected=expected),
    )


def _submit_decision(
    job: Mapping[str, Any], *, outcome: str, route: dict, attempt: int, expected: dict
) -> sweep_kit.Decision:
    """The capped strong dispatch as a kit decision: ``SubmitReview`` on ``route``.

    The route the live handler sends is the one in ``inputs`` (byte-stable,
    full dict); the effect names the model id the review is asked through.
    """
    return sweep_kit.Decision(
        loop=LOOP,
        rule=RULE_CLOSURE,
        action=ACT_SUBMIT_STRONG_REVIEW,
        row=dict(job),
        inputs={
            "repo": job.get("repo") or None,
            "status": job.get("status") or "needs-review",
            "reason": outcome,
            "route": dict(route),
            "attempt": attempt,
            "expected": expected,
        },
        effect=sweep_kit.SubmitReview(
            action=ACT_SUBMIT_STRONG_REVIEW,
            route=str(route.get("model_id") or route.get("id") or ""),
            head=str(_result(job).get("head_sha") or ""),
            base=str(job.get("base_branch") or job.get("target_branch") or ""),
        ),
    )


def _close_decision(
    job: Mapping[str, Any],
    *,
    action: str,
    evidence: Mapping[str, Any],
    inputs: Mapping[str, Any],
    rule: str = RULE_CLOSURE,
) -> sweep_kit.Decision:
    """A settle as a kit decision: ``Close`` carries the evidence that justifies it.

    The close handlers read ``entry["outcome"]["evidence"]`` -- that read path
    is ``Close.evidence``'s outcome shape, byte-stable.
    """
    return sweep_kit.Decision(
        loop=LOOP,
        rule=rule,
        action=action,
        row=dict(job),
        inputs=dict(inputs),
        effect=sweep_kit.Close(action=action, evidence=dict(evidence)),
    )


def _empty_diff_decision(
    job: Mapping[str, Any], kids: Sequence[Mapping[str, Any]], *, git_proof: Any = None
) -> sweep_kit.Decision | None:
    """The 03:30Z settle for one row: a close decision, a park, or None (not this class).

    A review child that ended ``empty_diff`` (``hive.cp.failure_classes``) is
    the trigger; the close itself needs the GIT PROOF re-computed here -- head
    already in base, or tree-equal -- so one bad worker cannot close a real
    row. No proof (no port, no shas, an unreachable repo) is an observation
    with the child named in it: recorded, never closed, never a silent drop.
    """
    hit = [c for c in kids if isinstance(c, Mapping) and failure_classes.is_empty_diff_outcome(c)]
    if not hit:
        return None
    jid = _job_id(job)
    child = hit[-1]
    cres = _result(child)
    jres = _result(job)
    head = str(cres.get("head_sha") or jres.get("head_sha") or job.get("head_sha") or "")
    base = str(
        cres.get("base_sha")
        or jres.get("base_sha")
        or job.get("base_sha")
        or job.get("base_branch")
        or job.get("target_branch")
        or ""
    )
    cid = _job_id(child)

    def _record(reason: str, **outcome: Any) -> sweep_kit.Decision:
        return _park_decision(
            jid, RULE_EMPTY_DIFF, reason, closure="empty_diff_recorded", empty_diff_child=cid, **outcome
        )

    if not head or not base or git_proof is None:
        return _record("review child found nothing to review; not closed: git proof unavailable")
    try:
        fragment = git_proof(str(job.get("repo") or ""), head, base) or {}
    except Exception as exc:  # noqa: BLE001 - an unreachable repo is unknown, never a close
        LOGGER.warning("closure_sweep: empty-diff proof for %s failed: %s", jid[:12], exc)
        return _record("review child found nothing to review; not closed: git proof unavailable")
    proven = str(fragment.get("git_proven") or "")
    if proven not in (PROVEN_HEAD_IN_BASE, PROVEN_TREE_EQUAL):
        return _record(
            f"review child found nothing to review; not closed: git proof {proven or 'unavailable'}",
            git_proven=proven or None,
        )
    evidence = {
        "close_reason": "empty_diff",
        "git_proven": proven,
        "base_sha": base,
        "head_sha": head,
        "review_child": cid,
        "base_branch": str(job.get("target_branch") or job.get("base_branch") or ""),
    }
    return _close_decision(
        job,
        action=ACT_CLOSE_EMPTY_DIFF_PARENT,
        evidence=evidence,
        inputs={
            "repo": job.get("repo") or None,
            "status": job.get("status") or "needs-review",
            "reason": "empty_diff_close",
            "git_proven": evidence.get("git_proven"),
            "base_sha": evidence.get("base_sha"),
            "head_sha": evidence.get("head_sha"),
        },
    )


def _parent_via(get: Any) -> Callable[[str], tuple[dict | None, str]]:
    """The parent lookup of :func:`_settle_report_decision`: ``parent_id -> (row, why_untrusted)``.

    ``(row, "")`` is a parent the bus answered, ``(None, "")`` a parent the bus no longer has (a 404: ``bus_get``
    answers ``None`` only for that), ``(None, why)`` a read that failed or answered nonsense -- never "gone".
    One read per parent per sweep.
    """
    cache: dict[str, tuple[dict | None, str]] = {}

    def parent_of(parent_id: str) -> tuple[dict | None, str]:
        if parent_id in cache:
            return cache[parent_id]
        answer: tuple[dict | None, str]
        if get is None:
            answer = (None, "no bus read to look the parent up")
        else:
            try:
                payload = get(f"/v1/jobs/{parent_id}")
            except Exception as exc:  # noqa: BLE001 - a failed read is unknown, never "gone"
                answer = (None, f"parent read failed: {type(exc).__name__}: {exc}"[:200])
            else:
                if payload is None:
                    answer = (None, "")
                elif not isinstance(payload, Mapping):
                    answer = (None, "parent read did not answer an object")
                else:
                    job = payload.get("job") if isinstance(payload.get("job"), Mapping) else payload
                    status = str(job.get("status") or "").strip()
                    answer = (dict(job), "") if status else (None, "parent row carries no status")
        cache[parent_id] = answer
        return answer

    return parent_of


def _settle_report_decision(
    job: Mapping[str, Any], facts: Facts, *, settled: int, cap: int, hours: float
) -> sweep_kit.Decision | None:
    """The settle of one unowned report row: a close, a park naming why not, or ``None`` (not a report of this kind).

    The close needs ALL of: lane B nowhere (row, parent), a readable age past ``hours`` (every branch: a parent that
    failed a minute ago may still be retried), no live child (a trusted listing), and the doctor's own proof for the
    kind (see :data:`ACT_CLOSE_SETTLED_REPORT`). A parent or sample that cannot be read, a parent still in the chain
    (``done`` included), a child the doctor's guard keeps, a sample still failing: parked with the reason.
    """
    kind = str(job.get("kind") or "")
    if not kind.startswith(SETTLE_KINDS):
        return None
    jid = _job_id(job)

    def park(reason: str, **evidence: Any) -> sweep_kit.Decision:
        return _park_decision(
            jid, RULE_WAIT, f"not a closure candidate: report row settles with its parent; {reason}", **evidence
        )

    if bus_client.exclusion_reason(job) or supersede.lane_b.hit(job):
        return _park_decision(jid, RULE_LANE_B, "lane-B row: the lane-B session owns it")
    started = dc.row_started_at({**dict(job), "id": jid})
    if started is None:
        return park("age unknown")
    age = max(float(facts.now) - float(started), 0.0)
    age_hours = round(age / 3600.0, 2)
    if age < hours * 3600.0:
        # a constant reason: the age is evidence, never part of the decision's identity
        return park(f"younger than the settle age ({hours} h)", age_hours=age_hours)
    kids, kids_error = facts.kids_of(jid)
    if kids is None or kids_error:
        return park(f"children untrusted: {kids_error or 'no listing'}")
    live = [c for c in kids if isinstance(c, Mapping) and str(c.get("status") or "") not in _SETTLED_TERMINAL]
    if live:
        return park(f"live child {_job_id(live[0])} ({live[0].get('status')})", live_child=_job_id(live[0]))
    parent_id = str(job.get("parent_job_id") or "").strip()
    evidence: dict[str, Any] = {
        "report_kind": kind,
        "parent_job_id": parent_id or None,
        "age_hours": age_hours,
        "settle_after_hours": hours,
        "repo": job.get("repo") or None,
    }
    sample_id = ""
    if kind.startswith("triage:"):
        # the doctor's stale_triage_reason: PARENTLESS only, and only once the sampled failure has left failed
        if parent_id:
            return park("a triage report with a parent is not the doctor's settle")
        sample_id = dc.triage_sample_id(dict(job))
        if not sample_id:
            return park("no sampled failure id in the description")
        if facts.parent_of is None:
            return park("sample not readable: no job lookup")
        sample, why = facts.parent_of(sample_id)
        if why:
            return park(f"sampled failure {sample_id} not readable: {why}")
        evidence["sample_job_id"] = sample_id
        if sample is None:
            reason = SETTLED_TRIAGE_SAMPLE_GONE
        else:
            sample_status = str(sample.get("status") or "")
            if sample_status in _TRIAGE_STILL_FAILING:
                return park(f"sampled failure {sample_id} is still {sample_status}", sample_job_id=sample_id)
            reason = SETTLED_TRIAGE_SAMPLE_LEFT
            evidence["sample_status"] = sample_status
    else:
        # a review child: the doctor settles it only through its parent (never a parentless one)
        if not parent_id:
            return park("a review row with no parent is not the doctor's settle")
        if facts.parent_of is None:
            return park("parent not readable: no parent lookup")
        parent, why = facts.parent_of(parent_id)
        if why:
            return park(f"parent {parent_id} not readable: {why}")
        if parent is None:
            reason = SETTLED_PARENT_MISSING
        else:
            if bus_client.exclusion_reason(parent) or supersede.lane_b.hit(parent):
                return _park_decision(jid, RULE_LANE_B, "lane-B parent: the lane-B session owns it")
            status = str(parent.get("status") or "")
            if status not in _SETTLED_TERMINAL:
                return park(f"parent {parent_id} is {status}")
            guard = dc.superseded_child_reason(dict(job), dict(parent))
            if not guard:
                return park(f"the doctor's guard keeps this child: parent {parent_id} ({status}) may still adopt it")
            reason = SETTLED_PARENT_TERMINAL
            evidence["parent_status"] = status
            evidence["doctor_reason"] = guard[:300]
    if settled >= cap:
        return park("deferred: the settle cap is spent", deferred=True)
    evidence["close_reason"] = reason
    return _close_decision(
        job,
        action=ACT_CLOSE_SETTLED_REPORT,
        rule=RULE_SETTLE_REPORT,
        evidence=evidence,
        inputs={
            "repo": job.get("repo") or None,
            "status": job.get("status") or "needs-review",
            "reason": reason,
            "report_kind": kind,
            "parent_job_id": parent_id or None,
            "sample_job_id": sample_id or None,
            "expected": {key: _result(job).get(key) for key in GUARDED_FIELDS},
        },
    )


def _delivered(row: Mapping[str, Any]) -> str:
    res = _result(row)
    return str(res.get("head_sha") or res.get("remote_sha") or row.get("head_sha") or "").strip().lower()


def _branch_index(rows: Sequence[Mapping[str, Any]], listing: Sequence[Mapping[str, Any]]) -> dict:
    """``(repo, head_branch) -> [delivery rows]``: the rows a superseding owner is looked for in."""
    seen: dict[str, dict] = {}
    for row in [*listing, *rows]:
        if isinstance(row, Mapping) and _job_id(row) and row.get("head_branch"):
            seen[_job_id(row)] = dict(row)
    index: dict[tuple[str, str], list[dict]] = {}
    for row in seen.values():
        if str(row.get("kind") or "").startswith(("review", "verify")):
            continue
        index.setdefault((str(row.get("repo") or ""), str(row["head_branch"])), []).append(row)
    return index


def _newer_owner(job: Mapping[str, Any], index: Mapping[tuple[str, str], list]) -> dict | None:
    """The newest open delivery row on ``job``'s branch, started after it, that delivers a different head."""
    jid, head = _job_id(job), _delivered(job)
    key = (str(job.get("repo") or ""), str(job.get("head_branch") or ""))
    started = (_row_started(job), jid)
    owners = [
        row
        for row in index.get(key, ())
        if _job_id(row) != jid
        and str(row.get("status") or "") in _OWNER_STATUSES
        and (_row_started(row), _job_id(row)) > started
        and _delivered(row)
        and _delivered(row) != head
    ]
    return max(owners, key=lambda r: (_row_started(r), _job_id(r)), default=None)


def _cached_tip_proof(repo: str, branch: str, head: str, *, now: float) -> dict | None:
    hit = _TIP_PROOFS.get((repo, branch, head))
    if hit is None or now - hit[0] > SUPERSEDED_PROOF_TTL_S:
        return None
    return hit[1]


def _superseded_decision(
    job: Mapping[str, Any], owner: Mapping[str, Any], *, git_proof: Any, now: float = 0.0, cached: dict | None = None
) -> sweep_kit.Decision:
    """The superseded settle for one row: a close decision, or a park naming why it stays open."""
    jid, head, branch = _job_id(job), _delivered(job), str(job.get("head_branch") or "")
    owner_id, owner_head = _job_id(owner), _delivered(owner)

    def _record(reason: str, **outcome: Any) -> sweep_kit.Decision:
        return _park_decision(
            jid, RULE_SUPERSEDED, reason, closure="superseded_recorded", superseded_by=owner_id, **outcome
        )

    prove = getattr(git_proof, "branch_tip", None)
    if cached is not None:
        fragment = cached
    elif prove is None or not head:
        return _record("a newer row owns the branch; not closed: git proof unavailable")
    else:
        answer = prove(str(job.get("repo") or ""), head, branch)
        fragment = answer or {}
        if answer is not None:
            # only an answer is remembered: an unreachable host is asked again next tick
            _TIP_PROOFS[(str(job.get("repo") or ""), branch, head)] = (float(now), dict(answer))
    proven, tip = str(fragment.get("git_proven") or ""), str(fragment.get("branch_tip") or "")
    if proven != PROVEN_HEAD_IN_TIP:
        return _record(f"a newer row owns the branch; not closed: git proof {proven or 'unavailable'}", branch_tip=tip)
    if tip != owner_head:
        # the tip is nobody's delivery we can see (a refresh push, a newer row outside the window): unknown owner
        return _record("the branch tip is not the newer row's delivered head; not closed", branch_tip=tip)
    return _close_decision(
        job,
        action=ACT_CLOSE_SUPERSEDED,
        evidence={
            "close_reason": "superseded_on_branch",
            "git_proven": proven,
            "head_sha": head,
            "branch_tip": tip,
            "head_branch": branch,
            "superseded_by": owner_id,
            "superseded_by_status": str(owner.get("status") or ""),
        },
        inputs={
            "repo": job.get("repo") or None,
            "status": job.get("status") or "needs-review",
            "reason": "superseded_on_branch",
            "head_sha": head,
            "branch_tip": tip,
            "superseded_by": owner_id,
        },
    )


def _done_candidates(rows: Sequence[Mapping[str, Any]]) -> list[dict]:
    """The done rows the lifecycle still holds in a review/merge phase (the superseded-done settle's queue).

    Lifecycle rows only (a ``state`` is what says "delivered, unmerged"): the bus listing of done rows is the whole
    history. Report kinds, rows without a branch or id, and lane B are never candidates.
    """
    out: list[dict] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        jid = _job_id(row)
        if not jid or jid in seen:
            continue
        seen.add(jid)
        if str(row.get("status") or "") != "done" or str(row.get("state") or "") not in DONE_DELIVERED_STATES:
            continue
        if not row.get("head_branch") or str(row.get("kind") or "").startswith(("review", "verify", "triage")):
            continue
        if row.get("lane_b_excluded") is True or dc.is_lane_b(dict(row)) or bus_client.exclusion_reason(row):
            continue
        out.append(dict(row))
    return sorted(out, key=lambda r: (_row_started(r), _job_id(r)))


def _superseded_done_decision(
    job: Mapping[str, Any], owner: Mapping[str, Any], *, git_proof: Any, now: float = 0.0, cached: dict | None = None
) -> sweep_kit.Decision:
    """The superseded settle for one DONE row: the same branch proof, plus "the tip is not in the target".

    A tip already in the target means this row is merged (the lifecycle settles it): never cancelled here. Every
    answer short of both proofs is a park naming why the row stays.
    """
    base = _superseded_decision(job, owner, git_proof=git_proof, now=now, cached=cached)
    jid = _job_id(job)
    if base.action != ACT_CLOSE_SUPERSEDED:
        # the park path: the done row keeps its own rule and its own word
        evidence = dict(base.effect.evidence) if isinstance(base.effect, sweep_kit.Park) else {}
        evidence["closure"] = "superseded_done_recorded"
        return dataclasses.replace(
            base,
            rule=RULE_SUPERSEDED_DONE,
            effect=sweep_kit.Park(action=ACTION_EXPLAINED, reason=base.effect.reason, evidence=evidence),
        )
    evidence = dict(base.effect.evidence)

    def _record(reason: str, **outcome: Any) -> sweep_kit.Decision:
        return _park_decision(
            jid,
            RULE_SUPERSEDED_DONE,
            reason,
            closure="superseded_done_recorded",
            superseded_by=evidence["superseded_by"],
            branch_tip=evidence["branch_tip"],
            **outcome,
        )

    target = str(job.get("target_branch") or job.get("base_branch") or "").strip()
    prove = getattr(git_proof, "tip_unmerged", None)
    if not target:
        return _record("a newer row owns the branch; not closed: no target branch")
    if prove is None:
        return _record("a newer row owns the branch; not closed: target proof unavailable")
    answer = prove(str(job.get("repo") or ""), evidence["branch_tip"], target)
    if answer is None:
        return _record("a newer row owns the branch; not closed: target proof unavailable")
    if answer is not True:
        return _record("the branch tip is already in the target; the row is merged, not superseded")
    evidence.update(tip_proven=PROVEN_TIP_UNMERGED, target_branch=target, status="done")
    return dataclasses.replace(
        base,
        action=ACT_CLOSE_SUPERSEDED_DONE,
        inputs={**base.inputs, "status": "done", "reason": "superseded_done_on_branch", "target": target},
        effect=sweep_kit.Close(action=ACT_CLOSE_SUPERSEDED_DONE, evidence=evidence),
    )


class _GitProof:
    """The repository proofs on one git port: called, the empty-diff proof; ``branch_tip``, the superseded one."""

    def __init__(self, port: Any, prove: Any) -> None:
        self._port = port
        self._prove = prove

    @property
    def port(self) -> Any:
        """The ``run_git`` port itself: the supersession pass reads its own git facts through it."""
        return self._port

    def __call__(self, repo: str, head_sha: str, base: str) -> dict | None:
        return self._prove(repo, head_sha, base)

    def branch_tip(self, repo: str, head_sha: str, branch: str) -> dict | None:
        """``{"branch_tip", "git_proven"}`` for ``head_sha`` against ``refs/heads/<branch>``; ``None`` = unknown.

        ``git_proven`` is :data:`PROVEN_HEAD_IN_TIP` only when the tip is a different commit that contains the
        head; the head being the tip is ``head_is_tip`` and a tip that does not contain it is ``refuted``.
        """
        try:
            code, out, _err = self._port.run_git(repo, "rev-parse", "--verify", "-q", f"refs/heads/{branch}")
            tip = (out or "").strip().lower()
            if code != 0 or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", tip):
                return None
            if tip == str(head_sha).strip().lower():
                return {"branch_tip": tip, "git_proven": "head_is_tip"}
            code, _out, _err = self._port.run_git(repo, "merge-base", "--is-ancestor", head_sha, tip)
            if code == 0:
                return {"branch_tip": tip, "git_proven": PROVEN_HEAD_IN_TIP}
            if code == 1:
                return {"branch_tip": tip, "git_proven": "refuted"}
            return None
        except Exception:  # noqa: BLE001 - transport failure is an unknown fact
            return None

    def tip_unmerged(self, repo: str, tip: str, target: str) -> bool | None:
        """``True`` when ``tip`` is NOT an ancestor of ``refs/heads/<target>``, ``False`` when it is, ``None`` = unknown."""
        try:
            code, _out, _err = self._port.run_git(repo, "merge-base", "--is-ancestor", tip, f"refs/heads/{target}")
        except Exception:  # noqa: BLE001 - transport failure is an unknown fact
            return None
        if code == 1:
            return True
        if code == 0:
            return False
        return None


def git_proof_via(port: Any) -> Any:
    """The empty-diff proof callable built on a git port (``run_git(repo, *args)``).

    ``git merge-base --is-ancestor <head> <base>`` proves "head is ancestor of
    base"; ``git diff --quiet <base> <head>`` proves "tree-equal"; both failing
    is ``refuted`` (the empty-diff claim was wrong -- the row stays open). An
    unreachable repository (or any port error) is ``None``: the fact is
    unknown and nothing is ever closed on it.
    """

    def prove(repo: str, head_sha: str, base: str) -> dict | None:
        try:
            code, _out, _err = port.run_git(repo, "merge-base", "--is-ancestor", head_sha, base)
            if code == 0:
                return {"git_proven": PROVEN_HEAD_IN_BASE}
            if code != 1:
                return None
            code, _out, _err = port.run_git(repo, "diff", "--quiet", base, head_sha)
            if code == 0:
                return {"git_proven": PROVEN_TREE_EQUAL}
            if code == 1:
                return {"git_proven": "refuted"}
            return None
        except Exception:  # noqa: BLE001 - transport failure is an unknown fact
            return None

    return _GitProof(port, prove)


def _annotate_decision(job: Mapping[str, Any], *, label: Mapping[str, Any]) -> sweep_kit.Decision:
    """A one-key ``doctor_next`` write as a kit decision (labels-only: the pass diagnoses, never acts)."""
    updates = {dc.DOCTOR_NEXT_KEY: dict(label)}
    expected = {key: _result(job).get(key) for key in GUARDED_FIELDS}
    return sweep_kit.Decision(
        loop=LOOP,
        rule=RULE_ANNOTATE,
        action=ACT_RECORD_CLOSURE_STATE,
        row=dict(job),
        inputs={
            "repo": job.get("repo") or None,
            "status": job.get("status") or "needs-review",
            "reason": str(label.get("reason") or ""),
            "updates": updates,
            "expected": expected,
        },
        effect=sweep_kit.WriteFields(action=ACT_RECORD_CLOSURE_STATE, updates=updates, expected=expected),
    )


def _annotate_decisions(
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    skip: set[str] | None = None,
) -> list[sweep_kit.Decision]:
    """Row 16's tail: the doctor_next annotation (standing decisions + the age rule).

    ``run_closure_sweep`` labelled every needs-review row the closure did not
    act on, so no listed row reads ``doctor_next: None`` past its first sweep,
    and a label that stood past the age limit became the orchestrator's
    decision request. This is that pass as loop entries (the ``record_closure_state``
    handler writes them, compare-and-set on :data:`GUARDED_FIELDS`):

    * an unlabelled needs-review row gets the shared core's standing label
      (:func:`hive.workers.doctor_closure.doctor_next_for` with no lifecycle
      context -- the report kinds read ``report_row``/``triage_report``, an
      ordinary work row ``waiting``), ``since`` stamped;
    * a STORED label is never recomputed -- the lifecycle owns its words. The
      age rule (:func:`hive.workers.doctor_author_gap.enforce_age` /
      :func:`~hive.workers.doctor_author_gap.enforce_progress`, the pure core
      of ``Runner.age``/Part F) runs on it alone: a waiting label owned by
      author/doctor that stood past ``MAX_AGE_SEC`` with no doctor action
      becomes the orchestrator's one-line decision request, ``since`` kept.
      The pass holds no progress ledger, so the no-progress clock only starts
      when the author-gap runner sees the head;
    * the doctor's own write rule: only a ``needs-review`` row is written (a
      PATCH of a terminal row stamps a new ``ended_at``), a report row only
      when ``dc.ANNOTATE_REPORTS``, and never a lane-B row;
    * ``skip`` are the rows the lifecycle wrote or dispatched this tick.

    One key per write; the pass is a diagnosis, never an action.
    """
    if str(os.environ.get(ANNOTATE_MODE_ENV) or "").strip().lower() == "off":
        return []
    handled = {str(j) for j in (skip or ()) if str(j or "").strip()}
    out: list[sweep_kit.Decision] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        jid = _job_id(row)
        if not jid or jid in seen or jid in handled:
            continue
        seen.add(jid)
        if str(row.get("status") or "") != "needs-review":
            continue  # the doctor's write rule: never PATCH a terminal row
        if dc.is_lane_b(row):
            continue
        if dc.is_report(row) and not dc.ANNOTATE_REPORTS:
            continue
        res = _result(row)
        stored = res.get(dc.DOCTOR_NEXT_KEY)
        if stored is None:
            nxt = dc.with_since(dc.doctor_next_for(dict(row), {}), None, now=now)
        elif isinstance(stored, dict):
            # the age rule on the STORED label only (never recomputed here)
            nxt = dag.enforce_age(stored, dict(row), {}, now=now)
            if nxt is stored:
                nxt = dag.enforce_progress(nxt, dict(row), {}, now=now)
            if nxt is stored or dc.same_next(stored, nxt):
                continue
        else:
            continue  # a malformed label heals on the lifecycle's next write
        if nxt is None:
            continue
        out.append(_annotate_decision(row, label=nxt))
    return out


def annotate_entries(
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    skip: set[str] | None = None,
) -> list[dict]:
    """The annotation pass as loop entries (the shape the recorder knows)."""
    return [d.as_entry() for d in _annotate_decisions(rows, now=now, skip=skip)]


def updates_for(row: Mapping[str, Any], outcome: str, new_state: dict[str, Any] | None, *, now: float) -> dict:
    """The result writes one closure decision makes (the doctor's per-row block).

    ``review_state`` when the decision carried one, ``merge_ready`` only on a
    strong approve this sweep proved (cleared when the head moved past an old
    approval), ``doctor_next`` when the label changed. Everything else the
    doctor's sweep wrote (SLO, lead times, author-gap aging) stays its own
    port.
    """
    res = _result(row)
    updates: dict[str, Any] = {}
    if new_state is not None:
        updates["review_state"] = new_state
    probe = {**row, "result": {**res, **updates}}
    ready = dc.merge_ready_for(probe, now=now) if outcome == "strong_approved" else None
    if ready is not None:
        if not dc.same_merge_ready(res.get(dc.MERGE_READY_KEY), ready):
            updates[dc.MERGE_READY_KEY] = ready
    elif res.get(dc.MERGE_READY_KEY):
        updates[dc.MERGE_READY_KEY] = None
    ctx = {"closure": outcome}
    if ready is not None:
        ctx["merge_ready"] = ready
    nxt = dc.with_since(dc.doctor_next_for(probe, ctx), res.get(dc.DOCTOR_NEXT_KEY), now=now)
    if nxt is not None and not dc.same_next(res.get(dc.DOCTOR_NEXT_KEY), nxt):
        updates[dc.DOCTOR_NEXT_KEY] = nxt
    return updates


def _candidate_gap(job: Mapping[str, Any]) -> str:
    """Why a listed row is not a closure candidate ('' when it is)."""
    if dc.is_report(dict(job)):
        return "report row settles with its parent"
    if dc.dr.is_empty_delivery(dict(job)):
        return "empty delivery"
    if not dc.dr.delivered_head(dict(job)):
        return "no delivered head"
    return ""


def _children_for(job_id: str, window: Sequence[Mapping[str, Any]], get: Any) -> tuple[list[dict] | None, str]:
    """The row's review children, or ``(None, why)`` when the listing cannot be trusted.

    The full listing is the point: the tick's window can miss an older review
    child, and a child the sweep cannot see looks exactly like "no review yet"
    -- the row would be charged for a duplicate review. A truncated or failed
    listing is therefore NEVER advanced on.
    """
    kids = [dict(c) for c in window]
    if get is None:
        return kids, ""
    try:
        payload = get(f"/v1/jobs?parent_job_id={job_id}&limit=1000")
    except Exception as exc:  # noqa: BLE001 - a failed read costs only this row
        return None, f"children listing failed: {type(exc).__name__}: {exc}"
    if payload is None:
        # ``bus_get`` answers ``None`` for a 404. That is a FAILED listing,
        # not an empty one: a hidden child is a duplicate review.
        return None, "children listing answered nothing (404); never advance"
    if not isinstance(payload, Mapping):
        return None, "children listing did not answer a {jobs: [...]} object"
    listed = [dict(r) for r in payload.get("jobs") or () if isinstance(r, Mapping)]
    total = payload.get("total")
    if isinstance(total, int) and total > len(listed):
        return None, f"children listing truncated ({len(listed)} of {total}); never advance"
    seen = {_job_id(c) for c in kids}
    for child in listed:
        cid = _job_id(child)
        if cid and cid not in seen:
            kids.append(child)
            seen.add(cid)
    return kids, ""


def _roster_pick() -> Any:
    """The cross-family pick the doctor used, health/load left to the ledger.

    Codex is never picked automatically (``codex_worker_online=None`` fails
    its gate closed): it stays the operator's gated last resort. The strength
    floors only apply when the review policy is on, exactly as the doctor's
    ``tier`` argument behaves.
    """
    roster = review_queue.load_roster()
    policy_on = review_policy.enabled()

    def pick(row: dict[str, Any]) -> list[dict]:
        return review_queue.pick_reviewers(
            dc.author_of(row),
            roster,
            automatic=True,
            repo=row.get("repo"),
            lane=review_queue.LANE_BULK,
            codex_worker_online=None,
            tier=review_policy.tier_of(row) if policy_on else None,
        )

    return pick


class _CapturedSubmit:
    """The decide's submit seam: records what WOULD be sent, never sends it.

    ``closure_one`` is run with ``dry_run=False`` so its own cap bookkeeping
    answers ``strong_review_capped`` exactly as the doctor's live sweep does;
    the recorded route is what the live handler executes (and re-decides for
    itself first).
    """

    def __init__(self) -> None:
        self.calls: list[tuple[dict, int]] = []

    def __call__(self, row: dict, route: dict, attempt: int) -> str:
        self.calls.append(({**route}, int(attempt)))
        return ""


@dataclass(frozen=True)
class Facts:
    """The per-row facts a decision needs that deciding cannot learn alone.

    ``kids_of(job_id)`` answers ``(children, why_untrusted)`` exactly as the
    tick's guarded children listing does; ``branches`` is the superseded
    settle's owner index and ``done_rows`` its done-row queue. With these
    answers fixed, the decision per row is a pure function of the rows -- the
    decision-log replay's whole claim (22:26Z item 4, sweep 2).
    """

    kids_of: Callable[[str], tuple[list[dict] | None, str]]
    parent_of: Callable[[str], tuple[dict | None, str]] | None = None
    branches: Mapping[Any, Sequence[Mapping[str, Any]]] = field(default_factory=dict)
    done_rows: Sequence[Mapping[str, Any]] = ()
    pick: Any = None
    git_proof: Any = None
    now: float = 0.0
    cap: int = 0


def decisions_for(
    queue: Sequence[Mapping[str, Any]],
    decided: set[str],
    facts: Facts,
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    """The kit-shaped decide: one typed :class:`sweep_kit.Decision` per row.

    Pure (22:26Z item 4 -- the sweep is ON ``hive/cp/sweep_kit.py``): the
    seams a row's answer needs (its children, the owner index, the git
    proofs, the roster pick) are injected in ``facts``; with their answers
    fixed the decision set is a deterministic function of the rows -- exactly
    what the decision-log replay reproduces.
    """
    summary: dict[str, Any] = {
        "scanned": len(queue),
        "acted": 0,
        "explained": 0,
        "submitted": 0,
        "capped": 0,
        "already_decided": 0,
        "malformed": 0,
        "errors": 0,
        "by_outcome": {},
        "acted_or_explained": 0,
        "annotated": 0,
        "empty_diff_closed": 0,
        "empty_diff_recorded": 0,
        "superseded_closed": 0,
        "superseded_recorded": 0,
        "superseded_done_closed": 0,
        "superseded_done_recorded": 0,
        "report_settled_closed": 0,
        "report_settled_deferred": 0,
        "no_bus_copy": 0,
        "unexplained": [],
    }
    decisions: list[sweep_kit.Decision] = []
    submitted = 0
    superseded_proofs = 0
    settle_age_h = settle_hours()
    # the per-tick cap and what is left of this loop's own hourly cap: the smaller one bounds the closes of this sweep
    settle_room = min(settle_cap(), max(settle_hourly_cap() - _settled_in_last_hour(float(facts.now)), 0))

    for job in queue:
        jid = _job_id(job)
        if not jid:
            summary["malformed"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(
                _park_decision(None, RULE_MALFORMED, "needs-review row has no id", outcome="left in place")
            )
            continue
        if jid in decided:
            summary["already_decided"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_park_decision(jid, RULE_ALREADY_DECIDED, "executed live decision within the seen window"))
            continue
        if dc.is_lane_b(job):
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_park_decision(jid, RULE_LANE_B, "lane-B row: the lane-B session owns it"))
            continue
        if not _bus_copy(job):
            # a lifecycle copy (the listing did not carry the row): nothing is decided or written on it
            summary["no_bus_copy"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_park_decision(jid, RULE_WAIT, "no bus copy of the row this tick; nothing decided"))
            continue
        gap = _candidate_gap(job)
        if gap and dc.is_report(dict(job)):
            # the report row nobody owns (2026-11-14): settle it with evidence, or say why it waits
            settled_report = _settle_report_decision(
                job, facts, settled=summary["report_settled_closed"], cap=settle_room, hours=settle_age_h
            )
            if settled_report is not None:
                if settled_report.action == ACT_CLOSE_SETTLED_REPORT:
                    summary["report_settled_closed"] += 1
                    summary["acted"] += 1
                else:
                    summary["explained"] += 1
                    if (settled_report.effect.evidence or {}).get("deferred"):
                        summary["report_settled_deferred"] += 1
                summary["acted_or_explained"] += 1
                decisions.append(settled_report)
                continue
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_park_decision(jid, RULE_WAIT, f"not a closure candidate: {gap}"))
            continue
        kids, kids_error = facts.kids_of(jid)
        if kids_error:
            if gap:
                # a gap row never needed its children before this settle existed:
                # its explanation is still the answer when they cannot be read
                summary["explained"] += 1
                summary["acted_or_explained"] += 1
                decisions.append(_park_decision(jid, RULE_WAIT, f"not a closure candidate: {gap}"))
                continue
            summary["errors"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_park_decision(jid, RULE_ERROR, kids_error, closure="children_untrusted"))
            LOGGER.warning("closure_sweep: %s: %s", jid[:12], kids_error)
            continue
        # The 03:30Z empty-diff settle runs before the lifecycle: a row whose
        # review found nothing to review is CLOSED (or recorded) here and
        # never reaches closure_one -- "empty delivery" rows are exactly this
        # class, so the hook pre-empts their gap explanation.
        settled = _empty_diff_decision(job, kids, git_proof=facts.git_proof)
        if settled is not None:
            if settled.action == ACT_CLOSE_EMPTY_DIFF_PARENT:
                summary["empty_diff_closed"] += 1
                summary["acted"] += 1
            else:
                summary["empty_diff_recorded"] += 1
                summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(settled)
            continue
        owner = _newer_owner(job, facts.branches)
        cached = (
            _cached_tip_proof(
                str(job.get("repo") or ""), str(job.get("head_branch") or ""), _delivered(job), now=facts.now
            )
            if owner is not None
            else None
        )
        if owner is not None and (cached is not None or superseded_proofs < SUPERSEDED_PROOFS_PER_TICK):
            if cached is None:
                superseded_proofs += 1
            settled = _superseded_decision(job, owner, git_proof=facts.git_proof, now=float(facts.now), cached=cached)
            if settled.action == ACT_CLOSE_SUPERSEDED:
                summary["superseded_closed"] += 1
                summary["acted"] += 1
                summary["acted_or_explained"] += 1
                decisions.append(settled)
                continue
            # recorded, not closed: the row still gets its ordinary closure decision below
            summary["superseded_recorded"] += 1
            decisions.append(settled)
        if gap:
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_park_decision(jid, RULE_WAIT, f"not a closure candidate: {gap}"))
            continue
        expected = {key: _result(job).get(key) for key in GUARDED_FIELDS}
        capture = _CapturedSubmit()
        try:
            outcome, new_state = dc.closure_one(
                job,
                children=kids,
                pick=facts.pick,
                submit=capture,
                now=float(facts.now),
                allow_submit=submitted < facts.cap,
                dry_run=False,
                direct=None,
            )
        except Exception as exc:  # noqa: BLE001 - one row never stops the sweep
            summary["errors"] += 1
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(
                _park_decision(jid, RULE_ERROR, f"closure_one raised {type(exc).__name__}", error=str(exc)[:300])
            )
            LOGGER.warning("closure_sweep: closure_one %s raised %s: %s", jid[:12], type(exc).__name__, exc)
            continue
        summary["by_outcome"][outcome] = summary["by_outcome"].get(outcome, 0) + 1
        if outcome == "strong_review_requested" and capture.calls:
            route, attempt = capture.calls[-1]
            submitted += 1
            summary["submitted"] += 1
            summary["acted"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_submit_decision(job, outcome=outcome, route=route, attempt=attempt, expected=expected))
            continue
        if outcome == "strong_review_capped":
            summary["capped"] += 1
        updates = updates_for(job, outcome, new_state, now=float(facts.now))
        if updates:
            summary["acted"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_state_decision(job, outcome=outcome, updates=updates, expected=expected))
        else:
            summary["explained"] += 1
            summary["acted_or_explained"] += 1
            decisions.append(_park_decision(jid, RULE_WAIT, outcome, closure=outcome))

    # The superseded settle for DONE rows (2026-11-11): the queue above is needs-review only, so a done row the
    # lifecycle still holds in merge_ready at a head its branch moved past stayed there for ever. Same owner rule,
    # same proof budget and cache; the close is its own action (inert until allow-listed).
    for job in facts.done_rows:
        owner = _newer_owner(job, facts.branches)
        if owner is None:
            continue
        key = (str(job.get("repo") or ""), str(job.get("head_branch") or ""), _delivered(job))
        cached = _cached_tip_proof(*key, now=facts.now)
        if cached is None and superseded_proofs >= SUPERSEDED_PROOFS_PER_TICK:
            continue
        if cached is None:
            superseded_proofs += 1
        settled = _superseded_done_decision(job, owner, git_proof=facts.git_proof, now=float(facts.now), cached=cached)
        if settled.action == ACT_CLOSE_SUPERSEDED_DONE:
            summary["superseded_done_closed"] += 1
            summary["acted"] += 1
        else:
            summary["superseded_done_recorded"] += 1
        decisions.append(settled)

    # Row 16's tail: the label pass for rows the lifecycle does not map
    # (standing decisions + the age rule). Rows this tick wrote or dispatched
    # keep the lifecycle's own words.
    handled = {
        str(d.job_id)
        for d in decisions
        if d.job_id
        and d.action
        in (
            ACT_RECORD_CLOSURE_STATE,
            ACT_SUBMIT_STRONG_REVIEW,
            ACT_CLOSE_EMPTY_DIFF_PARENT,
            ACT_CLOSE_SUPERSEDED,
            ACT_CLOSE_SETTLED_REPORT,
        )
    }
    try:
        annotated = _annotate_decisions([j for j in queue if _bus_copy(j)], now=float(facts.now), skip=handled)
    except Exception as exc:  # noqa: BLE001 - the label pass never stops the sweep
        annotated = []
        summary["errors"] = summary.get("errors", 0) + 1
        LOGGER.warning("closure_sweep: annotate pass failed: %s", exc)
    decisions.extend(annotated)
    summary["annotated"] = len(annotated)

    return decisions, summary


#: the actions that are observations (the recorder never executes them): everything else is work
_OBSERVATIONS = frozenset({"decided", "wait", "ask_human", "decision_pending", ""})
#: the refresh cap's window (the merge train's own: ``merge_train.REFRESH_CAP_WINDOW_S``)
_REFRESH_WINDOW_S = 86400.0


async def ledger_routes(conn: Any, now: float) -> tuple[list[Any], bool] | None:
    """``(routes, engine_ok)``: the roster merged with the ledger, the open circuit breakers folded in.

    The reviewer loop's own assembly (also what :mod:`hive.cp.escalation` picks from). ``None`` when no route can
    be built (an empty roster): the caller records "no route" and bypasses nothing.
    """
    import importlib

    routes_mod = importlib.import_module("hive.cp.routes")
    ledger = await routes_mod.ledger_rows(conn)
    routes = routes_mod.merge_ledger(routes_mod.routes_from_roster(), ledger)
    if not routes:
        return None
    try:
        opened = await routes_mod.open_breakers(conn, now)
    except Exception:  # noqa: BLE001 - an unreadable breaker ledger is this pass's sample alone
        opened = {}
    if opened:
        owners = routes_mod.launch_owners(routes)
        routes = [
            dataclasses.replace(
                route,
                saturated_until=max(
                    float(route.saturated_until or 0.0), routes_mod.breaker_until(route, opened, owners)
                ),
            )
            for route in routes
        ]
    try:
        engine_ok = await importlib.import_module("hive.cp.gpu_slots").engine_has_room()
    except Exception:  # noqa: BLE001 - unreadable metrics fail open, as the reviewer loop's do
        engine_ok = True
    return routes, engine_ok


async def _ledger_review_pick(conn: Any, now: float) -> Any:
    """The age-escalation's route pick: the reviewer loop's own, over the routes ledger.

    The same pieces ``runner.decide_reviewer`` assembles -- the roster merged with the ledger, the open circuit
    breakers, the engine's room -- and the loop's own ``decide`` (the author-family block, the tier floor, the
    budget gate, headroom), so an escalated review is exactly the review the reviewer loop would have asked for
    with a free slot. ``None`` when no route can be built (an empty roster, an unreadable ledger): the escalation
    is then recorded as "no route" and bypasses nothing.
    """
    import importlib

    reviewer = importlib.import_module("hive.cp.reviewer")
    runner = importlib.import_module("hive.cp.runner")
    routes_mod = importlib.import_module("hive.cp.routes")
    built = await ledger_routes(conn, now)
    if built is None:
        return None
    routes, engine_ok = built
    loop = reviewer.ReviewerLoop(mode="dry_run")
    state = {"routes": routes}

    def pick(row: Mapping[str, Any]) -> dict | None:
        delivered = str(row.get("delivered_head") or row.get("head_sha") or "")
        review_row = reviewer.ReviewRow.from_job(
            {
                "id": row.get("job_id") or row.get("id"),
                "repo": row.get("repo"),
                "head_branch": row.get("head_branch"),
                "head_sha": delivered,
                "claimed_model": runner.review_author(row, {}) or None,
                "complexity": row.get("complexity"),
                "files_changed": row.get("files_changed"),
                "result": {"head_sha": delivered} if delivered else {},
            }
        )
        decision = loop.decide(review_row, state["routes"], now=now, engine_ok=engine_ok)
        if decision.action != "submit_review" or not (decision.inputs or {}).get("route"):
            return None
        chosen = decision.inputs["route"]
        # one pass must not send every escalated review to the same route
        state["routes"] = [
            routes_mod.with_in_flight(r, r.in_flight + 1) if r.id == chosen else r for r in state["routes"]
        ]
        return dict(decision.inputs)

    return pick


#: how far back an executed supersession close still has its review children followed up
_CLOSE_FOLLOWUP_WINDOW_S = 86400.0


async def _closed_by_supersession(conn: Any, *, now: float) -> dict[str, str]:
    """``parent job id -> kind`` of the supersession closes this loop EXECUTED in the last day.

    The review children of such a parent are cancelled on a later tick, once the bus has confirmed the close: the
    child's handler re-reads the parent and refuses unless it is cancelled with this reason.
    """
    try:
        cursor = await conn.execute(
            "SELECT job_id, rule, outcome_json FROM decisions WHERE loop = ? AND action = ? AND mode = 'live' "
            "AND created_at >= ? ORDER BY created_at DESC",
            (LOOP, supersede.ACT_CLOSE, float(now) - _CLOSE_FOLLOWUP_WINDOW_S),
        )
        fetched = cursor.fetchall()
        if hasattr(fetched, "__await__"):
            fetched = await fetched
    except Exception as exc:  # noqa: BLE001 - an unread history only means no follow-up this tick
        LOGGER.warning("closure_sweep: supersession closes not read: %s", exc)
        return {}
    out: dict[str, str] = {}
    for job_id, rule, outcome_json in fetched or ():
        try:
            outcome = outcome_json if isinstance(outcome_json, Mapping) else json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        kind = str(rule or "").removeprefix(supersede.RULE_SUPERSEDED)
        if (
            isinstance(outcome, Mapping)
            and outcome.get("executed") is True
            and job_id
            and kind in supersede.CLOSE_KINDS
        ):
            out.setdefault(str(job_id), kind)  # newest first: a repeated close keeps its latest
    return out


def _bus_lane_kind_capable(cfg: supersede.Config, get: Any) -> bool:
    """Whether the bus advertises the ``already_in_lane_target`` kind (the order-trap probe); False on ANY doubt.

    Asked only when the kind's switch is on and a repository is on its allow-list (otherwise the answer cannot
    matter and the bus is not called). ``GET /v1/version`` of a bus without the kind has no ``capabilities`` (or
    a list without it); a 404 (``None``), a transport failure or a malformed body are all "not capable".
    """
    if not (cfg.lane_kind_on and cfg.lane_kind_repos) or get is None:
        return False
    try:
        return supersede.bus_lane_kind_capable(get(supersede.BUS_VERSION_PATH))
    except Exception as exc:  # noqa: BLE001 - an unreadable bus is not a capable one
        LOGGER.warning("closure_sweep: supersede: bus capability probe failed: %s: %s", type(exc).__name__, exc)
        return False


def executed_attempts(decisions: Sequence[Mapping[str, Any]]) -> list[float]:
    """When the merge train EXECUTED an action on a row (a merge, a refresh, a failed live call).

    Only those are activity a close could race. A decision the executor REFUSED (``tier:needs_approval``,
    ``suite_red``, ``secret_gate_not_clean``, ``action_not_allowed``) is recorded in ``dry_run`` mode with
    ``outcome.live_refused`` and changes nothing; a ``merge`` decision of an unapproved row is re-recorded every
    tick, so counting it kept 11 rows "merge_active" for ever and supersession never looked at them (live
    2026-11-14: ``supersede_merge_active`` 9-18 rows per pass, all with ``mode=dry_run``). An observation (``wait``)
    is not an attempt either.
    """
    return [
        float(d.get("created_at") or 0.0)
        for d in decisions
        if str(d.get("action") or "") not in _OBSERVATIONS and str(d.get("mode") or "") == "live"
    ]


def supersede_gates(cfg: supersede.Config, allowed: Any) -> dict[str, Any]:
    """Why this pass can or cannot CLOSE a row: the summary's answer to "closed stays 0, why".

    Two independent gates guard the proven close (``close_superseded_by_proof``): ``HIVE_CP_SUPERSEDE`` must be
    ``on`` (default ``dry_run``) AND the action must be on ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP``. ``outcome.dry_run``
    on a decision row is a different thing: the executor stamps it on every decision it did not execute (an
    explanation such as ``decided`` is never a live action).
    """
    allowed_set = set(allowed or ())
    blocked: list[str] = []
    if cfg.mode != supersede.MODE_ON:
        blocked.append(f"mode_{cfg.mode}:{supersede.MODE_ENV}")
    if supersede.ACT_CLOSE not in allowed_set:
        blocked.append(f"action_not_allowed:{supersede.ACT_CLOSE}")
    return {
        "mode": cfg.mode,
        "close_action_allowed": supersede.ACT_CLOSE in allowed_set,
        "closes_blocked_by": blocked,
        "lane_kind": {"switch": cfg.lane_kind_on, "repos": sorted(cfg.lane_kind_repos)},
        "defer_max_s": int(cfg.defer_max_s),
        "proofs_per_tick": cfg.proofs_per_tick,
    }


async def _supersede_pass(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    cfg: supersede.Config,
    port: Any,
    skip: set[str],
    review_pick: Any = None,
    get: Any = None,
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    """The supersession proofs and hard age limits over the lifecycle rows (:mod:`hive.cp.supersede`).

    Reads what the pass needs and hands it over as data: the open review children of each row, the merge
    train's latest decision for each merge_ready row past its SLA, the durable refresh counts, and the route
    pick (only built when a row is old enough to need one). Writes nothing.
    """
    import importlib

    flow_state = importlib.import_module("hive.cp.flow_state")
    # The runner hands the sweep the newest-500 BUS JOB window, which has no lifecycle ``state``: the pass works over
    # the control plane's own lifecycle rows (2026-11-13: it considered zero rows in production until it read them).
    # Rows that already carry a state (tests, a caller with lifecycle rows) are used as given.
    job_rows = rows
    if not any(isinstance(r, Mapping) and r.get("state") for r in rows):
        runner = importlib.import_module("hive.cp.runner")
        rows = await runner.lifecycle_rows(conn)
    lifecycle = [r for r in rows if isinstance(r, Mapping) and r.get("state") in supersede.PHASES]
    children: dict[str, list[Mapping[str, Any]]] = {}
    for row in job_rows:
        if isinstance(row, Mapping) and str(row.get("parent_job_id") or "").strip():
            children.setdefault(str(row["parent_job_id"]), []).append(row)

    def age(row: Mapping[str, Any]) -> float:
        return max(now - float(row.get("entered_at") or now), 0.0)

    merge_ids = [_job_id(r) for r in lifecycle if r.get("state") == "merge_ready" and _job_id(r)]
    blocks: dict[str, dict[str, Any]] = {}
    activity: dict[str, float] = {}
    if merge_ids:
        read = await flow_state.read_job_decisions(conn, merge_ids, now=now)
        by_id = {_job_id(r): r for r in lifecycle}
        for jid, items in (read or {}).items():
            ours = [d for d in items if d.get("loop") == "merge_train"]
            if not ours:
                continue
            latest = max(ours, key=lambda d: float(d.get("created_at") or 0.0))
            if age(by_id.get(jid, {})) >= cfg.merge_escalate_s:
                blocks[jid] = {
                    key: latest.get(key) for key in ("rule", "action", "inputs", "outcome", "mode", "created_at")
                }
            attempts = executed_attempts(ours)
            if attempts:
                activity[jid] = max(attempts)
    refreshes: dict[tuple[str, str], int] = {}
    if any(age(r) >= min(cfg.stale_base_age_s, cfg.review_stale_s) for r in lifecycle):
        branch_items = importlib.import_module("hive.cp.branch_items")
        for loop in ("merge_train", LOOP):
            try:
                history = await branch_items.refresh_history(conn, rows, now=now, window_s=_REFRESH_WINDOW_S, loop=loop)
            except Exception as exc:  # noqa: BLE001 - an unread history only means the in-memory cap holds alone
                LOGGER.warning("closure_sweep: refresh history (%s) not read: %s", loop, exc)
                continue
            for key, past in history.items():
                refreshes[key] = refreshes.get(key, 0) + int(getattr(past, "count", 0) or 0)
    if review_pick is None and any(
        r.get("state") == "awaiting_review" and age(r) >= cfg.review_escalate_s for r in lifecycle
    ):
        try:
            review_pick = await _ledger_review_pick(conn, now)
        except Exception as exc:  # noqa: BLE001 - no pick means "no route": recorded, never a bypass
            LOGGER.warning("closure_sweep: review route pick not built: %s: %s", type(exc).__name__, exc)
            review_pick = None

    def children_of(job_id: str) -> list[dict] | None:
        # the sweep's guarded per-row listing (never the tick's window: a child outside it is not cancelled and not
        # recorded for an undo); ``None`` = failed or truncated, and the row is then not closed
        kids, why = _children_for(job_id, children.get(job_id, []), get)
        if kids is None:
            LOGGER.warning("closure_sweep: supersede: children of %s untrusted: %s", job_id[:12], why)
        return kids

    runner_mod = importlib.import_module("hive.cp.runner")
    try:
        lanes = await runner_mod._load_lanes_recorded(conn)  # through the input journal: the tick replays
    except Exception as exc:  # noqa: BLE001 - no lanes read means every row is parked (the safe failure), loudly
        LOGGER.warning("closure_sweep: supersede: merge lanes not read: %s", exc)
        lanes = {}
    lane_targets: dict[str, tuple[str, ...]] = {}
    lane_target: dict[str, str] = {}
    for lane in (lanes or {}).values():
        patterns = tuple(dict.fromkeys([*getattr(lane, "targets", ()), str(getattr(lane, "target", "") or "")]))
        configured = str(getattr(lane, "target", "") or "").strip()
        for key in (getattr(lane, "name", ""), getattr(lane, "repo", None)):
            if key:
                lane_targets[str(key)] = tuple(p for p in patterns if p)
                if configured and not configured.endswith("*"):
                    lane_target[str(key)] = configured
    closed = await _closed_by_supersession(conn, now=now) if cfg.mode == supersede.MODE_ON else {}
    ctx = supersede.Context(
        bus_lane_kind=_bus_lane_kind_capable(cfg, get),
        git=supersede.GitFacts(port),
        now=now,
        cfg=cfg,
        children=children,
        children_of=children_of,
        lane_targets=lane_targets,
        lane_target=lane_target,
        closed_by_supersession=closed,
        merge_blocks=blocks,
        merge_activity=activity,
        pick_review=review_pick,
        refreshes_24h=refreshes,
    )
    decisions, found = supersede.decide(rows, ctx, skip=skip)
    return decisions, supersede.summarise(found)


async def decide(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    get: Any = None,
    pick: Any = None,
    git_proof: Any = None,
    review_pick: Any = None,
    parent_get: Any = None,
    **_kwargs: Any,
) -> tuple[list[dict], str | None]:
    """One whole-backlog closure sweep: ``(entries, skip_reason)``.

    Every scanned row leaves as an action entry (a guarded state write or the
    capped dispatch) or an explanation entry; the summary entry carries the
    accounting and the ``unexplained == []`` proof. The row answers themselves
    are :func:`decisions_for`'s -- the kit-shaped decide -- and this wrapper
    does only the I/O the facts need (the needs-review listing, each row's
    children listing, the already-decided probe). The caller (the runner tick)
    records the entries -- dry-run as observations, live through this loop's
    registered handlers -- so this function never writes to the bus.

    ``get(path)`` answers a bus GET (``None`` for a 404, an exception for a
    failed read): the needs-review listing and each row's children listing,
    which the tick's newest-500 window cannot carry. Without it (tests) the
    queue and the children are exactly what ``rows`` holds.

    ``parent_get(path)`` is the strict single-job read of the report settle (``runner.bus_get_job``): ``None`` only
    for a 404 whose body says ``job not found`` (a proxy or a misrouted URL answering 404 is an exception, never
    "every parent is gone"). Unset (tests, a replay), ``get`` reads the parent.

    ``pick(row)`` returns the cross-family routes for a row (default: the
    roster pick of :func:`_roster_pick`).

    ``git_proof(repo, head_sha, base)`` re-proves an empty-diff claim on the
    repository (:func:`git_proof_via`); ``None`` (the default) leaves every
    such claim recorded but unproven -- the row is never closed on it.

    ``review_pick(row)`` is the supersession pass's route pick for an age-escalated review (default: the reviewer
    loop's own pick over the routes ledger, :func:`_ledger_review_pick`).
    """
    forced = forced_mode()
    if forced == "off":
        return [], f"kill switch {MODE_ENV}=off: the {LOOP} sweep is silent"
    listing: list[dict] = []
    listing_error = ""
    if get is not None:
        try:
            payload = get(LISTING_PATH)
            if isinstance(payload, Mapping):
                listing = [dict(r) for r in payload.get("jobs") or () if isinstance(r, Mapping)]
            elif payload is not None:
                listing_error = f"{LISTING_PATH} did not answer a {{'jobs': [...]}} object"
        except Exception as exc:  # noqa: BLE001 - a failed read costs only the listing
            listing_error = f"{type(exc).__name__}: {exc}"
            LOGGER.warning("closure_sweep: needs-review listing failed: %s", listing_error)
    queue = _queue(rows, listing)
    window_kids: dict[str, list[dict]] = {}
    for row in rows:
        if isinstance(row, Mapping):
            parent = str(row.get("parent_job_id") or "")
            if parent:
                window_kids.setdefault(parent, []).append(dict(row))
    decided = await _live_decided(conn, queue, since=float(now) - seen_ttl())
    cap = submission_cap()
    facts = Facts(
        kids_of=lambda jid: _children_for(jid, window_kids.get(jid, []), get),
        parent_of=_parent_via(parent_get if parent_get is not None else get),
        branches=_branch_index(rows, listing),
        done_rows=_done_candidates(rows),
        pick=pick if pick is not None else _roster_pick(),
        git_proof=git_proof,
        now=float(now),
        cap=cap,
    )
    decisions, summary = decisions_for(queue, decided, facts)
    entries = [d.as_entry() for d in decisions]
    # the supersession proofs and hard age limits (2026-11-13): the lifecycle's stuck tail, in the same sweep
    sup_cfg = supersede.config()
    sup_port = getattr(git_proof, "port", None)
    if SUPERSEDED_PROOFS_PER_TICK <= 0:
        # the sweep's "no superseded git proofs at all" setting reaches the new pass as an explicit zero budget: the
        # pass still runs, proves nothing, and says so (``HIVE_CP_SUPERSEDE=off`` is the switch for "off")
        sup_cfg = dataclasses.replace(sup_cfg, proofs_per_tick=0)
    if sup_cfg.mode != supersede.MODE_OFF and sup_port is not None:
        acted = {d.job_id for d in decisions if d.job_id and d.action not in _OBSERVATIONS}
        try:
            sup_decisions, sup_summary = await _supersede_pass(
                conn, rows, now=float(now), cfg=sup_cfg, port=sup_port, skip=acted, review_pick=review_pick, get=get
            )
            entries.extend(d.as_entry() for d in sup_decisions)
            sup_summary["gates"] = supersede_gates(sup_cfg, bus_client.live_actions(loop=LOOP))
        except Exception as exc:  # noqa: BLE001 - the pass never stops the sweep
            LOGGER.warning("closure_sweep: supersession pass failed: %s: %s", type(exc).__name__, exc)
            sup_summary = {"mode": sup_cfg.mode, "error": f"{type(exc).__name__}: {exc}"[:200]}
        summary["supersede"] = sup_summary
    if listing_error:
        summary["listing_error"] = listing_error
    # The rollup's counts are in INPUTS as well as the outcome: a loop-level
    # decision's identity is (rule, action, inputs), so a changed count must
    # record a new observation instead of being deduped away.
    counts = {
        k: summary[k]
        for k in (
            "scanned",
            "acted",
            "explained",
            "submitted",
            "capped",
            "already_decided",
            "malformed",
            "errors",
            "annotated",
            "empty_diff_closed",
            "empty_diff_recorded",
            "superseded_closed",
            "superseded_recorded",
            "superseded_done_closed",
            "superseded_done_recorded",
            "report_settled_closed",
            "report_settled_deferred",
            "no_bus_copy",
        )
    }
    if "supersede" in summary and "error" not in summary["supersede"]:
        sup = summary["supersede"]
        counts.update(
            supersede_closed=sup.get("closed", 0),
            supersede_would_close=sup.get("would_close", 0),
            supersede_unavailable=sup.get("unavailable", 0),
            supersede_escalated=sup.get("review_escalated", 0) + sup.get("rederived", 0) + sup.get("base_stale", 0),
        )
    entries.append(
        {
            "job_id": None,
            "rule": RULE_SUMMARY,
            "action": ACTION_EXPLAINED,
            "tier": "automatic",
            "inputs": {"kill_switch": forced, "cap": cap, **counts},
            "outcome": {"kill_switch": forced, "cap": cap, **summary},
        }
    )
    return entries, None


# ---------------------------------------------------------------------------
# Live execution: the guarded write and the dispatch, behind the kill switch.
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


def _require_row(entry: Mapping[str, Any], row: Mapping[str, Any]) -> str:
    """The row a handler may write, or a refusal (a handler is safe on its own)."""
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    row = row if isinstance(row, Mapping) else {}
    if row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if str(row.get("status") or "") != "needs-review":
        # The only status these writes belong to: the closure never moves one.
        raise live_registry.Refused("not_needs_review")
    return job_id


def _expected_of(inputs: Mapping[str, Any]) -> dict:
    """The decide's compare-and-set snapshot; an entry without it must never write.

    ``expected`` is what makes the write a field REPAIR rather than an
    overwrite: the six fields the decision was made from. An empty or missing
    snapshot would send a trivially-passing CAS and hand a row that moved to
    the writer, so the handler refuses instead.
    """
    expected = inputs.get("expected")
    if not isinstance(expected, Mapping) or not expected:
        raise live_registry.Refused("no_expected")
    return dict(expected)


def _write(client: Any, job_id: str, updates: dict, expected: dict, entry: Mapping[str, Any]) -> Any:
    """One guarded field-repair write; a bus refusal becomes a handler refusal."""
    if not expected:
        raise live_registry.Refused("no_expected")
    try:
        response = client.reclassify(
            [job_id],
            "needs-review",
            live_registry.reason_text(entry),
            fields=dict(updates),
            expected=dict(expected),
            expected_status="needs-review",
        )
    except bus_client.BusCallError as exc:
        status = getattr(exc, "status", None)
        if status == 404:
            raise live_registry.Refused("job_gone") from exc
        if status == 409:
            raise live_registry.Refused("row_moved") from exc
        raise
    if isinstance(response, Mapping):
        gone = {str(j) for j in response.get("not_found") or ()}
        conflict = {str(j) for j in response.get("skipped_conflict") or ()}
        if job_id in conflict:
            raise live_registry.Refused("row_moved")
        if job_id in gone:
            raise live_registry.Refused("job_gone")
    return response


def _entry_inputs(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    raw = entry.get("inputs") if isinstance(entry, Mapping) else None
    return raw if isinstance(raw, Mapping) else {}


@_guarded
def record_closure_state(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Write the decision's own ``updates`` verbatim, CAS-guarded (the adopt pattern).

    The decide built the block with the shared core; the handler never derives
    a second, possibly different, state. Refused without a call for: no job id,
    a lane-B row, a row that is no longer ``needs-review``, an entry with no
    ``updates``, and the kill switch.
    """
    job_id = _require_row(entry, row)
    inputs = _entry_inputs(entry)
    updates = inputs.get("updates")
    if not isinstance(updates, Mapping) or not updates:
        raise live_registry.Refused("no_updates")
    expected = _expected_of(inputs)
    return _write(client, job_id, dict(updates), expected, entry)


def _guarded_children(client: Any, job_id: str) -> tuple[list[dict] | None, str]:
    """The decide's guarded parent-scoped children listing, or ``(None, why)``.

    The tick's window is never this: it is a ``GET /v1/jobs?limit=500``
    snapshot and a review child older than it is invisible -- "no review yet"
    over a hidden child submits a duplicate review and loses the per-head
    ledger. A listing that fails, answers nothing or truncates refuses the
    entry instead (``_children_for`` owns the truncation rule).
    """
    getter = getattr(client, "list_jobs", None)
    if getter is None:
        return None, "bus client cannot list jobs"

    def _get(path: str) -> Mapping[str, Any]:
        payload = getter(path)
        if payload is None:
            raise RuntimeError("bus read answered nothing")
        return payload

    return _children_for(job_id, [], _get)


def _bus_http(client: Any):
    """The ``(method, path, body, timeout) -> (code, resp)`` bus callable
    doctor_core's submit builders read through, backed by this loop's own
    BusClient (its actor identity, its timeouts). A failed call answers
    ``(code, None)`` -- the builders take their existing no-answer path --
    and the only routes they ask for are the listing reads and the one
    ``POST /v1/jobs`` submit."""

    def _call(method: str, path: str, body: dict | None = None, timeout: float = 15.0):
        try:
            if str(method).upper() == "GET":
                return 200, client.list_jobs(path)
            if str(method).upper() == "POST" and path == "/v1/jobs":
                spec = dict(body or {})
                # doctor_core stamps a doctor urn that is no longer registered (403); submit as this loop
                spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
                return 201, client.submit_job(spec)
        except Exception as exc:  # noqa: BLE001 -- a failed bus call is an answer, not a crash
            return int(getattr(exc, "status", 0) or 0), None
        raise RuntimeError(f"unsupported bus call through the loop client: {method} {path}")

    return _call


def _strong_submit(row: dict, route: dict, attempt: int, *, client: Any) -> str:
    """One strong review through doctor_core's review-queue builder (its own idempotency family).

    The review job is NOT built here: ``doctor_core.closure_submit`` ->
    ``doctor_core.review_queue_submit(key_prefix="strong-review")`` is the one
    builder and the one idempotency family, so this loop's attempts never
    collide with the review queue's and a retried submit can never duplicate
    the child.
    """
    return doctor_core.closure_submit(row, route, attempt, http=_bus_http(client))


@_guarded
def submit_strong_review(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Execute the dispatch the decide recorded, then write the state it produced.

    The shared core is re-run with the REAL submit so the review_state (the
    child's job id, the per-head ledger) is built by one implementation. A row
    that moved past the decision (a verdict landed, the status changed) never
    submits: the re-run answers something other than ``strong_review_requested``
    and the handler refuses, leaving the next sweep to decide on the current
    row. The children come from the decide's guarded parent-scoped listing
    (``_guarded_children``), never the tick's ``limit=500`` window: a hidden
    in-flight review is a duplicate review, and a listing that fails or
    truncates refuses without a call.
    """
    job_id = _require_row(entry, row)
    inputs = _entry_inputs(entry)
    route = inputs.get("route")
    if not isinstance(route, Mapping) or not route:
        raise live_registry.Refused("no_route")
    expected = _expected_of(inputs)
    kids, kids_error = _guarded_children(client, job_id)
    if kids is None:
        LOGGER.warning("closure_sweep: children unreadable for %s: %s", job_id[:12], kids_error)
        raise live_registry.Refused("children_unreadable")
    want_attempt = inputs.get("attempt")
    dispatched: list[int] = []

    def _checked_submit(row_: Mapping[str, Any], route_: Mapping[str, Any], attempt_: int) -> str:
        dispatched.append(int(attempt_))
        if want_attempt is not None and int(attempt_) != int(want_attempt):
            # the entry recorded THIS dispatch's attempt (its idempotency
            # family): a row that moved derives another one and must never
            # dispatch under it (review 2026-11-10)
            raise live_registry.Refused("attempt_moved")
        return _strong_submit(row_, route_, attempt_, client=client)

    stamp = time.time()
    outcome, new_state = dc.closure_one(
        dict(row),
        children=kids,
        pick=lambda _r: [dict(route)],
        submit=_checked_submit,
        now=stamp,
        allow_submit=True,
        dry_run=False,
        direct=None,
    )
    if dispatched and want_attempt is not None and dispatched[-1] != int(want_attempt):
        raise live_registry.Refused("attempt_moved")
    if outcome != "strong_review_requested" or not isinstance(new_state, Mapping):
        raise live_registry.Refused("row_moved")
    updates = updates_for(row, outcome, new_state, now=stamp)
    if not updates:
        # one contract with record_closure_state (review 2026-11-10): an empty
        # updates mapping is refused, never written as fields={}
        raise live_registry.Refused("no_updates")
    return _write(client, job_id, updates, expected, entry)


def close_empty_diff_parent(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """The 03:30Z close: one reclassify carrying the git-proven empty-diff evidence.

    ``done`` (merged-equivalent) when the proof was "head is ancestor of base"
    -- the content is already in the target; ``cancelled`` with
    ``failure_reason`` when it was "tree-equal" -- the branch adds nothing.
    The evidence shape is the item's own
    ``closure_evidence {reason: empty_diff, base_sha, head_sha, git_proven}``.
    A forged entry without a proof is refused: the close is never cheaper than
    the proof that guards it.
    """
    job_id = _require_row(entry, row)
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    proven = str(evidence.get("git_proven") or "")
    if proven not in (PROVEN_HEAD_IN_BASE, PROVEN_TREE_EQUAL):
        raise live_registry.Refused("no_git_proof")
    proof = {
        "reason": "empty_diff",
        "base_sha": str(evidence.get("base_sha") or ""),
        "head_sha": str(evidence.get("head_sha") or ""),
        "git_proven": proven,
        "by": "closure_sweep/close_empty_diff_parent",
    }
    if evidence.get("review_child"):
        proof["review_child"] = str(evidence.get("review_child"))
    reason = f"empty_diff: {proven}; {live_registry.reason_text(entry)}"
    if proven == PROVEN_HEAD_IN_BASE:
        # the bus takes ``done`` only with the merge proof's target (live 10:20Z: HTTP 422 without it)
        target = str(row.get("target_branch") or row.get("base_branch") or evidence.get("base_branch") or "").strip()
        if not target:
            raise live_registry.Refused("no_merge_target")
        proof["merged_into"] = target
        return client.reclassify([job_id], "done", reason, fields={"closure_evidence": proof})
    # the row's own result carries the reason too (the fleet's reason slot)
    return client.reclassify(
        [job_id], "cancelled", reason, fields={"closure_evidence": proof, "failure_reason": "empty_diff"}
    )


def close_superseded_on_branch(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """The superseded close: ``cancelled`` with ``failure_reason: superseded`` and the git-proven evidence.

    The newer row named in the evidence delivers the branch tip that contains this row's head, so its merge
    lands these commits; nothing is lost. A forged entry without the proof or the owner is refused.
    """
    job_id = _require_row(entry, row)
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    if str(evidence.get("git_proven") or "") != PROVEN_HEAD_IN_TIP:
        raise live_registry.Refused("no_git_proof")
    if not str(evidence.get("superseded_by") or "") or not str(evidence.get("branch_tip") or ""):
        raise live_registry.Refused("no_superseding_row")
    proof = {
        "reason": "superseded_on_branch",
        "head_sha": str(evidence.get("head_sha") or ""),
        "branch_tip": str(evidence.get("branch_tip") or ""),
        "head_branch": str(evidence.get("head_branch") or ""),
        "superseded_by": str(evidence.get("superseded_by") or ""),
        "git_proven": PROVEN_HEAD_IN_TIP,
        "by": "closure_sweep/close_superseded_on_branch",
    }
    reason = f"superseded by {proof['superseded_by']} at {proof['branch_tip'][:12]}; {live_registry.reason_text(entry)}"
    return client.reclassify(
        [job_id], "cancelled", reason, fields={"closure_evidence": proof, "failure_reason": "superseded"}
    )


@_guarded
def close_superseded_done_on_branch(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """The superseded close of a DONE row: ``done -> cancelled`` (``failure_reason: superseded``) with the proofs.

    The bus refuses every other reclassify of a done row (``skipped_done``); it takes this one only with
    ``expected_status: done`` and the superseded evidence (``hive.bus.routers.admin._superseded_done_close``).
    ``superseded_by_job`` names the newer row, so a dependent still waiting on this row is re-pointed to the row that
    carries its commits. Refused without a call for: no job id, lane B, a row the lifecycle no longer calls done, a
    missing branch proof, owner or target proof, and the kill switch.
    """
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    row = row if isinstance(row, Mapping) else {}
    inputs = _entry_inputs(entry)
    if (
        row.get("lane_b_excluded") is True
        or bus_client.exclusion_reason(row)
        or bus_client.exclusion_reason({"repo": inputs.get("repo")})
    ):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if str(row.get("status") or "") != "done":
        raise live_registry.Refused("not_done")
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    if str(evidence.get("git_proven") or "") != PROVEN_HEAD_IN_TIP:
        raise live_registry.Refused("no_git_proof")
    owner = str(evidence.get("superseded_by") or "").strip()
    if not owner or not str(evidence.get("branch_tip") or "") or owner == job_id:
        raise live_registry.Refused("no_superseding_row")
    if str(evidence.get("tip_proven") or "") != PROVEN_TIP_UNMERGED or not str(evidence.get("target_branch") or ""):
        raise live_registry.Refused("no_target_proof")
    proof = {
        "reason": "superseded_on_branch",
        "head_sha": str(evidence.get("head_sha") or ""),
        "branch_tip": str(evidence.get("branch_tip") or ""),
        "head_branch": str(evidence.get("head_branch") or ""),
        "superseded_by": owner,
        "git_proven": PROVEN_HEAD_IN_TIP,
        "tip_proven": PROVEN_TIP_UNMERGED,
        "target_branch": str(evidence.get("target_branch") or ""),
        "was_status": "done",
        "by": "closure_sweep/close_superseded_done_on_branch",
    }
    reason = f"superseded by {owner} at {proof['branch_tip'][:12]}; {live_registry.reason_text(entry)}"
    try:
        response = client.reclassify(
            [job_id],
            "cancelled",
            reason,
            fields={"closure_evidence": proof, "failure_reason": "superseded", "superseded_by_job": owner},
            expected_status="done",
        )
    except bus_client.BusCallError as exc:
        status = getattr(exc, "status", None)
        if status == 404:
            raise live_registry.Refused("job_gone") from exc
        if status == 409:
            raise live_registry.Refused("row_moved") from exc
        raise
    if isinstance(response, Mapping):
        if job_id in {str(j) for j in response.get("skipped_done") or ()}:
            # a bus that predates the proven done close: nothing was written
            raise live_registry.Refused("bus_refused_done")
        if job_id in {str(j) for j in response.get("skipped_conflict") or ()}:
            raise live_registry.Refused("row_moved")
        if job_id in {str(j) for j in response.get("not_found") or ()}:
            raise live_registry.Refused("job_gone")
    return response


def _wall_clock() -> float:
    """The handler's clock (a seam: the decision's ``now`` is not in the entry)."""
    return time.time()


def _gone(exc: bus_client.BusCallError) -> bool:
    """A 404 that is the bus saying it has no such job (``job not found: <id>``), not a proxy's or a wrong URL's."""
    return getattr(exc, "status", None) == 404 and str(getattr(exc, "detail", "") or "").strip().lower().startswith(
        "job not found"
    )


def _read_job(client: Any, job_id: str, unreadable: str = "parent_unreadable") -> dict | None:
    """The job at write time: its row, ``None`` when the bus has no such job, a refusal when it cannot say.

    Only a ``404`` whose body says ``job not found`` is "gone": a 404 without that detail (a proxy, a misrouted bus
    URL) and every other failure is ``unreadable`` (``parent_unreadable``) -- an unread job is never a missing one.
    """
    reader = getattr(client, "list_jobs", None)
    if not callable(reader):
        raise live_registry.Refused(unreadable)
    try:
        payload = reader(f"/v1/jobs/{job_id}")
    except bus_client.BusCallError as exc:
        if _gone(exc):
            return None
        raise live_registry.Refused(unreadable) from exc
    except Exception as exc:  # noqa: BLE001 - an unread job is never "gone"
        raise live_registry.Refused(unreadable) from exc
    job = payload.get("job") if isinstance(payload, Mapping) and isinstance(payload.get("job"), Mapping) else payload
    job = job if isinstance(job, Mapping) else {}
    if not str(job.get("status") or "").strip():
        raise live_registry.Refused(unreadable)
    return dict(job)


def _require_child(client: Any, job_id: str, inputs: Mapping[str, Any]) -> dict:
    """The report row itself, re-read by id at write time (the bus row, never the executor's lifecycle copy).

    Refused when it cannot be read (``child_unreadable``: any failure but the bus's own ``job not found``), is gone
    (``job_gone``), is another job's row, is no longer ``needs-review`` or has become lane B.
    """
    job = _read_job(client, job_id, unreadable="child_unreadable")
    if job is None:
        raise live_registry.Refused("job_gone")
    seen_id = str(job.get("id") or job.get("job_id") or "").strip()
    if seen_id and seen_id != job_id:
        raise live_registry.Refused("child_unreadable")
    if str(job.get("status") or "").strip() != "needs-review":
        raise live_registry.Refused("not_needs_review")
    job["id"] = job_id  # a bus row names its id; the guard reads ``id`` (the lifecycle copy only has ``job_id``)
    _refuse_lane_b(job, inputs)
    return job


def _require_parent_settled(client: Any, parent_id: str, child: Mapping[str, Any]) -> dict[str, str]:
    """Re-read the parent at write time: refuse unless it is still terminal (and the doctor's guard still holds) or gone.

    A parent that came back to life (a failed row retried), a ``done`` parent (delivered: its chain may still wait on
    the child), an unreadable parent, a lane-B parent and a parent that now waits on or may still adopt the child
    (``superseded_child_reason`` empty) are refusals; a purged one (``job not found``) is the ``parent_missing`` proof
    itself.
    """
    job = _read_job(client, parent_id)
    if job is None:
        return {"status": "", "gone": "true", "doctor_reason": ""}
    status = str(job.get("status") or "").strip()
    if bus_client.exclusion_reason(job) or supersede.lane_b.hit(job):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if status not in _SETTLED_TERMINAL:
        raise live_registry.Refused(f"parent_live:{status}")
    guard = dc.superseded_child_reason(dict(child), job)
    if not guard:
        raise live_registry.Refused("parent_may_adopt_child")
    return {"status": status, "gone": "", "doctor_reason": guard[:300]}


def _require_sample_left(client: Any, sample_id: str) -> str:
    """Re-read a triage report's sampled failure at write time: it must still be gone, or no longer ``failed``."""
    job = _read_job(client, sample_id)
    if job is None:
        return ""  # purged now (whatever it was at decision time): the doctor's "purged" proof itself
    status = str(job.get("status") or "").strip()
    if status in _TRIAGE_STILL_FAILING:
        raise live_registry.Refused(f"sample_still_failing:{status}")
    return status


@_guarded
def close_settled_report(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Cancel one report row nobody owns, with the proof, compare-and-set (2026-11-14).

    ``cancelled`` with ``failure_reason: report_settled`` and ``closure_evidence`` (the row is kept). Refused
    without a call for: no job id, lane B (row or parent), a row that is not ``needs-review``, a kind that is not a
    report, an entry whose evidence is not one of the four proofs, an entry with no ``expected`` snapshot, a row
    younger than the settle age (re-read from the id: every proof), a live or unreadable child, the review proofs
    (a parent that is live again, ``done`` or unreadable, or one that may still adopt the child), the triage proofs
    (a row with a parent, a sampled failure that is unreadable or failing again), the loop's own hourly cap, and
    the kill switch. A bus answer that did not move the row (a row that moved: ``skipped_conflict``) is a refusal.
    """
    job_id = _require_row(entry, row)
    inputs = _entry_inputs(entry)
    row = row if isinstance(row, Mapping) else {}
    _refuse_lane_b(row, inputs)
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    reason = str(evidence.get("close_reason") or "")
    if reason not in SETTLE_REASONS:
        raise live_registry.Refused("no_settle_proof")
    # The executor hands a handler the tick's LIFECYCLE row (``job_id``, no ``id``, no ``result``, no
    # ``description``): the doctor's guard and the sample check read exactly those, so they decided on nothing (the
    # guard's "already consumed" branch settled a child its parent still names). Re-read the child by id and use THAT
    # bus row for every decision below; a child the bus cannot be read for is never settled.
    child = _require_child(client, job_id, inputs)
    kinds = {str(inputs.get("report_kind") or ""), str(child.get("kind") or "")}
    if row.get("kind"):
        kinds.add(str(row.get("kind")))
    if any(not kind.startswith(SETTLE_KINDS) for kind in kinds):
        raise live_registry.Refused("not_a_report")
    is_triage = reason in (SETTLED_TRIAGE_SAMPLE_GONE, SETTLED_TRIAGE_SAMPLE_LEFT)
    if any(kind.startswith("triage:") != is_triage for kind in kinds):
        raise live_registry.Refused("proof_kind_mismatch")
    expected = _expected_of(inputs)
    started = dc.row_started_at({"id": job_id})
    if started is None or _wall_clock() - float(started) < settle_hours() * 3600.0:
        raise live_registry.Refused("report_too_young")
    cap = settle_hourly_cap()
    if _settled_in_last_hour(_wall_clock()) >= cap:
        raise live_registry.Refused(f"hourly_cap:{cap}")
    kids, why = _guarded_children(client, job_id)
    if kids is None:
        raise live_registry.Refused(f"children_untrusted:{why}"[:120])
    if any(isinstance(c, Mapping) and str(c.get("status") or "") not in _SETTLED_TERMINAL for c in kids):
        raise live_registry.Refused("live_child")
    parent_id = str(inputs.get("parent_job_id") or evidence.get("parent_job_id") or "").strip()
    proof = {
        name: evidence[name]
        for name in (
            "report_kind",
            "parent_job_id",
            "parent_status",
            "sample_job_id",
            "sample_status",
            "age_hours",
            "settle_after_hours",
            "doctor_reason",
        )
        if name in evidence
    }
    if is_triage:
        if parent_id or str(row.get("parent_job_id") or "").strip() or str(child.get("parent_job_id") or "").strip():
            raise live_registry.Refused("has_parent")
        sample_id = str(inputs.get("sample_job_id") or evidence.get("sample_job_id") or "").strip()
        if not sample_id:
            raise live_registry.Refused("no_sample")
        # the live row's own description must name exactly this sample (none, or two different ones, is unreadable)
        if dc.triage_sample_id(dict(child)) != sample_id:
            raise live_registry.Refused("sample_mismatch")
        seen_status = _require_sample_left(client, sample_id)
        proof["sample_job_id"] = sample_id
        if seen_status:
            proof["sample_status"] = seen_status
    else:
        if not parent_id:
            raise live_registry.Refused("no_parent")
        if str(child.get("parent_job_id") or "").strip() != parent_id:
            raise live_registry.Refused("parent_state_changed")
        seen = _require_parent_settled(client, parent_id, child)
        if reason == SETTLED_PARENT_TERMINAL and seen["gone"]:
            raise live_registry.Refused("parent_state_changed")
        if reason == SETTLED_PARENT_MISSING and not seen["gone"]:
            raise live_registry.Refused("parent_state_changed")
        proof["parent_status"] = seen["status"] or "gone"
        if seen["doctor_reason"]:
            proof["doctor_reason"] = seen["doctor_reason"]
    proof.update(reason=reason, by="closure_sweep/close_settled_report")
    text = f"{reason}; {live_registry.reason_text(entry)}"
    try:
        response = client.reclassify(
            [job_id],
            "cancelled",
            text,
            fields={"closure_evidence": proof, "failure_reason": "report_settled"},
            expected=expected,
            expected_status="needs-review",
        )
    except bus_client.BusCallError as exc:
        status = getattr(exc, "status", None)
        if status == 404:
            raise live_registry.Refused("job_gone") from exc
        if status == 409:
            raise live_registry.Refused("row_moved") from exc
        raise
    result = _settled(response, job_id)
    _SETTLE_STAMPS.append(_wall_clock())
    return result


live_registry.register(LOOP, ACT_RECORD_CLOSURE_STATE, record_closure_state)
live_registry.register(LOOP, ACT_SUBMIT_STRONG_REVIEW, submit_strong_review)
live_registry.register(LOOP, ACT_CLOSE_EMPTY_DIFF_PARENT, close_empty_diff_parent)
live_registry.register(LOOP, ACT_CLOSE_SUPERSEDED, close_superseded_on_branch)
live_registry.register(LOOP, ACT_CLOSE_SUPERSEDED_DONE, close_superseded_done_on_branch)
live_registry.register(LOOP, ACT_CLOSE_SETTLED_REPORT, close_settled_report)


# ---------------------------------------------------------------------------
# The supersession handlers (2026-11-13): HIVE_CP_SUPERSEDE=on AND the loop's allow-list
# ---------------------------------------------------------------------------


def _require_supersede_on() -> None:
    """The new behaviours run only when ``HIVE_CP_SUPERSEDE=on``: ``dry_run`` (the default) and ``off`` refuse."""
    current = supersede.mode()
    if current != supersede.MODE_ON:
        raise live_registry.Refused(f"supersede_{current}")


def _refuse_lane_b(row: Mapping[str, Any], inputs: Mapping[str, Any]) -> None:
    row = row if isinstance(row, Mapping) else {}
    if (
        row.get("lane_b_excluded") is True
        or bus_client.exclusion_reason(row)
        or bus_client.exclusion_reason({"repo": inputs.get("repo")})
        # the shared prefix predicate (riskyeats-v2, etlantis_core ...), the same one the bus handler applies
        or supersede.lane_b.hit(row)
        or supersede.lane_b.hit({"repo": inputs.get("repo"), "head_branch": inputs.get("head_branch")})
    ):
        raise live_registry.Refused(bus_client.LANE_B_REASON)


def _target_unmoved(inputs: Mapping[str, Any], evidence: Mapping[str, Any], row: Mapping[str, Any]) -> None:
    """Refuse unless the target still sits at the tip the proof was made against (M7).

    A merge in progress does not change the bus status, so ``expected_status`` cannot see it; the target moving
    does. The close is retried next tick on the new tip, with a fresh proof.
    """
    from hive.cp import live_mergetrain

    repo = str(inputs.get("repo") or row.get("repo") or "").strip()
    target = supersede.norm_target(evidence.get("target_branch") or inputs.get("target_branch") or "")
    proven = str(evidence.get("target_tip") or "").strip()
    if not (repo and target and proven):
        raise live_registry.Refused("no_target_tip")
    try:
        tip = str(live_mergetrain.get_port().current(repo, target) or "").strip()
    except (live_mergetrain.MergeConflict, live_mergetrain.PortUnavailable) as exc:
        raise live_registry.Refused("target_unreadable") from exc
    if not tip:
        raise live_registry.Refused("target_unreadable")
    if tip != proven:
        raise live_registry.Refused("target_moved")


def _require_lane_kind(
    client: Any, inputs: Mapping[str, Any], row: Mapping[str, Any], evidence: Mapping[str, Any] | None = None
) -> None:
    """The ``already_in_lane_target`` close is refused unless its switch, its repository allow-list AND the bus agree.

    Re-checked at write time (the switch or the allow-list may have changed since the decision, and the bus may
    have been rolled back): an old bus would cancel the row plainly, without the server-side re-checks and with
    its dependents destroyed. ``HIVE_CP_SUPERSEDE_LANE_TARGET`` is off by default, the allow-list empty.
    """
    repo = str(inputs.get("repo") or row.get("repo") or "").strip()
    evidence = evidence if isinstance(evidence, Mapping) else {}
    # a lane proof is for a row whose OWN base is not the lane target: the same branch under another spelling
    # (``refs/heads/`` prefix, case) is the row's own base, whose proof was refuted
    lane = supersede._target_key(evidence.get("lane_target"))
    own = {supersede._target_key(evidence.get("own_target")), supersede._target_key(inputs.get("target_branch"))}
    if not lane or lane in own or lane != supersede._target_key(evidence.get("target_branch")):
        raise live_registry.Refused("lane_target_is_own_base")
    if not supersede.lane_kind_switch():
        raise live_registry.Refused("lane_kind_off")
    if not supersede.lane_kind_allowed(repo):
        raise live_registry.Refused("lane_kind_repo_not_allowed")
    probe = getattr(client, "list_jobs", None)  # the bus client's one anonymous GET
    try:
        payload = probe(supersede.BUS_VERSION_PATH) if callable(probe) else None
    except Exception as exc:  # noqa: BLE001 - an unreadable bus is not a capable one
        raise live_registry.Refused("bus_capability_unknown") from exc
    if not supersede.bus_lane_kind_capable(payload):
        raise live_registry.Refused("bus_lacks_lane_kind")


def _settled(response: Any, job_id: str) -> Any:
    """A bus answer that did not move the row is a refusal, never an executed close."""
    if isinstance(response, Mapping):
        for key, refusal in (
            ("skipped_done", "bus_refused_done"),
            ("skipped_conflict", "row_moved"),
            ("skipped_in_flight", "in_flight"),
            ("not_found", "job_gone"),
        ):
            if job_id in {str(j) for j in response.get(key) or ()}:
                raise live_registry.Refused(refusal)
    return response


def _reclassify(client: Any, job_id: str, reason: str, fields: dict, status: str) -> Any:
    try:
        response = client.reclassify([job_id], "cancelled", reason, fields=fields, expected_status=status)
    except bus_client.BusCallError as exc:
        code = getattr(exc, "status", None)
        if code == 404:
            raise live_registry.Refused("job_gone") from exc
        if code == 409:
            raise live_registry.Refused("row_moved") from exc
        raise
    return _settled(response, job_id)


def close_superseded_by_proof(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """The proven supersession close: ``cancelled`` with ``closure_evidence`` naming the proof, status-guarded.

    A ``needs-review`` and a ``done`` row both close (the bus takes the ``done`` one only with this evidence,
    ``hive.bus.routers.admin._superseded_done_close``); ``expected_status`` is the status the decision saw, so a
    row that moved is a refusal. Refused without a call for: the switch not ``on``, no job id, lane B, a status
    that is not a delivery, and an entry whose evidence is not one of the proofs with the fields that proof names.
    """
    _require_supersede_on()
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _entry_inputs(entry)
    row = row if isinstance(row, Mapping) else {}
    _refuse_lane_b(row, inputs)
    status = str(row.get("status") or inputs.get("status") or "").strip()
    if status not in supersede.DELIVERED_STATUSES:
        raise live_registry.Refused(f"not_delivered:{status or 'unknown'}")
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    kind = str(evidence.get("kind") or "")
    if kind not in supersede.CLOSE_KINDS or str(evidence.get("close_reason") or "") != f"superseded:{kind}":
        raise live_registry.Refused("no_supersession_proof")
    if any(not str(evidence.get(name) or "").strip() for name in supersede.REQUIRED_FIELDS[kind]):
        raise live_registry.Refused("no_supersession_proof")
    current_head = str(row.get("head_sha") or row.get("delivered_head") or "").strip()
    if kind == supersede.KIND_ALREADY_IN_LANE_TARGET and evidence.get("proof_source") == "target_mismatch" and (
        not current_head or current_head != str(evidence.get("head_sha") or "").strip()
    ):
        raise live_registry.Refused("row_moved")
    if kind == supersede.KIND_ALREADY_IN_LANE_TARGET:
        _require_lane_kind(client, inputs, row, evidence)
    _target_unmoved(inputs, evidence, row)
    proof = {name: evidence[name] for name in supersede.EVIDENCE_FIELDS if name in evidence}
    proof.update(
        reason=f"superseded:{kind}",
        git_proven=supersede.PROVEN,
        kind=kind,
        was_status=status,
        by=supersede.CLOSE_BY,
    )
    fields: dict[str, Any] = {"closure_evidence": proof, "failure_reason": "superseded"}
    owner = str(evidence.get("superseded_by") or "").strip()
    if owner and owner != job_id:
        fields["superseded_by_job"] = owner
    reason = f"superseded:{kind}; {live_registry.reason_text(entry)}"
    return _reclassify(client, job_id, reason, fields, status)


def cancel_superseded_review_child(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Cancel one open review child of a row the supersession close just removed from the chain.

    The reason is the close's own (``superseded:<kind>``, the decision's rule). ``expected_status`` is the
    child's status as decided, which is what lets the bus cancel a claimed or running child (an in-flight row is
    otherwise skipped); a child that moved since is a refusal. Never a work row, never lane B.
    """
    _require_supersede_on()
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _entry_inputs(entry)
    _refuse_lane_b(row, inputs)
    if not str(inputs.get("kind") or "").startswith("review:"):
        raise live_registry.Refused("not_a_review_child")
    status = str(inputs.get("status") or "").strip()
    if status not in supersede.LIVE_CHILD_STATUSES:
        raise live_registry.Refused(f"child_not_open:{status or 'unknown'}")
    reason = live_registry.reason_text(entry)
    _require_parent_closed(client, str(inputs.get("parent_job_id") or "").strip(), reason)
    return _reclassify(client, job_id, reason, {"failure_reason": reason}, status)


def _require_parent_closed(client: Any, parent_id: str, reason: str) -> None:
    """Refuse unless the bus says the PARENT is already cancelled by this very supersession (M2).

    The child's cancel is a separate decision from the parent's close and runs on its own: without this a refused
    close (the target moved, lane B, a row that moved, the per-tick cap) still killed the review of a row that stays
    in the chain, and an undo had no close to restore from.
    """
    if not parent_id or not reason.startswith("superseded:"):
        raise live_registry.Refused("no_parent")
    reader = getattr(client, "list_jobs", None)
    if not callable(reader):
        raise live_registry.Refused("parent_unreadable")
    try:
        payload = reader(f"/v1/jobs/{parent_id}")
    except Exception as exc:  # noqa: BLE001 - an unread parent is never "closed"
        raise live_registry.Refused("parent_unreadable") from exc
    job = payload.get("job") if isinstance(payload, Mapping) and isinstance(payload.get("job"), Mapping) else payload
    job = job if isinstance(job, Mapping) else {}
    result = job.get("result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except ValueError:
            result = {}
    evidence = result.get("closure_evidence") if isinstance(result, Mapping) else None
    if (
        str(job.get("status") or "") != "cancelled"
        or not isinstance(result, Mapping)
        or str(result.get("failure_reason") or "") != "superseded"
        or not isinstance(evidence, Mapping)
        or str(evidence.get("reason") or "") != reason
        or str(evidence.get("by") or "") != supersede.CLOSE_BY
        or evidence.get("undone_at")
    ):
        raise live_registry.Refused("parent_not_closed")


async def request_refresh(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Re-derive a stale row on the CURRENT base: the merge train's own refresh job, never a close.

    One refresh path for the whole control plane: :func:`hive.cp.live_mergetrain._submit_refresh` (its idempotency
    key ``refresh:<job>:<target tip>``, its in-memory cap, the already-merged check). The target tip is re-read
    now and must be the one the decision named, so a refresh is never queued onto a base that moved since.
    """
    _require_supersede_on()
    return await request_refresh_core(client, entry, row)


async def request_refresh_core(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """:func:`request_refresh` without its switch: the guards of the refresh itself (lane B, status, tip) only.

    The escalation ladder (:mod:`hive.cp.escalation`) calls this behind its own switch and allow-list.
    """
    from hive.cp import live_mergetrain

    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _entry_inputs(entry)
    row = row if isinstance(row, Mapping) else {}
    _refuse_lane_b(row, inputs)
    status = str(row.get("status") or inputs.get("status") or "").strip()
    if status not in supersede.DELIVERED_STATUSES:
        raise live_registry.Refused(f"not_delivered:{status or 'unknown'}")
    repo = str(inputs.get("repo") or row.get("repo") or "").strip()
    target = str(inputs.get("target_branch") or "").strip()
    branch = str(row.get("head_branch") or inputs.get("head_branch") or "").strip()
    head = str(row.get("head_sha") or inputs.get("head_sha") or "").strip()
    if not (repo and target and branch and head):
        raise live_registry.Refused("not_refreshable")
    try:
        tip = str(live_mergetrain.get_port().current(repo, target) or "").strip()
    except (live_mergetrain.MergeConflict, live_mergetrain.PortUnavailable) as exc:
        raise live_registry.Refused("target_unreadable") from exc
    if not tip:
        raise live_registry.Refused("target_unreadable")
    if str(inputs.get("target_tip") or "").strip() != tip:
        raise live_registry.Refused("target_moved")
    return live_mergetrain._submit_refresh(
        client,
        {**dict(row), "head_branch": branch, "head_sha": head},
        repo=repo,
        target=target,
        target_tip=tip,
        job_id=job_id,
        refreshes_24h=int(inputs.get("refreshes_24h") or 0),
    )


async def submit_escalated_review(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """The age-escalated review: the reviewer loop's own handler, behind the supersession switch.

    Nothing is bypassed: the entry carries the route the reviewer loop's pick chose, and
    :func:`hive.cp.live_reviewer.submit_review` re-checks lane B, the route's family against the authors, the
    review base, and answers the bus endpoint's own refusals (a live child, a row that moved).
    """
    from hive.cp import live_reviewer

    _require_supersede_on()
    return await live_reviewer.submit_review(client, entry, row)


live_registry.register(LOOP, supersede.ACT_CLOSE, close_superseded_by_proof)
live_registry.register("merge_train", supersede.ACT_CLOSE, close_superseded_by_proof)
live_registry.register(LOOP, supersede.ACT_CANCEL_CHILD, cancel_superseded_review_child)
live_registry.register(LOOP, supersede.ACT_REFRESH, request_refresh)
live_registry.register(LOOP, supersede.ACT_SUBMIT_REVIEW, submit_escalated_review)
