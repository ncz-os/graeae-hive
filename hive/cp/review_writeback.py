"""Review-queue verdict write-back and the stuck-row question (DOCTOR-RETIREMENT rows 5, 27 and 3).

The retired doctor's ``process_awaiting_review_row`` (``hive/workers/doctor_core.py``)
read the outcome of a needs-review row's review child and wrote it BACK onto
the parent: ``result.review_state`` (the ``approved`` / ``request_changes``
block, or ``tried[]`` + ``last_failure`` + the backoff for a dead child, the
re-arm and the owner-wait park once attempts were spent) and, for a verdict,
``result.verdict`` / ``result.review_evidence`` through
:func:`hive.review_record.apply`. With zc-doctor retired nothing writes these:
live parents (``01a1cb18``, 2026-11-11) still carry the ``review_state`` their
first attempt left (``attempt`` 0, one ``tried`` entry) after four review
children came and went, and their ``failure_reason`` stays
``reviewer_unavailable`` whatever the later children answered.

This module is that write-back as a reviewer-loop action:

* :func:`decide` is pure (parent row + its children in, one decision out) and
  REUSES the doctor's own readers and state transitions by import --
  :func:`hive.core.doctor_core._review_child_outcome` (the verdict reader),
  ``_tried_entry`` / ``_resume_state`` / ``REVIEW_REARM_MAX`` (the retry, re-arm
  and park shapes), :func:`hive.review_queue.backoff_seconds` and friends -- so
  the state it writes is the state the doctor wrote
  (``tests/cp/test_review_writeback_20261111.py`` runs both on the same rows);
* :func:`write_back_review_state` is the live handler: ONE guarded field-repair
  write through the bus admin ``reclassify`` path (the same one
  ``live_reviewer.adopt_legacy_review`` and the closure sweep use), compare-and-set
  on the observed review state, child, delivered head and any verdict fields the action updates, status kept
  ``needs-review`` (the queue IS triage; a ``done`` row is never written);
* :func:`decisions` runs the backlog under a per-tick cap and raises the row-3
  question: a row whose queue has given up (attempts spent, nothing in flight)
  and that nobody touched for ``DOCTOR_NEEDS_REVIEW_ESCALATE_SECONDS`` is ONE
  ``ask_human`` with the doctor's blocker text -- the ``doctor.needs_review_stuck``
  message, as a cp question on ``/v1/cp/questions``.

Two deliberate differences from the doctor, both documented in
``DOCTOR-RETIREMENT.md`` row 5:

* the head-match RESCUE (``rescue_reviewed_head``: a git push of the reviewed
  commit onto the head branch) is not ported -- a loop never pushes; an approve
  that names another head is recorded as ``review_head_mismatch`` (the doctor's
  own switch-off branch) and the reviewer loop's ``head_match`` /
  ``stale_approval`` rules decide the re-review;
* a child the cp dispatch created carries no ``review_route`` on the parent's
  state (the bus writes ``auto_review_job_id`` only), so the reviewer that
  failed is the child's own pin -- the doctor had nothing to record there.

OFF by default: the handler is registered but inert until
``write_back_review_state`` is on ``HIVE_CP_LIVE_ACTIONS_REVIEWER``;
``HIVE_CP_LIVE_REVIEW_WRITEBACK=0`` silences the handler entirely. The question
is an observation (``ask_human``) and needs no allow-list.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterable, Mapping
from typing import Any

from hive import review_queue, review_record
from hive.core import doctor_core
from hive.cp import bus_client, live_registry
from hive.workers import doctor_closure

LOGGER = logging.getLogger("hive.cp.review_writeback")

LOOP = "reviewer"
ACT_WRITE_BACK = "write_back_review_state"
ACT_ASK = "ask_human"
RULE_WRITE_BACK = "review_queue_writeback"
RULE_STUCK = "needs_review_stuck"
TIER_AUTO = "automatic"
TIER_APPROVAL = "needs_approval"

#: Per-function kill switch (default on: the action is still inert until the loop's allow-list names it).
WRITEBACK_ENV = "HIVE_CP_LIVE_REVIEW_WRITEBACK"
PER_TICK_ENV = "HIVE_CP_REVIEW_WRITEBACK_PER_TICK"
DEFAULT_PER_TICK = 20

#: The kinds a write-back never touches (a report row's verdict is its parent's business).
_REPORT_KIND_PREFIXES = ("review:", "verify:", "triage:")
#: What the handler writes; the row's other result keys are untouched.
_VERDICT_KEYS = ("verdict", "review_evidence")


def _expected_keys(verdict: Any) -> tuple[str, ...]:
    # The bus can replace the tracked child or delivered head without touching review_state.
    keys = ("review_state", "auto_review_job_id", "head_sha")
    if verdict:
        # fields_for also replaces reviewer and models through review_record.apply.
        return (*keys, *_VERDICT_KEYS, "reviewer", "models")
    return keys


def writeback_enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(WRITEBACK_ENV, "1")).strip() != "0"


def per_tick(env: Mapping[str, str] | None = None) -> int:
    raw = str((os.environ if env is None else env).get(PER_TICK_ENV) or "").strip()
    if not raw:
        return DEFAULT_PER_TICK
    try:
        return max(int(raw), 0)
    except ValueError:
        return DEFAULT_PER_TICK


def _result(row: Mapping[str, Any]) -> dict[str, Any]:
    return review_queue._result_dict((row or {}).get("result"))


def _text(value: Any) -> str:
    return str(value or "").strip()


def _is_report(row: Mapping[str, Any]) -> bool:
    return _text(row.get("kind")).lower().startswith(_REPORT_KIND_PREFIXES)


def _job(row: Mapping[str, Any]) -> dict[str, Any]:
    """The bus-job shape the doctor's readers take (``id`` named, result a dict)."""
    out = dict(row)
    out.setdefault("id", row.get("job_id"))
    out["result"] = _result(row)
    return out


def _review_children(children: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [dict(c) for c in children or () if isinstance(c, Mapping) and review_queue.is_review_kind(c)]


def tracked_child_id(result: Mapping[str, Any], state: Mapping[str, Any]) -> str:
    """The review child the parent's state tracks: ``review_job_id``, else the unconsumed bus marker.

    The doctor's ``_in_flight_review_job_id`` for a TERMINAL answer: the cp
    dispatch writes ``result.auto_review_job_id`` and nothing on ``review_state``,
    so that marker is the pointer for every cp-submitted review; once its
    outcome is recorded the state names it ``consumed_auto_review_job_id``.
    """
    in_flight = _text(state.get("review_job_id"))
    if in_flight:
        return in_flight
    recorded = _text(result.get("auto_review_job_id"))
    if recorded and recorded != _text(state.get("consumed_auto_review_job_id")):
        return recorded
    return ""


def _recorded(state: Mapping[str, Any], child_id: str) -> bool:
    """Whether the state already carries this child's outcome (idempotency)."""
    for block in (state.get("approved"), state.get("request_changes")):
        if isinstance(block, Mapping) and _text(block.get("review_job_id")) == child_id:
            return True
    return any(isinstance(t, Mapping) and _text(t.get("review_job_id")) == child_id for t in state.get("tried") or [])


def _tried(entry: Mapping[str, Any], failure: str, now: float, child_id: str) -> dict[str, Any]:
    out = doctor_core._tried_entry(dict(entry), failure, now)
    out["review_job_id"] = child_id
    return out


def _failing_models(state: Mapping[str, Any], outcome: Mapping[str, Any], child: Mapping[str, Any]) -> list[dict]:
    """The roster entries of the reviewers that failed this attempt (the doctor's lookup, plus the child's pin)."""
    catalog = review_queue.load_roster()
    failing = [_text(m) for m in outcome.get("reviewers") or [] if _text(m)]
    if not failing:
        launched = [
            r
            for r in catalog
            if r.get("id") == state.get("review_route") or r.get("model_id") == state.get("review_model")
        ]
        if launched:
            return [launched[0]]
        pinned = child.get("preferred_models") or []
        model = _text(pinned[0] if pinned else child.get("claimed_model"))
        failing = [model] if model else []
    out = []
    for model in failing:
        entry = next((r for r in catalog if doctor_core._same_model(r.get("model_id"), model)), None)
        out.append(entry or {"model_id": model, "family": review_queue.family_of(model)})
    return out


def _park_exhausted(state: dict[str, Any], now: float) -> tuple[str, dict[str, Any] | None]:
    """The doctor's ``_park_exhausted``: re-arm up to ``REVIEW_REARM_MAX``, then park for the owner once."""
    rearms = state.get("rearm_count") if isinstance(state.get("rearm_count"), int) else 0
    if rearms < doctor_core.REVIEW_REARM_MAX and not state.get("review_job_id"):
        return "rearmed", {
            **doctor_core._resume_state(state),
            "attempt": 0,
            "rearm_count": rearms + 1,
            "parked_reason": None,
            "next_attempt_at": now,
            "last_failure": state.get("last_failure"),
            "updated_at": now,
        }
    if state.get("parked_reason") == "attempts_exhausted_owner_wait" and not state.get("review_job_id"):
        return "exhausted", None
    return "exhausted", {
        **doctor_core._resume_state(state),
        "parked_reason": "attempts_exhausted_owner_wait",
        "next_attempt_at": None,
        "updated_at": now,
    }


def _schedule_retry(
    result: Mapping[str, Any], state: dict[str, Any], tried: list[dict], failure: str, *, now: float, child_id: str
) -> tuple[str, dict[str, Any] | None]:
    """The doctor's ``_schedule_retry``: record the failure and the backoff; a failure spends no attempt."""
    recorded = _text(result.get("auto_review_job_id"))
    if recorded and child_id == recorded:
        state = {**state, "consumed_auto_review_job_id": recorded}
    attempt = int(state.get("attempt") or 0)
    if attempt >= int(state.get("max_attempts") or review_queue.MAX_REVIEW_ATTEMPTS):
        return _park_exhausted({**state, "tried": tried, "last_failure": failure, "review_job_id": None}, now)
    return "review_failed", {
        **doctor_core._resume_state(state),
        "tried": tried,
        "last_failure": failure,
        "review_job_id": None,
        "claimed_failure": failure,
        "next_attempt_at": now + review_queue.backoff_seconds(attempt),
        "updated_at": now,
    }


def transition(
    parent: Mapping[str, Any], children: Iterable[Mapping[str, Any]], *, now: float
) -> tuple[str, dict[str, Any] | None, dict[str, Any] | None, str] | None:
    """``(outcome, new_state, verdict, child_id)`` the doctor would have written, or ``None`` (nothing to do).

    The doctor's admission, in its order: a needs-review work row (never a
    review / verify / triage row, never lane B or an owner-protected row), a
    complete ``review_state`` (a row with none is the adoption action's, row 6),
    not resolved, not handed to the closure's strong review; then the tracked
    child must have FINISHED (``_review_child_outcome`` is None while it runs).
    """
    job = _job(parent)
    if _text(job.get("status")) != "needs-review" or _is_report(job):
        return None
    if doctor_core.review_followup_protected(job):
        return None
    state = review_queue.usable_review_state(job)
    if state is None or review_queue.is_resolved(state):
        return None
    result = job["result"]
    head = doctor_core.review_head(job, result)
    if doctor_closure.strong_review_handoff(state, head):
        return None
    child_id = tracked_child_id(result, state)
    if not child_id or _recorded(state, child_id):
        return None
    child = next((c for c in _review_children(children) if _text(c.get("id")) == child_id), None)
    if child is None:
        return None  # gone from the listing: the reviewer loop's submit path owns the next attempt
    author = _text(state.get("author")) or doctor_core._author_model(job, result)
    outcome = doctor_core._review_child_outcome(
        child,
        parent=job,
        head_sha=head,
        author_families=doctor_core._excluded_families(author, *(state.get("co_authors") or [])),
    )
    if outcome is None:
        return None
    kind = outcome.get("kind")
    if kind == "approve" and doctor_core._review_head_mismatch(outcome, head):
        # The doctor's switch-off branch (the rescue is a git push: not a loop's to do).
        failure = "review_head_mismatch"
        tried = list(state.get("tried") or [])
        for entry in _failing_models(state, outcome, child):
            tried.append(_tried(entry, failure, now, child_id))
        word, new_state = _schedule_retry(result, state, tried, failure, now=now, child_id=child_id)
        return word, new_state, None, child_id
    if kind == "approve":
        approved = {"reviewers": list(outcome["reviewers"]), "head_sha": head, "review_job_id": child_id, "at": now}
        new_state = {**state, "review_job_id": None, "approved": approved, "updated_at": now}
        verdict = {"reviewers": [{"model": m, "verdict": "approve"} for m in outcome["reviewers"]], "head_sha": head}
        return "approved", new_state, verdict, child_id
    if kind == "request_changes":
        changes_head = outcome.get("head_sha") or head
        changes = {
            "reviewers": list(outcome["reviewers"]),
            "head_sha": changes_head,
            "review_job_id": child_id,
            "at": now,
        }
        new_state = {**state, "review_job_id": None, "request_changes": changes, "updated_at": now}
        verdict = {
            "reviewers": [{"model": m, "verdict": "request-changes"} for m in outcome["reviewers"]],
            "head_sha": changes_head,
        }
        return "request_changes", new_state, verdict, child_id
    failure = _text(outcome.get("failure")) or "review_no_reviewers"
    tried = list(state.get("tried") or [])
    for entry in _failing_models(state, outcome, child):
        tried.append(_tried(entry, failure, now, child_id))
    word, new_state = _schedule_retry(result, state, tried, failure, now=now, child_id=child_id)
    return word, new_state, None, child_id


def decide(parent: Mapping[str, Any], children: Iterable[Mapping[str, Any]], *, now: float) -> dict[str, Any] | None:
    """One ``write_back_review_state`` decision for ``parent``, or ``None``."""
    moved = transition(parent, children, now=now)
    if moved is None:
        return None
    outcome, new_state, verdict, child_id = moved
    if new_state is None:
        return None
    result = _result(parent)
    return {
        "job_id": _text(parent.get("id") or parent.get("job_id")),
        "rule": f"{RULE_WRITE_BACK}:{outcome}",
        "action": ACT_WRITE_BACK,
        "tier": TIER_AUTO,
        "inputs": {
            "repo": parent.get("repo") or None,
            "head_branch": parent.get("head_branch") or None,
            "kind": parent.get("kind") or None,
            "child_id": child_id,
            "outcome": outcome,
            "review_state": new_state,
            "verdict": verdict,
            "expected": {key: result.get(key) for key in _expected_keys(verdict)},
        },
        "outcome": {
            "written": ["review_state", *(_VERDICT_KEYS if verdict else ())],
            "reason": f"review child {child_id[:13]} {outcome}: the parent records it (doctor row 5)",
        },
    }


# ---------------------------------------------------------------------------
# Row 3: the per-row stuck message as a question.
# ---------------------------------------------------------------------------


def _in_flight(children: Iterable[Mapping[str, Any]]) -> bool:
    return any(_text(c.get("status")) not in doctor_core.REVIEW_CHILD_TERMINAL for c in _review_children(children))


def stuck_question(parent: Mapping[str, Any], children: Iterable[Mapping[str, Any]], *, now: float) -> dict | None:
    """The doctor's ``escalate_stuck_needs_review`` for the exhausted queue row, as one ``ask_human``.

    Stuck: a needs-review work row the queue can no longer act on
    (``_review_queue_exhausted``: attempts spent or parked for the owner, no
    review child in flight), untouched for ``NEEDS_REVIEW_ESCALATE_SECONDS``.
    The runner's decision dedup keeps it one question per state change.
    """
    if doctor_core.NEEDS_REVIEW_ESCALATE_SECONDS <= 0:
        return None
    job = _job(parent)
    if _text(job.get("status")) != "needs-review" or _is_report(job) or doctor_core.review_followup_protected(job):
        return None
    state = review_queue.review_state(job)
    if state is None or review_queue.is_resolved(state):
        return None
    if not doctor_core._review_queue_exhausted(state, in_flight=_in_flight(children)):
        return None
    touched = doctor_core._row_touched_at(job)
    if touched is None or now - touched <= doctor_core.NEEDS_REVIEW_ESCALATE_SECONDS:
        return None
    attempts = int(state.get("attempt") or 0)
    last = _text(state.get("last_failure")) or "unknown"
    blocker = f"cross-family review attempts exhausted ({attempts} tried, last failure {last}): waiting for the owner"
    jid = _text(job.get("id"))
    ref = f"{job.get('repo') or 'repo'}:{job.get('head_branch') or 'branch'}"
    head = doctor_core.review_head(job, job["result"])
    return {
        "job_id": jid,
        "rule": RULE_STUCK,
        "action": ACT_ASK,
        "tier": TIER_APPROVAL,
        "inputs": {
            "repo": job.get("repo") or None,
            "head_branch": job.get("head_branch") or None,
            "head_sha": head or None,
            "attempts": attempts,
            "last_failure": last,
        },
        "outcome": {
            "waiting_for": "human decision",
            "human": "operator",
            "question": (
                f"{jid[:13]} ({ref}) at {head[:12] or '(unknown)'}: {blocker}. "
                "Pick a reviewer route, re-arm the review, or close the row."
            ),
            "evidence": {
                "blocker": blocker,
                "attempts": attempts,
                "last_failure": last,
                "rearm_count": state.get("rearm_count") or 0,
                "tried": [
                    {"model_id": t.get("model_id"), "failure": t.get("failure")}
                    for t in state.get("tried") or []
                    if isinstance(t, Mapping)
                ][-6:],
                "idle_seconds": int(now - touched),
            },
        },
    }


def decisions(jobs: Iterable[Mapping[str, Any]], *, now: float, cap: int | None = None) -> list[dict[str, Any]]:
    """The write-backs (under the per-tick cap) and the stuck questions over one bus listing."""
    rows = [dict(j) for j in jobs or () if isinstance(j, Mapping)]
    kids: dict[str, list[dict]] = {}
    for row in rows:
        pid = _text(row.get("parent_job_id"))
        if pid:
            kids.setdefault(pid, []).append(row)
    limit = per_tick() if cap is None else max(int(cap), 0)
    out: list[dict[str, Any]] = []
    written = 0
    for row in rows:
        if _text(row.get("status")) != "needs-review" or _is_report(row):
            continue
        if row.get("lane_b_excluded") or bus_client.exclusion_reason(row):
            continue
        children = kids.get(_text(row.get("id") or row.get("job_id")), [])
        try:
            entry = decide(row, children, now=now) if written < limit else None
            if entry is not None:
                out.append(entry)
                written += 1
                continue
            question = stuck_question(row, children, now=now)
        except Exception as exc:  # noqa: BLE001 - one bad row never stops the reviewer tick
            LOGGER.warning("review write-back skipped %s: %s: %s", _text(row.get("id"))[:12], type(exc).__name__, exc)
            continue
        if question is not None:
            out.append(question)
    return out


# ---------------------------------------------------------------------------
# The live handler.
# ---------------------------------------------------------------------------


def _inputs(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    raw = entry.get("inputs") if isinstance(entry, Mapping) else None
    return raw if isinstance(raw, Mapping) else {}


def fields_for(entry: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any]:
    """The result fields one write-back repairs: the decided state, and the verdict the doctor derived.

    ``review_evidence`` merges into the row's own block (the doctor's
    ``_patch_review_state``), then :func:`hive.review_record.apply` derives the
    reviewer fields from it exactly as the doctor did; only the keys that
    derivation changed travel.
    """
    inputs = _inputs(entry)
    state = inputs.get("review_state")
    if not isinstance(state, Mapping) or _text(state.get("state")) != review_queue.AWAITING_REVIEW:
        raise live_registry.Refused("no_review_state")
    fields: dict[str, Any] = {"review_state": dict(state)}
    verdict = inputs.get("verdict")
    if isinstance(verdict, Mapping) and verdict:
        result = _result(row)
        evidence = result.get("review_evidence") if isinstance(result.get("review_evidence"), Mapping) else {}
        fields["verdict"] = dict(verdict)
        fields["review_evidence"] = {**evidence, **verdict, "review_job_id": inputs.get("child_id")}
        probe = {**result, **fields}
        reviewers = verdict.get("reviewers") or []
        launched = reviewers[0] if reviewers else None
        review_record.apply(probe, launched=launched)
        for key, value in probe.items():
            if key not in fields and result.get(key) != value:
                fields[key] = value
    return fields


async def write_back_review_state(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Write the decided ``review_state`` and verdict if the parent still matches the observed review.

    Refused without a call: the kill switch, no job id, a lane-B row (the flag,
    the row or the decision's repo), a report row, a row no longer in
    ``needs-review`` (a ``done`` row cannot be written), an owner-protected row,
    an entry without the decided state or without the state it was decided
    from, and a row the bus reports moved or gone.
    """
    if not writeback_enabled():
        raise live_registry.Refused("review_writeback_disabled")
    job_id = _text(entry.get("job_id"))
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _inputs(entry)
    row = row if isinstance(row, Mapping) else {}
    for source in (row, inputs):
        if source.get("lane_b_excluded") is True or bus_client.exclusion_reason(source):
            raise live_registry.Refused(bus_client.LANE_B_REASON)
    if _text(row.get("kind") or inputs.get("kind")).lower().startswith(_REPORT_KIND_PREFIXES):
        raise live_registry.Refused("not_a_work_row")
    if _text(row.get("status")) != "needs-review":
        raise live_registry.Refused("not_needs_review")
    if doctor_core.review_followup_protected(_job({**row, "id": job_id})):
        raise live_registry.Refused("protected")
    expected = inputs.get("expected")
    if not isinstance(expected, Mapping) or not set(_expected_keys(inputs.get("verdict"))).issubset(expected):
        raise live_registry.Refused("no_expected")
    fields = fields_for(entry, row)
    try:
        response = client.reclassify(
            [job_id],
            "needs-review",
            live_registry.reason_text(entry),
            fields=fields,
            expected=dict(expected),
            expected_status="needs-review",
        )
    except bus_client.BusCallError as exc:
        status = getattr(exc, "status", None)
        detail = _text(getattr(exc, "detail", ""))
        if status == 404 or detail in ("not_found", "job_not_found"):
            raise live_registry.Refused("job_gone") from exc
        if status == 409 or detail == "conflict":
            raise live_registry.Refused("row_moved") from exc
        raise
    if isinstance(response, Mapping):
        if any(
            job_id in (response.get(key) or ()) for key in ("skipped_conflict", "skipped_done", "skipped_in_flight")
        ):
            raise live_registry.Refused("row_moved")
        if job_id in {str(j) for j in response.get("not_found") or ()}:
            raise live_registry.Refused("job_gone")
    return response


live_registry.register(LOOP, ACT_WRITE_BACK, write_back_review_state)
