"""The per-loop registry of live handlers (2026-11-05, INBOX item 20 / TASK A).

``hive/cp/live_executor.py`` runs one decision live: it decides which of a
loop's decisions may act, calls the bus and records what happened. Until this
module existed it knew exactly one loop and one action -- the disposition
loop's ``requeue_elsewhere`` -- because both were hard-coded constants.

A live LOOP is now a registry entry: ``HANDLERS[loop][action]`` is a handler
that performs that action, so adding a live loop is one ``register`` call and
one line in the loop's own module, and no change to the executor's policy.

A handler is ``(client, entry, row) -> Mapping``, sync or async, where ``client``
is the :class:`hive.cp.bus_client.BusClient` the tick built, ``entry`` is the
decision being executed and ``row`` is that job's lifecycle row (``{}`` when the
tick has none). It returns the bus's response and raises on failure;
``live_executor`` turns a raise into a ``live_failed`` record and keeps the tick
going. Handlers never decide *whether* they may run: tier, allow-list, lane B,
cooldowns and budget are the executor's gates, applied for every loop the same
way.
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any

#: ``HANDLERS[loop][action] = handler``. Only the loops named here have an
#: executor: ``hive.cp.runner`` asks this table before it builds a bus client.
HANDLERS: dict[str, dict[str, Callable[..., Any]]] = {}

#: How long a reason string handed to the bus may be (the bus caps it anyway;
#: the decision's rule text is the only human context it carries).
_MAX_REASON = 400


def register(loop: str, action: str, handler: Callable[..., Any]) -> None:
    """Make ``action`` executable live for ``loop``.

    Registering the SAME callable twice is idempotent (a module re-imported by a
    test). Registering a DIFFERENT one over an existing entry raises: two
    handlers for one (loop, action) means one of them is dead code that changes
    live behaviour silently, so the caller must ``unregister`` first.
    """
    name, verb = str(loop or "").strip(), str(action or "").strip()
    if not name or not verb:
        raise ValueError("a live handler needs a loop and an action")
    if not callable(handler):
        raise TypeError(f"handler for {name}/{verb} is not callable")
    verbs = HANDLERS.setdefault(name, {})
    existing = verbs.get(verb)
    if existing is not None and existing is not handler:
        raise ValueError(f"{name}/{verb} already has a different handler ({existing!r})")
    verbs[verb] = handler


def unregister(loop: str, action: str) -> None:
    """Remove one entry (tests; a loop that loses its executor)."""
    verbs = HANDLERS.get(str(loop or "").strip())
    if not verbs:
        return
    verbs.pop(str(action or "").strip(), None)
    if not verbs:
        HANDLERS.pop(str(loop or "").strip(), None)


def handler_for(loop: str, action: str) -> Callable[..., Any] | None:
    """The handler that performs ``action`` for ``loop``, or ``None``."""
    return HANDLERS.get(str(loop or "").strip(), {}).get(str(action or "").strip())


def has_handlers(loop: str) -> bool:
    """Whether ``loop`` has any live handler at all (its executor exists)."""
    return bool(HANDLERS.get(str(loop or "").strip()))


class Refused(Exception):
    """A handler's refusal: the action must not run, and this is NOT a failure.

    A handler raises it when its own entry says the action is moot or forbidden
    (the row already has a live review, a job is no longer offerable, the route
    belongs to the author's family). The executor records it exactly like a
    gate -- ``live_refused`` with the reason, no budget unit spent, no failure
    cooldown -- instead of counting a failed call and hammering the bus again.
    """

    def __init__(self, reason: str):
        super().__init__(str(reason or "refused"))


def bus_row_for(entry: Mapping[str, Any], row: Any, lookup: Callable[[str], Mapping[str, Any] | None]) -> dict:
    """The bus row a handler that RE-DECIDES live must decide on.

    The runner hands a handler the row it has for the entry's job id: the
    tick's LIFECYCLE row, keyed ``job_id`` and carrying none of the bus fields
    a decision reads (``id``, ``status``, ``kind``, ``result``). 2026-11-11:
    the author-gap handler re-decided on that row, the doctor's child listing
    saw no id, listed ``/v1/jobs?parent_job_id=`` (the whole table) and every
    live ``adopt_fix_head`` ended "child listing truncated job= (1000 of
    12853)". A row that carries an ``id`` is a bus row and is used as given;
    any other shape is replaced by ``lookup(job_id)`` -- the doctor's by-id
    read, ``None`` when the bus no longer has the row -- and the handler
    refuses ``no_bus_row`` rather than decide on a shape that cannot be
    decided. A failed read raises (an attempt, recorded as failed). The
    lifecycle row's lane-B flag rides onto the bus row, so the lane-B refusal
    the runner decided still holds.
    """
    job_id = str(entry.get("job_id") or "").strip() if isinstance(entry, Mapping) else ""
    if not job_id:
        raise Refused("no_job_id")
    given = row if isinstance(row, Mapping) else {}
    if str(given.get("id") or "").strip():
        return dict(given)
    current = lookup(job_id)
    if not isinstance(current, Mapping) or not str(current.get("id") or "").strip():
        raise Refused("no_bus_row")
    out = dict(current)
    if given.get("lane_b_excluded") is True:
        out["lane_b_excluded"] = True
    return out


# ---------------------------------------------------------------------------
# What every handler needs from a decision: a reason and the hosts it left.
# ---------------------------------------------------------------------------


def reason_text(entry: Mapping[str, Any]) -> str:
    """The one-line reason handed to the bus for this decision.

    The decision's own ``rule`` is the sentence an operator reads on the bus
    row, so it is used verbatim, bounded; a decision with no rule still names
    its action rather than sending an empty reason.
    """
    rule = str(entry.get("rule") or "").strip()
    action = str(entry.get("action") or "").strip()
    text = rule or f"live {action or 'action'} from the control plane"
    return text[:_MAX_REASON]


def failed_hosts(entry: Mapping[str, Any], row: Mapping[str, Any]) -> list[str]:
    """The hosts this action must not re-offer to, from the decision or the row.

    The engine records ``failed_hosts`` in its outcome (a host whose daemon
    faulted); a decision without one falls back to the lifecycle row's
    ``claimed_host``, because re-offering to the host that just failed is the
    one thing a requeue must never do.
    """
    out: list[str] = []
    outcome = entry.get("outcome")
    for source in (outcome if isinstance(outcome, Mapping) else {}, entry, row or {}):
        names = source.get("failed_hosts") if isinstance(source, Mapping) else None
        if isinstance(names, (list, tuple, set)):
            out.extend(str(name).strip() for name in names if str(name or "").strip())
    if not out:
        for source in (entry, row or {}):
            host = str((source or {}).get("claimed_host") or "").strip()
            if host:
                out.append(host)
                break
    seen: list[str] = []
    for name in out:
        if name not in seen:
            seen.append(name)
    return seen


# ---------------------------------------------------------------------------
# The disposition loop (the first consumer, moved here unchanged in behaviour).
# ---------------------------------------------------------------------------


def avoid_models(entry: Mapping[str, Any], *, enabled: bool = True) -> list[str]:
    """The models a live requeue must route AROUND: the decision's own route change.

    ``route_unproductive`` records ``outcome.evidence = {avoid_models: [...],
    route_change: true}`` (2026-11-05, INBOX 19): the run used that model and
    changed nothing, so re-offering the row on it re-claims the same route and
    wastes a second attempt. The list is sent only when ``enabled``
    (:func:`hive.cp.live_executor.route_change_enabled`, default OFF) AND the
    evidence says ``route_change`` is true -- a ``worker_daemon_fault`` names a
    host, not a model -- and only names the decider actually recorded: unknown
    is an empty list, never a guess, which keeps the request exactly as it was
    before this existed.
    """
    if not enabled:
        return []
    outcome = entry.get("outcome")
    evidence = outcome.get("evidence") if isinstance(outcome, Mapping) else None
    if not isinstance(evidence, Mapping) or evidence.get("route_change") is not True:
        return []
    recorded = evidence.get("avoid_models")
    if isinstance(recorded, (str, bytes)) or not isinstance(recorded, Sequence):
        return []
    out: list[str] = []
    for raw in recorded:
        name = str(raw or "").strip()
        if name and name not in out:
            out.append(name)
    return out


async def requeue_elsewhere(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Put the job back in the queue, never on the host or the model that failed it.

    The host is always excluded; the model only when the decision says the route
    changed (``route_change`` true) and ``HIVE_CP_LIVE_ROUTE_CHANGE`` is on, so
    a loop that has not opted in sends the request it always did (2026-11-05,
    INBOX 19).
    """
    from hive.cp import (
        bus_client,
        live_executor,  # local: the executor imports this module
        v2_rules,  # local: the resubmit stamp below is the v2 family's
    )

    job_id = str(entry.get("job_id") or "")
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    kwargs: dict[str, Any] = {}
    if isinstance(client, bus_client.HttpBusClient):
        status, generation = row.get("status"), row.get("retry_count")
        if not isinstance(status, str) or not status or type(generation) is not int or generation < 0:
            raise Refused("missing_requeue_generation")
        kwargs["observed"] = (status, generation)
    if inputs.get("override_max_retries"):
        # A stuck claim (06:07Z port 2) never completed an attempt, so its
        # release must not be blocked by the row's exhausted retry budget; the
        # bus audits the override. The blessing lives in the decides that emit
        # the two fields -- this loop's release and the placer's
        # claimed_host_unavailable requeue (review 2026-11-10): the handler is
        # loop-agnostic and forwards what the decide recorded, so entries that
        # carry no override fields stay byte-identical to any other requeue.
        kwargs["override_max_retries"] = True
        kwargs["override_reason"] = str(inputs.get("override_reason") or "stuck-claim release")[:200]
    # A requeue the bus did not perform (``not_found``, ``skipped_retry_budget``, ``skipped_conflict``) is a
    # failed call (2026-11-12), so it is neither recorded executed nor stamped as a release.
    response = moved(
        job_id,
        client.requeue(
            job_id,
            reason_text(entry),
            failed_hosts=failed_hosts(entry, row),
            avoid_models=avoid_models(entry, enabled=live_executor.route_change_enabled()),
            **kwargs,
        ),
        "requeue",
    )
    # The doctor's durable resubmit stamp (the v2 retry guard): this handler
    # only runs live, so exactly the executed releases count, and only the v2
    # family's entries carry the evidence to stamp (v2_rules.record_release_stamp
    # ignores every other entry). Whichever path released feeds one guard. A
    # stamp failure never masks the requeue that already succeeded (review
    # 2026-11-10): the release stands, a later tick stamps what it can.
    with contextlib.suppress(Exception):  # a stamp error is not a requeue error
        v2_rules.record_release_stamp(entry)
    return response


register("disposition", "requeue_elsewhere", requeue_elsewhere)
# The stuck-claim release rides the same handler (06:07Z port 2): the placer
# decide names the class, this executes it, the executor's lane-B gate stands.
register("placer", "requeue_elsewhere", requeue_elsewhere)


def close_with_evidence(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Close a delivering row whose head already reached the lane target, as ``done`` with the proof.

    Live 2026-11-06: the merge train fast-forwarded branches whose delivering jobs stayed needs-review for
    hours. Only the merged-into-target proof closes a row here; a newer sibling alone is never proof --
    except on a kernel/image lane (2026-11-07), where a newer row of the same series PROVEN landed
    supersedes the older open row: that row is ``cancelled`` (its own work never merged) with the
    superseding job and sha as evidence. Nothing is deleted.
    """
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    if str(evidence.get("close_reason") or "") in REPORT_CLOSE_REASONS:
        return close_report(client, entry, evidence)
    if str(evidence.get("close_reason") or "") in DECIDED_CLOSE_REASONS:
        return close_decided(client, entry, evidence, row or {})
    if str(evidence.get("close_reason") or "").startswith(FAILED_ROW_CLOSE_PREFIX):
        # the failed-row stage's close (hive.cp.orphan_failures): the same cancel-with-evidence as a decided
        # close, attributed to the stage. Only a FAILED row is closed by it.
        if str((row or {}).get("status") or "") != "failed":
            raise Refused(f"not_failed:{(row or {}).get('status') or 'unknown'}")
        return close_decided(client, entry, evidence, row or {}, by="disposition/orphan_failure")
    row = row or {}
    # a worker holds the row (2026-11-12): the bus refuses the close as ``skipped_in_flight``; refuse here
    # first so a stale decision is a refusal, not a failed call and a cooldown
    from hive.cp.disposition import IN_FLIGHT_STATUSES

    status = str(row.get("status") or "").strip()
    if status in IN_FLIGHT_STATUSES:
        raise Refused(f"in_flight:{status}")
    target = str(row.get("target_branch") or "").strip()
    if evidence.get("head_merged_into_target") is not True and evidence.get("superseded_by_landed_job"):
        return _close_superseded_series_row(client, entry, row, evidence)
    if evidence.get("head_merged_into_target") is not True and evidence.get("content_landed") is True:
        return _close_content_landed_row(client, entry, row, evidence)
    if evidence.get("head_merged_into_target") is not True or not target:
        raise Refused("no_merge_proof")
    job_id = str(entry.get("job_id") or row.get("job_id") or "")
    proof = {
        "merged_into": target,
        "head_sha": str(row.get("head_sha") or ""),
        "head_branch": str(row.get("head_branch") or ""),
        "by": "disposition/close_with_evidence",
    }
    # Every close here goes through :func:`moved` (2026-11-12): a bus answer that lists the job under
    # ``not_found`` / ``skipped_*`` is a failed call, never an executed close.
    return moved(
        job_id,
        client.reclassify([job_id], "done", reason_text(entry), fields={"closure_evidence": proof}),
        "reclassify",
    )


#: The review-timer / report closes (``hive.cp.review_timers``) this action also performs. Each closes a
#: REPORT row (review / verify / triage child), never work: ``report_attach`` completes a review child so the
#: bus attaches its verdict to the parent (the bus's own reconcile), every other reason cancels the row.
REPORT_CLOSE_REASONS = frozenset({"review_ttl_expired", "report_consumed", "report_dead", "report_attach"})
_REPORT_KIND_PREFIXES = ("review:", "verify:", "triage:")
#: Lane B (the owner's repositories) is ONE rule, defined in
#: :mod:`hive.cp.disposition` so every handler and rule agrees on what a repo
#: name is (``owner/repo``, ``repo.git``, a git URL, an SSH remote).
from hive.cp.disposition import _lane_b_row  # noqa: E402  (one lane-B rule, imported)


def _dead_letter_guard(entry: Mapping[str, Any], row: Mapping[str, Any]) -> str:
    job_id = str(entry.get("job_id") or row.get("job_id") or "").strip()
    if not job_id:
        raise Refused("no_job_id")
    if str(row.get("status") or "") != "dead-letter":
        raise Refused("not_dead_letter")
    if _lane_b_row(row):
        raise Refused("lane_b_excluded")
    return job_id


#: the admin API's bucket for "no row with that id": the job is gone from the bus, and
#: :mod:`hive.cp.live_executor` settles the lifecycle row as a ghost on it.
NOT_FOUND = "not_found"


class NotMoved(RuntimeError):
    """The bus answered, but the row was not moved (``not_found`` / ``skipped_*``): a FAILED call, not a success.

    Recorded as ``executed`` (2026-11-11, dlq_sweep: 10 ``dlq_needs_review`` calls answered ``not_found`` and
    one ``skipped_conflict``), the row was hidden behind the seen window for six hours while nothing had
    changed on the bus. The same shape on the disposition loop (2026-11-12): ~24 ``close_with_evidence``
    calls a tick answered ``not_found`` for rows retention had purged, were recorded executed, left the live
    cooldown and were "closed" again, spending the tick's whole action budget. A failed call starts the
    failure cooldown and is tried again after it -- and ``response`` / ``bucket`` ride on the error so the
    executor records the bus's answer and can settle a ``not_found`` row as a ghost.
    """

    def __init__(self, message: str, *, response: Any = None, bucket: str = ""):
        super().__init__(message)
        self.response = response
        self.bucket = str(bucket or "")


def moved(job_id: str, response: Any, what: str) -> Mapping[str, Any]:
    """``response`` when the bus moved ``job_id`` (or did not say); :class:`NotMoved` when it says it did not."""
    if not isinstance(response, Mapping) or "ok" not in response:
        return response if isinstance(response, Mapping) else {"result": response}
    ok = response.get("ok")
    if not isinstance(ok, (list, tuple, set)):
        if ok:  # a boolean acknowledgement (test doubles, older bus shapes): moved
            return response
        raise NotMoved(f"{what} did not move {job_id}: ok={ok!r}", response=response, bucket="not_ok")
    if str(job_id) in [str(j) for j in ok]:
        return response
    bucket = next(
        (
            key
            for key, value in response.items()
            if key != "ok" and isinstance(value, list) and str(job_id) in map(str, value)
        ),
        "not in ok",
    )
    raise NotMoved(f"{what} did not move {job_id}: {bucket}", response=response, bucket=bucket)


def resubmit_dead_letter(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Requeue one dead-letter row (transient infrastructure failure, retry budget present)."""
    job_id = _dead_letter_guard(entry, row)
    return moved(job_id, client.requeue(job_id, reason_text(entry)), "requeue")


def remove_dead_letter(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Purge one permanently unschedulable dead-letter row. The bus endpoint is the operator-grant gate."""
    job_id = _dead_letter_guard(entry, row)
    return moved(job_id, client.purge_dead_letter(job_id, reason_text(entry)), "purge")


register("disposition", "resubmit_dead_letter", resubmit_dead_letter)
register("disposition", "remove_dead_letter", remove_dead_letter)


#: The doctor's ``handle_dead_letter_queue`` re-tag: a row it would not decide
#: (transient failure past the submitter's retry budget, or nothing it
#: recognised) is moved back to ``failed`` with the reason, never re-run and
#: never purged. The reason prefix is the doctor's, so an operator grepping the
#: bus for ``dlq_needs_review`` finds every row either path tagged.
DLQ_NEEDS_REVIEW_STATUS = "failed"


def mark_dead_letter_needs_review(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Hand one dead-letter row back to a human: re-tag it, never re-run or purge it."""
    job_id = _dead_letter_guard(entry, row)
    return moved(job_id, client.reclassify([job_id], DLQ_NEEDS_REVIEW_STATUS, reason_text(entry)), "reclassify")


register("disposition", "dlq_needs_review", mark_dead_letter_needs_review)


#: Protection-violation remediation (doctor retirement item 12, 2026-11-08). The
#: doctor's ``handle_protection_violation`` purged the empty failed row and
#: re-dispatched the work to another host, capped per original job. Here the
#: decision is made by ``disposition.protection_violation_decision``; the
#: handler executes it and refuses anything the decision could not prove.
PROTECTION_JOB_ID_EVIDENCE = "original_job_id"


def _protection_guard(entry: Mapping[str, Any], row: Mapping[str, Any]) -> tuple[str, str]:
    """``(original_job_id, offending_host)``, or a Refused naming what is missing.

    Both facts come from the DECISION's evidence (the doctor's own inputs), so
    the handler never re-derives a host from an unparseable claim.
    """
    from hive.cp.disposition import PROTECTION_STATUSES

    evidence = entry.get("evidence") if isinstance(entry.get("evidence"), Mapping) else {}
    job_id = str(evidence.get(PROTECTION_JOB_ID_EVIDENCE) or entry.get("job_id") or row.get("job_id") or "").strip()
    if not job_id:
        raise Refused("no_job_id")
    if str(row.get("status") or "") not in PROTECTION_STATUSES:
        raise Refused("not_a_finished_attempt")
    result = row.get("result") if isinstance(row.get("result"), Mapping) else {}
    if row.get("has_commits") is True or bool(result.get("commits")):
        raise Refused("has_commits")
    if _lane_b_row(row):
        raise Refused("lane_b_excluded")
    return job_id, str(evidence.get("offending_host") or "").strip().lower()


def _re_dispatch_capped(entry: Mapping[str, Any], row: Mapping[str, Any]) -> bool:
    """The job's protection re-dispatch budget is spent.

    ``evidence.max_retries`` is the decision's reading of
    ``HIVE_CP_PROTECTION_MAX_RETRIES`` (values below 1 keep 1). The count is
    the bus's ``retry_count`` for the same job id: every requeue bumps it, so
    at the cap a violation can never chain. Ordinary retries can consume part
    of the budget -- stricter than a per-violation counter, never looser.
    """
    from hive.cp.disposition import PROTECTION_MAX_RETRIES_DEFAULT, protection_max_retries

    evidence = entry.get("evidence") if isinstance(entry.get("evidence"), Mapping) else {}
    try:
        cap = int(evidence.get("max_retries"))
    except (TypeError, ValueError):
        cap = protection_max_retries()
    if cap < 1:
        cap = PROTECTION_MAX_RETRIES_DEFAULT
    try:
        attempts = int(row.get("retry_count") or 0)
    except (TypeError, ValueError):
        attempts = 0
    return attempts >= cap


def remediate_protection_violation(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Purge one empty protection-violation row and re-dispatch the work elsewhere.

    Two steps, in the doctor's order (and in this order for a reason: the purge
    proves the row is gone before a fresh attempt exists):

    1. ``purge_dead_letter`` the failed row -- the bus's operator-grant gate;
    2. ``requeue`` the same job with ``failed_hosts=[offending_host]`` so the
       next attempt is never offered to the machine that violated the checkout.

    With no provable offending host the purge still happens (the row delivered
    nothing) but the re-dispatch does NOT: a blind requeue could land on the
    same host again, so the handler reports ``redispatch_refused`` instead of
    guessing. The same shape answers at the re-dispatch cap: the decision's
    ``max_retries`` (``HIVE_CP_PROTECTION_MAX_RETRIES``, floored at 1) is
    enforced here against the bus's re-dispatch count for the same job id
    (``retry_count``, which every requeue bumps), so a violation cannot chain.
    If the re-dispatch call itself fails after the purge, the error is
    re-raised naming the job and the hand resubmit the executor's failure
    record needs -- a lost row is never silent.
    """
    job_id, host = _protection_guard(entry, row)
    purged = client.purge_dead_letter(job_id, reason_text(entry))
    if _re_dispatch_capped(entry, row):
        return {
            "purged": purged,
            "redispatch_refused": "redispatch_cap",
            "job_id": job_id,
            "redispatch": False,
        }
    if not host:
        return {
            "purged": purged,
            "redispatch_refused": "no_offending_host",
            "job_id": job_id,
            "redispatch": False,
        }
    try:
        requeued = client.requeue(job_id, reason_text(entry), failed_hosts=[host])
    except Exception as exc:  # noqa: BLE001 - the loss must reach the record, not vanish
        raise RuntimeError(
            f"purged {job_id} (protection violation, offending host {host or 'unknown'}) but the "
            f"re-dispatch failed: {type(exc).__name__}: {exc}. The row is out of the dead-letter "
            f"queue and the work must be resubmitted by hand, never to {host or 'the offending host'}."
        ) from exc
    return {"purged": purged, "requeued": requeued, "job_id": job_id, "redispatch": True, "failed_hosts": [host]}


register("disposition", "remediate_protection_violation", remediate_protection_violation)


def close_report(client: Any, entry: Mapping[str, Any], evidence: Mapping[str, Any]) -> Mapping[str, Any]:
    """Close one REPORT row with its evidence (the row is kept, only its status moves)."""
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise Refused("no_job_id")
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    kind = str(inputs.get("kind") or evidence.get("kind") or "").strip().lower()
    if not kind.startswith(_REPORT_KIND_PREFIXES):
        raise Refused("not_a_report")
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    lane_b_row = {**entry, "repo": inputs.get("repo") or evidence.get("repo") or entry.get("repo")}
    if _lane_b_row(lane_b_row) or entry.get("lane_b_excluded") or outcome.get("lane_b_excluded"):
        raise Refused("lane_b_excluded")
    reason = str(evidence.get("close_reason") or "")
    proof = {
        **{k: v for k, v in evidence.items() if k not in ("close_reason",)},
        "reason": reason,
        "by": f"disposition/close_with_evidence/{reason}",
    }
    if reason == "report_attach":
        if not kind.startswith("review:"):
            raise Refused("attach_needs_a_review")
        return moved(
            job_id,
            client.reclassify([job_id], "done", reason_text(entry), fields={"closure_evidence": proof}),
            "reclassify",
        )
    # The reason goes in the row's own result (P1, 2026-11-09): a cancel with
    # no failure_reason is the "no_reason" failure class, however rich the
    # closure evidence beside it is.
    return moved(
        job_id,
        client.reclassify(
            [job_id], "cancelled", reason_text(entry), fields={"closure_evidence": proof, "failure_reason": reason}
        ),
        "reclassify",
    )


#: The decision logic's closes (``hive.cp.decision_logic``, operator 2026-11-07): a question it settled as
#: superseded (a newer row owns the branch) or abandoned (the judge's verdict, or the default action at an
#: escalation's deadline). The job is CANCELLED with the evidence; the branch and its commits are kept.
DECIDED_CLOSE_REASONS = frozenset({"decided_superseded", "decided_abandon"})
#: The failed-row stage's close reasons (``hive.cp.orphan_failures``): ``failed_row_<class>`` (an empty
#: delivery nothing would change) and ``failed_row_report`` (a dead report whose owner loop re-submits).
FAILED_ROW_CLOSE_PREFIX = "failed_row_"
FAILED_ROW_CLOSE_REASONS = frozenset(
    {"failed_row_empty_diff", "failed_row_nothing_to_commit", "failed_row_report", "failed_row_superseded"}
)


def close_decided(
    client: Any,
    entry: Mapping[str, Any],
    evidence: Mapping[str, Any],
    row: Mapping[str, Any],
    *,
    by: str = "decision_logic",
) -> Mapping[str, Any]:
    """Cancel one job the decision logic (or the failed-row stage) decided, with its evidence (lane B refused)."""
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise Refused("no_job_id")
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    lane_b_row = {**row, "repo": inputs.get("repo") or row.get("repo")}
    if _lane_b_row(lane_b_row) or entry.get("lane_b_excluded") or outcome.get("lane_b_excluded"):
        raise Refused("lane_b_excluded")
    reason = str(evidence.get("close_reason") or "")
    proof = {
        **{k: v for k, v in evidence.items() if k != "close_reason"},
        "reason": reason,
        "by": f"{by}/{reason}",
    }
    # The reason in the row's own result too (P1, 2026-11-09): failure_reason
    # is the fleet's reason slot, and a cancel without it reads as "no_reason".
    return moved(
        job_id,
        client.reclassify(
            [job_id], "cancelled", reason_text(entry), fields={"closure_evidence": proof, "failure_reason": reason}
        ),
        "reclassify",
    )


register("disposition", "close_with_evidence", close_with_evidence)


#: The failed-row stage's relabel (2026-11-12): a ``delivery_integrity_check_failed`` row that WAS a delivery
#: (the zoder author committed and pushed itself, the worker's finalizer had nothing to do, the integrity
#: check read the finalizer's empty list as a contradiction) goes back to ``needs-review`` as delivered, so
#: the reviewer loop picks it up. The decide (``hive.cp.orphan_failures``) carries the proof: the head
#: branch's tip on the remote IS the evidence commit and descends from the base, read through the merge port.
ACT_RELABEL_DELIVERED = "relabel_delivered"
RELABEL_FROM = "delivery_integrity_check_failed"
RELABEL_PROOF = "remote_tip_equals_evidence"
_FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def relabel_delivered(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Reclassify one falsely failed delivery to ``needs-review`` with the proof, or refuse.

    Only a ``failed`` row that is not lane B, and only an entry whose evidence names the proof
    (``proof == remote_tip_equals_evidence``, ``relabelled_from == delivery_integrity_check_failed``, a full
    ``evidence_commit``): the handler never re-derives the proof. The move is one compare-and-set on the bus
    (``expected_status=failed`` and the result's ``failure_reason`` still the misread one), so a row that
    moved since the decide is a ``skipped_conflict`` -- a failed call (:class:`NotMoved`), never a success.
    The row's result gains ``delivered=true``, ``head_sha=<evidence commit>``, ``failure_reason=null`` and the
    ``closure_evidence`` naming what it was relabelled from and why.
    """
    job_id = str(entry.get("job_id") or (row or {}).get("job_id") or "").strip()
    if not job_id:
        raise Refused("no_job_id")
    row = row or {}
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    # lane B by EITHER name (the decide's repo or the row's): a disagreement is refused, never resolved
    if (
        _lane_b_row({**row, "repo": inputs.get("repo") or row.get("repo")})
        or _lane_b_row(row)
        or entry.get("lane_b_excluded")
        or outcome.get("lane_b_excluded")
        or row.get("lane_b_excluded") is True
    ):
        raise Refused("lane_b_excluded")
    status = str(row.get("status") or inputs.get("status") or "").strip()
    if status != "failed":
        raise Refused(f"not_failed:{status or 'unknown'}")
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    sha = str(evidence.get("evidence_commit") or "").strip().lower()
    if (
        str(evidence.get("proof") or "") != RELABEL_PROOF
        or str(evidence.get("relabelled_from") or "") != RELABEL_FROM
        or not _FULL_SHA_RE.match(sha)
    ):
        raise Refused("no_relabel_proof")
    proof = {
        "relabelled_from": RELABEL_FROM,
        "proof": RELABEL_PROOF,
        "head_sha": sha,
        "head_branch": str(evidence.get("head_branch") or row.get("head_branch") or ""),
        "base_ref": str(evidence.get("base_ref") or ""),
        "by": "disposition/orphan_failure/relabel_delivered",
    }
    return moved(
        job_id,
        client.reclassify(
            [job_id],
            "needs-review",
            reason_text(entry),
            fields={"delivered": True, "head_sha": sha, "failure_reason": None, "closure_evidence": proof},
            expected={"failure_reason": RELABEL_FROM},
            expected_status="failed",
        ),
        "reclassify",
    )


register("disposition", ACT_RELABEL_DELIVERED, relabel_delivered)


#: the doctor's obsolete-delivery candidates: a delivered WORK row the review never settled
CONTENT_LANDED_STATUSES = frozenset({"needs-review", "failed"})


def _close_content_landed_row(
    client: Any, entry: Mapping[str, Any], row: Mapping[str, Any], evidence: Mapping[str, Any]
) -> Mapping[str, Any]:
    """Cancel a delivered row whose content the target already carries under other shas (row 14, 2026-11-11).

    The doctor's ``settle_obsolete_delivery`` superseded verdict: the branch was never merged as such, but
    ``merge-tree`` proves the target's tree unchanged by it. Cancelled, never ``done`` (its own commits never
    landed), with the proof; refused for lane B, a report row, a row no longer in a delivered status, a
    row without a head or a target, and a head the target already contains (that row's close is the
    merged one).
    """
    from hive.cp import obsolete_delivery

    if _lane_b_row(row):
        raise Refused("lane_b_excluded")
    if str(row.get("kind") or "").startswith(_REPORT_KIND_PREFIXES):
        raise Refused("not_a_work_row")
    if str(row.get("status") or "") not in CONTENT_LANDED_STATUSES:
        raise Refused(f"not_delivered:{row.get('status') or 'unknown'}")
    if row.get("head_merged_into_target") is True:
        raise Refused("head_is_merged")
    head, target = str(row.get("head_sha") or ""), str(row.get("target_branch") or "")
    if not head or not target:
        raise Refused("no_head_or_target")
    job_id = str(entry.get("job_id") or row.get("job_id") or "")
    proof = obsolete_delivery.closure_evidence(row, evidence, by="disposition/close_with_evidence")
    reason = (
        f"{obsolete_delivery.CLOSE_REASON}: the content of {head[:12]} is already in {target}; {reason_text(entry)}"
    )
    return client.reclassify(
        [job_id], "cancelled", reason, fields={"closure_evidence": proof, "failure_reason": "superseded"}
    )


def _close_superseded_series_row(
    client: Any, entry: Mapping[str, Any], row: Mapping[str, Any], evidence: Mapping[str, Any]
) -> Mapping[str, Any]:
    """Cancel an open kernel/image row a newer landed row of its series replaced (2026-11-07).

    Row 23 (2026-11-11): the same cancel closes a never-pushed head of ANY lane whose task a newer row
    delivered and landed (``evidence.lost_work``, decided by ``disposition.lost_work_superseded``). That
    proof holds only while the row's ``pushed`` fact is still an explicit False: a head that reached the
    git host since is real work and is refused here. Lane B is refused.
    """
    from hive.cp.disposition import SUPERSEDE_BY_NEWER_CLASSES

    by = str(evidence.get("superseded_by_landed_job") or "").strip()
    sha = str(evidence.get("superseded_by_sha") or "").strip()
    lost_work = evidence.get("lost_work") is True
    if not by or not sha or (not lost_work and str(evidence.get("repo_class") or "") not in SUPERSEDE_BY_NEWER_CLASSES):
        raise Refused("no_supersede_proof")
    if lost_work:
        if row.get("pushed") is not False:
            raise Refused("head_was_pushed")
        if _lane_b_row(row):
            raise Refused("lane_b_excluded")
    job_id = str(entry.get("job_id") or row.get("job_id") or "")
    proof = {
        "superseded_by": by,
        "superseded_by_sha": sha,
        "evidence": f"/v1/jobs/{by}",
        "repo_class": str(evidence.get("repo_class")),
        "head_sha": str(row.get("head_sha") or ""),
        "head_branch": str(row.get("head_branch") or ""),
        "target_branch": str(row.get("target_branch") or ""),
        "by": "disposition/close_with_evidence" + ("/lost_work" if lost_work else ""),
    }
    if lost_work:
        proof["lost_work"] = True
    reason = f"superseded by {by}@{sha[:12]}; {reason_text(entry)}"
    # The rich reason in the row's own result too (P1, 2026-11-09).
    return moved(
        job_id,
        client.reclassify([job_id], "cancelled", reason, fields={"closure_evidence": proof, "failure_reason": reason}),
        "reclassify",
    )


# The reviewer loop's handler registers itself on import; the import lives here
# so every importer of the registry sees the loop while the executor keeps
# knowing nothing about it.
from hive.cp import (  # noqa: E402,F401  (registers the loops handlers)
    live_continuations,
    live_deployer,
    live_followup,
    live_mergetrain,
    live_placer,
    live_pool,
    live_rebase,
    live_reviewer,
    live_verifier,
    live_verify_fix,
    review_writeback,
)

# Operator 2026-11-17: checking recovery uses the verifier's guards and a
# narrow exact-head/no-open-child permission at the executor boundary.
register("disposition", "submit_verification", live_verifier.submit_checking_verification)

# The doctor's orphan-failure sweep (retirement row 9, 2026-11-11) and its disk
# pass (row 24): each stage's handlers register themselves here so every importer
# of the registry sees them. Executable, not permitted: ``resubmit_orphan_failure``
# is inert until it is on the disposition allow-list (``HIVE_CP_LIVE_ACTIONS``),
# ``request_reap`` / ``drain_host`` until ``HIVE_CP_LIVE_ACTIONS_POOL_MANAGER``
# names them. Row 31 (2026-11-11): the sanitized resubmit of an
# ``invalid_head_branch`` dead letter registers itself the same way, for the
# disposition and dlq_sweep loops; inert until ``resubmit_sanitized_dead_letter``
# is on either loop's allow-list.
from hive.cp import (  # noqa: E402,F401  (registers the stages' handlers)
    disk_pressure,
    dlq_resubmit,
    orphan_failures,
    pin_conversion,
)
