"""Live reviewer loop: make a ``submit_review`` decision real (INBOX item 21 / TASK B).

The reviewer loop (:mod:`hive.cp.reviewer`) picks a cross-family route from the
routes ledger and emits ``submit_review`` for a row awaiting review. This is
the handler that executes that decision when the loop is live.

The review job is NOT built here. :meth:`hive.cp.bus_client.HttpBusClient.submit_review`
calls ``POST /v1/admin/jobs/review``, which runs
:func:`hive.bus.domain.review_dispatch.dispatch_needs_review` -- the very
operation the doctor's needs-review path uses -- so there is one review
dispatch, one idempotency key (``needs-review-followup:<job>``), and one place
that writes the parent's ``auto_review_job_id``. The endpoint pins the child to
the entry's route model; this handler only proves the entry is safe to act on.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from typing import Any

from hive.cp import bus_client, live_registry, reviewer
from hive.cp.operation_context import current

LOOP = "reviewer"
ACT_SUBMIT_REVIEW = reviewer.ACT_SUBMIT_REVIEW

#: What the endpoint's refusals mean for this handler, keyed by the bus's own
#: ``detail``. The bus owns the state (a live review child, a row that moved
#: on), so its refusal is authoritative; mapped to a refusal here, it is
#: recorded as one and costs no budget.
_ENDPOINT_REFUSALS = {
    "review_exists": "review_exists",
    "review_head_mismatch": "review_head_mismatch",
    "review_head_unconfirmed": "review_head_unconfirmed",
    "not_reviewable": "not_reviewable",
    "author_family_route": "author_family",
    "not_found": "job_gone",
    "weekly_spend_reservation_required": "weekly_spend_reservation_required",
    "billing_unknown": "billing_unknown",
    "operator_only_route": "operator_only_route",
    "operator_stop": "operator_stop",
}


async def submit_review(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Ask the bus for the review child of ``entry``'s row, on ``entry``'s route.

    Refused without a call -- a handler must be safe on its own:

    * a lane-B row (the owner's repositories are never acted on);
    * no route / no route family / no author in the entry (no cross-family
      guarantee, so no review);
    * a route whose family is one of the author's, Anthropic or MiMo (the
      loop's own rule, re-read here).

    The route's breaker is the ledger's: ``entry["inputs"]["route"]`` was picked
    by :func:`hive.cp.reviewer.pick_route` from the routes ledger in the same
    tick, so a burned, saturated or excluded route never reaches this handler.
    """
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    excluded = bus_client.exclusion_reason(row or {})
    if excluded:
        raise live_registry.Refused(excluded)
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    route = str(inputs.get("route") or "").strip()
    # the roster id is the ledger key; the worker zoder config serves the launch name
    launch = str(inputs.get("route_launch") or route).strip()
    family = str(inputs.get("route_family") or "").strip()
    authors = [str(author).strip() for author in (inputs.get("authors") or []) if str(author or "").strip()]
    if not route:
        raise live_registry.Refused("no_reviewer_route")
    # a review against the branch itself compares the head with itself (Astra 2026-11-07: kernel candidate
    # 01a1a534's review child had base_branch == head_branch): never ask for one
    base = str(
        (row or {}).get("target_branch") or (row or {}).get("base_branch") or inputs.get("base_branch") or ""
    ).strip()
    branch = str((row or {}).get("head_branch") or inputs.get("head_branch") or "").strip()
    if base and branch and base == branch:
        raise live_registry.Refused("review_base_is_head")
    if not family:
        raise live_registry.Refused("unknown_route_family")
    if not authors:
        raise live_registry.Refused("no_author")
    from hive.core import paid_review

    credit = paid_review.BY_PIN.get(route)
    bounded_anthropic = (
        credit
        and credit.provider == "anthropic-credit"
        and route == credit.route
        and launch == credit.model
        and family == credit.family
        and paid_review.independent(family, authors)
    )
    if family in reviewer.blocked_families(authors) and not bounded_anthropic:
        raise live_registry.Refused("author_family")
    pin = {}
    decision = current.get()
    requires_credit_pin = credit and (credit.provider in paid_review.CREDIT_PROVIDERS or paid_review.admission_enabled())
    if "delivered_head" in inputs and (decision is None or requires_credit_pin or decision.needs_envelope()):
        head = str(inputs["delivered_head"] or "").lower()
        if not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", head):
            raise live_registry.Refused("review_head_unresolved")
        pin["expected_head"] = head
    try:
        return client.submit_review(
            job_id,
            route if credit and credit.provider != "deepseek-direct" else launch,
            live_registry.reason_text(entry),
            **pin,
        )
    except bus_client.BusCallError as exc:
        status = getattr(exc, "status", None)
        reason = _ENDPOINT_REFUSALS.get(str(getattr(exc, "detail", "") or "").strip())
        if pin and (str(exc.detail or "") == "unsupported_operation_path" or (status == 404 and exc.detail == "Not Found")):
            reason = "review_pin_protocol_unavailable"
        if reason is None and status == 404:
            # the bus has more than one 404 shape ("not_found" from our endpoint,
            # "Job not found" from the framework). The STATUS is the fact: a job
            # that no longer exists is nothing to act on, so it is a refusal --
            # never a failed action that spends an hourly unit and a cooldown
            # (INBOX 32, live canary 2026-11-05).
            reason = "job_gone"
        if reason is None and status is None:
            # An unstructured error -- a transport failure, or a client that
            # predates the status/detail fields: the marker is STILL a token in
            # the message, not prose. A structured non-2xx (a 500, say) is never
            # read this way, so a failure cannot masquerade as a refusal.
            for marker, mapped in _ENDPOINT_REFUSALS.items():
                if marker in str(exc):
                    reason = mapped
                    break
        if reason is not None:
            cause = str(getattr(exc, "reason", "") or "").strip()
            if reason == "not_reviewable" and cause:
                # the bus named WHY (2026-11-22): the decision records the real cause, the refusal class is unchanged
                reason = f"not_reviewable:{cause}"
            raise live_registry.Refused(reason) from exc
        raise


ACT_REROUTE_REVIEW = "reroute_review"
ACT_FEED_FREEBUFF = "feed_freebuff"


async def reroute_review(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Re-pin a QUEUED review child to the next best reviewer route.

    ``entry["job_id"]`` is the review CHILD; ``inputs.route`` was picked by the loop from routes with
    headroom (the saturated one excluded).  Lane-B children are never touched; the bus re-checks that the
    child is still queued and that the route is cross-family for the parent's author.
    """
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    if bus_client.exclusion_reason({"repo": inputs.get("repo")}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    route = str(inputs.get("route") or "").strip()
    if not route:
        raise live_registry.Refused("no_reviewer_route")
    try:
        return client.reroute_review(job_id, route, live_registry.reason_text(entry))
    except bus_client.BusCallError as exc:
        detail = str(getattr(exc, "detail", "") or "").strip()
        if detail in ("seat_diff_too_large", "weekly_spend_reservation_required", "billing_unknown", "operator_only_route", "operator_stop", "not_reroutable", "not_a_review_child", "author_family_route", "reviewer_route_already_tried", "not_found"):
            raise live_registry.Refused(detail) from exc
        raise


ACT_FIX_ROUND = reviewer.ACT_FIX_ROUND
#: Per-function kill switch for the fix-round executor (default on: the action is still gated by the loop's
#: allow-list HIVE_CP_LIVE_ACTIONS_REVIEWER, so nothing changes live until an operator adds it).
FIX_ROUND_ENV = "HIVE_CP_LIVE_FIX_ROUND"


def fix_round_enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(FIX_ROUND_ENV, "1")).strip() != "0"


def fix_round_spec(entry: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any]:
    """The same-branch fix job for one ``fix_round_same_branch`` decision.

    The round runs ON the delivered branch (never a sibling ``-rN``): the worker
    checks that branch out, commits the fix and pushes, so the next review sees
    the new head. Raises :class:`live_registry.Refused` for anything unsafe.
    """
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    job_id = str(entry.get("job_id") or row.get("job_id") or "").strip()
    repo = str(row.get("repo") or inputs.get("repo") or "").strip()
    head_branch = str(row.get("head_branch") or "").strip()
    branch = str(inputs.get("branch") or head_branch).strip()
    head = str(inputs.get("delivered_head") or row.get("head_sha") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if not repo:
        raise live_registry.Refused("no_repo")
    if not head_branch or not branch:
        raise live_registry.Refused("no_head_branch")
    if branch != head_branch:
        raise live_registry.Refused("branch_mismatch")
    targets = {
        str(value or "").strip()
        for value in (row.get("target_branch"), row.get("base_branch"), inputs.get("target_branch"))
    }
    if branch in targets:
        # the row IS its lane's branch: a fix child on it would push straight onto the integration branch
        raise live_registry.Refused("branch_is_target")
    if reviewer.is_sibling_branch(branch):
        raise live_registry.Refused("sibling_branch")
    try:
        round_no = int(inputs.get("next_round") or 0)
        cap = int(inputs.get("max_rounds") or reviewer.DEFAULT_MAX_ROUNDS)
    except (TypeError, ValueError):
        raise live_registry.Refused("bad_round") from None
    if round_no < 1 or round_no > cap:
        raise live_registry.Refused("fix_round_cap")
    findings = inputs.get("follow_up") or row.get("review_findings") or inputs.get("findings") or []
    if isinstance(findings, Mapping):
        findings = list(findings.values())
    if isinstance(findings, (str, bytes)):
        findings = [findings]
    text = "; ".join(str(item) for item in findings)[:2000] or "(see the latest review child)"
    try:
        attempt = int(inputs.get("attempt") or 0)
    except (TypeError, ValueError):
        attempt = 0
    description = (
        f"FIX ROUND {round_no}/{cap} on branch {branch} at head {head or '(current tip)'}. "
        "Address the blocking review findings with a commit on THIS SAME branch, then push it. "
        f"Do not create a new branch. Findings: {text}"
    )
    return {
        "kind": str(row.get("kind") or "build:zeroclaw"),
        "description": description,
        "repo": repo,
        "project": row.get("project"),
        "head_branch": branch,
        "base_branch": branch,
        "parent_job_id": job_id,
        "eligible_kinds": ["zeroclaw"],
        "max_retries": 2,
        "max_cost_tier": "C",
        "priority": row.get("priority") or 0,
        # a retry of the same round after a failed attempt gets its own key (attempt 0 keeps the original key, so
        # the escalation ladder's key for the same round is unchanged and still deduplicates)
        "idempotency_key": f"cp-fix-round:{job_id}:{(head or 'nohead')[:12]}:r{round_no}"
        + (f":a{attempt}" if attempt > 0 else ""),
    }


async def fix_round(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Execute a ``fix_round_same_branch`` decision (same branch, new head, bounded, lane B excluded)."""
    if not fix_round_enabled():
        raise live_registry.Refused("fix_round_disabled")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason(row or {}) or bus_client.exclusion_reason({"repo": (row or {}).get("repo")}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    spec = fix_round_spec(entry, row)
    spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    response = client.submit_job(spec)
    return response if isinstance(response, Mapping) else {"result": response}


ACT_MERGE_READY = reviewer.ACT_MERGE_READY
#: Per-function kill switch (default on: the action is still inert until it joins HIVE_CP_LIVE_ACTIONS_REVIEWER).
MERGE_READY_ENV = "HIVE_CP_LIVE_MERGE_READY"
_FULL_SHA = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")


def merge_ready_enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(MERGE_READY_ENV, "1")).strip() != "0"


async def mark_merge_ready(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Settle an exact-head review quorum into ``merge_ready`` (2026-11-11).

    Live 2026-11-11 14:55Z: 29 rows sat ``awaiting_review`` (bus ``done``) with an exact-head
    ``one_strong_approve`` quorum. The lifecycle derives the review marker from the ONE child that speaks for
    the row -- the child the parent recorded, a later review that was cancelled (``report_consumed``) and never
    finished -- so it earned nothing, and this decision had no handler (``action_not_allowed``).

    The handler makes NO bus call: a ``done`` bus row cannot be written (the admin reclassify skips it) and the
    lifecycle state is the control plane's own. Its executed decision is the fact: the response names the head,
    and the next backfill (:func:`hive.cp.runner.merge_ready_settlements` /
    :func:`hive.cp.runner.settled_review_marker`) derives ``merge_ready`` while the row is judged at that head.
    The merge itself stays the merge train's: verification, the lane policy and the tier quorum are its gates.

    Refused (no budget, no fact) unless every rule the merge gate applies to the approval holds on the row now:
    lane B never; a work row; the decided head is a full sha, is the head the row is judged at, and is the head
    the verdict names; at least one exact-head approve is recorded (``approve_models_at_head``, all review
    children); and :func:`hive.cp.runner._merge_approvals_meet` (the tier floor, non-author families, two
    families for a CRITICAL row) is met by them.
    """
    if not merge_ready_enabled():
        raise live_registry.Refused("merge_ready_disabled")
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _entry_inputs(entry)
    row = row if isinstance(row, Mapping) else {}
    _refuse_lane_b(row, inputs)
    if _row_kind(row, inputs).startswith(_NON_WORK_KIND_PREFIXES):
        raise live_registry.Refused("not_a_work_row")
    if str(row.get("state") or "").strip() == "merge_ready":
        raise live_registry.Refused("already_merge_ready")
    head = str(inputs.get("delivered_head") or "").strip().lower()
    if not _FULL_SHA.fullmatch(head):
        raise live_registry.Refused("no_delivered_head")
    from hive import review_verdict
    from hive.cp import heads

    judged = str(heads.judged_head(row) or "").strip()
    if not judged or not review_verdict.same_sha(judged, head):
        raise live_registry.Refused("head_moved")
    verdict_head = str(inputs.get("verdict_head") or "").strip()
    if not verdict_head or not review_verdict.same_sha(verdict_head, head):
        raise live_registry.Refused("verdict_not_at_head")
    models = [str(m or "").strip() for m in (row.get("approve_models_at_head") or []) if str(m or "").strip()]
    if not models:
        raise live_registry.Refused("no_exact_head_approve")
    import importlib

    runner = importlib.import_module("hive.cp.runner")
    if not runner._merge_approvals_meet(row):
        raise live_registry.Refused("approvals_below_tier")
    return {
        "merge_ready_settled": True,
        "head": head,
        "approve_models": models,
        "basis": inputs.get("basis"),
    }


ACT_CANCEL_REVIEW_CHILD = reviewer.ACT_CANCEL_REVIEW_CHILD


async def cancel_review_child(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Cancel one over-limit review child (S15); the parent and branch are untouched."""
    job_id = str(entry.get("job_id") or "").strip()
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if not str(inputs.get("kind") or "").startswith("review:"):
        raise live_registry.Refused("not_a_review_child")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason({"repo": inputs.get("repo")}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    # The reason in the row's own result (P1, 2026-11-09): a cancel without a
    # failure_reason reads as the "no_reason" failure class.
    reason = live_registry.reason_text(entry)
    return client.reclassify([job_id], "cancelled", reason, fields={"failure_reason": reason})


ACT_CLOSE_FIX_ROUND = reviewer.ACT_CLOSE_FIX_ROUND
_FIX_ROUND_CLOSE_STATUSES = frozenset({"done", "needs-review"})


async def close_fix_round_child(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Settle a delivered fix-round child (``base_branch == head_branch``) as superseded by its parent (2026-11-12).

    One guarded reclassify to ``cancelled`` with the decision's proof as ``closure_evidence`` and
    ``failure_reason: superseded``, compare-and-set on the status the decision saw: for a ``done`` row that is
    the one move the bus accepts (``superseded_on_branch`` evidence naming the git proof, the superseding job, the
    tip and the head), for a ``needs-review`` row an ordinary cancel. Refused without a call for lane B, a report
    row, a row that is not delivered, an entry without the proof, and an entry whose base is not its head.
    """
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _entry_inputs(entry)
    row = row if isinstance(row, Mapping) else {}
    _refuse_lane_b(row, inputs)
    if _row_kind(row, inputs).startswith(_NON_WORK_KIND_PREFIXES):
        raise live_registry.Refused("not_a_work_row")
    status = str(row.get("status") or inputs.get("status") or "").strip()
    if status not in _FIX_ROUND_CLOSE_STATUSES:
        raise live_registry.Refused(f"not_delivered:{status or 'unknown'}")
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    evidence = outcome.get("evidence") if isinstance(outcome.get("evidence"), Mapping) else {}
    if (
        str(evidence.get("reason") or "") != reviewer.SUPERSEDED_ON_BRANCH
        or str(evidence.get("git_proven") or "") != reviewer.PROVEN_HEAD_IN_TIP
        or not all(str(evidence.get(key) or "").strip() for key in ("superseded_by", "branch_tip", "head_sha"))
    ):
        raise live_registry.Refused("no_proof")
    branch = str(inputs.get("head_branch") or row.get("head_branch") or "").strip()
    if not branch or str(inputs.get("base_branch") or "").strip() != branch:
        raise live_registry.Refused("base_is_not_head")
    reason = f"{reviewer.RULE_BASE_IS_HEAD}: {live_registry.reason_text(entry)}"
    try:
        response = client.reclassify(
            [job_id],
            "cancelled",
            reason,
            fields={"closure_evidence": dict(evidence), "failure_reason": "superseded"},
            expected_status=status,
        )
    except bus_client.BusCallError as exc:
        mapped = _as_refusal(exc)
        if mapped is not None:
            raise live_registry.Refused(mapped) from exc
        raise
    if isinstance(response, Mapping):
        for key, refusal in (
            ("skipped_conflict", "row_moved"),
            ("skipped_done", "row_moved"),
            ("not_found", "job_gone"),
        ):
            if job_id in {str(j) for j in response.get(key) or ()}:
                raise live_registry.Refused(refusal)
    return response


async def feed_freebuff(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Submit one queued ``review:freebuff`` child for a planned parent.

    The planner chose the parent (oldest awaiting-review, authoring exhausted);
    this handler re-checks only the refusals: owner-lane, no branch, base==head,
    and a missing parent id. The bus owns duplicate detection through the
    idempotency key.
    """
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    parent_id = str(inputs.get("parent_job_id") or entry.get("job_id") or "").strip()
    repo = str(inputs.get("repo") or (row or {}).get("repo") or "").strip()
    head = str(inputs.get("head_branch") or "").strip()
    base = str(inputs.get("base_branch") or "").strip()
    if not parent_id:
        raise live_registry.Refused("no_parent_job")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason(row or {}) or bus_client.exclusion_reason({"repo": repo}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if not repo or not head or not base:
        raise live_registry.Refused("no_delivery_facts")
    if base == head:
        raise live_registry.Refused("review_base_is_head")
    # The planner named the delivery and its idempotency key in the decision
    # inputs; never rebuild it here (re-instantiating the plan object could
    # diverge from the planner's key).
    idempotency_key = str(inputs.get("idempotency_key") or "").strip()
    if not idempotency_key:
        raise live_registry.Refused("no_idempotency_key")
    spec = {
        "kind": "review:freebuff",
        "repo": repo,
        "head_branch": head,
        "base_branch": base,
        "parent_job_id": parent_id,
        "idempotency_key": idempotency_key,
        "eligible_kinds": ["freebuff"],
        "max_retries": 1,
        "submitter_urn": str(getattr(client, "actor_urn", "") or bus_client.actor_urn()),
    }
    from hive.cp.heads import judged_head

    if head_sha := judged_head(row or {}):
        spec["review_head_sha"] = head_sha
    if (row or {}).get("project"):
        spec["project"] = row["project"]
    try:
        response = client.submit_job(spec)
    except bus_client.BusCallError as exc:
        status = int(getattr(exc, "status", 0) or 0)
        detail = str(getattr(exc, "detail", "") or "").strip().lower()
        text = str(exc).lower()
        if status == 409 or detail == "duplicate" or "duplicate" in text or "already exists" in text:
            raise live_registry.Refused("freebuff_review_open") from exc
        raise
    return response if isinstance(response, Mapping) else {"result": response}


live_registry.register(LOOP, ACT_CANCEL_REVIEW_CHILD, cancel_review_child)
live_registry.register(LOOP, ACT_CLOSE_FIX_ROUND, close_fix_round_child)
live_registry.register(LOOP, ACT_FEED_FREEBUFF, feed_freebuff)
live_registry.register(LOOP, ACT_SUBMIT_REVIEW, submit_review)
live_registry.register(LOOP, ACT_REROUTE_REVIEW, reroute_review)
live_registry.register(LOOP, ACT_FIX_ROUND, fix_round)
live_registry.register(LOOP, ACT_MERGE_READY, mark_merge_ready)


# ---------------------------------------------------------------------------
# Legacy review adoption and verdict completion from the driver tail
# (doctor retirement, 2026-11-08; DOCTOR-RETIREMENT.md rows 6 and 7).
#
# Adoption repairs a legacy parent's result in place. Driver-tail observations
# never authorize closing a work row. The disposition loop settles a verified
# review child through its report_attach path.

ACT_ADOPT_LEGACY_REVIEW = reviewer.ACT_ADOPT_LEGACY_REVIEW
ACT_COMPLETE_VERDICT = reviewer.ACT_COMPLETE_VERDICT

#: Per-function kill switches. Default ON, because the action is still inert
#: until the loop's allow-list names it; ``0`` silences the handler entirely.
ADOPT_ENV = "HIVE_CP_LIVE_ADOPT_LEGACY_REVIEW"
VERDICT_COMPLETION_ENV = "HIVE_CP_LIVE_VERDICT_COMPLETION"

#: The kind prefixes these handlers never write: a ``review:`` row's verdict is
#: attached by the bus's own reconciler, a ``verify:`` row's by the verifier
#: loop, and a ``triage:`` row is the doctor's playbook (never a work row).
_NON_WORK_KIND_PREFIXES = ("review:", "verify:", "triage:")

#: The bus ``detail`` strings these handlers answer as REFUSALS instead of
#: failures. The bus owns the state (a live review child, a row that moved on,
#: a purged row), so its refusal must cost no budget unit and start no clock.
_ROW_REFUSALS = {
    "review_exists": "review_exists",
    "not_reviewable": "not_reviewable",
    "not_needs_review": "not_needs_review",
    "not_found": "job_gone",
    "conflict": "row_moved",
    "job_not_found": "job_gone",
}


def adopt_enabled(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_CP_LIVE_ADOPT_LEGACY_REVIEW``; unset, blank or anything but ``0`` is on."""
    source = os.environ if env is None else env
    return str(source.get(ADOPT_ENV, "1")).strip() != "0"


def verdict_completion_enabled(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_CP_LIVE_VERDICT_COMPLETION``; unset, blank or anything but ``0`` is on."""
    source = os.environ if env is None else env
    return str(source.get(VERDICT_COMPLETION_ENV, "1")).strip() != "0"


def _entry_inputs(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    """The decision's ``inputs`` block, or an empty mapping (never a list of keys)."""
    raw = entry.get("inputs") if isinstance(entry, Mapping) else None
    return raw if isinstance(raw, Mapping) else {}


def _row_kind(row: Mapping[str, Any], inputs: Mapping[str, Any]) -> str:
    """The row's kind, lower-cased: the row is authoritative, the decision fills a gap."""
    kind = str((row or {}).get("kind") or inputs.get("kind") or "")
    return kind.strip().lower()


def _refuse_lane_b(*sources: Any) -> None:
    """Refuse a lane-B row however it is named: the flag, a repo, a branch, a description.

    EVERY source is run through :func:`bus_client.exclusion_reason` -- the one
    place that knows the exclusion list (``HIVE_CP_LIVE_EXCLUDE_REPOS`` plus the
    always-on owner lane) and the four places a repo can hide on a row: ``repo``,
    ``head_branch``, ``project`` and the ``REPO:`` preamble of ``description``.
    The ``lane_b_excluded`` boolean is checked too, because a bus row that was
    already parked carries the flag rather than a repo name.

    A NON-mapping source is an empty row (not an error, never a silent pass):
    ``exclusion_reason`` returns ``""`` for it, so it contributes no exclusion
    and cannot raise ``AttributeError``. Sources are passed as separate
    arguments, never iterated out of a tuple of mappings, so a mapping is always
    handed over INTACT and its keys are never mistaken for a row.
    """
    for source in sources:
        if not isinstance(source, Mapping):
            continue
        if source.get("lane_b_excluded") is True:
            raise live_registry.Refused(bus_client.LANE_B_REASON)
        if bus_client.exclusion_reason(source):
            raise live_registry.Refused(bus_client.LANE_B_REASON)


def _as_refusal(exc: bus_client.BusCallError) -> str | None:
    """The structured refusal a bus answer names, or ``None`` (a real failure worth a retry)."""
    detail = str(getattr(exc, "detail", "") or "").strip()
    if detail in _ROW_REFUSALS:
        return _ROW_REFUSALS[detail]
    if getattr(exc, "status", None) == 404:
        # The bus has several 404 shapes; the STATUS is the fact: the row is gone.
        return "job_gone"
    return None


def _row_result(row: Mapping[str, Any]) -> dict[str, Any]:
    """The row's ``result`` as a dict (the bus hands some dialects JSON text)."""
    from hive import review_queue

    return review_queue._result_dict((row or {}).get("result"))


def adopt_fields(entry: Mapping[str, Any]) -> dict[str, Any]:
    """The PATCH fields for one adoption: the ``review_state`` block the loop decided.

    The block is written VERBATIM (the loop built it with
    ``review_queue.adoption_review_state`` from the row itself), so the handler
    never derives a second, possibly different, state. Nothing else on the row
    moves: the status stays ``needs-review`` and no approval is written.
    """
    state = _entry_inputs(entry).get("review_state")
    if not isinstance(state, Mapping) or not state:
        raise live_registry.Refused("no_review_state")
    if str(state.get("state") or "") != "awaiting_review":
        raise live_registry.Refused("bad_review_state")
    return {"review_state": dict(state)}


async def adopt_legacy_review(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Write the review_state the loop decided onto a legacy needs-review row.

    The status, delivered head and previous review block read by the planner
    are compared by the bus in its write transaction.
    """
    if not adopt_enabled():
        raise live_registry.Refused("adopt_disabled")
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _entry_inputs(entry)
    _refuse_lane_b(row, inputs)
    if _row_kind(row, inputs).startswith(_NON_WORK_KIND_PREFIXES):
        raise live_registry.Refused("not_a_work_row")
    if str((row or {}).get("status", inputs.get("status")) or "").strip() != "needs-review":
        raise live_registry.Refused("not_needs_review")
    result = _row_result(row)
    expected = inputs.get("expected_result_fields")
    if not isinstance(expected, Mapping):
        expected = {"review_state": result.get("review_state")}
    prior_state = expected.get("review_state")
    if "review_state" not in expected:
        raise live_registry.Refused("review_state_unknown")
    if prior_state:
        from hive import review_queue

        if (
            not inputs.get("repair")
            or not isinstance(prior_state, dict)
            or prior_state.get("state") != review_queue.AWAITING_REVIEW
            or not review_queue.state_problem(prior_state)
            or any(prior_state.get(key) for key in ("approved", "approved_mergeable", "review_job_id"))
        ):
            raise live_registry.Refused("review_state_present")
    if "result" in (row or {}) and result.get("review_state") != prior_state:
        raise live_registry.Refused("review_state_changed")
    state = adopt_fields(entry)
    try:
        response = client.reclassify(
            [job_id],
            "needs-review",
            live_registry.reason_text(entry),
            fields=state,
            expected=expected,
            expected_status="needs-review",
        )
        return live_registry.moved(job_id, response, "reclassify")
    except bus_client.BusCallError as exc:
        mapped = _as_refusal(exc)
        if mapped is not None:
            raise live_registry.Refused(mapped) from exc
        raise


async def complete_verdict_from_tail(
    client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]
) -> Mapping[str, Any]:
    """Refuse legacy completion entries. Work requires merge proof; the report reconciler owns review children."""
    if not verdict_completion_enabled():
        raise live_registry.Refused("verdict_completion_disabled")
    _refuse_lane_b(row, _entry_inputs(entry))
    if str((row or {}).get("status") or "").strip() != "needs-review":
        raise live_registry.Refused("not_needs_review")
    raise live_registry.Refused("tail_is_not_closure_proof")


live_registry.register(LOOP, ACT_ADOPT_LEGACY_REVIEW, adopt_legacy_review)
live_registry.register(LOOP, ACT_COMPLETE_VERDICT, complete_verdict_from_tail)
