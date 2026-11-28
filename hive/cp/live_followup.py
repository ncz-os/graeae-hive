"""Review-cap follow-up filer: file the residual findings as work (HCP-09).

The convergence rule (:func:`hive.cp.reviewer.review_convergence`) and the
disposition engine (:data:`hive.cp.disposition.Action.ACCEPT_LOW_FINDINGS`)
decide ``merge_with_follow_up_issue`` when findings at or below medium survive
the review cap. The merge itself stays the merge train's (fast-forward
``update-ref`` on ARGONAS; GitLab sees it through the gated hourly
gitlab-sync -- never a GitLab-API merge path, operator 2026-11-11). This
module files the other half: one ``followup:<kind>`` bus job per residual
finding, the retired doctor's ``followup:`` row shape
(:func:`hive.workers.doctor_remediation.follow_up_spec`), so a merged-at-cap
finding is tracked work instead of a lost note in a decision row.

Inert until ``merge_with_follow_up_issue`` joins
``HIVE_CP_LIVE_ACTIONS_REVIEWER`` (reviewer-loop entries) or
``HIVE_CP_LIVE_ACTIONS`` (the disposition loop's own list, for the engine's
MERGE_TRAIN-owned answer -- the same dual registration the checking rule uses
for ``submit_verification``). Kill switch ``HIVE_CP_LIVE_FOLLOW_UP=0``.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Mapping
from typing import Any

from hive.cp import bus_client, live_registry, reviewer

LOOP = "reviewer"
DISPOSITION_LOOP = "disposition"
ACT_FOLLOW_UP = reviewer.ACT_ACCEPT_LOW_FINDINGS

#: Per-function kill switch. Default ON, because the action is still inert
#: until the loop's allow-list names it; ``0`` silences the handler entirely.
FOLLOW_UP_ENV = "HIVE_CP_LIVE_FOLLOW_UP"

#: The kind prefix every follow-up job carries (the doctor's follow-up row,
#: never a re-open of the grind loop). Bus kinds are free text; the prefix
#: keeps follow-ups routable and out of every worker/review quorum.
FOLLOW_UP_KIND_PREFIX = "followup:"
#: The idempotency key prefix: one row per (job, finding, reviewed head).
FOLLOW_UP_KEY_PREFIX = "cp:followup"

#: Rows that deliver nothing are never followed up.
_NON_WORK_KIND_PREFIXES = ("review:", "verify:", "triage:", "followup:")

#: Severities that may be filed (the convergence rule only names these; a
#: higher severity here means the decider, not the filer, is wrong). An
#: UNPARSEABLE severity is skipped, never filed: the decider treats an unknown
#: severity as blocking (fail closed), so a severity-less finding in a
#: merge_with_follow_up_issue entry is inconsistent and filing it would invent
#: non-blocking work the review never named.
FOLLOW_UP_SEVERITIES = frozenset({"low", "medium"})
_UNKNOWN_SEVERITY = "unknown"

#: How many children one follow-up read lists (``GET /v1/jobs?parent_job_id=``):
#: one tick's worth of review children is plenty; the newest finished review
#: child is what names the residual findings.
CHILD_LIST_LIMIT = 50

#: The review children whose findings the follow-up may file: exactly the
#: statuses whose output the doctor trusts (``doctor._REVIEW_CHILD_VERDICT_STATUSES``,
#: ``hive/workers/doctor.py``). A ``failed`` / ``cancelled`` / ``dead-letter``
#: child is a reviewer failure whatever it claims -- even when its result
#: still carries findings it wrote before failing (round-3 review,
#: ``doctor_closure.child_succeeded``) -- so its findings are never filed.
#: ``needs-review`` is included on purpose: the bus parks a commitless
#: read-only review there with its request_changes verdict attached.
_REVIEW_CHILD_FINISHED = frozenset({"done", "needs-review"})


def _child_order(kid: Mapping[str, Any]) -> tuple[float, str]:
    """Newest finished review child first; ties break on id, never on kind.

    Timestamps arrive as ISO strings, epoch numbers, or missing entirely --
    ``float(...)`` would raise on the first, so prefer what the repo already
    does (``review_children`` orders by ``started_at``) and fall back to id
    order when no clock is readable. Missing clocks sort oldest (``-1.0``),
    so a timestampless child never outranks a stamped one.
    """
    return (_child_when(kid), _text(kid.get("id")))


def _child_when(kid: Mapping[str, Any]) -> float:
    for key in ("ended_at", "updated_at", "started_at", "created_at"):
        stamp = _child_stamp(kid.get(key))
        if stamp is not None:
            return stamp
    return -1.0


def _child_stamp(value: Any) -> float | None:
    if value is None or value is False:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value)
    text = _text(value)
    if not text:
        return None
    try:
        return float(text)
    except (TypeError, ValueError):
        pass
    try:
        from datetime import datetime

        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if moment.tzinfo is None:
            from datetime import UTC

            moment = moment.replace(tzinfo=UTC)
        return moment.timestamp()
    except (TypeError, ValueError):
        return None


def enabled(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_CP_LIVE_FOLLOW_UP``; unset, blank or anything but ``0`` is on."""
    source = os.environ if env is None else env
    return str(source.get(FOLLOW_UP_ENV, "1")).strip() != "0"


def _text(value: Any) -> str:
    return str(value or "").strip()


def _finding_text(finding: Any) -> str:
    if isinstance(finding, Mapping):
        location = _text(finding.get("location"))
        title = _text(finding.get("title") or finding.get("body"))
        severity = _text(finding.get("severity")).lower()
        head = f"[{severity}] " if severity else ""
        middle = f"{location} -- " if location and title else ""
        return f"{head}{middle}{title or location or _text(finding)}"[:2000]
    return _text(finding)[:2000]


def _finding_severity(finding: Any) -> str:
    if isinstance(finding, Mapping):
        return _text(finding.get("severity")).lower()
    parts = _text(finding).split(":", 1)
    return parts[0].strip().lower() if len(parts) == 2 else ""


def _findings(entry: Mapping[str, Any], row: Mapping[str, Any]) -> list[Any]:
    """The residual findings, in order; strings and dicts both accepted."""
    inputs = entry.get("inputs") if isinstance(entry, Mapping) else None
    inputs = inputs if isinstance(inputs, Mapping) else {}
    for source in (inputs.get("follow_up"), row.get("review_findings"), inputs.get("findings")):
        if isinstance(source, Mapping):
            items: Any = list(source.values())
        elif isinstance(source, str | bytes):
            items = [source]
        else:
            items = source
        if items:
            return list(items)
    return []


def _fingerprint(finding: Any) -> str:
    """A stable identity for one finding: its severity, location and title."""
    if isinstance(finding, Mapping):
        location = _text(finding.get("location")).lower()
        title = " ".join(_text(finding.get("title") or finding.get("body")).lower().split())
        severity = _text(finding.get("severity")).lower()
    else:
        location, title, severity = "", " ".join(_text(finding).lower().split()), _finding_severity(finding)
    digest = hashlib.sha1(f"{severity}|{location}|{title}".encode()).hexdigest()[:12]
    return digest


def _head(entry: Mapping[str, Any], row: Mapping[str, Any]) -> str:
    inputs = entry.get("inputs") if isinstance(entry, Mapping) else None
    inputs = inputs if isinstance(inputs, Mapping) else {}
    for key in ("delivered_head", "verdict_head"):
        head = _text(inputs.get(key))
        if head:
            return head
    return _text(row.get("head_sha"))


def follow_up_spec(entry: Mapping[str, Any], row: Mapping[str, Any], finding: Any) -> dict[str, Any]:
    """One follow-up job spec for one residual finding.

    ``parent_job_id`` is the WORK row, never a review job: the finding rides
    with the work it came from, it never re-opens the grind loop and it never
    blocks a merge. The key carries the finding digest and the reviewed head,
    so the same finding is filed once per head.
    """
    row = row if isinstance(row, Mapping) else {}
    entry = entry if isinstance(entry, Mapping) else {}
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    job_id = _text(entry.get("job_id") or row.get("job_id"))
    repo = _text(row.get("repo") or inputs.get("repo"))
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if not repo:
        raise live_registry.Refused("no_repo")
    kind = _text(row.get("kind")) or "build:zeroclaw"
    head = _head(entry, row)
    text = _finding_text(finding) or "(unrecorded finding)"
    digest = _fingerprint(finding)
    return {
        "kind": f"{FOLLOW_UP_KIND_PREFIX}{kind}",
        "description": (
            f"FOLLOW-UP (non-blocking) from the review-cap convergence on work job {job_id} "
            f"at head {head[:12] or '(unrecorded)'}. Finding: {text}. "
            "This finding is low/medium: it did NOT block the merge and is recorded here so it is "
            "not lost. Fix it on its own branch; do not touch the reviewed branch for it."
        ),
        "repo": repo,
        "project": row.get("project"),
        "base_branch": row.get("base_branch"),
        "priority": 0,
        "parent_job_id": job_id,
        "max_retries": 2,
        "eligible_kinds": ["zeroclaw"],
        "idempotency_key": f"{FOLLOW_UP_KEY_PREFIX}:{job_id}:{digest}:{head[:12] or 'nohead'}",
    }


def _review_child_findings(client: Any, job_id: str) -> list[Any]:
    """The residual findings the latest finished review child named, or ``[]``.

    The disposition engine's ``merge_with_follow_up_issue`` answer carries no
    finding list (its facts name only the worst severity); the review child
    that requested changes is what names them. ``[]`` when the client cannot
    list, nothing is finished, or nothing usable is named -- never a guess, and
    never an exception: an unread listing refuses the entry downstream instead
    of filing invented work.
    """
    list_jobs = getattr(client, "list_jobs", None)
    if not callable(list_jobs):
        return []
    try:
        listing = list_jobs(f"/v1/jobs?parent_job_id={job_id}&limit={CHILD_LIST_LIMIT}")
    except Exception:
        return []
    rows = listing.get("rows") if isinstance(listing, Mapping) else None
    if not isinstance(rows, list):
        rows = listing.get("jobs") if isinstance(listing, Mapping) else None
    if not isinstance(rows, list):
        return []
    kids = [kid for kid in rows if isinstance(kid, Mapping) and str(kid.get("kind") or "").startswith("review:")]
    if not kids:
        return []
    # Only the trusted statuses (done, needs-review): a non-terminal child
    # (queued/claimed/running) is still running, never an outcome -- reading
    # its half-written findings would file a guess. When nothing trusted
    # finished, return [] so the entry refuses downstream instead.
    finished = [kid for kid in kids if str(kid.get("status") or "") in _REVIEW_CHILD_FINISHED]
    if not finished:
        return []

    ordered = sorted(finished, key=_child_order, reverse=True)
    for kid in ordered:
        result = kid.get("result")
        if isinstance(result, str):
            import json as _json

            try:
                result = _json.loads(result)
            except (TypeError, ValueError):
                result = None
        if not isinstance(result, Mapping):
            continue
        for key in ("unresolved_findings", "findings"):
            items = result.get(key)
            if isinstance(items, Mapping):
                items = list(items.values())
            if isinstance(items, list) and items:
                return list(items)
    return []


async def file_follow_up(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """File one follow-up job per residual finding, or refuse without a call.

    The entry's own finding list is authoritative when present (the reviewer
    loop's convergence inputs). The disposition engine's answer carries none,
    so the handler then reads the latest finished review child's findings from
    the bus -- filing what the review named, never an invented list. Refused
    (no budget, no fact) for: the kill switch off, no job id, a lane-B row, a
    report row, a row whose kind is already a follow-up, and an entry with no
    usable findings. Findings above medium -- or with no parseable severity --
    are skipped, never filed (the decider treats an unknown severity as
    blocking and sends those to a human); when every finding is skipped the
    entry is refused, so a wrong decider cannot file high findings by accident
    and the refusal names them.
    """
    if not enabled():
        raise live_registry.Refused("follow_up_disabled")
    entry = entry if isinstance(entry, Mapping) else {}
    row = row if isinstance(row, Mapping) else {}
    job_id = _text(entry.get("job_id") or row.get("job_id"))
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if isinstance(row.get("lane_b_excluded"), bool) and row["lane_b_excluded"]:
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason(row) or bus_client.exclusion_reason({"repo": _text(row.get("repo"))}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    kind = _text(row.get("kind")).lower()
    if kind.startswith(_NON_WORK_KIND_PREFIXES):
        raise live_registry.Refused("not_a_work_row")
    findings = _findings(entry, row) or _review_child_findings(client, job_id)
    if not findings:
        raise live_registry.Refused("no_follow_up_findings")
    filed: list[Any] = []
    skipped: list[str] = []
    duplicates = 0
    for finding in findings:
        severity = _finding_severity(finding) or _UNKNOWN_SEVERITY
        if severity not in FOLLOW_UP_SEVERITIES:
            skipped.append(severity)
            continue
        spec = follow_up_spec(entry, row, finding)
        spec["submitter_urn"] = _text(getattr(client, "actor_urn", "")) or bus_client.actor_urn()
        try:
            response = client.submit_job(spec)
        except bus_client.BusCallError as exc:
            detail = _text(getattr(exc, "detail", ""))
            text = f"{detail} {exc}".lower()
            if "duplicate" in text or "dedup" in text or "idempotency" in text:
                duplicates += 1  # already filed for this (job, finding, head)
                continue
            raise
        filed.append(dict(response) if isinstance(response, Mapping) else {"result": response})
    if not filed and not duplicates:
        raise live_registry.Refused(f"no_filable_findings:{','.join(sorted(set(skipped))) or 'unknown'}")
    return {
        "follow_up_submitted": len(filed),
        "follow_up_skipped": len(skipped),
        "follow_up_duplicates": duplicates,
        "responses": filed,
    }


live_registry.register(LOOP, ACT_FOLLOW_UP, file_follow_up)
# The disposition engine answers the same action with a MERGE_TRAIN owner for a
# REVIEW_CHANGES row at the cap; without a disposition registration that answer
# is suppressed every tick (``handed_to_another_loop``) and can never execute.
# The handler is the same: the entry's finding list wins when present, else the
# latest finished review child's. Gated by the disposition allow-list
# (``HIVE_CP_LIVE_ACTIONS``), inert until the operator names it there.
live_registry.register(DISPOSITION_LOOP, ACT_FOLLOW_UP, file_follow_up)
