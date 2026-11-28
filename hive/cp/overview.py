"""One unit, one set of board numbers: the work-item overview (operator 2026-11-07, Astra audit finding a).

The dashboard used to count three different things under one header: triage
rows (jobs), lifecycle rows (jobs, attempts included) and lane counts (branch
roots). This read model counts ONE unit, the work item of
:mod:`hive.cp.work_items` -- ``(repo, branch root)``, the original authoring job
plus every verify / review / rework / refresh / retry on it -- and puts every
item in exactly one bucket, in this order (the first that applies wins):

==================  ============================================================
``merged_24h``      outcome merged, merged (phase entered) in the last 24 h
``merged_older``    outcome merged earlier
``needs_you``       a control-plane question on one of its jobs was escalated to
                    a named person (``GET /v1/cp/questions``: ``escalated``)
``stuck``           a triage row of the item is stuck (``flow_state == "stuck"``
                    when the triage rows carry it, else a category outside the
                    review pipeline, the dashboard's TQ_PIPELINE rule), or its
                    delivery's lifecycle phase is a stuck phase, or a
                    merge-ready delivery the lane will not merge (target
                    mismatch, failed verification)
``closed``          outcome closed
``lane_b_hold``     lane B owns it
``queued``          its delivery is queued / being placed
``authoring``       its delivery is being authored
``fixing``          a rework is running, or the review asked for changes
``reviewing``       a review job is claimed or running
``checking``        a verification is in flight, or the phase is verifying
``waiting_for_review``  delivered, no review running yet
``ready_to_merge``  approved and the lane would merge it
``other``           anything else (reported, never dropped)
==================  ============================================================

Pure: the router (``hive.bus.routers.cp_overview``) supplies the items, the
triage rows, the questions and the lifecycle rows, and says how complete each
input was.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from hive.cp import lifecycle_view
from hive.cp.work_items import branch_root

SCHEMA_VERSION = 1
DAY_S = 86400.0
#: buckets in classification order (also the order of ``counts``)
BUCKETS = (
    "merged_24h",
    "merged_older",
    "needs_you",
    "stuck",
    "closed",
    "lane_b_hold",
    "queued",
    "authoring",
    "fixing",
    "reviewing",
    "checking",
    "waiting_for_review",
    "ready_to_merge",
    "other",
)
#: the numbers the dashboard's flow header and status strip show
HEADLINE = (
    "waiting_for_review",
    "reviewing",
    "checking",
    "fixing",
    "ready_to_merge",
    "merged_24h",
    "needs_you",
    "stuck",
)
#: triage categories that move through the review pipeline on their own (dashboard TQ_PIPELINE)
TRIAGE_PIPELINE = frozenset({"new", "re_review", "reviewing", "verifying", "merge_ready"})
STUCK_PHASES = frozenset({"blocked_infra", "stale_base", "empty_delivery_wip", "needs_human"})
OPEN = frozenset({"queued", "offered", "claimed", "running"})
RUNNING = frozenset({"claimed", "running"})
_PHASE_BUCKET = {
    "queued": "queued",
    "placing": "queued",
    "authoring": "authoring",
    "verifying": "checking",
    "awaiting_review": "waiting_for_review",
    "stale_approval": "waiting_for_review",
    "review_changes_requested": "fixing",
    "lane_b_hold": "lane_b_hold",
    "closed": "closed",
}
DEFINITIONS = {
    "unit": "work item = (repo, branch root): the original authoring job and every verify, review, rework, "
    "refresh and retry job on that branch; each item is in exactly one bucket",
    "merged_24h": "work items whose delivery entered merged in the last 24 h (one per item, never attempts)",
    "needs_you": "a control-plane question on the item was escalated to a named person with a deadline",
    "stuck": "a triage row of the item is stuck (flow_state, else a non-pipeline category), its delivery is in "
    "a stuck lifecycle phase, or the lane will not merge its approved head",
    "waiting_for_review": "delivered, no review job running",
    "reviewing": "a review job is claimed or running",
    "checking": "a verification is in flight or the delivery is verifying",
    "fixing": "a rework is running or the review asked for changes",
    "ready_to_merge": "approved, and the lane merges into its target as-is",
}
#: which timestamp each age is measured from
AGE_BASIS = {
    "oldest_s": "phase_entered_at (the delivery's lifecycle phase entry), else last_activity_at",
}


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _lane_b(item: Mapping[str, Any]) -> bool:
    return str(item.get("repo") or "") in {"riskyeats", "etlantis", "calliope"}


def _triage_stuck(rows: list[Mapping[str, Any]]) -> str | None:
    """The stuck reason of an item's triage rows (reports never count); ``None`` when none is stuck."""
    rows = [r for r in rows if str((r.get("triage") or {}).get("category") or "") != "report"]
    if any("flow_state" in (r.get("triage") or {}) or "flow_state" in r for r in rows):
        for r in rows:
            state = (r.get("triage") or {}).get("flow_state", r.get("flow_state"))
            if state == "stuck":
                return str((r.get("triage") or {}).get("category") or "flow_state")
        return None
    cats = sorted({str((r.get("triage") or {}).get("category") or "other") for r in rows} - TRIAGE_PIPELINE)
    return cats[0] if cats else None


def _open(item: Mapping[str, Any]) -> dict[str, str]:
    """activity -> the most advanced open status of that activity (running beats queued)."""
    out: dict[str, str] = {}
    for a in item.get("timeline") or []:
        status = str(a.get("status") or "")
        if status not in OPEN:
            continue
        activity = str(a.get("activity") or "")
        if out.get(activity) not in RUNNING:
            out[activity] = status
    return out


def classify(
    item: Mapping[str, Any],
    *,
    triage_rows: list[Mapping[str, Any]],
    escalated: bool,
    lifecycle_row: Mapping[str, Any] | None,
    lane: Any,
    now: float,
) -> tuple[str, str]:
    """``(bucket, reason)`` of one work item."""
    outcome = str(item.get("outcome") or "")
    phase = str(item.get("phase") or "")
    if outcome == "merged":
        at = _num(item.get("phase_entered_at"))
        at = at if at is not None else _num(item.get("last_activity_at"))
        recent = at is not None and 0.0 <= now - at <= DAY_S
        return ("merged_24h" if recent else "merged_older"), "merged"
    if escalated:
        return "needs_you", "escalated question"
    reason = _triage_stuck(triage_rows)
    if reason is not None:
        return "stuck", reason
    if phase in STUCK_PHASES:
        return "stuck", phase
    if phase == "merge_ready" and lifecycle_row is not None:
        state = lifecycle_view.lane_state(lifecycle_row, lane)
        if state in {"blocked_tests", "target_mismatch"}:
            return "stuck", state
    if outcome == "closed":
        return "closed", phase or "closed"
    if phase == "lane_b_hold":
        return "lane_b_hold", phase
    live = _open(item)
    for activity in ("author", "retry"):
        if activity in live:
            return ("authoring" if live[activity] in RUNNING else "queued"), f"{activity} {live[activity]}"
    for activity in ("rework", "refresh"):
        if activity in live:
            return "fixing", f"{activity} {live[activity]}"
    for activity in ("re-review", "review"):
        if live.get(activity) in RUNNING:
            return "reviewing", f"{activity} {live[activity]}"
    if "verify" in live:
        return "checking", f"verify {live['verify']}"
    if any(a in live for a in ("re-review", "review")):
        return "waiting_for_review", "review queued"
    if phase == "merge_ready":
        return "ready_to_merge", phase
    bucket = _PHASE_BUCKET.get(phase)
    return (bucket, phase) if bucket else ("other", phase or "unknown")


def _empty_counts() -> dict[str, int]:
    return dict.fromkeys(BUCKETS, 0)


def build_overview(
    items: Iterable[Mapping[str, Any]],
    *,
    triage_rows: Iterable[Mapping[str, Any]] = (),
    questions: Iterable[Mapping[str, Any]] = (),
    lifecycle_rows: Iterable[Mapping[str, Any]] | None = None,
    lanes: Mapping[str, Any] | None = None,
    now: float,
    window: Mapping[str, Any],
    inputs: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """The overview body: counts per bucket overall and per repo, reasons, ages, scope and completeness.

    ``inputs`` names each source with its own ``complete`` flag (``True`` /
    ``False`` / ``None`` = unknown); the overview is complete only when every
    source is.
    """
    items = [i for i in items or [] if isinstance(i, Mapping)]
    lifecycle = {str(r.get("job_id")): r for r in lifecycle_rows or [] if isinstance(r, Mapping)}
    lanes = lanes or {}
    by_job: dict[str, int] = {}
    for idx, item in enumerate(items):
        for jid in item.get("activity_ids") or [a.get("id") for a in item.get("timeline") or []]:
            if jid:
                by_job.setdefault(str(jid), idx)
        if item.get("id"):
            by_job.setdefault(str(item["id"]), idx)
    # a triage row outside the window (or with no listed activity) is an item of its own: (repo, branch root)
    attached: dict[int, list[Mapping[str, Any]]] = {}
    orphans: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for row in triage_rows or []:
        if not isinstance(row, Mapping):
            continue
        idx = by_job.get(str(row.get("id") or ""))
        if idx is not None:
            attached.setdefault(idx, []).append(row)
            continue
        root = branch_root(row.get("head_branch"))
        key = (str(row.get("repo") or ""), root) if root else ("", "job:" + str(row.get("id") or ""))
        orphans.setdefault(key, []).append(row)
    escalated_jobs = {
        str(q.get("job_id") or q.get("job") or "")
        for q in questions or []
        if isinstance(q, Mapping) and q.get("escalated") is True and (q.get("human") or q.get("to"))
    } - {""}  # a question with no job names no item: it never escalates an id-less row
    counts = _empty_counts()
    by_repo: dict[str, dict[str, int]] = {}
    reasons: dict[str, dict[str, int]] = {}
    oldest: dict[str, float] = {}
    triage_stuck_items = 0
    reconcile = {
        "triage_stuck_items": 0,
        "triage_stuck_but_merged": 0,
        "triage_stuck_but_needs_you": 0,
        "stuck_outside_triage": 0,
    }

    def tally(bucket: str, reason: str, repo: str, age: float | None) -> None:
        counts[bucket] += 1
        per = by_repo.setdefault(repo, _empty_counts())
        per[bucket] += 1
        reasons.setdefault(bucket, {})
        reasons[bucket][reason] = reasons[bucket].get(reason, 0) + 1
        if age is not None and (bucket not in oldest or age > oldest[bucket]):
            oldest[bucket] = age

    for idx, item in enumerate(items):
        rows = attached.get(idx, [])
        ids = ({str(j) for j in item.get("activity_ids") or []} | {str(item.get("id") or "")}) - {""}
        delivering = str(item.get("delivering_job_id") or "")
        repo = str(item.get("repo") or "")
        bucket, reason = classify(
            item,
            triage_rows=rows,
            escalated=bool(ids & escalated_jobs),
            lifecycle_row=lifecycle.get(delivering),
            lane=lanes.get(repo),
            now=now,
        )
        stuck_in_triage = _triage_stuck(rows) is not None
        if stuck_in_triage:
            reconcile["triage_stuck_items"] += 1
            if bucket.startswith("merged"):
                reconcile["triage_stuck_but_merged"] += 1
            elif bucket == "needs_you":
                reconcile["triage_stuck_but_needs_you"] += 1
        elif bucket == "stuck":
            reconcile["stuck_outside_triage"] += 1
        entered = _num(item.get("phase_entered_at"))
        entered = entered if entered is not None else _num(item.get("last_activity_at"))
        tally(bucket, reason, repo, None if entered is None else max(now - entered, 0.0))
    for (repo, _root), rows in orphans.items():
        if all(str((r.get("triage") or {}).get("category") or "") == "report" for r in rows):
            continue  # reports settle with their parent row: never a work item (the triage ALL chip agrees)
        ids = {str(r.get("id") or "") for r in rows} - {""}
        reason = _triage_stuck(rows)
        if ids & escalated_jobs:
            bucket, why = "needs_you", "escalated question"
        elif reason is not None:
            bucket, why = "stuck", reason
        else:
            bucket, why = "waiting_for_review", "triage row outside the item window"
        if reason is not None:
            reconcile["triage_stuck_items"] += 1
            if bucket == "needs_you":
                reconcile["triage_stuck_but_needs_you"] += 1
        started = [s for s in (_num((r.get("triage") or {}).get("started_at")) for r in rows) if s is not None]
        tally(bucket, why, repo, max(now - min(started), 0.0) if started else None)
    triage_stuck_items = reconcile["triage_stuck_items"]
    complete_flags = [src.get("complete") for src in inputs.values()]
    complete = all(flag is True for flag in complete_flags)
    return {
        "v": SCHEMA_VERSION,
        "generated_at": now,
        "unit": "work_item",
        "window": dict(window),
        "complete": complete,
        "incomplete": sorted(name for name, src in inputs.items() if src.get("complete") is not True),
        "inputs": {name: dict(src) for name, src in inputs.items()},
        "items": sum(counts.values()),
        "headline": {key: counts[key] for key in HEADLINE},
        "counts": counts,
        "reasons": reasons,
        "oldest_s": oldest,
        "by_repo": by_repo,
        # how the STUCK number relates to the Triage Queue's own stuck count (one per item, reports excluded)
        "reconcile": {**reconcile, "triage_stuck_items": triage_stuck_items},
        "definitions": DEFINITIONS,
        "age_basis": AGE_BASIS,
    }
