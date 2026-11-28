"""Work items: one entry per delivery, with every job on it as an activity (operator 2026-11-06).

"For completed jobs we want all activity consolidated under the same job
instead of listing build and review and re-review and re-work as separate
ledger entries." A work item is ``(repo, branch root)``: the branch with its
trailing ``-rN`` rework suffixes removed (the rule ``hive.cp.runner.branch_root``
uses). A job joins the item of its parent when the parent is in the listing
(review children push to their own ``review/...`` ref), else the item of its
own branch; a job with neither is an item of its own.

The item is rooted at the ORIGINAL authoring job: the earliest ``build:`` /
``fix:`` job with no parent (``[verify]`` / ``[refresh]`` jobs excluded), else
the earliest job when the original fell out of the listing window. Each other
job is an activity, classified:

* ``verify``    ``verify:`` kinds and ``[verify]`` builds;
* ``review``    the first ``review:`` job of the item, ``re-review`` every later one;
* ``refresh``   a ``[refresh]`` job (the merge train's rebase);
* ``triage``    ``triage:`` kinds;
* ``rework``    another authoring job on a ``-rN`` branch, or a ``fix:`` job;
* ``retry``     another authoring job on the same branch (a resubmit).

The phase is the lifecycle state of the newest delivering activity (author,
rework, retry, refresh), else derived from its bus status. Pure: the router
(``hive.bus.routers.work_items``) supplies the job rows and lifecycle states.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

from hive import review_queue, review_verdict
from hive.cp.lifecycle import derive_lifecycle_state

SCHEMA_VERSION = 1
#: activities listed per item timeline
TIMELINE_MAX = 200
AUTHOR_KINDS = ("build:", "fix:")
DELIVERING = frozenset({"author", "rework", "retry", "refresh"})
TERMINAL_OUTCOMES = {"merged": "merged", "closed": "closed", "needs_human": "needs_human"}
IN_PROGRESS = "in progress"
#: A delivery that was cancelled, failed or dead-lettered WITHOUT merge evidence: not a completion (operator 2026-11-09:
#: "abort shouldn't be part of completions, it should be in a different container"). It carries ``abort_reason``.
ABORTED = "aborted"
ABORT_STATUSES = frozenset({"cancelled", "failed", "dead-letter", "failed_completion"})


def abort_reason(job: Mapping[str, Any]) -> str | None:
    """Why the job was aborted, or None when it was not (or it closed with merge evidence)."""
    if str(job.get("status") or "") not in ABORT_STATUSES:
        return None
    res = _result(job)
    ev = res.get("closure_evidence") if isinstance(res.get("closure_evidence"), Mapping) else {}
    if str(ev.get("merged_into") or "").strip():
        return None  # closed because its work already landed: a completion, not an abort
    close = res.get("close_reason") if isinstance(res.get("close_reason"), Mapping) else {}
    cancel = res.get("cancel") if isinstance(res.get("cancel"), Mapping) else {}
    for value in (
        close.get("reason"),
        res.get("failure_reason"),
        cancel.get("reason"),
        res.get("reason"),
        res.get("error"),
    ):
        if str(value or "").strip():
            return str(value).strip()[:240]
    return "no reason recorded"


#: statuses whose end IS an abort (operator 2026-11-09 21:20Z): an item whose
#: delivery ended this way is outcome "aborted", never a plain "closed".
ABORTED_STATUSES = frozenset({"cancelled", "failed", "failed_completion", "dead-letter"})


def _abort_reason(job: Mapping[str, Any]) -> str | None:
    """WHY the item aborted: ``result.close_reason.reason``, else the row's own
    ``failure_reason`` / ``last_decline_reason``. The audit-log patch reason is
    the router's legacy fallback for rows older than the close_reason stamp."""
    res = _result(job)
    close = res.get("close_reason")
    reason = str(close.get("reason") or "").strip() if isinstance(close, Mapping) else str(close or "").strip()
    if reason:
        return reason
    for key in ("failure_reason", "last_decline_reason"):
        value = str(res.get(key) or "").strip()
        if value:
            return value
    return None
_COST_RE = re.compile(r'"total_cost_usd"\s*:\s*([0-9]+(?:\.[0-9]+)?)')


def branch_root(head_branch: str | None) -> str:
    """``hv/x`` for ``hv/x`` and every ``hv/x-r1`` / ``hv/x-r1-r2`` rework (same rule as the runner)."""
    branch = str(head_branch or "").strip()
    while True:
        head, sep, tail = branch.rpartition("-")
        if not sep or len(tail) < 2 or tail[0] != "r" or not tail[1:].isdigit():
            return branch
        branch = head


def _id(job: Mapping[str, Any]) -> str:
    return str(job.get("id") or job.get("job_id") or "")


def _result(job: Mapping[str, Any]) -> dict:
    res = job.get("result")
    return dict(res) if isinstance(res, Mapping) else {}


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def job_cost(job: Mapping[str, Any]) -> float | None:
    """The run's spend: ``result.total_cost``, else zoder's ``total_cost_usd`` in the result text, else the
    bus estimate; ``None`` when nothing is recorded (unknown, never 0)."""
    res = _result(job)
    value = _num(res.get("total_cost"))
    if value is not None:
        return value
    found = None
    for key in ("error", "tail"):
        text = res.get(key)
        if isinstance(text, str):
            for match in _COST_RE.finditer(text):
                found = float(match.group(1))
    if found is not None:
        return found
    return _num(job.get("estimated_cost_usd"))


def job_host(job: Mapping[str, Any]) -> str:
    """The host part of the claim urn ``urn:agent:<kind>:<host>:<session>``; ``""`` otherwise."""
    host = str(job.get("claimed_host") or "").strip()
    if host:
        return host
    parts = str(job.get("claimed_by") or "").split(":")
    if len(parts) >= 5 and parts[0] == "urn" and parts[1] == "agent":
        return parts[3].strip().lower()
    return ""


def job_model(job: Mapping[str, Any]) -> str:
    """The model that did the job; for a review, the reviewer its verdict names comes first."""
    res = _result(job)
    reviewed = [
        (res.get("reviewer") or {}).get("model") if isinstance(res.get("reviewer"), Mapping) else None,
        (res.get("verdict") or {}).get("model") if isinstance(res.get("verdict"), Mapping) else None,
        res.get("review_model"),
    ]
    claimed = [job.get("claimed_model")]
    order = reviewed + claimed if str(job.get("kind") or "").startswith("review:") else claimed + reviewed
    for value in (*order, res.get("model")):
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def job_verdict(job: Mapping[str, Any]) -> str | None:
    """A review job's verdict word (``approve`` / ``request_changes`` / ...); ``None`` for any other job."""
    if not str(job.get("kind") or "").startswith("review:"):
        return None
    verdict = review_verdict.cp_child_verdict(_result(job)) or {}
    return review_queue.verdict_word(verdict.get("verdict")) or None


def _tagged(job: Mapping[str, Any], tag: str) -> bool:
    return tag in str(job.get("description") or "")


def _is_original(job: Mapping[str, Any]) -> bool:
    return (
        str(job.get("kind") or "").startswith(AUTHOR_KINDS)
        and not job.get("parent_job_id")
        and not _tagged(job, "[verify]")
        and not _tagged(job, "[refresh]")
    )


def _order(job: Mapping[str, Any]) -> tuple[float, str]:
    return (_num(job.get("started_at")) or 0.0, _id(job))


def _item_keys(jobs: list[Mapping[str, Any]]) -> dict[str, tuple[str, str]]:
    """job id -> item key: the parent's key when the parent is listed, else ``(repo, branch root)``."""
    by_id = {_id(j): j for j in jobs if _id(j)}
    keys: dict[str, tuple[str, str]] = {}

    def own(job: Mapping[str, Any]) -> tuple[str, str]:
        root = branch_root(job.get("head_branch"))
        return (str(job.get("repo") or ""), root) if root else ("", "job:" + _id(job))

    for job in jobs:
        start = _id(job)
        if not start or start in keys:
            continue
        chain, seen, node = [], set(), job
        while True:
            jid = _id(node)
            if jid in keys:
                key = keys[jid]
                break
            if jid in seen:  # a parent cycle: the job closes the loop on its own branch
                key = own(node)
                break
            seen.add(jid)
            chain.append(jid)
            parent = str(node.get("parent_job_id") or "")
            if parent and parent in by_id:
                node = by_id[parent]
                continue
            key = own(node)
            break
        for jid in chain:
            keys[jid] = key
    return keys


def _activity(job: Mapping[str, Any], root: Mapping[str, Any], reviews_seen: int) -> str:
    kind = str(job.get("kind") or "")
    if job is root:
        return "author"
    if kind.startswith("verify:") or _tagged(job, "[verify]"):
        return "verify"
    if kind.startswith("review:"):
        return "review" if reviews_seen == 0 else "re-review"
    if _tagged(job, "[refresh]"):
        return "refresh"
    if kind.startswith("triage:"):
        return "triage"
    if kind.startswith("fix:") or str(job.get("head_branch") or "") != str(root.get("head_branch") or ""):
        return "rework"
    return "retry"


def _phase(job: Mapping[str, Any], states: Mapping[str, str]) -> str:
    stored = states.get(_id(job))
    if stored:
        return str(stored)
    try:
        return derive_lifecycle_state(str(job.get("status") or ""), None)
    except ValueError:
        return "queued" if not job.get("status") else str(job.get("status"))


def build_work_items(
    jobs: Iterable[Mapping[str, Any]],
    states: Mapping[str, str] | None = None,
    *,
    now: float,
    entered: Mapping[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Every work item in the listing, newest activity first.

    ``entered`` (job id -> lifecycle ``entered_at``) dates the phase: an item's
    ``phase_entered_at`` is when its delivering job entered that phase (``None``
    without the control-plane store).
    """
    states = states or {}
    entered = entered or {}
    listed = [j for j in jobs or [] if isinstance(j, Mapping) and _id(j)]
    keys = _item_keys(listed)
    groups: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for job in listed:
        groups.setdefault(keys[_id(job)], []).append(job)
    items = []
    for (repo, _root), members in groups.items():
        members.sort(key=_order)
        root = next((j for j in members if _is_original(j)), members[0])
        timeline, counts, reviews = [], {}, 0
        delivering: Mapping[str, Any] | None = None
        branches: set[str] = set()
        total, known = 0.0, 0
        for job in members:
            activity = _activity(job, root, reviews)
            if activity in {"review", "re-review"}:
                reviews += 1
            if activity in DELIVERING:
                delivering = job
                if job.get("head_branch"):
                    branches.add(str(job.get("head_branch")))
            counts[activity] = counts.get(activity, 0) + 1
            cost = job_cost(job)
            if cost is not None:
                total += cost
                known += 1
            timeline.append(
                {
                    "activity": activity,
                    "kind": str(job.get("kind") or ""),
                    "id": _id(job),
                    "parent_job_id": job.get("parent_job_id"),
                    "branch": job.get("head_branch"),
                    "model": job_model(job) or None,
                    "host": job_host(job) or None,
                    "status": job.get("status"),
                    "verdict": job_verdict(job),
                    "cost": cost,
                    "started_at": _num(job.get("started_at")),
                    "ended_at": _num(job.get("ended_at")),
                }
            )
        phase = _phase(delivering or root, states)
        outcome = TERMINAL_OUTCOMES.get(phase, IN_PROGRESS)
        aborted_why = abort_reason(delivering or root) if outcome == "closed" else None
        if aborted_why is not None:
            outcome = ABORTED
        if any(str(a.get("status") or "") in OPEN_STATUSES for a in timeline):
            # a stage still queued/claimed/running: the cycle is not over, whatever the delivery's phase says
            outcome = IN_PROGRESS
        speaker = delivering or root
        # WHY the item ended this way: ``outcome_reason`` is the branch's
        # extraction (None when the row carries none -- the router's audit-log
        # enrichment keys on that), while ``abort_reason`` above is the
        # ledger's stable string. Merge evidence stays integrate's rule
        # (operator 2026-11-09: "abort shouldn't be part of completions").
        outcome_reason = _abort_reason(speaker) if outcome == ABORTED else None
        stages = build_stages(timeline, phase if outcome != IN_PROGRESS else None)
        in_flight = [i for i, st in enumerate(stages) if st["in_flight"]]
        stamps = [t for a in timeline for t in (a["started_at"], a["ended_at"]) if t is not None]
        branch = branch_root(root.get("head_branch")) or str(root.get("head_branch") or "") or _id(root)
        delivered_at = _num(speaker.get("ended_at")) if str(speaker.get("status") or "") in DELIVERED_STATUSES else None
        items.append(
            {
                "id": _id(root),
                "root_job_id": _id(root),
                "root_kind": str(root.get("kind") or ""),
                "title": branch,
                "repo": repo or str(root.get("repo") or ""),
                # the branches the item delivered on (review children push to their own review/ ref)
                "branches": sorted(branches),
                "phase": phase,
                "outcome": outcome,
                # WHY the item aborted (close_reason.reason / failure_reason /
                # last_decline_reason / the router's audit-log fallback)
                "outcome_reason": outcome_reason,
                "completed": outcome in COMPLETED_OUTCOMES,
                "abort_reason": aborted_why if outcome == ABORTED else None,
                "author_model": job_model(root) or None,
                "total_cost": round(total, 6) if known else None,
                "cost_known": known,
                "attempts": sum(counts.get(k, 0) for k in DELIVERING),
                "counts": counts,
                "enumeration": enumerate_activities(timeline),
                "stages": stages[: TIMELINE_MAX + 1],
                # the newest stage still queued/claimed/running, highlighted on the card
                "in_flight_stage": in_flight[-1] if in_flight else None,
                # separate clocks (operator 2026-11-07, Astra finding c): submitted, delivered, phase entered,
                # last activity; ``age_s`` is measured from ``age_basis``
                "delivering_job_id": _id(speaker),
                "created_at": _num(root.get("started_at")),
                "delivered_at": delivered_at,
                "phase_entered_at": _num(entered.get(_id(speaker))),
                "first_activity_at": min(stamps) if stamps else None,
                "last_activity_at": max(stamps) if stamps else None,
                "age_s": (max(now - max(stamps), 0.0) if stamps else None),
                "age_basis": "last_activity_at",
                "activities": len(timeline),
                "timeline": timeline[:TIMELINE_MAX],
                "timeline_truncated": len(timeline) > TIMELINE_MAX,
                # every activity id, so a lookup finds an activity beyond the displayed timeline
                "activity_ids": [a["id"] for a in timeline],
            }
        )
    items.sort(key=lambda i: (i["last_activity_at"] or 0.0, i["id"]), reverse=True)
    return items


#: an item whose cycle is over (needs_human still waits for a person);
#: "aborted" is over too -- it just ended by cancellation/failure/dead-letter
COMPLETED_OUTCOMES = frozenset({"merged", "closed"})
#: kinds that are lifecycle helpers, never deliverables of their own
HELPER_KINDS = ("review:", "verify:", "triage:", "doctor:")


def is_deliverable_item(item: Mapping[str, Any]) -> bool:
    """Whether an item is the deliverable itself, not a helper child's own row."""
    return not str(item.get("root_kind") or "").startswith(HELPER_KINDS)


def split_deliverable(items):
    """(deliverable, lifecycle activity) split: helpers are never completions."""
    deliverable, helpers = [], []
    for item in items:
        (deliverable if is_deliverable_item(item) else helpers).append(item)
    return deliverable, helpers


OPEN_STATUSES = frozenset({"queued", "offered", "claimed", "running"})
#: statuses of a delivery that pushed its work (its ``ended_at`` is the delivery time)
DELIVERED_STATUSES = frozenset({"done", "needs-review"})
FAILED_STATUSES = frozenset({"failed", "failed_completion", "cancelled", "dead-letter"})
#: activity -> (stage name, noun used in "<noun> n of N")
STAGE_NAMES = {
    "author": ("authored", "author"),
    "verify": ("verified", "verify"),
    "review": ("reviewed", "review"),
    "re-review": ("re-reviewed", "review"),
    "rework": ("reworked", "rework"),
    "refresh": ("refreshed", "refresh"),
    "retry": ("retried", "retry"),
    "triage": ("triaged", "triage"),
}
APPROVE = frozenset({"approve", "approved", "lgtm_structured"})
CHANGES = frozenset({"request_changes", "changes_requested"})
BLOCKED = frozenset({"blocked", "reject", "rejected"})


def review_class(activity: Mapping[str, Any]) -> str:
    """approve / request_changes / blocked / failed / no_verdict for one review activity."""
    verdict = str(activity.get("verdict") or "")
    if verdict in APPROVE:
        return "approve"
    if verdict in CHANGES:
        return "request_changes"
    if verdict in BLOCKED:
        return "blocked"
    if str(activity.get("status") or "") in FAILED_STATUSES:
        return "failed"
    return "no_verdict"


def verify_class(activity: Mapping[str, Any]) -> str:
    status = str(activity.get("status") or "")
    if status == "done":
        return "pass"
    if status in FAILED_STATUSES:
        return "fail"
    return "open"


def enumerate_activities(timeline: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Explicit counts: reviews by verdict, re-reviews, reworks, refreshes, verifies by result, retries."""
    out: dict[str, Any] = {
        "reviews": {"total": 0, "approve": 0, "request_changes": 0, "blocked": 0, "no_verdict": 0, "failed": 0},
        "re_reviews": 0,
        "reworks": 0,
        "refreshes": 0,
        "verifies": {"total": 0, "pass": 0, "fail": 0, "open": 0},
        "retries": 0,
    }
    for a in timeline:
        activity = a.get("activity")
        if activity in {"review", "re-review"}:
            out["reviews"]["total"] += 1
            out["reviews"][review_class(a)] += 1
            if activity == "re-review":
                out["re_reviews"] += 1
        elif activity == "verify":
            out["verifies"]["total"] += 1
            out["verifies"][verify_class(a)] += 1
        elif activity in {"rework", "refresh", "retry"}:
            out[{"rework": "reworks", "refresh": "refreshes", "retry": "retries"}[activity]] += 1
    return out


def build_stages(timeline: list[Mapping[str, Any]], terminal: str | None) -> list[dict[str, Any]]:
    """The item's stages in order, numbered per noun ("review 2 of 3"), plus the terminal stage once over."""
    totals: dict[str, int] = {}
    for a in timeline:
        noun = STAGE_NAMES.get(str(a.get("activity")), ("", str(a.get("activity"))))[1]
        totals[noun] = totals.get(noun, 0) + 1
    seen: dict[str, int] = {}
    stages = []
    for a in timeline:
        stage, noun = STAGE_NAMES.get(str(a.get("activity")), (str(a.get("activity")), str(a.get("activity"))))
        seen[noun] = seen.get(noun, 0) + 1
        n, of = seen[noun], totals[noun]
        model = a.get("model")
        if noun == "author":
            label = "authored" + (f" by {model}" if model else "")
        elif noun == "review":
            word = a.get("verdict") or review_class(a).replace("_", " ")
            label = f"review {n} of {of}: {word}" + (f" by {model}" if model else "")
        elif noun == "verify":
            label = f"verify {n} of {of}: {verify_class(a)}"
        else:
            label = f"{noun} {n} of {of}"
        stages.append(
            {
                "stage": stage,
                "n": n,
                "of": of,
                "label": label,
                "id": a.get("id"),
                "kind": a.get("kind"),
                "status": a.get("status"),
                "host": a.get("host"),
                "model": model,
                "reviewer_model": model if noun == "review" else None,
                "verdict": a.get("verdict"),
                "in_flight": str(a.get("status") or "") in OPEN_STATUSES,
                "started_at": a.get("started_at"),
                "ended_at": a.get("ended_at"),
            }
        )
    if terminal:
        stages.append(
            {
                "stage": terminal,
                "n": 1,
                "of": 1,
                "label": terminal.replace("_", " "),
                "id": None,
                "kind": None,
                "status": terminal,
                "host": None,
                "model": None,
                "reviewer_model": None,
                "verdict": None,
                "in_flight": False,
                "started_at": None,
                "ended_at": None,
            }
        )
    return stages


def summarize(items: Iterable[Mapping[str, Any]], *, now: float) -> dict[str, Any]:
    """Board numbers counted in work items (never in jobs), plus the enumerations summed across items."""
    items = list(items)
    totals = enumerate_activities([])
    in_flight: dict[str, int] = {}
    out = {
        "items": len(items),
        "completed": 0,
        "merged": 0,
        "closed": 0,
        "aborted": 0,
        "needs_human": 0,
        "in_progress": 0,
    }
    completed_30m = 0
    for item in items:
        outcome = str(item.get("outcome") or IN_PROGRESS)
        if outcome == IN_PROGRESS:
            out["in_progress"] += 1
        elif outcome in out:
            out[outcome] += 1
        if item.get("completed"):
            out["completed"] += 1
            last = item.get("last_activity_at")
            if isinstance(last, (int, float)) and now - float(last) <= 1800:
                completed_30m += 1
        idx = item.get("in_flight_stage")
        stages = item.get("stages") or []
        if isinstance(idx, int) and 0 <= idx < len(stages):
            status = str(stages[idx].get("status") or "")
            in_flight[status] = in_flight.get(status, 0) + 1
        en = item.get("enumeration") if isinstance(item.get("enumeration"), Mapping) else {}
        # only the keys enumerate_activities() defines are summed, each in its own shape: an item from
        # another producer with an unknown key or a mismatched type is skipped, never a KeyError
        for key, slot in totals.items():
            value = en.get(key)
            if isinstance(slot, dict) and isinstance(value, Mapping):
                for sub in slot:
                    n = value.get(sub)
                    if isinstance(n, int) and not isinstance(n, bool):
                        slot[sub] += n
            elif isinstance(slot, int) and isinstance(value, int) and not isinstance(value, bool):
                totals[key] += value
    return {**out, "completed_30m": completed_30m, "in_flight": in_flight, "totals": totals}


def find_item(items: Iterable[Mapping[str, Any]], job_id: str) -> Mapping[str, Any] | None:
    """The item whose root or any activity is ``job_id``."""
    for item in items:
        ids = item.get("activity_ids") or [a.get("id") for a in item.get("timeline") or []]
        if item.get("id") == job_id or job_id in ids:
            return item
    return None
