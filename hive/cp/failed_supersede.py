"""Failed attempts whose work another row owns: closed with the evidence (2026-11-12).

Live 2026-11-12 15:15Z: 64 failed rows, 48 of them fix-round attempts of 12 parents (11 failed attempts on
one cix-installer branch, 7 on one graeae-hive branch). Each was asked about, parked (``R3`` for every
``delivery_integrity_check_failed``) or left -- one row at a time, for ever -- although the WORK lives on the
branch, not in a failed attempt: the branch's open row reviews and merges the tip, and a newer attempt of
the same parent says more than an older one. This stage settles the attempt rows so what is left of the
failed queue is one row per piece of work nobody owns.

A failed row is superseded, and closed with ``close_with_evidence`` (reason :data:`CLOSE_REASON`, the branch
kept), when the tick's lifecycle rows prove ONE of:

* ``open_owner`` -- another non-report row of the same repo and head branch is in an open state (queued,
  authoring, awaiting/in review, checking, merge-ready, changes requested ...): that row owns the branch tip;
* ``newer_attempt`` -- a newer failed row with the same parent, head branch and kind family (build / review
  / verify) exists: only the newest failed attempt of a parent stays (it carries the question);
* ``parent_closed`` -- the row's parent is cancelled: the work item was settled by a loop or a person, and
  its attempts follow it.

Never: a lane-B row, an owner-protected row, a row with local-only (unpushed) commits (the unpushed-head redo
owns those), or a row whose facts cannot name a branch. Pure: the caller passes the tick's rows.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

#: ``close_with_evidence`` reason for a failed row this stage settles (``live_registry.FAILED_ROW_CLOSE_REASONS``)
CLOSE_REASON = "failed_row_superseded"
#: the failed-row stage's rule family (``hive.cp.orphan_failures.RULE_PREFIX``): the same matrix row and decision logic
RULE_PREFIX = "orphan_failure:superseded:"
#: lifecycle states in which a row owns its branch tip (``hive.cp.lifecycle.LIFECYCLE_STATES`` minus the ends)
OPEN_STATES = frozenset(
    {
        "queued",
        "placing",
        "authoring",
        "verifying",
        "awaiting_review",
        "stale_approval",
        "blocked_infra",
        "stale_base",
        "review_changes_requested",
        "checking",
        "in_review",
        "merge_ready",
        "needs_human",
    }
)
REPORT_PREFIXES = ("review:", "verify:", "triage:")


def _text(value: Any) -> str:
    return str(value or "").strip()


def _id(row: Mapping[str, Any]) -> str:
    return _text(row.get("job_id") or row.get("id"))


def family(kind: Any) -> str:
    """``build`` / ``review`` / ``verify`` / ``triage``: the attempt family a newer attempt must share."""
    text = _text(kind).lower()
    for prefix in REPORT_PREFIXES:
        if text.startswith(prefix) or text == prefix[:-1]:
            return prefix[:-1]
    return "build"


class Index:
    """The tick's rows by branch and by parent, built once per tick."""

    def __init__(self, rows: Iterable[Mapping[str, Any]]):
        self.by_id: dict[str, Mapping[str, Any]] = {}
        self.by_branch: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
        self.by_parent: dict[str, list[Mapping[str, Any]]] = {}
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            job_id = _id(row)
            if not job_id:
                continue
            self.by_id[job_id] = row
            branch = _text(row.get("head_branch"))
            if branch:
                self.by_branch.setdefault((_text(row.get("repo")), branch), []).append(row)
            parent = _text(row.get("parent_job_id"))
            if parent:
                self.by_parent.setdefault(parent, []).append(row)


def _evidence(row: Mapping[str, Any], why: str, other: Mapping[str, Any] | None, **extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {
        "why": why,
        "head_branch": _text(row.get("head_branch")),
        "parent_job_id": _text(row.get("parent_job_id")) or None,
        "kind": _text(row.get("kind")) or None,
        "close_reason": CLOSE_REASON,
    }
    if other is not None:
        out["superseded_by"] = _id(other)
        out["superseded_by_state"] = _text(other.get("state")) or None
        out["superseded_by_status"] = _text(other.get("status")) or None
    out.update(extra)
    return out


def decision(row: Mapping[str, Any], index: Index, *, excluded: bool = False) -> dict[str, Any] | None:
    """``{"rule", "action", "reason", "evidence"}`` closing a superseded failed row, or ``None``.

    ``excluded`` is the caller's lane-B / owner-protection verdict for the row (never decided here).
    """
    if excluded or not isinstance(row, Mapping):
        return None
    if _text(row.get("status")) != "failed":
        return None
    if row.get("pushed") is False or row.get("local_commits_only") is True:
        return None  # unpushed work: the redo stage keeps it
    job_id = _id(row)
    repo = _text(row.get("repo"))
    branch = _text(row.get("head_branch"))
    if not job_id or not branch:
        return None
    mine = family(row.get("kind"))
    parent = _text(row.get("parent_job_id"))

    if mine == "build":
        owners = [
            other
            for other in index.by_branch.get((repo, branch), ())
            if _id(other) != job_id
            and family(other.get("kind")) == "build"
            and _text(other.get("state")) in OPEN_STATES
            and _text(other.get("status")) != "failed"
        ]
        if owners:
            owner = max(owners, key=_id)
            return _close(
                row,
                "open_owner",
                f"{_id(owner)[:13]} ({_text(owner.get('state'))}) owns {branch}; this attempt is moot",
                owner,
            )

    siblings = index.by_parent.get(parent, ()) if parent else index.by_branch.get((repo, branch), ())
    newer = [
        other
        for other in siblings
        if _id(other) > job_id
        and _text(other.get("status")) == "failed"
        and _text(other.get("head_branch")) == branch
        and family(other.get("kind")) == mine
        and (_text(other.get("parent_job_id")) == parent)
    ]
    if newer:
        latest = max(newer, key=_id)
        return _close(
            row,
            "newer_attempt",
            f"a newer failed attempt {_id(latest)[:13]} of the same work carries the question",
            latest,
        )

    if parent:
        owner = index.by_id.get(parent)
        if owner is not None and _text(owner.get("status")) == "cancelled":
            return _close(row, "parent_closed", f"its parent {parent[:13]} is cancelled; the attempt follows it", owner)
    return None


def _close(row: Mapping[str, Any], why: str, reason: str, other: Mapping[str, Any] | None) -> dict[str, Any]:
    return {
        "rule": f"{RULE_PREFIX}{why}",
        "action": "close_with_evidence",
        "tier": "automatic",
        "reason": f"failed attempt superseded ({why}): {reason}",
        "evidence": _evidence(row, why, other),
    }
