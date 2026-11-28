"""One open build row per work item (operator 2026-11-07).

A work item here is ``(repo, head_branch)`` over its AUTHORING rows (``build:`` / ``fix:`` kinds): the
original delivery, its ``[refresh]`` rebases, retries and fix rounds all push the same branch. Review, verify
and triage rows are reports about the item and never part of it.

Live 2026-11-07: ``hv/forge-forgejo-adapter-20261106`` carried nine needs-review/failed build rows, all
``[refresh]`` jobs. Two rows of the branch were ``merge_ready`` at once and each queued its own refresh on
every target move; a parent kept queueing refreshes while an earlier one still ran or waited for review; and
every one of the nine rows took review slots. The rules this module answers:

* while one authoring row of the item is in flight, the item's other rows neither merge, refresh nor take a
  review slot -- the branch is being written (``branch_in_flight``);
* a row with a NEWER open row on the same branch waits (``superseded_on_branch``): the newer row carries the
  branch tip, which contains the older head. Nothing is cancelled and no delivered head is dropped; a newer
  row that closes (failed, cancelled) hands the item back to the older row.

Pure over the lifecycle rows a tick reads (their ``kind`` / ``head_branch`` facts), plus one read-only query of
the decisions table for the durable refresh history.
"""

from __future__ import annotations

import json
import math
import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

AUTHORING_PREFIXES = ("build:", "fix:")
#: lifecycle states of a row whose worker is (or is about to be) writing the branch
IN_FLIGHT_STATES = frozenset({"queued", "placing", "authoring"})
#: lifecycle states of a delivered row that still decides the item's next step
OPEN_DELIVERED_STATES = frozenset(
    {
        "verifying",
        "awaiting_review",
        # 2026-11-07 (hv/direct-ghost-rows-20261107): delivered rows waiting on a re-review, infra or a rebase
        "stale_approval",
        "blocked_infra",
        "stale_base",
        "review_changes_requested",
        "merge_ready",
        "needs_human",
    }
)
OPEN_STATES = IN_FLIGHT_STATES | OPEN_DELIVERED_STATES
STALLED_DELIVERED_STATES = frozenset(
    {"stale_approval", "blocked_infra", "stale_base", "review_changes_requested", "needs_human"}
)
#: an in-flight row older than this holds nothing: a ghost claim must not freeze a branch forever
IN_FLIGHT_MAX_AGE_S = 86400.0
DELIVERED_MAX_AGE_ENV = "HIVE_CP_HOLDER_DELIVERED_MAX_AGE_S"
DELIVERED_MAX_AGE_S = 21600.0

RULE_IN_FLIGHT = "branch_in_flight"
RULE_SUPERSEDED = "superseded_on_branch"


@dataclass(frozen=True)
class Holder:
    """The row that holds a work item instead of the row it was looked up for."""

    job_id: str
    state: str
    in_flight: bool

    @property
    def rule(self) -> str:
        return RULE_IN_FLIGHT if self.in_flight else RULE_SUPERSEDED

    def reason(self) -> str:
        if self.in_flight:
            return f"job {self.job_id} is still writing the branch ({self.state}); one build row per work item"
        return f"newer job {self.job_id} ({self.state}) carries the branch tip; it decides the work item"


def created_at(row: Mapping[str, Any]) -> float | None:
    """The UUIDv7 timestamp of the row's id, else when it entered its state."""
    jid = str(row.get("job_id") or row.get("id") or "").replace("-", "")
    if len(jid) == 32 and jid[12] == "7":
        try:
            return int(jid[:12], 16) / 1000.0
        except ValueError:
            pass
    for field in ("entered_at", "first_seen_at"):
        entered = row.get(field)
        if isinstance(entered, int | float) and not isinstance(entered, bool) and math.isfinite(entered):
            return float(entered)
    return None


def work_item_key(row: Mapping[str, Any]) -> tuple[str, str] | None:
    """``(repo, head_branch)`` for an authoring row; ``None`` for a report row or a row without the facts."""
    kind = str(row.get("kind") or "")
    repo = str(row.get("repo") or "").strip()
    branch = str(row.get("head_branch") or "").strip()
    if not kind.startswith(AUTHORING_PREFIXES) or not repo or not branch:
        return None
    return repo, branch


def _order(row: Mapping[str, Any]) -> tuple[float, str]:
    at = created_at(row)
    # Unknown dates must remain conservative holders, never silently rank behind dated work.
    return (at if at is not None else float("inf"), str(row.get("job_id") or row.get("id") or ""))


def _expired_in_flight(row: Mapping[str, Any], now: float, rows=()) -> bool:
    if str(row.get("state") or "") not in IN_FLIGHT_STATES or _progressing(row, rows):
        return False
    at = created_at(row)
    return at is not None and now - at > IN_FLIGHT_MAX_AGE_S


def delivered_max_age_s() -> float:
    """Maximum age for a stalled delivered holder; zero disables expiry."""
    try:
        return max(0.0, float(os.environ.get(DELIVERED_MAX_AGE_ENV, DELIVERED_MAX_AGE_S)))
    except (TypeError, ValueError):
        return DELIVERED_MAX_AGE_S


def _progressing(row: Mapping[str, Any], rows: Iterable[Mapping[str, Any]]) -> bool:
    """A running review/fix, or merged lifecycle, keeps a delivered row alive."""
    if str(row.get("state") or "") in {"in_review", "merged"} or row.get("review_in_flight") is True:
        return True
    jid = str(row.get("job_id") or row.get("id") or "")
    return any(
        str(child.get("parent_job_id") or "") == jid
        and str(child.get("state") or "") in IN_FLIGHT_STATES | {"in_review"}
        for child in rows if isinstance(child, Mapping)
    )


def _expired_delivered(row: Mapping[str, Any], now: float, rows: Iterable[Mapping[str, Any]]) -> bool:
    if str(row.get("state") or "") not in STALLED_DELIVERED_STATES or _progressing(row, rows):
        return False
    key = work_item_key(row)
    # Age applies to a row only while it is the newer branch owner holding an older sibling.
    if key is None or not any(
        work_item_key(other) == key
        and str(other.get("state") or "") in OPEN_STATES
        and _order(other) < _order(row)
        for other in rows if isinstance(other, Mapping)
    ):
        return False
    limit = delivered_max_age_s()
    at = created_at(row)
    # Legacy ids acquire a durable first_seen_at before the runner decides holders.
    return limit > 0 and at is not None and now - at > limit


def undated_delivered_holders(rows: Iterable[Mapping[str, Any]]) -> list[str]:
    """Return ids of delivered rows that can hold a branch but lack a usable timestamp."""
    return [
        str(row.get("job_id") or row.get("id") or "") for row in rows or []
        if isinstance(row, Mapping)
        and str(row.get("state") or "") in OPEN_DELIVERED_STATES
        and work_item_key(row) is not None and created_at(row) is None
    ]


def expired_delivered_holders(rows: Iterable[Mapping[str, Any]], *, now: float) -> dict[str, str]:
    """Map waiting row ids to the expired delivered holder id explaining why it may proceed."""
    materialized = [row for row in rows or [] if isinstance(row, Mapping)]
    grouped: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for row in materialized:
        key = work_item_key(row)
        if key is not None and str(row.get("state") or "") in OPEN_STATES:
            grouped.setdefault(key, []).append(row)
    out: dict[str, str] = {}
    for members in grouped.values():
        expired = [r for r in members if _expired_delivered(r, now, materialized)]
        for old in members:
            old_id = str(old.get("job_id") or old.get("id") or "")
            for holder in expired:
                if _order(holder) > _order(old):
                    out[old_id] = str(holder.get("job_id") or holder.get("id") or "")
                    break
    return out


def holders(rows: Iterable[Mapping[str, Any]], *, now: float) -> dict[str, Holder]:
    """``job_id -> Holder`` for every OPEN authoring row that must wait for another row of its work item.

    A row is held by an in-flight row of its item (any age order, younger than :data:`IN_FLIGHT_MAX_AGE_S`),
    else by the newest open row created after it. The item's head (the newest open row, or the in-flight one)
    is never in the map, and neither is a closed or merged row.
    """
    groups: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    materialized = [row for row in rows or [] if isinstance(row, Mapping)]
    for row in materialized:
        key = work_item_key(row)
        if key is None or str(row.get("state") or "") not in OPEN_STATES or _expired_in_flight(row, now, materialized) or _expired_delivered(row, now, materialized):
            continue  # an expired in-flight row (a ghost claim) neither holds nor is held
        groups.setdefault(key, []).append(row)
    out: dict[str, Holder] = {}
    for members in groups.values():
        if len(members) < 2:
            continue
        members = sorted(members, key=_order)
        flying = [r for r in members if str(r.get("state") or "") in IN_FLIGHT_STATES]
        newest = members[-1]
        for row in members:
            jid = str(row.get("job_id") or row.get("id") or "")
            if row in flying:
                continue  # a writer is never held: it IS the item while it runs
            busy = next((r for r in reversed(flying) if r is not row), None)
            if busy is not None:
                out[jid] = Holder(str(busy.get("job_id") or busy.get("id") or ""), str(busy.get("state") or ""), True)
            elif row is not newest:
                out[jid] = Holder(
                    str(newest.get("job_id") or newest.get("id") or ""), str(newest.get("state") or ""), False
                )
    return out


@dataclass
class RefreshHistory:
    """What the durable decisions table says about one branch's refreshes inside the window."""

    submitted: set[str]
    refused_at_cap: bool = False

    @property
    def count(self) -> int:
        return len(self.submitted)


def _loads(text: Any) -> dict[str, Any]:
    if isinstance(text, Mapping):
        return dict(text)
    try:
        value = json.loads(text or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


async def refresh_history(
    conn, rows: Iterable[Mapping[str, Any]], *, now: float, window_s: float, loop: str = "merge_train"
) -> dict[tuple[str, str], RefreshHistory]:
    """``(repo, branch) -> RefreshHistory`` from the decisions the merge train recorded in ``window_s``.

    A refresh is a LIVE merge decision whose response says ``refresh_submitted`` and is not ``coalesced`` onto
    an existing bus job; distinct bus job ids are counted. The branch is the response's own ``branch`` (written
    since 2026-11-07), else the branch of the decided job as the lifecycle rows know it. A ``refresh_cap``
    refusal recorded in the window sets ``refused_at_cap``. This is the cap's durable half: the in-memory
    counter in :mod:`hive.cp.live_mergetrain` is emptied by every runner restart.
    """
    branch_of: dict[str, tuple[str, str]] = {}
    for row in rows or []:
        if isinstance(row, Mapping) and row.get("head_branch"):
            branch_of[str(row.get("job_id") or "")] = (str(row.get("repo") or ""), str(row["head_branch"]))
    cursor = await conn.execute(
        "SELECT job_id, mode, inputs_json, outcome_json FROM decisions WHERE loop = ? AND created_at >= ?",
        (loop, float(now) - float(window_s)),
    )
    fetched = cursor.fetchall()
    if hasattr(fetched, "__await__"):
        fetched = await fetched
    out: dict[tuple[str, str], RefreshHistory] = {}
    for job_id, mode, inputs_json, outcome_json in list(fetched or []):
        outcome = _loads(outcome_json)
        response = outcome.get("response") if isinstance(outcome.get("response"), Mapping) else {}
        known = branch_of.get(str(job_id or ""))
        repo = str(response.get("repo") or _loads(inputs_json).get("repo") or (known[0] if known else "") or "")
        branch = str(response.get("branch") or (known[1] if known else "") or "")
        if not repo or not branch:
            continue
        if str(mode or "") == "live" and response.get("refresh_submitted") and not response.get("coalesced"):
            entry = out.setdefault((repo, branch), RefreshHistory(set()))
            entry.submitted.add(str(response.get("id") or f"{job_id}:{len(entry.submitted)}"))
        elif str(outcome.get("live_refused") or "") == "refresh_cap":
            out.setdefault((repo, branch), RefreshHistory(set())).refused_at_cap = True
    return out


async def observe_first_seen(conn, rows, *, now, repository=None):
    """Anchor otherwise undated holders once, including across runner restarts."""
    from hive.persistence import get_hive_repository

    repository = repository or get_hive_repository()
    for row in rows:
        if work_item_key(row) is None or created_at(row) is not None:
            continue
        first, _, _ = await repository.cp_blocker_observe(
            conn, str(row.get("job_id") or row.get("id") or ""), "branch_holder", now)
        row["first_seen_at"] = first
