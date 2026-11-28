"""Keep the pull-based freebuff queue full without inventing a slot cap.

Freebuff only works what is queued for it (operator 2026-11-08 18:10Z). When
its own authoring work runs out, an empty queue leaves the worker idle even
while ``awaiting_review`` has rows. This module is the pure plan: given the
queue depth, the open freebuff slots and the review backlog, choose the
oldest eligible parents and name one ``review:freebuff`` child each.

It never submits anything and it never invents a number: the fill is the
difference between open slots and the queue, so the same tick grows with the
fleet. Authoring wins -- a non-zero authoring backlog pauses new reviews.
Owner-lane repositories, a row already authored by freebuff, a row with a
live child, and a base-equals-head row are never fed.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any

FEED_KIND = "review:freebuff"
#: The owner's repositories are never acted on (same gate as every loop).
LANE_B_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})
AWAITING = "awaiting_review"


@dataclass(frozen=True)
class Feed:
    parent_job_id: str
    repo: str
    head_branch: str
    base_branch: str
    kind: str = FEED_KIND

    @property
    def idempotency_key(self) -> str:
        head = (self.head_branch or "nohead")[:24]
        base = (self.base_branch or "nobase")[:24]
        return f"cp-freebuff-feed:{self.parent_job_id}:{head}:{base}"

    def spec(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "repo": self.repo,
            "head_branch": self.head_branch,
            "base_branch": self.base_branch,
            "parent_job_id": self.parent_job_id,
            "idempotency_key": self.idempotency_key,
        }


@dataclass(frozen=True)
class FeedPlan:
    feeds: tuple[Feed, ...] = ()
    awaiting_before: int = 0
    queue_depth: int = 0
    open_slots: int = 0
    authoring_pending: int = 0
    reason: str = ""

    @property
    def idle_with_backlog(self) -> bool:
        return self.awaiting_before > 0 and self.open_slots > 0 and self.queue_depth < self.open_slots

    def counts(self) -> dict[str, Any]:
        return {
            "freebuff_queue_depth": self.queue_depth,
            "freebuff_reviews_fed": len(self.feeds),
            "freebuff_open_slots": self.open_slots,
            "freebuff_authoring_pending": self.authoring_pending,
            "awaiting_review_before": self.awaiting_before,
            "awaiting_review_after": max(0, self.awaiting_before - len(self.feeds)),
            "freebuff_idle_with_review_backlog": self.idle_with_backlog,
        }


def _text(value: Any) -> str:
    return str(value or "").strip()


def _repo_key(repo: Any) -> str:
    text = _text(repo).lower()
    return text.rsplit("/", 1)[-1].removesuffix(".git") if text else ""


def _author_family(row: Mapping[str, Any]) -> str:
    for key in ("claimed_model", "author", "author_model", "claimed_by"):
        value = _text(row.get(key)).lower()
        if value:
            return value
    return ""


def _oldest(row: Mapping[str, Any]) -> tuple[float, str]:
    job_id = _text(row.get("id") or row.get("job_id"))
    for key in ("updated_at", "created_at", "submitted_at", "entered_at"):
        try:
            return float(row.get(key)), job_id
        except (TypeError, ValueError):
            continue
    return 0.0, job_id


def eligible(row: Mapping[str, Any], *, busy_parents: Iterable[str] = ()) -> bool:
    """One awaiting-review row that freebuff may review."""
    job_id = _text(row.get("id") or row.get("job_id"))
    if not job_id or job_id in set(busy_parents):
        return False
    if _text(row.get("state") or row.get("status")).lower() != AWAITING:
        return False
    repo = _text(row.get("repo"))
    if not repo or _repo_key(repo) in LANE_B_REPOS:
        return False
    if bool(row.get("lane_b_excluded")):
        return False
    base = _text(row.get("base_branch") or row.get("target_branch"))
    head = _text(row.get("head_branch"))
    if not head or not base or base == head:
        return False
    family = _author_family(row)
    return not (family in {"freebuff", "freebuff-cli", "codebuff"} or "freebuff" in family)


def plan(
    rows: Iterable[Mapping[str, Any]],
    *,
    queue_depth: int,
    open_slots: int,
    authoring_pending: int = 0,
    busy_parents: Iterable[str] = (),
) -> FeedPlan:
    """Fill freebuff with reviews only after its authoring work is exhausted."""
    queue_depth = max(0, int(queue_depth))
    open_slots = max(0, int(open_slots))
    authoring_pending = max(0, int(authoring_pending))
    awaiting = [row for row in rows if _text(row.get("state") or row.get("status")).lower() == AWAITING]
    busy = frozenset(busy_parents)
    base = FeedPlan(
        awaiting_before=len(awaiting),
        queue_depth=queue_depth,
        open_slots=open_slots,
        authoring_pending=authoring_pending,
    )
    if authoring_pending:
        return replace(base, reason="authoring_first")
    need = open_slots - queue_depth
    if need <= 0:
        return replace(base, reason="queue_full")
    picked = []
    for row in sorted(awaiting, key=_oldest):
        if not eligible(row, busy_parents=busy):
            continue
        picked.append(
            Feed(
                parent_job_id=_text(row.get("id") or row.get("job_id")),
                repo=_text(row.get("repo")),
                head_branch=_text(row.get("head_branch")),
                base_branch=_text(row.get("base_branch") or row.get("target_branch")),
            )
        )
        if len(picked) >= need:
            break
    return replace(base, feeds=tuple(picked), reason="filled" if picked else "no_candidates")


def decisions(plan: FeedPlan, *, loop: str = "reviewer") -> list[dict[str, Any]]:
    """One ``feed_freebuff`` decision per planned review, ready for the executor.

    The ``inputs`` carry every delivery fact the submit handler needs, named
    explicitly -- including the planner's ``idempotency_key`` -- so the
    executor never has to rebuild the key from parts.
    """
    return [
        {
            "job_id": feed.parent_job_id,
            "loop": loop,
            "rule": "freebuff_queue_low",
            "action": "feed_freebuff",
            "tier": "automatic",
            "inputs": {
                **feed.spec(),
                "idempotency_key": feed.idempotency_key,
                "head_branch": feed.head_branch,
                "base_branch": feed.base_branch,
            },
            "outcome": {},
        }
        for feed in plan.feeds
    ]
