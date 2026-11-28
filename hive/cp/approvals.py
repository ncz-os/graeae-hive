"""Human approvals for the live merge train (2026-11-05, INBOX item 25 / TASK F).

The merge train's decisions are ``needs_approval`` on purpose: a merge into a
lane target is applied on ARGONAS, and only a recorded human decision may lower
that tier. This module is that record.

One row per job: ``POST /v1/admin/cp/approve`` writes it (actor-gated), and the
merge decider reads it: an approval still inside its window turns the decision
from ``needs_approval`` into ``automatic`` for the live executor. The row keeps
who approved it and why, so the decision row can name the human even after the
approval expires.

The store is the control plane's own (``cp.db``), beside the decisions and the
lifecycle: the approval is part of the loop's state, not of the bus's.

Standing approval is available to applied ``auto`` lanes. The live train
also requires ``HIVE_AUTO_MERGE=1``, a structured non-author approval and
passing verification at the job head. It records the policy approval as
:data:`STANDING_APPROVER`.
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any

LOGGER = logging.getLogger("hive.cp.approvals")

#: How long one approval is good for (the operator's 1 hour).
DEFAULT_APPROVAL_TTL_S = 3600.0

#: The approver a standing (``merge_policy = auto``) approval records on the decision.  The same string the
#: 2026-11-06 auto-approver wrote, so dashboards that count it keep counting.
STANDING_APPROVER = "policy:non-author-approve"

#: Kill switch for every ``auto`` lane (default on): 0/off/false/no turns the standing approval off.
LANE_AUTO_ENV = "HIVE_CP_LANE_AUTO"
#: The older switch for the policy approver (default on); off also stops the standing approval.
AUTO_APPROVE_ENV = "HIVE_CP_AUTO_APPROVE"
#: Standing-approval merges per lane per rolling hour; a lane's ``merge_cap_per_hour`` overrides it.
LANE_MERGE_CAP_ENV = "HIVE_CP_LANE_MERGE_CAP_PER_HOUR"
DEFAULT_LANE_MERGE_CAP_PER_HOUR = 6
LANE_MERGE_WINDOW_S = 3600.0

_OFF_WORDS = ("0", "off", "false", "no")


def _switch_on(name: str, env: Any = None) -> bool:
    value = str((env if env is not None else os.environ).get(name, "1")).strip().lower()
    return value not in _OFF_WORDS


def lane_auto_enabled(env: Any = None) -> bool:
    """On unless ``HIVE_CP_LANE_AUTO`` is 0/off/false/no."""
    return _switch_on(LANE_AUTO_ENV, env)


def auto_approve_enabled(env: Any = None) -> bool:
    return _switch_on(AUTO_APPROVE_ENV, env)


def lane_merge_cap(lane_cap: Any = None, env: Any = None) -> int:
    """The lane's own cap when it has one, else ``HIVE_CP_LANE_MERGE_CAP_PER_HOUR``, else 6.

    An unreadable value is 0 (no standing merges), never "no cap".
    """
    if lane_cap is not None and not isinstance(lane_cap, bool):
        try:
            return max(int(lane_cap), 0)
        except (TypeError, ValueError):
            return 0
    raw = (env if env is not None else os.environ).get(LANE_MERGE_CAP_ENV)
    if raw is None or not str(raw).strip():
        return DEFAULT_LANE_MERGE_CAP_PER_HOUR
    try:
        return max(int(str(raw).strip()), 0)
    except ValueError:
        return 0


def _same_sha(left: Any, right: Any) -> bool:
    a, b = str(left or "").strip().lower(), str(right or "").strip().lower()
    if len(a) < 7 or len(b) < 7:
        return False
    return a.startswith(b) or b.startswith(a)


def suite_not_worse(tests_base: Any, tests_head: Any) -> bool:
    """True only when both sides were measured, the head ran something, and it fails no more than the base."""
    if not isinstance(tests_base, dict) or not isinstance(tests_head, dict):
        return False
    if tests_head.get("hard_failed"):
        return False  # the head does not compile (zeroclaw rust-check): not comparable with the base, a person decides
    try:
        base_failed, head_failed, head_passed = (
            int(tests_base["failed"]),
            int(tests_head["failed"]),
            int(tests_head["passed"]),
        )
    except (KeyError, TypeError, ValueError):
        return False
    return head_passed > 0 and head_failed <= base_failed


def standing_refusal(
    *,
    policy: str,
    apply: Any,
    review_ok: bool,
    head: Any,
    verdict_head: Any,
    review_verdict: Any,
    verified_head: Any,
    tests_base: Any,
    tests_head: Any,
    lane_b: bool,
    same_tree: bool = False,
    no_suite: bool = False,
    approvals_meet: bool = True,
    env: Any = None,
) -> str | None:
    """``None`` when the lane's ``auto`` policy approves this job, else the first reason it does not.

    Approved means the row's approved state (``merge_ready`` derives from an exact-head non-author
    approve) or an explicit approve verdict; verified at head means the verification ran on this
    head and failed no more than the base (operator 2026-11-08 19:15Z: no click for that).
    ``same_tree`` (2026-11-14, the 21:20Z ask): when the head moved under a standing verification
    (fix rounds) and ``verified_head`` and ``head`` commit to the same tree, the verification
    still speaks -- the tree rule waives ONLY the head match, and only for a verification that
    exists (an empty ``verified_head`` refuses as before).  ``approvals_meet`` (orchestrator
    2026-11-11 05:30Z): the approving reviewers must meet the
    row's tier (``hive.review_policy.approvals_meet`` -- strength floor, non-author family; an
    advisory approve never counts).  A weak approve is not a click's business: the row goes back
    to the reviewer loop for the strong review (``advisory_approve_needs_strong_review``).
    """
    if policy != "auto":
        return f"policy_{policy or 'approval'}"
    if not lane_auto_enabled(env):
        return "lane_auto_off"
    if not auto_approve_enabled(env):
        return "auto_approve_off"
    if lane_b:
        return "lane_b_excluded"
    if apply is not True:
        return "lane_not_applied"
    # 2026-11-08 (operator 19:15Z item 3): "merge as soon as approved + verified at head" -- ``merge_ready``
    # derives only from an exact-head non-author approve (the runner's documented derivation), so the state IS
    # the approval.  A missing ``review_verdict``/``verdict_head`` bookkeeping fact defers to it; an explicit
    # non-approve verdict or a mismatched head still refuses.
    if not review_ok:
        return "not_review_approved"
    verdict = str(review_verdict or "").strip().lower()
    if verdict and verdict not in ("approve", "approved", "lgtm_structured"):
        return "not_review_approved"
    if not str(head or "").strip():
        return "no_delivered_head"
    if str(verdict_head or "").strip() and not _same_sha(verdict_head, head):
        return "review_not_at_head"
    if not approvals_meet:
        return "advisory_approve_needs_strong_review"
    if no_suite:
        return "no_verification_suite"
    verified_at = _same_sha(verified_head, head) or (same_tree is True and bool(str(verified_head or "").strip()))
    if not verified_at:
        return "not_verified_at_head"
    if not suite_not_worse(tests_base, tests_head):
        return "verification_not_passed"
    return None


#: Who clears each standing refusal and what they do (W2 drain, 2026-11-15). The train recorded ``merge`` at
#: ``needs_approval`` with ``human: null, question: null`` for the click-path refusals, so a row could wait nine hours
#: with "nobody was asked": the decision's outcome now names the owner and the next action. A person is the owner only
#: where a person is the way out; the others name the loop that clears the missing fact.
STANDING_OWNERS: dict[str, tuple[str, str]] = {
    "lane_auto_off": (
        "operator",
        "turn HIVE_CP_LANE_AUTO on for the control plane, or approve this merge in the console (1 h window)",
    ),
    "auto_approve_off": ("operator", "turn HIVE_CP_AUTO_APPROVE on, or approve this merge in the console (1 h window)"),
    "lane_b_excluded": ("lane B owner", "the owner's own session merges it; automation never touches the lane"),
    "lane_not_applied": (
        "operator",
        "set apply=true on the lane in the merge table, or approve this merge in the console",
    ),
    "not_review_approved": (
        "reviewer",
        "a finished review that approves the delivered head (the newest review reads as a rejection or says nothing)",
    ),
    "no_delivered_head": ("author", "the row delivered no head: resubmit it or close it"),
    "review_not_at_head": ("reviewer", "re-review the delivered head (the newest review names another head)"),
    "advisory_approve_needs_strong_review": (
        "reviewer",
        "a strong-tier review of the delivered head (the approve on record is below the row's floor)",
    ),
    "no_verification_suite": (
        "operator",
        "declare a suite for the repo in hive/core/verification.json (kind python|rust|shell, or none with a "
        "justification), or approve this merge in the console (1 h window): no verifier will ever run for it",
    ),
    "not_verified_at_head": (
        "verifier (a read-only verification of the delivered head)",
        "the verifier loop submits a read-only build of the delivered head",
    ),
    "verification_not_passed": (
        "verifier (verify_fix: the measured regression at the head becomes one fix job)",
        "a fix round on the same branch, then a new verification",
    ),
    "engine_needs_approval": (
        "operator",
        "approve this merge in the console (1 h window): the engine tier asks for a click",
    ),
    "policy_approval": ("operator", "approve this merge in the console (1 h window): the lane's policy is approval"),
    "policy_never": ("operator", "the lane never merges through the train: merge it by hand"),
}


def standing_owner(reason: Any) -> tuple[str, str]:
    """``(owner, next_action)`` for a standing refusal; a reason nobody listed is a person's."""
    key = str(reason or "")
    found = STANDING_OWNERS.get(key)
    if found is not None:
        return found
    return "operator", f"approve this merge in the console (1 h window); refusal: {key or 'none recorded'}"


DDL = """
CREATE TABLE IF NOT EXISTS cp_approvals (
  job_id TEXT PRIMARY KEY,
  approved_by TEXT NOT NULL,
  approved_at REAL NOT NULL,
  expires_at REAL NOT NULL,
  reason TEXT
);
CREATE INDEX IF NOT EXISTS cp_approvals_expires ON cp_approvals (expires_at);
"""


async def ensure_schema(conn: Any) -> None:
    """Create the approvals table if the store has not been migrated."""
    for statement in DDL.split(";"):
        if statement.strip():
            await conn.execute(statement)


async def record(
    conn: Any,
    *,
    job_id: str,
    approved_by: str,
    now: float,
    ttl_s: float = DEFAULT_APPROVAL_TTL_S,
    reason: str = "",
) -> dict[str, Any]:
    """Write (or replace) one job's approval and return the row."""
    await ensure_schema(conn)
    stamp = float(now)
    expires = stamp + max(float(ttl_s), 1.0)
    await conn.execute(
        "INSERT INTO cp_approvals (job_id, approved_by, approved_at, expires_at, reason) "
        "VALUES (?, ?, ?, ?, ?) ON CONFLICT(job_id) DO UPDATE SET "
        "approved_by=excluded.approved_by, approved_at=excluded.approved_at, "
        "expires_at=excluded.expires_at, reason=excluded.reason",
        (str(job_id), str(approved_by), stamp, expires, str(reason or "")),
    )
    return {"job_id": str(job_id), "approved_by": str(approved_by), "approved_at": stamp, "expires_at": expires}


async def active(conn: Any, now: float) -> dict[str, dict[str, Any]]:
    """``{job_id: row}`` for every approval still inside its window.

    An unreadable/absent table is an empty map: no table means nothing was ever
    approved, which is the safe reading for a merge.
    """
    try:
        await ensure_schema(conn)
        async with await conn.execute(
            "SELECT job_id, approved_by, approved_at, expires_at, reason FROM cp_approvals WHERE expires_at > ?",
            (float(now),),
        ) as cur:
            rows = [tuple(row) for row in await cur.fetchall()]
    except Exception as exc:  # noqa: BLE001 - no table, no approval
        # The safe answer is still "nothing is approved", but silently turning a
        # store error into "no approvals" would hide an incident (INBOX 28(1)
        # made the same call for the host ledger).
        LOGGER.warning("cp_approvals unreadable, no approval is in force: %s: %s", type(exc).__name__, exc)
        return {}
    return {
        str(row[0]): {
            "job_id": str(row[0]),
            "approved_by": str(row[1]),
            "approved_at": float(row[2] or 0.0),
            "expires_at": float(row[3] or 0.0),
            "reason": str(row[4] or ""),
        }
        for row in rows
    }


def approval_at(approvals: dict[str, dict[str, Any]], job_id: Any, *, now: float) -> dict[str, Any] | None:
    """The unexpired approval for ``job_id`` in an already-read map, or ``None``."""
    row = approvals.get(str(job_id or ""))
    if row is None:
        return None
    return row if float(row.get("expires_at") or 0.0) > float(now) else None


def default_now() -> float:
    return time.time()
