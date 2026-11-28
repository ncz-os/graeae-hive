"""Live merge train: fast-forward a branch into its lane target (INBOX item 25).

The merge_train loop decides ``merge`` for a merge-ready row, with
``needs_approval`` on purpose. This module is the only code that performs it.

The operation is one compare-and-swap on the bare repository: ``git update-ref
<target> <head> <expected_old>``. It never forces, never rewrites history, and
never talks to GitHub or GitLab.

Every gate must hold before the port is called:

* the lane's ``apply`` is true (false everywhere today, so the train is inert);
* a recorded human approval is on the entry (``inputs.approved_by``) -- the
  decider only lowers the tier to ``automatic`` when :mod:`hive.cp.approvals`
  has an unexpired row, and the executor never runs a non-automatic tier;
* a non-author structured **approve** is recorded (``inputs.review_approved``);
* the base-suite cache for the delivered head is fresh and green
  (``port.suite_green``); an unknown cache is a refusal, never a guess;
* the target's current sha is an ancestor of the head (a real fast-forward);
* the repository is not lane B.

A port (:class:`MergePort`) does the git work. The default
:class:`SshMergePort` runs the three git commands on ARGONAS over ssh; tests
inject a fake with :func:`set_port`. A CAS loss between the ancestor read and
the update is a refusal (``cas_conflict``), not a failed call: the branch moved
and the next tick decides again on the new head.

Not a fast-forward (refresh amplification, live 2026-11-07: 120 of 127 queued
jobs were ``[refresh]`` builds). Every move of a lane target made every
approved-but-waiting branch "not a fast-forward", and each one queued a full
authoring job to merge the target in, even when git merges it with no
conflict. Before a refresh is queued the port answers whether the branch
merges CLEANLY into the target tip (``git merge-tree --write-tree``, exit 0;
cached per (repo, target sha, head sha), which never changes):

* clean, on a ``merge_policy = auto`` lane (operator 2026-11-07, lifecycle
  review item 1): the MERGED TREE is verified before anything lands. After
  every fast-forward gate above held on the delivered head, the port writes
  the merge commit (author/committer Jason Perlow, message ``Merge <branch>
  (merge train)``, first parent the target tip) as a CANDIDATE on its own ref
  (``refs/heads/hive-merge/<job>``, never the target). The candidate's suite
  is the base-suite cache row for its sha, filled by an ordinary read-only
  verification job (base = the target, head = the candidate):

  - unknown: one ``[verify-merged]`` verification is submitted (idempotent
    per candidate sha) and nothing lands;
  - red (a semantic conflict: both sides green alone, red together): nothing
    lands and the branch takes the refresh path below, so the cap and the owner
    question apply exactly as for a conflict. The red candidate ref is KEPT: the
    next tick reuses the same candidate (same parents), reads the same cached
    red, and so never submits another verification for a tree known to fail;
  - at most :func:`merged_verify_cap` merged-tree verifications per job a day
    (``HIVE_CP_MERGED_VERIFY_CAP_PER_DAY``, default 6; the durable count the
    decider hands in): past it the decider asks
    the owner instead (a busy target or a failing verification route);
  - green: the target is moved to the VERIFIED candidate with the same CAS
    (``update-ref <target> <candidate> <expected_old>``). A target that moved
    meanwhile is ``cas_conflict``: nothing is overwritten, and the next tick
    builds and verifies a new candidate on the new tip.

  ``HIVE_CP_MERGE_COMMIT`` is that path's kill switch: unset (or 1/on) it is
  on for ``auto`` lanes; 0/off/false/no (or any other word) turns it off.
* clean, any other lane (``approval``/``never``), or the switch off: refused
  ``clean_merge_commit_off``; NO refresh is queued. A merge commit without a
  verified merged tree is never written (the 2026-11-07 unverified path is
  gone).
* conflicting: the refresh path exactly as before (one per target tip,
  coalesced per work item, durable 3/day cap).
* the check could not answer (2026-11-11): refused ``merge_check_unknown``;
  NO refresh is queued and the next tick asks again. A port without the check
  at all keeps the refresh path. Live evidence: the repository host's forced
  command for the merge-port key allowed only rev-parse/merge-base/update-ref/
  log, so every ``merge-tree`` answered ``refused: subcommand merge-tree``,
  read as "unknown", and 1261 LLM refreshes were queued in five days for
  branches git merges with no conflict (0 took the merged-tree path). A host
  refusal (exit 126, ``refused: ...``) is now :class:`PortRefused`, a failed
  call, never an answer. The forced command's tracked copy is
  ``deploy/argonas/ncz-merge-port-shell``; the port's command lines are run
  through it in ``tests/cp/test_merge_port_shell_20261111.py``.

Already merged (2026-11-11): a row whose delivered head, or whose branch tip, is
already contained in the target tip is SETTLED, not refused. The handler answers
``merged_settled`` with the target tip (never ``sha``: the lane's hourly count is
for merges the train landed), closes a still-open bus row ``done`` with the same
``closure_evidence`` the disposition's close writes, and the lifecycle reads the
executed decision as the merged proof (``runner.merge_settlements``), exactly as
it reads a merge the train performed. A refusal left no record the lifecycle
could read, so the row stayed ``merge_ready`` and was re-decided every tick.

Lane policy gates, from the decision (:func:`hive.cp.runner.decide_merge_lanes`):
a ``never`` lane is refused ``lane_policy_never``; the standing approver on a
lane that is not ``auto`` is refused ``no_approval``; a standing merge past the
lane's hourly cap is refused ``lane_merge_cap``.
"""

from __future__ import annotations

import contextlib
import fnmatch
import importlib.util
import logging
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol

from hive.cp import approvals, bus_client, live_registry, live_verifier, verify_ledger
from hive.job_priority import VERIFICATION_JOB_PRIORITY

BASE_SUITE_ENQUEUE_MIN_ENV = "HIVE_CP_BASE_SUITE_ENQUEUE_MIN_S"


def base_suite_enqueue_min_s(env=None) -> int:
    source = os.environ if env is None else env
    try:
        return max(0, int(source.get(BASE_SUITE_ENQUEUE_MIN_ENV, "600")))
    except (TypeError, ValueError):
        return 600


async def _base_suite_retry_hold(client, conn, repo, tip, child_id, now):
    """Require a terminal observation of this reservation before submitting its replacement."""
    rows = getattr(client, "bus_job_rows", None)
    if rows is None or not verify_ledger.enabled():
        return "base_suite_child_unobserved"
    for row in rows:
        if isinstance(row, Mapping) and row.get("id") == child_id:
            if row.get("status") in verify_ledger.OPEN_STATUSES:
                return "base_suite_queued"
            if row.get("status") not in {"done", "failed", "cancelled", "dead-letter"}:
                return "base_suite_child_unobserved"
            break
    try:
        ledger = await verify_ledger.load(conn, now=now, base_suite_head=(repo, tip))
    except sqlite3.OperationalError as exc:
        if "no such table: verify_ledger" in str(exc):
            return "base_suite_child_unobserved"
        raise
    prior = next(
        (entry for entry in ledger.entries if entry.child_id == child_id and entry.policy == ledger.policy), None
    )
    if prior is None or prior.status not in {"failed", "measured"} or prior.failure_reason == "lost":
        return "base_suite_child_unobserved"
    if prior.target_sha and prior.target_sha != tip:
        return "base_suite_child_unobserved"
    if prior.status == "measured" and (prior.target_sha != tip or not (0 < prior.finished_at <= now)):
        return "base_suite_child_unobserved"
    # The normal verifier already classifies terminal faults, checks the evidence lifetime,
    # caps infrastructure retries and computes their backoff. Never turn this answer into merge proof.
    rule, _ = live_verifier._ledger_gate(ledger, {}, repo=repo, head=tip, target=tip, now=now)
    return rule or None


async def queue_base_suite(client, repo: str, target: str, tip: str, job_id: str) -> Mapping[str, Any]:
    """Reserve an exact-tip base verification, or recover it after terminal evidence allows a retry."""
    conn = getattr(client, "merge_queue_connection", None)
    if conn is None or not hasattr(client, "submit_job"):
        raise live_registry.Refused("base_suite_enqueue_unavailable")
    lane = repo
    now = time.time()
    interval = base_suite_enqueue_min_s()
    await conn.execute("BEGIN IMMEDIATE")
    try:
        cursor = await conn.execute(
            "SELECT child_id,enqueued_at FROM base_suite_enqueue WHERE lane=? AND tip_sha=?", (lane, tip)
        )
        existing = await cursor.fetchone()
        prior_child = existing[0] if existing else None
        if existing:
            elapsed = now - float(existing[1])
            if prior_child is None:
                if elapsed <= max(interval, 15 * 60):
                    raise live_registry.Refused("base_suite_queued")
            else:
                if elapsed <= max(interval, verify_ledger.BACKOFF_S):
                    raise live_registry.Refused("base_suite_queued")
                hold = await _base_suite_retry_hold(client, conn, repo, tip, prior_child, now)
                if hold:
                    raise live_registry.Refused(hold)
        cursor = await conn.execute("SELECT max(enqueued_at) FROM base_suite_enqueue WHERE lane=?", (lane,))
        last = await cursor.fetchone()
        if last and last[0] is not None and now - float(last[0]) < interval:
            raise live_registry.Refused("base_suite_enqueue_rate_limited")
        # Keep a known child during a retry so a crashed submitter cannot erase its attempt history.
        await conn.execute(
            "INSERT INTO base_suite_enqueue (lane,repo,target,tip_sha,child_id,enqueued_at) VALUES (?,?,?,?,NULL,?) "
            "ON CONFLICT(lane,tip_sha) DO UPDATE SET enqueued_at=excluded.enqueued_at",
            (lane, repo, target, tip, now),
        )
        await conn.commit()
    except BaseException as exc:
        await conn.rollback()
        if isinstance(exc, sqlite3.OperationalError) and "no such table: base_suite_enqueue" in str(exc):
            raise live_registry.Refused("base_suite_enqueue_unavailable") from exc
        raise
    spec = merged_verification_spec(repo=repo, target=target, ref=target, candidate=tip, branch=target, job_id=job_id)
    spec["description"] = (
        f"{verify_ledger.BASE_SUITE_MARKER} Read-only repository suite verification at exact target tip {tip}. "
        f"Run the suite on {tip} in a detached checkout; report tests_base, tests_head, base_sha and head_sha. "
        "Make no changes and do not push."
    )
    spec["idempotency_key"] = f"verify-base-suite:{repo}:{target}:{tip}"
    spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    spec["eligible_kinds"] = ["zeroclaw"]
    try:
        result = client.submit_job(spec)
        child = (result.get("id") or result.get("job_id")) if isinstance(result, Mapping) else None
        if not child:
            raise live_registry.Refused("base_suite_enqueue_submit_missing_id")
    except Exception:
        if not existing:
            await conn.execute(
                "DELETE FROM base_suite_enqueue WHERE lane=? AND tip_sha=? AND child_id IS NULL AND enqueued_at=?",
                (lane, tip, now),
            )
            await conn.commit()
        raise
    await conn.execute(
        "UPDATE base_suite_enqueue SET child_id=? WHERE lane=? AND tip_sha=? AND child_id IS ? AND enqueued_at=?",
        (child, lane, tip, prior_child, now),
    )
    await conn.commit()
    raise live_registry.Refused("base_suite_queued")


LOOP = "merge_train"
ACT_MERGE = "merge"

#: Words an approve review may carry (the review queue's own vocabulary).
APPROVE_WORDS = frozenset({"approve", "approved", "lgtm_structured"})

#: The ssh host holding the bare repositories (no default: a fleet address is config).
MERGE_SSH_HOST_ENV = "HIVE_MERGE_SSH_HOST"

#: Kill switch for the verified merge-commit path of ``merge_policy = auto`` lanes (unset = on for them).
MERGE_COMMIT_ENV = "HIVE_CP_MERGE_COMMIT"
MERGE_PROTECTED_TARGETS_ENV = "HIVE_CP_MERGE_PROTECTED_TARGETS"
DEFAULT_MERGE_PROTECTED_TARGETS = "rollout/*"
MERGE_COMMIT_AUTHOR = ("Jason Perlow", "jperlow@gmail.com")
POLICY_AUTO = "auto"
POLICY_NEVER = "never"

#: Where a merge candidate lives while its merged tree is verified (a branch, so a verify worker can fetch it).
CANDIDATE_REF_PREFIX = "hive-merge/"
MERGED_VERIFY_MARKER = "[verify-merged]"
#: Merged-tree verifications per job per day; the decider counts them in the decisions table. The ONE value the
#: handler and the decider (``hive.cp.runner``) both read is :func:`merged_verify_cap`: the code default, unless
#: ``HIVE_CP_MERGED_VERIFY_CAP_PER_DAY`` says otherwise (operator 2026-11-12 "Raise cap": the deploy line moved 139
#: times in 24 h, so six verifications a day left waiting rows refused ``merged_tree_verification_cap``).
MERGED_VERIFY_CAP_ENV = "HIVE_CP_MERGED_VERIFY_CAP_PER_DAY"
DEFAULT_MERGED_VERIFY_CAP_PER_DAY = 6
#: Kept for readers of the old constant: it is the code default, never the effective cap.
MERGED_VERIFY_CAP_PER_DAY = DEFAULT_MERGED_VERIFY_CAP_PER_DAY
MERGED_VERIFY_WINDOW_S = 86400.0


def merged_verify_cap(env: Mapping[str, str] | None = None) -> int:
    """Merged-tree verifications allowed per job per day: ``HIVE_CP_MERGED_VERIFY_CAP_PER_DAY``, else 6.

    Unset or blank is the code default. A negative integer is 0 (no merged-tree verification: an ``auto`` lane's rows
    wait for a person). A value that is not an integer keeps the code default (logged): a typo neither uncaps the
    train nor stops it.
    """
    raw = (env if env is not None else os.environ).get(MERGED_VERIFY_CAP_ENV)
    if raw is None or not str(raw).strip():
        return DEFAULT_MERGED_VERIFY_CAP_PER_DAY
    try:
        return max(int(str(raw).strip()), 0)
    except ValueError:
        LOGGER.warning(
            "%s=%r is not an integer; using %d", MERGED_VERIFY_CAP_ENV, raw, DEFAULT_MERGED_VERIFY_CAP_PER_DAY
        )
        return DEFAULT_MERGED_VERIFY_CAP_PER_DAY


#: Merged-tree lane lease (operator 2026-11-16: "endless reviews and verification before a merge ... wasteful"). A
#: verification takes minutes to an hour while the lane target moves every few minutes, so a candidate built on one tip
#: is stale before its verdict is read; with every approved job building its own candidate, one job burned five to eight
#: verifications and never landed (FB533: five, none usable). Only ONE job per (repo, target) may have a merged-tree
#: verification open at a time; the others wait (``lane_candidate_busy``) and submit nothing. The lease ends when the
#: holder lands, goes red or conflicts, its verification is no longer open, or after the TTL (a stuck verification
#: cannot wedge the lane).
LANE_LEASE_TTL_ENV = "HIVE_CP_LANE_LEASE_TTL_S"
DEFAULT_LANE_LEASE_TTL_S = 5400.0
_OPEN_VERIFY_STATES = frozenset({"queued", "offered", "claimed", "running"})
#: How long this process's own lease table stands in for the tick snapshot: a verification submitted this tick is not in
#: the snapshot yet. After this the snapshot is the only truth, so a holder whose verify child failed, was cancelled
#: or died (worker crash, bus restart) stops blocking the lane at once instead of holding it for the whole TTL.
LANE_LEASE_SNAPSHOT_GRACE_S = 180.0
_LANE_LEASE: dict[tuple[str, str], tuple[str, float, float]] = {}


def lane_lease_ttl(env: Mapping[str, str] | None = None) -> float:
    """Seconds a merged-tree verification may hold its lane: ``HIVE_CP_LANE_LEASE_TTL_S`` (0 = leases off), else 5400."""
    raw = (env if env is not None else os.environ).get(LANE_LEASE_TTL_ENV)
    if raw is None or not str(raw).strip():
        return DEFAULT_LANE_LEASE_TTL_S
    try:
        return max(float(str(raw).strip()), 0.0)
    except ValueError:
        LOGGER.warning("%s=%r is not a number; using %s", LANE_LEASE_TTL_ENV, raw, DEFAULT_LANE_LEASE_TTL_S)
        return DEFAULT_LANE_LEASE_TTL_S


def _created_at(row: Mapping[str, Any]) -> float | None:
    """A job row's creation time from its UUIDv7 id (the rows carry no created_at), or None."""
    try:
        created = int(str(row.get("id") or "").replace("-", "")[:12], 16) / 1000.0
    except ValueError:
        return None
    # a non-v7 id can decode to a future instant, which would read as a fresh child forever: bound it to now
    return min(created, time.time())


def _lane_holder(client: Any, repo: str, target: str, job_id: str, now: float) -> str:
    """The OTHER job holding the lane's merged-tree lease, else ``""``.

    Two sources: the tick's own jobs snapshot (an open ``[verify-merged]`` child of another job on this repo and
    target, not older than the TTL) and this process's lease table (covers the rest of the same tick, before the
    snapshot shows the child just submitted).
    """
    ttl = lane_lease_ttl()
    if ttl <= 0:
        return ""
    rows = getattr(client, "bus_job_rows", None)
    for child in rows if isinstance(rows, list) else ():
        if not isinstance(child, Mapping) or str(child.get("status") or "") not in _OPEN_VERIFY_STATES:
            continue
        if MERGED_VERIFY_MARKER not in str(child.get("description") or ""):
            continue
        if str(child.get("repo") or "") != repo or str(child.get("base_branch") or "") != target:
            continue
        owner = str(child.get("parent_job_id") or "")
        created = _created_at(child)
        if owner and owner != job_id and (created is None or now - created < ttl):
            return owner
    held = _LANE_LEASE.get((repo, target))
    if held and held[0] != job_id and held[1] > now:
        # with a readable snapshot the bus is the truth once the grace has passed: no open child = no holder
        if not isinstance(rows, list) or now - held[2] < LANE_LEASE_SNAPSHOT_GRACE_S:
            return held[0]
        _LANE_LEASE.pop((repo, target), None)
    return ""


def _lane_lease_take(repo: str, target: str, job_id: str, now: float) -> None:
    ttl = lane_lease_ttl()
    if ttl > 0:
        _LANE_LEASE[(repo, target)] = (job_id, now + ttl, now)


def _lane_lease_release(repo: str, target: str, job_id: str) -> None:
    held = _LANE_LEASE.get((repo, target))
    if held and held[0] == job_id:
        _LANE_LEASE.pop((repo, target), None)


AUTO_MERGE_REFUSALS = frozenset(
    {
        "auto_merge_off",
        "auto_merge_target_mismatch",
        "protected_target",
        "protected_source",
        "invalid_source_branch",
        "not_review_approved",
        "review_not_at_head",
        "no_non_author_approval",
        "not_verified_at_head",
        "verification_not_passed",
        "not_verified_at_target",
        "no_verification_suite",
    }
)


def is_standing_approval(inputs: Mapping[str, Any]) -> bool:
    return bool(inputs.get("standing_approval")) or inputs.get("approved_by") == approvals.STANDING_APPROVER


def normalize_branch_ref(value: Any) -> str | None:
    """Return a branch name without its optional heads prefix, or reject it."""
    if not isinstance(value, str):
        return None
    name = value.removeprefix("refs/heads/")
    if not name or name.startswith("refs/") or ".." in name or any(ord(c) < 32 or ord(c) == 127 for c in name):
        return None
    return name


def auto_merge_refusal(row: Mapping[str, Any], target: str) -> str | None:
    """Check the row's recorded evidence for an unattended merge."""
    from hive import review_queue, review_verdict

    if os.environ.get("HIVE_AUTO_MERGE") != "1":
        return "auto_merge_off"
    if not approvals.lane_auto_enabled():
        return "lane_auto_off"
    if not approvals.auto_approve_enabled():
        return "auto_approve_off"
    target = normalize_branch_ref(target)
    base = normalize_branch_ref(row.get("base_branch"))
    if not target or target != base:
        return "auto_merge_target_mismatch"
    if target.startswith(("rollout/", "deploy/")) or merge_target_protected(target):
        return "protected_target"
    branch = normalize_branch_ref(row.get("head_branch"))
    if branch and branch.startswith(("rollout/", "deploy/")):
        return "protected_source"
    if not branch or branch == target:
        return "invalid_source_branch"
    if (
        row.get("structured_approve") is not True
        or row.get("review_child_status") != "done"
        or str(row.get("review_verdict") or "").lower() not in APPROVE_WORDS
    ):
        return "not_review_approved"
    head = str(row.get("head_sha") or "").lower()
    if (
        not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head)
        or str(row.get("verdict_head") or "").lower() != head
        or str(row.get("delivered_head") or head).lower() != head
        or str(row.get("own_head_sha") or head).lower() != head
    ):
        return "review_not_at_head"
    author = review_queue.family_of(review_verdict.named_model(row.get("author_model")))
    reviewer = review_queue.family_of(review_verdict.named_model(row.get("review_model")))
    if not author or not reviewer or author == reviewer:
        return "no_non_author_approval"
    if str(row.get("verified_head") or "").lower() != head:
        return "not_verified_at_head"
    if row.get("verification_target_branch") and (
        normalize_branch_ref(row["verification_target_branch"]) != target
        or not row.get("verified_base")
        or row["verified_base"] != row.get("target_sha")
    ):
        return "not_verified_at_target"
    if not approvals.suite_not_worse(row.get("tests_base"), row.get("tests_head")):
        return "verification_not_passed"
    if live_verifier.suite_gap(str(row.get("repo") or "")):
        return "no_verification_suite"
    return None


def tiered_enabled() -> bool:
    return os.environ.get("HIVE_CP_MERGE_VERIFY_MODE", "off") == "tiered"


def needs_merged_verification(repo: str, target: str, row: Mapping[str, Any]) -> bool:
    """A cap on verification must not prevent a proven fast-forward from landing."""
    try:
        port = get_port()
        head = str(row.get("delivered_head") or row.get("head_sha") or "")
        old = port.current(repo, target)
        if old and head and _ancestor_state(port, repo, old, head) is True:
            return False
        if tiered_enabled() and tiered_review_ok(row) and port.suite_green(repo, head) is True:
            return getattr(port, "paths_disjoint", lambda *a: False)(repo, old, head) is not True
    except (MergeConflict, PortUnavailable):
        pass
    return True


async def verification_cap_blocks(conn, repo: str, target: str, row: Mapping[str, Any]) -> bool:
    if not needs_merged_verification(repo, target, row):
        return False
    # The handler rebuilds and checks the exact candidate before landing, and
    # enforces the cap if that candidate still needs a new verification.
    try:
        port = get_port()
        candidate = port.current(repo, candidate_ref(str(row.get("job_id") or "")))
        if candidate and port.suite_green(repo, candidate) is True:
            return False
    except (MergeConflict, PortUnavailable):
        pass
    if tiered_enabled():
        from types import SimpleNamespace

        from hive.cp import merge_queue

        state = await merge_queue.load(SimpleNamespace(merge_queue_connection=conn), repo, target)
        # Reading a pending verdict costs no additional verification. The handler caps only new children.
        if state.get("batch"):
            return False
    return True


def tiered_review_ok(row: Mapping[str, Any]) -> bool:
    """Require explicit exact-head, scored non-author evidence for the optimization."""
    from hive import review_policy, review_queue

    head = str(row.get("delivered_head") or row.get("head_sha") or "").lower()
    if not head or str(row.get("verdict_head") or "").lower() != head:
        return False
    if str(row.get("review_verdict") or "").lower() not in APPROVE_WORDS:
        return False
    author = str(row.get("author_model") or "")
    models = row.get("approve_models_at_head") or [row.get("review_model")]
    if not author or not isinstance(models, (list, tuple)):
        return False
    return review_policy.approvals_meet(
        models,
        review_policy.tier_of(row),
        family_of=review_queue.family_of,
        author_families=[review_queue.family_of(author)],
    )


def merge_commit_enabled(env: Mapping[str, str] | None = None) -> bool:
    """The switch for the verified merge-commit path: unset or 1/true/yes/on is on, anything else is off.

    It only ever applies to a ``merge_policy = auto`` lane (:func:`merge_commit_allowed`).
    """
    source = env if env is not None else os.environ
    if MERGE_COMMIT_ENV not in source:
        return True
    return str(source.get(MERGE_COMMIT_ENV, "")).strip().lower() in ("1", "true", "yes", "on")


def merge_commit_allowed(policy: Any, env: Mapping[str, str] | None = None) -> bool:
    """Whether a clean, not-fast-forward branch of a lane with ``policy`` may take the verified merge-commit path."""
    return str(policy or "") == POLICY_AUTO and merge_commit_enabled(env)


def merge_target_protected(target: str, env: Mapping[str, str] | None = None) -> bool:
    """Whether a merge target matches the protected-target patterns (default rollout/*)."""
    source = env if env is not None else os.environ
    raw = source.get(MERGE_PROTECTED_TARGETS_ENV, DEFAULT_MERGE_PROTECTED_TARGETS)
    if raw == "none":
        return False
    return any(fnmatch.fnmatchcase(target, pattern.strip()) for pattern in str(raw).split(",") if pattern.strip())


def _guard_merge_target(target: str) -> None:
    if merge_target_protected(target):
        raise live_registry.Refused("protected_target")


def _count(value: Any) -> bool:
    """A real integer count (a bool is not one, though ``isinstance(True, int)`` holds)."""
    return isinstance(value, int) and not isinstance(value, bool)


def candidate_ref(job_id: str) -> str:
    """The branch a job's merge candidate is written to (never the lane target)."""
    return f"{CANDIDATE_REF_PREFIX}{job_id}"


class MergeConflict(RuntimeError):
    """The target moved under the compare-and-swap: nothing was written."""


class PortUnavailable(RuntimeError):
    """The repository could not be reached (ssh/git transport): a failed call.

    Distinct from :class:`MergeConflict` on purpose: a stale CAS is a refusal
    (the next tick decides again on the new head), while an unreachable host is
    a failure the executor records and then cools down.
    """


class PortRefused(PortUnavailable):
    """The repository host refused the command line itself (its forced command, exit 126 ``refused: ...``).

    A configuration fault, never a git answer: a refused ``merge-tree`` is not "unknown cleanliness", a refused
    ``rev-parse`` is not "unreadable". It propagates as a failed call so the fault is seen.
    """


class MergePort(Protocol):
    """What the handler needs from the repository (tests implement this)."""

    def current(self, repo: str, target: str) -> str:
        """The target branch's current sha."""
        ...

    def is_ancestor(self, repo: str, ancestor: str, descendant: str) -> bool:
        """Boolean convenience check; unknown Git answers are False. Use ``ancestor_state`` for decisions."""
        ...

    def ancestor_state(self, repo: str, ancestor: str, descendant: str) -> bool | None:
        """Whether ancestor is contained (True), is not (False), or could not be determined (None)."""
        ...

    def suite_green(self, repo: str, tip: str) -> bool | None:
        """The base-suite result for ``tip``: True green, False red, None unknown."""
        ...

    def secrets_clean(self, repo: str, base: str, head: str) -> bool | None:
        """True only when all incoming history passed the credential gate."""
        ...

    def auto_merge(self, repo: str, target: str, branch: str, new: str, old: str, head: str) -> str: ...

    def fast_forward(self, repo: str, target: str, head: str, expected_old: str) -> str:
        """CAS the target to ``head``; raises :class:`MergeConflict` when it moved."""
        ...

    # Optional (an older port without them keeps the refresh path / refuses the merged-tree path):
    #   merge_clean(repo, target_sha, head_sha) -> bool | None
    #       True when the two merge with no conflict, False on a conflict, None when unknown.
    #   merge_candidate(repo, ref, target_sha, head_sha, *, branch) -> str
    #       The merge commit of ``head_sha`` into ``target_sha`` (first parent the target) on ``refs/heads/<ref>``,
    #       reused when the ref already holds exactly that pair; raises :class:`MergeConflict` on a conflict.
    #   land_candidate(repo, target, candidate, expected_old, *, ref) -> str
    #       CAS the target from ``expected_old`` to the verified ``candidate`` (whose first parent must be
    #       ``expected_old``) and drop the candidate ref; raises :class:`MergeConflict` when the target moved.
    #   drop_candidate(repo, ref, candidate) -> None
    #       Delete the candidate ref when it still names ``candidate`` (best effort).
    #   heads(repo) -> dict[str, str]
    #       Every branch tip (``{branch: sha}``) in one read. Optional: a port without it (or an unreadable
    #       answer) falls back to per-branch reads, so older fakes keep today's behavior.


MEDIA_ASSET_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".ico", ".webp", ".woff", ".woff2", ".ttf", ".otf")


def _is_media_asset(path: str) -> bool:
    """``/dev/null`` (an added/removed side) or a plain image/font file."""
    text = path.strip()
    return text == "/dev/null" or text.lower().endswith(MEDIA_ASSET_SUFFIXES)


LOGGER = logging.getLogger(__name__)

#: The exact-value secret gate (operator 2026-11-11): the fleet gate that HMACs candidate substrings against the
#: operator-built hashset of real secret values (the same gate every public push passes). When it is configured it
#: decides the merge; the pattern scanner (``hive.core.secrets``) still blocks outside test paths and only warns
#: inside them, because test fixtures carry fake credentials (``postgresql://u:p@h:5432/db``) by design. Without the
#: gate the pattern scanner blocks everything, as before.
SECRET_GATE_MODULE_ENV = "HIVE_SECRET_GATE_MODULE"
SECRET_GATE_HASHSET_ENV = "HIVE_SECRET_GATE_HASHSET"
SECRET_GATE_KEY_ENV = "HIVE_SECRET_GATE_KEY"
TEST_PATH_PARTS = frozenset({"tests", "test", "testdata", "fixtures", "__fixtures__"})
_GATE_CACHE: dict[str, Any] = {}


def exact_value_gate(env: Mapping[str, str] | None = None) -> Any:
    """A matcher with ``scan_text(text, report) -> bool`` (True: a known secret value), or None when unset or unloadable."""
    env = os.environ if env is None else env
    module_path, hashset, key = (
        str(env.get(name) or "").strip()
        for name in (SECRET_GATE_MODULE_ENV, SECRET_GATE_HASHSET_ENV, SECRET_GATE_KEY_ENV)
    )
    if not (module_path and hashset and key):
        return None
    cache_key = "|".join((module_path, hashset, key))
    if cache_key in _GATE_CACHE:
        return _GATE_CACHE[cache_key]
    matcher = None
    try:
        directory = os.path.dirname(module_path)
        if directory and directory not in sys.path:
            sys.path.insert(0, directory)  # the gate imports its sibling secret_variants module
        spec = importlib.util.spec_from_file_location("fleet_secret_gate", module_path)
        if spec is None or spec.loader is None:
            raise ImportError(module_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        secret = module.load_key(Path(key))
        hashes, lengths = module.load_hashset(Path(hashset), secret)
        matcher = module.Matcher(secret, hashes, lengths)
    except Exception as exc:  # noqa: BLE001 - an unloadable gate falls back to the blocking pattern scanner
        LOGGER.warning("exact-value secret gate not loaded: %s", type(exc).__name__)
    _GATE_CACHE[cache_key] = matcher
    return matcher


def _is_test_path(path: str) -> bool:
    parts = [part for part in str(path or "").split("/") if part]
    if not parts:
        return False
    name = parts[-1]
    return bool(TEST_PATH_PARTS.intersection(parts[:-1])) or name.startswith("test_") or name.endswith("_test.py")


#: Documentation files (2026-11-12): an example credential there is written for a reader to replace.
DOC_SUFFIXES = (".md", ".rst", ".txt", ".adoc")
#: A credential value that is a placeholder, never a secret: ``<...>``, ``...``, ``${VAR}``, ``$VAR``,
#: ``{...}``, a run of ``*`` or ``x``, or one of the conventional example words.
_PLACEHOLDER_RE = re.compile(
    r"<[^<>\s]+>|\.{3}|…|\$\{[A-Za-z_][A-Za-z0-9_]*\}|\$[A-Za-z_][A-Za-z0-9_]*|\{\{?[^{}\s]+\}?\}|\*{3,}|[xX]{3,}"
)
_PLACEHOLDER_WORDS = frozenset(
    {
        "pass",
        "password",
        "passwd",
        "pwd",
        "secret",
        "changeme",
        "change_me",
        "change-me",
        "example",
        "redacted",
        "placeholder",
        "your_password",
        "yourpassword",
        "your-password",
        "mypassword",
    }
)
_URI_SECRET_RE = re.compile(r"(?i)^[a-z][a-z0-9+.-]*://[^:@/\s]+:(?P<value>[^@/\s]+)@")
_KV_SECRET_RE = re.compile(r"(?i)[:=][ \t]*(['\"]?)(?P<value>[^\s'\"]+)\1$")


def _is_doc_path(path: str) -> bool:
    parts = [part for part in str(path or "").split("/") if part]
    if not parts:
        return False
    return parts[0] == "docs" or parts[-1].lower().endswith(DOC_SUFFIXES)


def _is_placeholder_secret(value: str) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    return bool(_PLACEHOLDER_RE.fullmatch(text)) or text.lower() in _PLACEHOLDER_WORDS


def _placeholders_only(text: str) -> bool:
    """Whether every pattern finding in ``text`` is a credential whose VALUE is a placeholder."""
    from hive.core.secrets import scan

    findings = scan(text)
    if not findings:
        return False
    for finding in findings:
        span = text[finding.start : finding.end]
        if finding.kind == "basic_auth_uri":
            match = _URI_SECRET_RE.match(span)
        elif finding.kind == "pw_kv":
            match = _KV_SECRET_RE.search(span)
        else:
            return False  # an issuer-shaped token (sk-, ghp_, AKIA ...) is never a placeholder
        if match is None or not _is_placeholder_secret(match.group("value")):
            return False
    return True


def _patch_files(patch: str) -> list[tuple[str, str]]:
    """``(path, text)`` per file of a ``git log --patch`` output; text before any file header has path ``""``."""
    files: list[tuple[str, list[str]]] = [("", [])]
    for line in patch.splitlines():
        if line.startswith("diff --git "):
            target = line.rsplit(" b/", 1)
            files.append((target[1] if len(target) == 2 else "", []))
        files[-1][1].append(line)
    return [(path, "\n".join(lines)) for path, lines in files if lines]


class SshMergePort:
    """The ARGONAS bare-repo port: three read/write git commands over ssh.

    ``root`` is where the bare repositories live (``/mnt/datapool/git``); the
    lane's repo name is the directory. Every command is quoted, no shell
    interpolation of a branch name survives, and the write is one
    ``update-ref`` with the old sha: git itself refuses a stale CAS.
    """

    def __init__(
        self,
        *,
        user: str = "jasonperlow",
        host: str | None = None,
        root: str = "/mnt/datapool/git",
        timeout: float = 30.0,
    ) -> None:
        self.user = str(user)
        # no fleet address in the tree: the bare-repo host is configuration
        self.host = str(host or os.environ.get(MERGE_SSH_HOST_ENV) or "").strip()
        self.root = str(root).rstrip("/")
        self.timeout = float(timeout)

    def _argv(self, command: str) -> list[str]:
        """The process that runs one quoted git command line on the repository host (tests run it locally)."""
        return ["ssh", "-o", "BatchMode=yes", f"{self.user}@{self.host}", command]

    def _run(self, repo: str, *args: str, input_text: str | None = None) -> tuple[int, str, str]:
        """``(returncode, stdout, stderr)`` of one git command; a transport failure raises :class:`PortUnavailable`.

        The command line is exactly ``git --git-dir=<root>/<repo>.git <args...>``: the host's forced command
        (``deploy/argonas/ncz-merge-port-shell``) accepts nothing else, so no ``env`` prefix and no argument
        with a space -- a commit message travels on stdin (``input_text``) and the identity is the host's.
        """
        if not self.host:
            raise PortUnavailable(f"{MERGE_SSH_HOST_ENV} is not set: no repository host to reach")
        bare = f"{self.root}/{repo}.git"
        command = "git --git-dir=" + shlex.quote(bare) + " " + " ".join(shlex.quote(arg) for arg in args)
        done = subprocess.run(
            self._argv(command),
            input=input_text if input_text is not None else "",
            capture_output=True,
            text=True,
            timeout=self.timeout,
            check=False,
        )
        if done.returncode == 126 and (done.stderr or "").strip().startswith("refused"):
            raise PortRefused(
                f"repository host refused `git {' '.join(args[:1])}`: {(done.stderr or '').strip()[:200]}"
            )
        if done.returncode != 0:
            # ssh reports a transport failure on stderr; stdout is git's own answer (merge-tree lists conflicted
            # PATHS there, and a path may well contain "connection")
            text = (done.stderr or "").strip().lower()
            if done.returncode == 255 or "could not resolve" in text or "connection" in text:
                raise PortUnavailable((done.stderr or done.stdout or "git failed").strip()[:300])
        output = done.stdout or ""
        # Whitespace is part of a filename. Only the new path-set command preserves it;
        # all legacy port commands retain their original normalization.
        output = output.rstrip("\n") if "--name-only" in args and "--no-renames" in args else output.strip()
        return done.returncode, output, (done.stderr or "").strip()

    def run_git(self, repo: str, *args: str) -> tuple[int, str, str]:
        """One read-only git command's ``(returncode, stdout, stderr)`` (the verify policy's inheritance check)."""
        return self._run(repo, *args)

    def _git(self, repo: str, *args: str) -> str:
        code, out, err = self._run(repo, *args)
        if code != 0:
            raise MergeConflict((err or out or "git failed")[:300])
        return out

    def _commit_tree(self, repo: str, tree: str, first: str, second: str, *, branch: str) -> str:
        """The merge commit of ``tree`` with parents ``first``, ``second``; message on stdin, identity the host's.

        merge-tree already answered clean, so a failure here is a fault (identity, permissions), never a
        conflict: it raises :class:`PortUnavailable` instead of :class:`MergeConflict` so it cannot be read
        as "conflict" and queue a refresh.
        """
        message = f"Merge {branch} (merge train)\n"
        code, out, err = self._run(repo, "commit-tree", tree, "-p", first, "-p", second, input_text=message)
        commit = out.strip().lower()
        if code != 0 or len(commit) not in (40, 64) or any(c not in "0123456789abcdef" for c in commit):
            raise PortUnavailable(f"commit-tree failed ({code}): {(err or out or 'no output')[:200]}")
        return commit

    def _merge_tree(self, repo: str, target_sha: str, head_sha: str) -> tuple[bool | None, str]:
        """``(clean, tree)``: git 2.38+ ``merge-tree --write-tree`` prints the (possibly conflicted) tree first and
        exits 0 when clean, 1 on a conflict.  Exit 1 is the conflict answer, not an error: the tree is still
        printed.  Exit 1 WITHOUT a tree (an unknown revision says "not something we can merge") and anything else
        (an old git) is unknown, never clean."""
        code, out, _err = self._run(repo, "merge-tree", "--write-tree", "--no-messages", target_sha, head_sha)
        # Exit 1 is a conflict, NOT an error: ``--write-tree`` still prints the conflicted tree as its first line,
        # followed by ``<mode> <sha> <stage>\t<path>`` lines for the unmerged entries.  Only a line that is exactly
        # an object name counts as the tree, so a leading message (an older git, an unknown revision) reads as
        # unknown instead of being mistaken for a tree.  Object names are hex and case-insensitive: normalise to
        # lower case so an upper-case answer is not read as "unknown".
        tree = ""
        for line in out.splitlines():
            candidate = line.strip().lower()
            if len(candidate) in (40, 64) and all(c in "0123456789abcdef" for c in candidate):
                tree = candidate
                break
        if not tree:
            return None, ""
        if code == 0:
            return True, tree
        if code == 1:
            return False, ""
        return None, ""

    def deterministic_commit(self, repo: str, tree: str, parents: list[str], message: str) -> str:
        """Canonical bytes make the candidate independent of process, clock and scratch refs."""
        name, email = MERGE_COMMIT_AUTHOR
        identity = f"{name} <{email}> 0 +0000"
        body = (
            f"tree {tree}\n"
            + "".join(f"parent {p}\n" for p in parents)
            + f"author {identity}\ncommitter {identity}\n\n{message}\n"
        )
        code, out, err = self._run(repo, "hash-object", "-t", "commit", "-w", "--stdin", input_text=body)
        if code or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", out):
            raise PortUnavailable(f"candidate object write failed: {err[:200]}")
        return out

    def batch_candidate(self, repo: str, ref: str, old: str, members: list[tuple[str, str]]) -> str:
        tip = old
        heads = []
        for head, branch in members:
            clean, tree = self._merge_tree(repo, tip, head)
            if clean is False:
                raise MergeConflict(f"batch member {branch} conflicts")
            if clean is not True:
                raise PortUnavailable("batch merge cleanliness unknown")
            heads.append(head)
            tip = self.deterministic_commit(repo, tree, [old, *heads], "Merge batch " + " ".join(heads))
        existing = self._ref_sha(repo, ref)
        if existing != tip:
            self._git(repo, "update-ref", f"refs/heads/{ref}", tip, existing or "0" * len(old))
        return tip

    def revert_candidate(self, repo: str, old: str, landed: str) -> str:
        tree = self._git(repo, "rev-parse", f"{old}^{{tree}}")
        return self.deterministic_commit(repo, tree, [landed], f"Revert merge batch {landed}")

    def paths_disjoint(self, repo: str, target: str, head: str) -> bool:
        base = self._git(repo, "merge-base", target, head)
        if not base or len(base.splitlines()) != 1:
            return False
        # Git quotes unusual names consistently; compare exact names, including rename sides.
        own = set(self._git(repo, "diff", "--name-only", "--no-renames", base, head).splitlines())
        incoming = set(self._git(repo, "diff", "--name-only", "--no-renames", base, target).splitlines())
        return own.isdisjoint(incoming)

    def merge_clean(self, repo: str, target_sha: str, head_sha: str) -> bool | None:
        return self._merge_tree(repo, target_sha, head_sha)[0]

    def merge_commit(self, repo: str, target: str, head: str, expected_old: str, *, branch: str) -> str:
        """Merge ``head`` into ``expected_old`` with a merge commit and CAS ``target`` to it (never a force)."""
        clean, tree = self._merge_tree(repo, expected_old, head)
        if clean is not True:
            raise MergeConflict(f"{branch} does not merge cleanly into {target}@{expected_old[:12]}")
        commit = self._commit_tree(repo, tree, expected_old, head, branch=branch)
        self._git(repo, "update-ref", f"refs/heads/{target}", commit, expected_old)
        return self.current(repo, target)

    def _parents(self, repo: str, sha: str) -> list[str]:
        out = self._git(repo, "rev-list", "--parents", "-n", "1", sha)
        return out.split()[1:]

    def _ref_sha(self, repo: str, ref: str) -> str:
        code, out, _err = self._run(repo, "rev-parse", "--verify", "-q", f"refs/heads/{ref}")
        return out.strip() if code == 0 else ""

    def candidate_matches(self, repo: str, ref: str, candidate: str, target_sha: str, head_sha: str) -> bool:
        return self._ref_sha(repo, ref) == candidate and self._parents(repo, candidate) == [target_sha, head_sha]

    def merge_candidate(self, repo: str, ref: str, target_sha: str, head_sha: str, *, branch: str) -> str:
        """The merge commit of ``head_sha`` into ``target_sha`` on ``refs/heads/<ref>`` (the target is untouched)."""
        existing = self._ref_sha(repo, ref)
        if existing and self._parents(repo, existing) == [target_sha, head_sha]:
            return existing
        clean, tree = self._merge_tree(repo, target_sha, head_sha)
        if clean is not True:
            raise MergeConflict(f"{branch} does not merge cleanly into {target_sha[:12]}")
        commit = self._commit_tree(repo, tree, target_sha, head_sha, branch=branch)
        # our own scratch ref, still compare-and-swap: a racing tick never clobbers a candidate it did not read
        self._git(repo, "update-ref", f"refs/heads/{ref}", commit, existing or "0" * len(target_sha))
        return commit

    def land_candidate(self, repo: str, target: str, candidate: str, expected_old: str, *, ref: str) -> str:
        """CAS ``target`` from ``expected_old`` to the verified ``candidate``; never a force."""
        parents = self._parents(repo, candidate)
        if not parents or parents[0] != expected_old:
            raise MergeConflict(f"candidate {candidate[:12]} is not a merge onto {target}@{expected_old[:12]}")
        self._git(repo, "update-ref", f"refs/heads/{target}", candidate, expected_old)
        self.drop_candidate(repo, ref, candidate)
        return self.current(repo, target)

    def auto_merge(self, repo: str, target: str, branch: str, new: str, old: str, head: str) -> str:
        """Advance the bare target and delete the exact source in one ref transaction."""
        target, branch = normalize_branch_ref(target), normalize_branch_ref(branch)
        if not target or not branch:
            raise ValueError("invalid branch ref")
        self._git(repo, "hive-auto-merge", f"refs/heads/{target}", f"refs/heads/{branch}", new, old, head)
        return new

    def drop_candidate(self, repo: str, ref: str, candidate: str) -> None:
        """Delete the candidate ref if it still names ``candidate`` (a lost race leaves the newer one)."""
        with contextlib.suppress(PortUnavailable):
            self._run(repo, "update-ref", "-d", f"refs/heads/{ref}", candidate)

    def current(self, repo: str, target: str) -> str:
        return self._git(repo, "rev-parse", f"refs/heads/{target}")

    def branch_exists(self, repo: str, branch: str) -> bool:
        code, _, err = self._run(repo, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}")
        if code in (0, 1):
            return code == 0
        raise PortUnavailable(f"git show-ref: exit {code} {err[:120]}")

    def merge_base(self, repo: str, left: str, right: str) -> str | None:
        """``git merge-base <left> <right>`` (one best common ancestor); ``None`` when they share no history."""
        code, out, err = self._run(repo, "merge-base", left, right)
        if code == 1 and not out:
            return None
        if code != 0:
            raise PortUnavailable(f"git merge-base: exit {code} {err[:120]}")
        sha = out.splitlines()[0].strip().lower() if out else ""
        if len(sha) not in (40, 64) or any(c not in "0123456789abcdef" for c in sha):
            raise PortUnavailable("git merge-base: no sha")
        return sha

    def heads(self, repo: str) -> dict[str, str]:
        """Every branch tip (``{branch: sha}``) in one ``git ls-remote`` read over the same forced command.

        ``git-upload-pack '<root>/<repo>.git'`` is already allowed there (``git ls-remote`` / fetch run on
        it), and a bare advertisement line ``<sha> refs/heads/<branch>`` carries each tip. The advertisement
        flush packet ``0000`` answers the upload-pack handshake, so the remote lists every head and hangs up
        (exit 128) without a want list: the list IS the answer. A transport failure raises
        :class:`PortUnavailable`; an unreadable or empty advertisement is ``{}`` (no tips proven) so the
        caller falls back to per-branch reads.
        """
        if not self.host:
            raise PortUnavailable(f"{MERGE_SSH_HOST_ENV} is not set: no repository host to reach")
        bare = f"{self.root}/{repo}.git"
        command = "git-upload-pack " + shlex.quote(bare)
        done = subprocess.run(
            self._argv(command),
            input="0000",
            capture_output=True,
            text=True,
            timeout=self.timeout,
            check=False,
        )
        err = (done.stderr or "").strip().lower()
        if done.returncode == 255 or "could not resolve" in err or "connection" in err:
            raise PortUnavailable((done.stderr or done.stdout or "git failed").strip()[:300])
        out = done.stdout or ""
        tips: dict[str, str] = {}
        for line in out.splitlines():
            # pkt-line framing: a 4-hex-char length prefix before the ``<sha> <ref>`` payload
            payload = line[4:] if len(line) >= 4 and all(c in "0123456789abcdefABCDEF" for c in line[:4]) else line
            parts = payload.split("\x00")[0].split(None, 1)
            if len(parts) != 2:
                continue
            sha, ref = parts
            if len(sha) not in (40, 64) or any(c not in "0123456789abcdefABCDEF" for c in sha):
                continue
            if not ref.startswith("refs/heads/"):
                continue
            tips[ref.removeprefix("refs/heads/")] = sha.lower()
        return tips

    def is_ancestor(self, repo: str, ancestor: str, descendant: str) -> bool:
        """Boolean convenience; unknown Git answers become False, while transport failures still raise."""
        try:
            return self.ancestor_state(repo, ancestor, descendant) is True
        except MergeConflict:
            return False

    def ancestor_state(self, repo: str, ancestor: str, descendant: str) -> bool | None:
        """Three-valued ancestry: True contained, False NOT contained, None unknown.

        ``git merge-base --is-ancestor`` exits 0 (contained) or 1 (not contained); every other code (128 for an
        unknown object, a lock, a broken repository) is an error and says nothing about ancestry. ``is_ancestor``
        folds those errors into False, which is harmless for a one-shot read but wrong for anything that STORES the
        answer (F1, 2026-11-15: the sha-pair cache has no TTL, so a transient git error would have read as
        'not an ancestor' for that pair for ever). Transport failures still raise :class:`PortUnavailable`.
        """
        code, _out, _err = self._run(repo, "merge-base", "--is-ancestor", ancestor, descendant)
        if code == 0:
            return True
        if code == 1:
            return False
        return None

    def suite_green(self, repo: str, tip: str) -> bool | None:
        """The base-suite result for ``tip`` from the control plane's cache.

        The cache table lives in the control-plane store (``cp.db``), so this
        reads it directly, read-only, with a short timeout. Fresh + no failing
        ids is green; a stale or absent row is UNKNOWN (``None``), never green:
        a merge must not run on a guess.
        """
        import sqlite3
        import time

        from hive.cp import merge_train as merge_train_mod
        from hive.cp.store import cp_db_path

        try:
            path = cp_db_path()
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5.0)
            try:
                row = conn.execute(
                    "SELECT failures_json, recorded_at FROM base_suite_cache WHERE repo=? AND tip_sha=?",
                    (str(repo), str(tip)),
                ).fetchone()
            finally:
                conn.close()
        except Exception:  # noqa: BLE001 - unreadable cache is unknown, never green
            return None
        if row is None:
            return None
        failures_raw, recorded_at = row
        if merge_train_mod.fresh_suite_timestamp(recorded_at, now=time.time()) is None:
            return None
        failures = merge_train_mod.decode_suite_failures(failures_raw)
        return None if failures is None else not failures

    def secrets_clean(self, repo: str, base: str, head: str) -> bool | None:
        """Scan every incoming commit, including secrets removed by later commits.

        Never return patch text or findings to decision logs. Binary changes are
        uninspectable by this text detector and require operator intervention.
        """
        from hive.core.secrets import contains_secret

        try:
            patch = self._git(
                repo, "log", "--format=", "--patch", "--no-ext-diff", "--no-textconv", f"{base}..{head}", "--"
            )
        except (MergeConflict, PortUnavailable):
            return None
        # Only a line that STARTS with the marker is a binary change (source text that merely mentions the phrase is
        # text).  Anything that starts like one but is not exactly "Binary files <a> and <b> differ" with media paths
        # is refused, never read as clean.  Plain media assets cannot carry a text secret a scanner could see; embedded
        # image metadata is an accepted residual risk for ARGONAS-internal merges (the public-forge gate is separate).
        for raw in patch.splitlines():
            line = raw.rstrip()
            if line.startswith("GIT binary patch"):
                return None
            if line.startswith("Binary files "):
                body = line[len("Binary files ") :]
                if not body.endswith(" differ"):
                    return None
                paths = body[: -len(" differ")].split(" and ")
                if len(paths) != 2 or not all(_is_media_asset(path) for path in paths):
                    return None
        gate = exact_value_gate()
        if gate is not None and gate.scan_text(patch, lambda *_args: None):
            return False
        for path, text in _patch_files(patch):
            if not contains_secret(text):
                continue
            if gate is not None and _is_test_path(path):
                LOGGER.warning(
                    "pattern scanner matched test path %s in %s; advisory only, exact-value gate clean", path, repo
                )
                continue
            if gate is not None and _is_doc_path(path) and _placeholders_only(text):
                # a documented example (``postgres://user:pass@host``, ``<password>``): advisory, like a test
                # fixture, only while the exact-value gate is configured and clean (2026-11-12)
                LOGGER.warning(
                    "pattern scanner matched a placeholder in doc %s in %s; advisory only, exact-value gate clean",
                    path,
                    repo,
                )
                continue
            return False
        return True

    def fast_forward(self, repo: str, target: str, head: str, expected_old: str) -> str:
        self._git(repo, "update-ref", f"refs/heads/{target}", head, expected_old)
        return self.current(repo, target)


_PORT: MergePort | None = None


def get_port() -> MergePort:
    """The port the handler uses (tests replace it with :func:`set_port`)."""
    global _PORT
    if _PORT is None:
        _PORT = SshMergePort()
    return _PORT


def set_port(port: MergePort | None) -> None:
    """Install a port (tests); ``None`` restores the SSH default."""
    global _PORT
    _PORT = port


def _inputs(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    value = entry.get("inputs")
    return value if isinstance(value, Mapping) else {}


def _outcome(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    value = entry.get("outcome")
    return value if isinstance(value, Mapping) else {}


REFRESH_MARKER = "[refresh]"
#: A refresh (rebase onto the moved target) is mechanical authoring: unpinned, so it climbs the worker ladder from the
#: local coder (operator 2026-11-09: local first; the 2026-11-07 hard pin sent every refresh to DeepSeek).
#: ``HIVE_REFRESH_MODEL`` pins one model again when set.
REFRESH_MODEL = os.environ.get("HIVE_REFRESH_MODEL", "").strip()


#: The worker refuses a delivered commit whose subject runs past 120 characters (hive_worker
#: MAX_COMMIT_SUBJECT_CHARS). The refresh brief named no subject, so the author wrote its own and appended notes to it
#: (2026-11-11: "merge train: refresh onto deploy/integrate-20261017 (974448f0); keep keyword ..." failed every
#: refresh with delivery_integrity_check_failed). The brief now names this one, always well under the limit.
REFRESH_SUBJECT_MAX = 100


def refresh_subject(target: str, target_tip: str) -> str:
    """The merge commit subject a refresh job must use (one line, never over ``REFRESH_SUBJECT_MAX``)."""
    subject = f"Merge {target} ({str(target_tip)[:8]}) into the branch"
    return subject if len(subject) <= REFRESH_SUBJECT_MAX else f"Merge {str(target_tip)[:8]} into the branch"


def refresh_spec(*, repo: str, branch: str, target: str, target_tip: str, job_id: str) -> dict[str, Any]:
    """The Hive job that brings a delivered branch up to its moved target (one per target tip)."""
    return {
        "kind": "build:zeroclaw",
        "description": (
            f"{REFRESH_MARKER} REFRESH `{branch}` onto `{target}` (now {target_tip[:12]}). The branch was reviewed and approved "
            f"but is no longer a fast-forward of {target}. Merge origin/{target} into the branch, resolve every conflict "
            "keeping the branch's intended change and the target's newer code, run the repository's own test suite before and "
            "after (failures must not grow versus the target), and push the SAME head branch to ARGONAS. No new features, no "
            "unrelated files. If a conflict needs a design decision, stop and report exactly which files and why. "
            f"Commit the merge with exactly this subject line and put any notes in the body: {refresh_subject(target, target_tip)}"
        ),
        "repo": repo,
        "head_branch": branch,
        "base_branch": target,
        "parent_job_id": job_id,
        "priority": 90,
        "max_cost_tier": "B",
        "preferred_models": [REFRESH_MODEL] if REFRESH_MODEL else None,
        "idempotency_key": f"refresh:{job_id}:{target_tip}",
    }


def _ancestor_state(port: MergePort, repo: str, ancestor: str, descendant: str) -> bool | None:
    """Return an authoritative ancestry answer; legacy ports retain their boolean contract.

    The tri-state ``ancestor_state`` returns ``None`` only for a Git error (a
    non-0/1 exit code); transport failures still raise and are caught here and
    mapped to ``False`` -- the same fold the boolean ``is_ancestor`` makes --
    so a transport hiccup is never read as "unknown" and so it never blocks a
    refresh that is genuinely due.
    """
    state = getattr(port, "ancestor_state", None)
    # Respect ports whose boolean method was explicitly overridden on the instance (common in callers/tests),
    # while using the tri-state API for the normal SshMergePort implementation.
    is_ancestor_overridden = "is_ancestor" in getattr(port, "__dict__", {})
    if callable(state) and not is_ancestor_overridden:
        try:
            return state(repo, ancestor, descendant)
        except MergeConflict:
            return False
        except PortUnavailable:
            return False
    try:
        return bool(port.is_ancestor(repo, ancestor, descendant))
    except MergeConflict:
        return False
    except PortUnavailable:
        return False


def _heads_already_merged(port: MergePort, repo: str, branch: str, job_head: str, target_tip: str) -> bool | None:
    """Whether the branch's delivered head is already contained in the target tip.

    The row's own ``head_sha`` is only one of the heads the branch has carried:
    a newer sibling ``done`` job (an iteration, a ``-rN`` rework, or a past
    refresh) may have pushed the branch further and that head may already have
    landed.  The branch ref the remote holds now names that newest head, so we
    check it as well as the row's own head.

    Only a *proven* ancestry refuses.  A head that cannot be read (a deleted
    branch ref, a transport hiccup) is not proof of a merge and never blocks a
    refresh that is genuinely due.
    """
    try:
        tip = str(port.current(repo, branch) or "").strip()
    except (MergeConflict, PortUnavailable):
        tip = ""  # an unreadable branch ref is unknown, never "merged"
    unknown = False
    for head in (tip, job_head):
        if not head:
            continue
        answer = _ancestor_state(port, repo, head, target_tip)
        if answer is True:
            return True
        unknown = unknown or answer is None
    return None if unknown else False


#: (repo, target sha, head sha) -> clean: both shas are immutable, so a definite answer never changes.
_CLEAN_CACHE: dict[tuple[str, str, str], bool] = {}
CLEAN_CACHE_MAX = 4096


def _merges_cleanly(port: MergePort, repo: str, target_sha: str, head_sha: str) -> bool | None:
    """The port's clean-merge answer, cached; ``None`` (unknown, or a port without the check) is never cached.

    A textual conflict is an ANSWER, ``False`` (``merge-tree`` exit 1 with its tree; the port never raises for
    it), so it takes the refresh path. ``None`` is only "could not answer" (transport, an unknown revision).
    """
    key = (repo, target_sha, head_sha)
    if key in _CLEAN_CACHE:
        return _CLEAN_CACHE[key]
    check = getattr(port, "merge_clean", None)
    if not callable(check):
        return None
    try:
        answer = check(repo, target_sha, head_sha)
    except PortRefused:
        raise  # the host refused the check itself: a fault to surface, not an unknown to refresh on
    except (MergeConflict, PortUnavailable):
        return None
    if answer is True or answer is False:
        if len(_CLEAN_CACHE) >= CLEAN_CACHE_MAX:
            _CLEAN_CACHE.clear()
        _CLEAN_CACHE[key] = answer
        return answer
    return None


#: refresh submissions per (repo, branch) in a rolling window (2026-11-06): freebuff/FB89-20261101 got a new
#: refresh for every new target tip and six failed in a row with zero commits.  Past the cap the train refuses
#: ``refresh_cap`` and submits nothing; the window forgets old submissions.  The in-memory list below starts
#: empty after a runner restart, so the decider also hands the DURABLE count (the decisions table, see
#: :func:`hive.cp.branch_items.refresh_history`) in ``inputs.refreshes_24h`` (2026-11-07: 25 + 17 live merge
#: decisions in 36 h for two rows of hv/forge-forgejo-adapter-20261106 while the cap read 3).
REFRESH_CAP_PER_DAY = 3
REFRESH_CAP_WINDOW_S = 86400.0
_REFRESH_SUBMITTED: dict[tuple[str, str], list[float]] = {}


def _refresh_slots_left(repo: str, branch: str, now: float) -> bool:
    key = (repo, branch)
    recent = [t for t in _REFRESH_SUBMITTED.get(key, []) if now - t < REFRESH_CAP_WINDOW_S]
    _REFRESH_SUBMITTED[key] = recent
    return len(recent) < REFRESH_CAP_PER_DAY


def _durable_refreshes(entry: Mapping[str, Any]) -> int:
    """The decider's count of this branch's refreshes in the window (0 when it did not say)."""
    value = _inputs(entry).get("refreshes_24h")
    return int(value) if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


#: Who settled an already-merged row (the ``closure_evidence.by`` the disposition's close writes, for this path).
SETTLED_BY = "merge_train/already_merged"


def _settle_already_merged(
    client: Any,
    row: Mapping[str, Any],
    *,
    repo: str,
    target: str,
    branch: str,
    head: str,
    target_tip: str,
    job_id: str,
) -> dict[str, Any]:
    """Close the books on a row whose delivered head (or branch tip) is already in the target (2026-11-11).

    Until now the handler REFUSED such a row (``already_merged``), and a refusal is bookkeeping-free: the row
    stayed ``merge_ready``, the decider emitted ``merge`` for it on every tick and the handler refused it again
    (live: 9 rows, 27 of the 400 newest merge_train decisions, the oldest delivered 2026-11-07).  The lifecycle
    never caught up on its own: its merged-state check is the port's branch ancestry under a per-tick budget
    (``runner.UNMERGED_CHECKS_PER_TICK``), and an unchecked row keeps its prior state.

    A merge the train performs leaves an executed decision whose response names the sha the target moved to;
    that record is what the lifecycle reads as the proof (``runner.merge_settlements``).  This settlement is the
    same record for a merge somebody else performed: ``merged_settled`` with the target tip that contains the
    head, no ``sha`` (the lane's hourly merge count is for merges the train landed).  A row the bus still holds
    open (``needs-review``) is closed ``done`` with the same ``closure_evidence`` the disposition's
    ``close_with_evidence`` writes, compare-and-set on its status; a ``done`` row needs no bus write (the admin
    reclassify skips a done row anyway), and a row whose status is not on the lifecycle row is left to the
    decision record alone.  A failed bus call propagates: it is a failed call, never a settlement.
    """
    proof = {
        "merged_into": target,
        "target_sha": target_tip,
        "head_sha": head,
        "head_branch": branch,
        "by": SETTLED_BY,
    }
    status = str((row or {}).get("status") or "").strip().lower()
    reclassified = False
    if status and status != "done" and callable(getattr(client, "reclassify", None)):
        client.reclassify(
            [job_id],
            "done",
            f"already merged into {target} ({target_tip[:12]})",
            fields={"closure_evidence": proof},
            expected_status=status,
        )
        reclassified = True
    return {
        "ok": True,
        "job_id": job_id,
        "repo": repo,
        "target": target,
        "branch": branch,
        "head": head,
        "expected_old": target_tip,
        "already_merged": True,
        "merged_settled": True,
        "merged_into": target,
        "reclassified": reclassified,
    }


def _submit_refresh(
    client: Any,
    row: Mapping[str, Any],
    *,
    repo: str,
    target: str,
    target_tip: str,
    job_id: str,
    refreshes_24h: int = 0,
    merged_checked: bool = False,
) -> Mapping[str, Any]:
    branch = str((row or {}).get("head_branch") or "").strip()
    if not branch or not hasattr(client, "submit_job"):
        raise live_registry.Refused("not_fast_forward")
    # 2026-11-06: a branch whose delivered head (its own, or a sibling's now on the ref) is already an ancestor
    # of the target tip is merged: queueing a refresh only fails the job (loop_unresolved).  Submit nothing;
    # settle the row as merged instead (2026-11-11, it used to be refused and so re-decided every tick).
    # Live evidence: hv/ty-review-verdict-20261105-p3 fast-forwarded at 88966115 yet two refreshes fired.
    job_head = str((row or {}).get("head_sha") or "").strip()
    if not merged_checked:
        already_merged = _heads_already_merged(get_port(), repo, branch, job_head, target_tip)
        if already_merged is None:
            raise live_registry.Refused("ancestry_unknown")
        if already_merged:
            return _settle_already_merged(
                client,
                row,
                repo=repo,
                target=target,
                branch=branch,
                head=job_head,
                target_tip=target_tip,
                job_id=job_id,
            )
    now = time.time()
    if refreshes_24h >= REFRESH_CAP_PER_DAY or not _refresh_slots_left(repo, branch, now):
        raise live_registry.Refused("refresh_cap")
    spec = refresh_spec(repo=repo, branch=branch, target=target, target_tip=target_tip, job_id=job_id)
    spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    spec["eligible_kinds"] = ["zeroclaw"]
    try:
        response = client.submit_job(spec)
    except bus_client.BusCallError as exc:
        detail = str(getattr(exc, "detail", "") or "")
        text = f"{detail} {exc}".lower()
        if "duplicate" in text or "dedup" in text or "already" in text:
            raise live_registry.Refused("refresh_open") from exc
        raise
    out = dict(response) if isinstance(response, Mapping) else {"result": response}
    if not out.get("coalesced"):
        # a coalesced answer is the refresh already queued for this tip: no new build row, no cap slot
        _REFRESH_SUBMITTED.setdefault((repo, branch), []).append(now)
    out.update(
        {"ok": True, "refresh_submitted": True, "job_id": job_id, "repo": repo, "branch": branch, "target": target}
    )
    return out


def _verified_and_clean(port: MergePort, repo: str, base: str, head: str) -> None:
    """The fast-forward gates on the delivered head, shared by both write paths; raises the refusal."""
    gap = live_verifier.suite_gap(repo)
    green = True if gap else port.suite_green(repo, head)  # a suiteless repo has no suite verdict to wait for
    if green is None:
        raise live_registry.Refused("suite_unknown")
    if green is not True:
        raise live_registry.Refused("suite_red")
    secret_check = getattr(port, "secrets_clean", None)
    if secret_check is None or secret_check(repo, base, head) is not True:
        raise live_registry.Refused("secret_gate_not_clean")


def merged_verification_spec(
    *, repo: str, target: str, ref: str, candidate: str, branch: str, job_id: str
) -> dict[str, Any]:
    """The read-only verification of a merge candidate: the suite on the target and on the merged commit."""
    return {
        "kind": live_verifier.VERIFY_KIND,
        "description": (
            f"{MERGED_VERIFY_MARKER} read-only verification of {candidate} (the merge of `{branch}` into "
            f"`{target}`, on `{ref}`). Run the repository suite on the base ({target}) and again on the exact "
            f"merged commit {candidate} in a detached checkout, change nothing, and report pass/fail counts for both "
            "as JSON (tests_base, tests_head, head_sha). Do not modify any branch, do not push."
        ),
        "repo": repo,
        "head_branch": ref,
        "base_branch": target,
        "parent_job_id": job_id,
        "priority": VERIFICATION_JOB_PRIORITY,
        "max_cost_tier": "B",
        "idempotency_key": f"verify-merged:{job_id}:{candidate[:12]}",
    }


def completed_candidate(entry: Mapping, row: Mapping, receipt: Mapping, child: Any, now: float) -> bool:
    """Match the durable verification submit to the finished child's measured immutable inputs."""
    from hive.cp.runner import cache_verdict

    if (
        not isinstance(child, Mapping)
        or not is_standing_approval(_inputs(entry))
        or receipt.get("merged_tree_verification_submitted") is not True
        or receipt.get("merged_tree") != "unverified"
        or any(receipt.get(k) for k in ("target_sha_after", "refresh_submitted", "merged_via_batch", "already_merged"))
    ):
        return False
    job = entry.get("job_id")
    result = child.get("result")
    if not isinstance(result, Mapping) or not job or receipt.get("ok") is not True or receipt.get("sha"):
        return False
    candidate, base, head = (receipt.get(key) for key in ("candidate_sha", "target_sha", "head_sha"))
    if (
        any(
            not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha)
            for sha in (candidate, base, head)
        )
        or len({candidate, base, head}) != 3
    ):
        return False
    description = child.get("description")
    if not isinstance(description, str) or not description.startswith(MERGED_VERIFY_MARKER + " "):
        return False
    for key in ("tests_base", "tests_head"):
        counts = result.get(key)
        if not isinstance(counts, Mapping) or any(
            type(counts.get(name)) is not int or counts[name] < 0 for name in ("passed", "failed")
        ):
            return False
    ended = child.get("ended_at")
    submitted = receipt.get("submitted_at")
    return (
        isinstance(ended, (float, int))
        and isinstance(submitted, (float, int))
        and 0 < submitted <= ended <= now
        and child.get("status") == "done"
        and child.get("kind") == live_verifier.VERIFY_KIND
        and child.get("id") == receipt.get("id")
        and child.get("parent_job_id") == job == receipt.get("job_id")
        and child.get("repo") == receipt.get("repo") == row.get("repo") == _inputs(entry).get("repo")
        and child.get("head_branch") == receipt.get("candidate_ref") == candidate_ref(job)
        and child.get("base_branch") == receipt.get("target") == _outcome(entry).get("target")
        and receipt.get("branch") == normalize_branch_ref(row.get("head_branch"))
        and head == row.get("head_sha")
        and result.get("head_sha") == candidate
        and result.get("base_sha") == base
        and cache_verdict(result.get("tests_base"), result.get("tests_head")) == []
    )


def _submit_merged_verification(client: Any, spec: Mapping[str, Any]) -> Mapping[str, Any]:
    if not hasattr(client, "submit_job"):
        raise live_registry.Refused("merged_tree_unverified")
    body = dict(spec)
    body["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    body["eligible_kinds"] = ["zeroclaw"]
    try:
        response = client.submit_job(body)
    except bus_client.BusCallError as exc:
        # only the bus's own duplicate/idempotency answer means "already queued"; any other error (an
        # "already_merged" or "already closed" text included) propagates as a failed call
        detail = str(getattr(exc, "detail", "") or "")
        text = f"{detail} {exc}".lower()
        if "duplicate" in text or "dedup" in text or "idempotency" in text:
            raise live_registry.Refused("merged_tree_verification_open") from exc
        raise
    out = dict(response) if isinstance(response, Mapping) else {"result": response}
    if out.get("coalesced"):
        # the verification for this candidate is already queued: nothing new went out
        raise live_registry.Refused("merged_tree_verification_open")
    return out


async def _merged_tree(
    port: MergePort,
    client: Any,
    entry: Mapping[str, Any],
    row: Mapping[str, Any],
    *,
    repo: str,
    target: str,
    branch: str,
    head: str,
    expected_old: str,
    job_id: str,
    verified_candidate: str | None = None,
) -> Mapping[str, Any]:
    """A clean, not-fast-forward branch of an ``auto`` lane: land a merge commit only once its tree passed."""
    _guard_merge_target(target)
    # the delivered head's own gates first (suite, secrets), exactly as for a fast-forward
    base_suite = port.suite_green(repo, expected_old)
    if base_suite is None:
        if verified_candidate is not None:
            raise live_registry.Refused("cooldown")
        if getattr(client, "merge_queue_connection", None) is not None:
            await queue_base_suite(client, repo, target, expected_old, job_id)
        raise live_registry.Refused("suite_unknown")
    if base_suite is not True:
        raise live_registry.Refused("suite_red")
    _verified_and_clean(port, repo, expected_old, head)
    prepare = getattr(port, "merge_candidate", None)
    land = getattr(port, "land_candidate", None)
    if not callable(prepare) or not callable(land):
        raise live_registry.Refused("clean_merge_commit_unsupported")
    if live_verifier.suite_gap(repo):
        raise live_registry.Refused("merged_tree_unverifiable")  # nothing could verify the merged tree
    ref = candidate_ref(job_id)
    if is_standing_approval(_inputs(entry)) and normalize_branch_ref(ref) in (
        normalize_branch_ref(target),
        normalize_branch_ref(branch),
    ):
        raise live_registry.Refused("merge_candidate_ref_collision")
    evidence = {
        "job_id": job_id,
        "repo": repo,
        "target": target,
        "branch": branch,
        "head_sha": head,
        "target_sha": expected_old,
        "candidate_ref": ref,
    }
    try:
        if verified_candidate is None:
            candidate = str(prepare(repo, ref, expected_old, head, branch=branch) or "").strip()
        else:
            # The early wake can only land the existing candidate. Never rebuild its ref,
            # refresh a branch, or submit a second verify before the ordinary cooldown.
            matches = getattr(port, "candidate_matches", None)
            if not callable(matches) or matches(repo, ref, verified_candidate, expected_old, head) is not True:
                raise live_registry.Refused("cooldown")
            candidate = verified_candidate
    except MergeConflict as exc:
        if verified_candidate is not None:
            raise live_registry.Refused("cooldown") from exc
        # merge-tree said clean a moment ago; a conflict now is a conflict: the refresh path
        _lane_lease_release(repo, target, job_id)
        return {
            **evidence,
            **_submit_refresh(
                client,
                row,
                repo=repo,
                target=target,
                target_tip=expected_old,
                job_id=job_id,
                refreshes_24h=_durable_refreshes(entry),
                merged_checked=True,
            ),
            "merged_tree": "conflict",
        }
    if not candidate or candidate in (head, expected_old):
        raise RuntimeError(f"merge candidate answered {candidate!r} for {head!r} into {expected_old!r}")
    evidence["candidate_sha"] = candidate
    green = port.suite_green(repo, candidate)
    if verified_candidate is not None and green is not True:
        raise live_registry.Refused("cooldown")
    if green is None:
        done = _inputs(entry).get("merged_verifications_24h")
        if not _count(done) or done >= merged_verify_cap():
            raise live_registry.Refused("merged_tree_verification_cap")
        now = time.time()
        holder = _lane_holder(client, repo, target, job_id, now)
        if holder:
            # another job's merged-tree verification is open on this lane: wait, submit nothing, count nothing
            raise live_registry.Refused("lane_candidate_busy")
        spec = merged_verification_spec(
            repo=repo, target=target, ref=ref, candidate=candidate, branch=branch, job_id=job_id
        )
        submitted = _submit_merged_verification(client, spec)
        _lane_lease_take(repo, target, job_id, now)
        return {
            "ok": True,
            **evidence,
            **{k: v for k, v in submitted.items() if k not in evidence},
            "merged_tree_verification_submitted": True,
            "merged_tree": "unverified",
        }
    if green is not True:
        _lane_lease_release(repo, target, job_id)
        # a semantic conflict: the branch and the target are green alone, red together. Never merges.  The red
        # candidate stays on its ref so the next tick reads the same cached answer instead of re-verifying.
        return {
            **evidence,
            **_submit_refresh(
                client,
                row,
                repo=repo,
                target=target,
                target_tip=expected_old,
                job_id=job_id,
                refreshes_24h=_durable_refreshes(entry),
                merged_checked=True,
            ),
            "merged_tree": "red",
        }
    from hive.cp import effect_journal

    standing = is_standing_approval(_inputs(entry))
    try:
        with effect_journal.git_attempt(port, job_id, repo, target, head, expected_old, candidate, standing, branch) as intent:
            if standing:
                sha = port.auto_merge(repo, target, branch, candidate, expected_old, head)
                port.drop_candidate(repo, ref, candidate)
                evidence["source_deleted"] = True
            else:
                sha = str(land(repo, target, candidate, expected_old, ref=ref) or "").strip()
    except MergeConflict as exc:
        _lane_lease_release(repo, target, job_id)  # the target moved: this verdict is stale, free the lane
        raise live_registry.Refused("cas_conflict") from exc  # the next tick re-verifies
    if sha != candidate:
        _lane_lease_release(repo, target, job_id)
        raise RuntimeError(f"update-ref answered {sha!r}, expected the verified candidate {candidate!r}")
    _lane_lease_release(repo, target, job_id)
    answer = {
        "ok": True,
        **evidence,
        "head": head,
        "expected_old": expected_old,
        "sha": sha,
        "merge_commit": True,
        "clean": True,
        "target_sha_after": sha,
        "tree_verified": True,
        "merged_tree": "green",
    }
    effect_journal.finish_git(intent, answer)
    return answer


async def merge(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Fast-forward the lane target to the row's delivered head, or refuse."""
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _inputs(entry)
    repo = str(inputs.get("repo") or "").strip()
    if not repo:
        raise live_registry.Refused("no_repo")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason({"repo": repo}) or bus_client.exclusion_reason(row or {}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    policy = str(inputs.get("merge_policy") or "")
    if policy == POLICY_NEVER:
        raise live_registry.Refused("lane_policy_never")
    # the lane's own switch
    if inputs.get("apply") is not True:
        raise live_registry.Refused("lane_not_applied")
    approved_by = str(inputs.get("approved_by") or "").strip()
    if not approved_by:
        raise live_registry.Refused("no_approval")
    standing = is_standing_approval(inputs)
    if standing and policy != POLICY_AUTO:
        raise live_registry.Refused("no_approval")  # a standing approval exists only on an auto lane
    if inputs.get("review_approved") is not True:
        raise live_registry.Refused("no_non_author_approval")
    if standing:
        cap, used = inputs.get("lane_merge_cap"), inputs.get("lane_merges_1h")
        if not _count(cap) or not _count(used) or used >= cap:
            raise live_registry.Refused("lane_merge_cap")
    target = str(_outcome(entry).get("target") or inputs.get("base_branch") or "")
    if not standing:
        target = target.strip()
    head = str((row or {}).get("head_sha") or "").strip()
    if standing:
        reason = auto_merge_refusal(row, target)
        if reason:
            raise live_registry.Refused(reason)
        if repo != row.get("repo"):
            raise live_registry.Refused("auto_merge_repo_mismatch")
        target = normalize_branch_ref(target)
        head = head.lower()
    if not target or not head:
        raise live_registry.Refused("not_mergeable")
    _guard_merge_target(target)
    from hive.cp import effect_journal

    receipt = entry.get("_verified_candidate")
    if receipt:
        # Check immutable coordinates before any replay or tiered reconciliation. Those
        # paths also run independently on normal ticks; an early wake cannot start them.
        try:
            port = get_port()
            if (
                not standing
                or not merge_commit_allowed(policy)
                or port.current(repo, target) != receipt.get("target_sha")
                or head != receipt.get("head_sha")
                or port.current(repo, normalize_branch_ref(row.get("head_branch"))) != head
            ):
                raise live_registry.Refused("cooldown")
        except (MergeConflict, PortUnavailable) as exc:
            raise live_registry.Refused("cooldown") from exc
    recovered = effect_journal.recover_git(get_port(), job_id, repo, target, head)
    if recovered is not None:
        return recovered
    if tiered_enabled():
        from hive.cp import merge_queue

        if not standing and tiered_review_ok(row):
            return await merge_queue.merge(client, entry, row)
        # Tiered evidence selects an optimization; ordinary approval still uses
        # the single-job verification path, with the same lane holds.
        await merge_queue.check_lane(client, get_port(), repo, target)
    port = get_port()
    try:
        expected_old = str(port.current(repo, target) or "").strip()
    except MergeConflict as exc:
        raise live_registry.Refused("target_unreadable") from exc
    if not expected_old:
        raise live_registry.Refused("target_unreadable")
    if standing and (row.get("verification_target_branch") or row.get("verified_base")) and row.get("verified_base") != expected_old:
        raise live_registry.Refused("not_verified_at_target")
    if receipt:
        branch = normalize_branch_ref(row.get("head_branch"))
        if (
            expected_old != receipt["target_sha"]
            or _ancestor_state(port, repo, expected_old, head) is not False
            or _heads_already_merged(port, repo, branch, head, expected_old) is not False
            or _merges_cleanly(port, repo, expected_old, head) is not True
        ):
            raise live_registry.Refused("cooldown")
        return await _merged_tree(
            port,
            client,
            entry,
            row,
            repo=repo,
            target=target,
            branch=branch,
            head=head,
            expected_old=expected_old,
            job_id=job_id,
            verified_candidate=receipt["candidate_sha"],
        )
    if standing and expected_old == head:
        return _settle_already_merged(
            client,
            row,
            repo=repo,
            target=target,
            branch=str(row["head_branch"]),
            head=head,
            target_tip=expected_old,
            job_id=job_id,
        )
    ancestry = _ancestor_state(port, repo, expected_old, head)
    if ancestry is None:
        raise live_registry.Refused("ancestry_unknown")
    if not ancestry:
        # The target moved past the delivered branch.  A refusal would stay stuck forever (nothing else rebases
        # it), so queue ONE refresh of the same branch per target tip (2026-11-06, autonomous forge): a worker
        # merges the target in, resolves, re-tests and pushes the same head; the branch then re-enters
        # verification and review at its new head and merges by fast-forward.
        # 2026-11-07 (refresh amplification): a branch that merges CLEANLY gets no refresh job; it merges with a
        # merge commit behind HIVE_CP_MERGE_COMMIT, or waits.  Only a conflict (or an unknown answer) refreshes.
        #
        # Gates: the suite/secret gates below (``_verified_and_clean``) guard every path that WRITES to the target
        # -- the fast-forward and the merge commit (see ``_merge_commit``).  A refresh does not write: it queues
        # an authoring job, and the refreshed branch must re-enter verification, review and these same gates at
        # its new head before anything merges.  So neither ``_submit_refresh`` nor this branch runs them, by
        # design -- not by omission.  Do not "restore" them here: a red/unknown suite on an already-delivered
        # head is exactly the branch a refresh is meant to re-author.
        branch = (
            normalize_branch_ref(row.get("head_branch"))
            if standing
            else str((row or {}).get("head_branch") or "").strip()
        )
        merged_checked = False
        if branch:
            # Checked here so a merged row is settled before we decide clean-vs-conflict; ``merged_checked`` then
            # suppresses the identical check inside ``_submit_refresh`` (the standalone caller still needs it).
            already_merged = _heads_already_merged(port, repo, branch, head, expected_old)
            if already_merged is None:
                raise live_registry.Refused("ancestry_unknown")
            if already_merged:
                return _settle_already_merged(
                    client,
                    row,
                    repo=repo,
                    target=target,
                    branch=branch,
                    head=head,
                    target_tip=expected_old,
                    job_id=job_id,
                )
            merged_checked = True
            clean = _merges_cleanly(port, repo, expected_old, head)
            if clean is None and callable(getattr(port, "merge_clean", None)):
                # 2026-11-11: "could not answer" is not "conflicts".  Queueing an authoring job on an unknown is
                # what turned a refused merge-tree into 1261 LLM refreshes; wait and ask again next tick.
                raise live_registry.Refused("merge_check_unknown")
            if clean is True:
                if not merge_commit_allowed(policy):
                    # an approval/never lane, or the switch off: wait, no refresh (no unverified merge commit)
                    raise live_registry.Refused("clean_merge_commit_off")
                return await _merged_tree(
                    port,
                    client,
                    entry,
                    row,
                    repo=repo,
                    target=target,
                    branch=branch,
                    head=head,
                    expected_old=expected_old,
                    job_id=job_id,
                )
        # NOT a write path: return here, before ``_verified_and_clean`` at function indent below.  Reaching it
        # would refuse ``suite_red``/``suite_unknown``/``secret_gate_not_clean`` on a conflicting branch and
        # deadlock the refresh this branch exists to queue (review finding 2026-11-07).
        if str((_inputs(entry).get("stale_base") or {}).get("decision") or "") == "stale_base_foreign_history":
            # DOCTOR-RETIREMENT row 22: the decider found foreign history on the branch; a same-branch
            # refresh cannot drop it (no force-push), so the owner is asked instead (merge_train.stale_base_decision)
            raise live_registry.Refused("stale_base_foreign_history")
        return _submit_refresh(
            client,
            row,
            repo=repo,
            target=target,
            target_tip=expected_old,
            job_id=job_id,
            refreshes_24h=_durable_refreshes(entry),
            merged_checked=merged_checked,
        )
    # --- write path only: every branch that reaches here moves the target, so the gates apply. ---
    base_suite = port.suite_green(repo, expected_old)
    if base_suite is None:
        if getattr(client, "merge_queue_connection", None) is not None:
            await queue_base_suite(client, repo, target, expected_old, job_id)
        raise live_registry.Refused("suite_unknown")
    if base_suite is not True:
        raise live_registry.Refused("suite_red")
    _verified_and_clean(port, repo, expected_old, head)
    evidence = {}
    try:
        branch = normalize_branch_ref(row.get("head_branch")) if standing else str(row.get("head_branch") or "")
        with effect_journal.git_attempt(port, job_id, repo, target, head, expected_old, head, standing, branch) as intent:
            if standing:
                sha = port.auto_merge(repo, target, branch, head, expected_old, head)
                evidence = {"branch": branch, "source_deleted": True}
            else:
                sha = port.fast_forward(repo, target, head, expected_old)
    except MergeConflict as exc:
        raise live_registry.Refused("cas_conflict") from exc
    if str(sha or "").strip() != head:
        raise RuntimeError(f"update-ref answered {sha!r}, expected {head!r}")
    answer = {
        "ok": True,
        "job_id": job_id,
        "repo": repo,
        "target": target,
        "head": head,
        "expected_old": expected_old,
        "sha": sha,
        **evidence,
    }
    effect_journal.finish_git(intent, answer)
    return answer


ACT_RETARGET = "retarget_to_configured_branch"


async def retarget(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Retarget a stacked row whose base merged into the lane target: ONE refresh onto the lane target.

    2026-11-07: the class ladder said ``target_mismatch -> retarget_all`` and the train had no handler for it,
    so the row was skipped every cycle.  The refresh job merges the lane target into the same head branch with
    ``base_branch`` = the lane target (the work item's new row carries the lane target from then on), under the
    same caps as a merge-path refresh.  A lane with ``apply = false`` refuses here: its decision row already
    records the intended outcome.
    """
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = _inputs(entry)
    repo = str(inputs.get("repo") or "").strip()
    if not repo:
        raise live_registry.Refused("no_repo")
    if (isinstance(row, Mapping) and row.get("lane_b_excluded")) or bus_client.exclusion_reason({"repo": repo}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason(row or {}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if inputs.get("apply") is not True:
        raise live_registry.Refused("lane_not_applied")
    target = str(_outcome(entry).get("target") or "").strip()
    if not target:
        raise live_registry.Refused("no_target")
    port = get_port()
    try:
        tip = str(port.current(repo, target) or "").strip()
    except (MergeConflict, PortUnavailable) as exc:
        raise live_registry.Refused("target_unreadable") from exc
    if not tip:
        raise live_registry.Refused("target_unreadable")
    return _submit_refresh(
        client, row, repo=repo, target=target, target_tip=tip, job_id=job_id, refreshes_24h=_durable_refreshes(entry)
    )


ACT_REBASE_ONTO = "rebase_own_commits_onto_target"
#: at most this many rebase-own-commits jobs per repo per hour (``HIVE_CP_REBASE_ONTO_PER_REPO_HOUR``): the first
#: results show whether the stacked rows of a repo can stand on the target before the rest are rebased
REBASE_ONTO_PER_REPO_HOUR_ENV = "HIVE_CP_REBASE_ONTO_PER_REPO_HOUR"
REBASE_ONTO_PER_REPO_HOUR = 3
_REBASE_ONTO_SUBMITTED: dict[str, list[float]] = {}


def rebase_onto_repo_cap() -> int:
    raw = os.environ.get(REBASE_ONTO_PER_REPO_HOUR_ENV, "").strip()
    try:
        value = int(raw) if raw else REBASE_ONTO_PER_REPO_HOUR
        return value if value >= 0 else REBASE_ONTO_PER_REPO_HOUR
    except ValueError:
        return REBASE_ONTO_PER_REPO_HOUR


def _rebase_onto_slots_left(repo: str, now: float) -> bool:
    recent = [t for t in _REBASE_ONTO_SUBMITTED.get(repo, []) if now - t < 3600.0]
    _REBASE_ONTO_SUBMITTED[repo] = recent
    return len(recent) < rebase_onto_repo_cap()


#: the marker the rebase-own-commits job carries (it is a refresh-class job: mechanical, unpinned, capped)
REBASE_ONTO_MARKER = "[refresh:rebase-onto]"


def rebased_branch_name(branch: str, target_tip: str) -> str:
    """The NEW head branch a rebase-own-commits job pushes (the stacked branch itself is never rewritten)."""
    return f"{branch}-onto-{str(target_tip)[:8]}"


def rebase_onto_spec(
    *, repo: str, branch: str, head: str, upstream: str, target: str, target_tip: str, job_id: str
) -> dict[str, Any]:
    """The job that moves ONLY a stacked branch's own commits (``upstream..head``) onto the lane target."""
    new_branch = rebased_branch_name(branch, target_tip)
    return {
        "kind": "build:zeroclaw",
        "description": (
            f"{REBASE_ONTO_MARKER} REBASE the own commits of `{branch}` onto `{target}` (now {target_tip[:12]}). "
            f"`{branch}` (head {head[:12]}) was approved, but it is stacked on a line that is not merged into {target}, "
            f"so it cannot merge as it is. Its own commits are exactly {upstream[:12]}..{head[:12]}. In the job "
            f"workspace: `git checkout -b {new_branch} {head}` then `git rebase --onto origin/{target} {upstream}`; resolve "
            "every conflict keeping the branch's intended change and the target's code; run the repository's own test "
            f"suite on origin/{target} and on the result (failures must not grow versus the target); push the NEW branch "
            f"`{new_branch}` to ARGONAS. Never push to or rewrite `{branch}`. No new features, no unrelated files. If the "
            "change cannot stand without the stacked line (it needs code that only exists there), stop and report which "
            "files and why."
        ),
        "repo": repo,
        "head_branch": new_branch,
        "base_branch": target,
        "parent_job_id": job_id,
        "priority": 90,
        "max_cost_tier": "B",
        "preferred_models": [REFRESH_MODEL] if REFRESH_MODEL else None,
        "idempotency_key": f"rebase-onto:{job_id}:{head[:12]}:{target_tip[:12]}",
    }


async def rebase_own_commits(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Submit the rebase-own-commits job for a stacked row past its hold, then close the row as superseded.

    The new job is an ordinary build job (its own delivery gate, review and merge row), so the old approval is
    never reused for the rebased head. The handler re-proves the row is still stacked (the target may have caught
    up since classification: then nothing is submitted) and honours the refresh cap.
    """
    from hive.cp import target_mismatch

    if not target_mismatch.rebase_onto_enabled():
        raise live_registry.Refused("rebase_onto_off")
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs, outcome = _inputs(entry), _outcome(entry)
    repo = str(inputs.get("repo") or "").strip()
    if not repo:
        raise live_registry.Refused("no_repo")
    if (isinstance(row, Mapping) and row.get("lane_b_excluded")) or bus_client.exclusion_reason({"repo": repo}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason(row or {}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if inputs.get("apply") is not True:
        raise live_registry.Refused("lane_not_applied")
    target = str(outcome.get("rebase_onto") or outcome.get("target") or "").strip()
    upstream = str(outcome.get("upstream_sha") or "").strip()
    branch = str((row or {}).get("head_branch") or inputs.get("head_branch") or "").strip()
    head = str((row or {}).get("head_sha") or inputs.get("head_sha") or "").strip()
    if not target or not upstream or not branch or not head:
        raise live_registry.Refused("not_rebaseable")
    if not hasattr(client, "submit_job"):
        raise live_registry.Refused("no_submit")
    port = get_port()
    try:
        tip = str(port.current(repo, target) or "").strip()
    except (MergeConflict, PortUnavailable) as exc:
        raise live_registry.Refused("target_unreadable") from exc
    if not tip:
        raise live_registry.Refused("target_unreadable")
    still = target_mismatch.carries_unmerged(port, repo, upstream, head, tip)
    if still is None:
        raise live_registry.Refused("ancestry_unknown")
    if still is False:
        raise live_registry.Refused("no_longer_stacked")
    now = time.time()
    if _durable_refreshes(entry) >= REFRESH_CAP_PER_DAY or not _refresh_slots_left(repo, branch, now):
        raise live_registry.Refused("refresh_cap")
    if not _rebase_onto_slots_left(repo, now):
        raise live_registry.Refused("rebase_onto_repo_cap")
    spec = rebase_onto_spec(
        repo=repo, branch=branch, head=head, upstream=upstream, target=target, target_tip=tip, job_id=job_id
    )
    spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    spec["eligible_kinds"] = ["zeroclaw"]
    try:
        response = client.submit_job(spec)
    except bus_client.BusCallError as exc:
        text = f"{getattr(exc, 'detail', '') or ''} {exc}".lower()
        if "duplicate" in text or "dedup" in text or "already" in text:
            raise live_registry.Refused("refresh_open") from exc
        raise
    out = dict(response) if isinstance(response, Mapping) else {"result": response}
    child = str(out.get("id") or out.get("job_id") or "").strip()
    if not out.get("coalesced"):
        _REFRESH_SUBMITTED.setdefault((repo, branch), []).append(now)
        _REBASE_ONTO_SUBMITTED.setdefault(repo, []).append(now)
    status = str((row or {}).get("status") or "").strip().lower()
    reclassified = False
    # a coalesced answer names an already-queued job: close the row only when that job is THIS row's rebase
    # (same idempotency key = same job, head and target tip)
    answered_key = str(out.get("idempotency_key") or "").strip()
    is_ours = not out.get("coalesced") or answered_key == spec["idempotency_key"]
    if child and is_ours and status and status != "done" and callable(getattr(client, "reclassify", None)):
        client.reclassify(
            [job_id],
            "done",
            f"superseded: its own commits are rebased onto {target} by job {child}",
            fields={
                "closure_evidence": {
                    "kind": "rebased_onto_target",
                    "superseded_by_job": child,
                    "new_head_branch": spec["head_branch"],
                    "upstream_sha": upstream,
                    "head_sha": head,
                    "target": target,
                    "target_tip": tip,
                    "by": SETTLED_BY,
                }
            },
            expected_status=status,
        )
        reclassified = True
    out.update(
        {
            "ok": True,
            "rebase_submitted": True,
            "job_id": job_id,
            "child_job_id": child or None,
            "repo": repo,
            "branch": branch,
            "new_branch": spec["head_branch"],
            "target": target,
            "reclassified": reclassified,
        }
    )
    return out


live_registry.register(LOOP, ACT_MERGE, merge)
live_registry.register(LOOP, ACT_RETARGET, retarget)
live_registry.register(LOOP, ACT_REBASE_ONTO, rebase_own_commits)
