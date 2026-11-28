"""Classify a merge_ready row whose base is not the lane target (operator 2026-11-07).

The class ladder (``class_remedy``) says ``target_mismatch -> retarget_all,
ask_one_question``, but the live merge train only had a merge handler: a row
whose base was not the lane target got ``decide_retarget``'s
``unknown_history`` question again every dedup window (the runner never
filled ``base_merged_into_target``), and nothing retargeted or held it.
Live case: amd64-kernel-t2 job 01a1a534-0fa6, a doctor fix-in-place round
whose base IS its own head branch, asked hourly for 12 hours.

:func:`classify` answers, from git on the bare repository (read-only):

* **head in target** -- the delivered head is already contained in the lane
  target: ``wait`` (superseded; the disposition loop closes it);
* **stacked, base merged** -- the base is another branch and it is merged into
  the lane target: ``retarget_to_configured_branch`` (automatic).  The live
  handler (``live_mergetrain.retarget``) submits ONE ``[refresh]`` job that
  merges the lane target into the branch with ``base_branch`` = the lane
  target, under the refresh caps;
* **snapshot base** (2026-11-25) -- the base is a topic SNAPSHOT of the lane
  target, i.e. its name ends ``-start-YYYYMMDD`` or ``-base-YYYYMMDD`` (the
  configured :data:`SNAPSHOT_SUFFIXES`) AND its tip is an ancestor of the lane
  target (``git merge-base --is-ancestor`` on the bare repo, read-only).  Such
  a branch was cut from the lane target on purpose (submitters never base a job
  on the default or deploy line), so the row targets the lane target
  directly -- it is not a stacked branch and no ``[refresh]`` job is needed:
  rule :data:`RULE_SNAPSHOT_BASE`, the SAME compare-and-set retarget the
  clean-rebase rule uses (the runner moves the row's ``target_branch`` onto the
  lane target via ``live_rebase.apply_rebased``), after which the ordinary
  merge path (approval at the verdict head, suite, secret gate, CAS on the
  target) decides.  Live 2026-11-25: 105 of 162 open merge-train rows sat in
  ``target_mismatch`` on exactly these bases.  A snapshot whose tip is NOT in
  the lane target (cut from another line) keeps the stacked path below, and
  ``deploy/*`` bases are never snapshots.  ``HIVE_CP_SNAPSHOT_BASE=off`` turns
  this rule off;
* **stacked, base not merged** -- ``wait`` with rule
  ``stacked_on_unmerged_<base>`` and ``revisit_at`` (every
  :data:`HOLD_REVISIT_S`), for at most :data:`HOLD_MAX_S` since the row
  entered merge_ready;
* **clean rebase** (HCP-05, 2026-11-07) -- the base is the branch itself (a
  fix-in-place round; never a stacked branch, which carries its base's
  commits) AND merging the lane target into the delivered head is textually
  clean: ``rebase_onto_target``
  (automatic, rule :data:`RULE_REBASE_CLEAN`). The live handler
  (``live_rebase.rebase_onto_target``) re-checks the clean merge at the
  current tip and the runner then moves the row's ``target_branch`` onto the
  lane target (compare-and-set), so the ordinary merge path -- approval, suite,
  secret gate, CAS on the target -- takes it from there. No authoring job is
  submitted. ``HIVE_CP_REBASE_CLEAN=off`` turns this rule off;
* **otherwise** (the base is the branch itself, the base ref is gone, git
  cannot answer, or the hold expired) -- ``wait`` with rule
  ``target_mismatch:ask_pending`` until ``escalate_at``, then exactly one
  ``ask_human`` (rule :data:`RULE_ASK`) per delivered head; the runner emits
  nothing more for that head, so the question stays the job's latest
  merge_train decision.

A lane with ``apply = false`` records the same decision with
``outcome.intended``; the handler refuses ``lane_not_applied`` there, so a
dry_run lane says what it would do and does nothing.
"""

from __future__ import annotations

import os
import re
import threading
from collections.abc import Iterable, Mapping
from datetime import UTC
from typing import Any

from hive.cp import supersede

ACT_RETARGET = "retarget_to_configured_branch"
RULE_ASK = "target_mismatch:ask"
RULE_ASK_PENDING = "target_mismatch:ask_pending"
RULE_HEAD_IN_TARGET = "target_mismatch:head_in_target"
RULE_BASE_MERGED = "target_mismatch:base_merged"
RULE_REBASE_CLEAN = "target_mismatch:rebase_clean"
RULE_SNAPSHOT_BASE = "target_mismatch:snapshot_base"
ACT_REBASE = "rebase_onto_target"
#: 2026-11-25: the head carries none of its base's unmerged commits, so ``target..head`` is the reviewed range
#: (the job's own commits): the row moves onto the lane target like a snapshot base (no authoring job).
RULE_OWN_COMMITS = "target_mismatch:own_commits_only"
#: 2026-11-25: a stacked head (it carries commits of an unmerged line) past its hold: ONE mechanical job rebases
#: ONLY the job's own commits (``<base_sha>..<head>``) onto the lane target into a NEW head branch, which is a new
#: job with its own review; the stacked row is closed as superseded by it.
RULE_REBASE_ONTO = "target_mismatch:rebase_own_commits"
ACT_REBASE_ONTO = "rebase_own_commits_onto_target"
#: 2026-11-25: a fix-in-place round (base = its own branch) whose merge of the target conflicts: one [refresh] job.
RULE_SELF_REFRESH = "target_mismatch:self_refresh"
#: 2026-11-25: a git read failed (target, base or merge-base): wait and re-read, never a question
RULE_UNREADABLE = "target_mismatch:unreadable_wait"
#: kill switch for the own-commits rule: 0/off/false/no keeps the stacked path for such rows
OWN_COMMITS_ENV = "HIVE_CP_OWN_COMMITS"
#: kill switch for the rebase-own-commits rule: 0/off/false/no keeps the old question after the hold
REBASE_ONTO_ENV = "HIVE_CP_REBASE_ONTO"
UNREADABLE_REVISIT_S = 600.0
#: lanes whose target is about to move (a release merge is pending): stacked rows are HELD instead of rebased,
#: because a rebase now is a new head and a fresh review that would be redone after the move (2026-11-25).
#: ``HIVE_CP_TARGET_MOVING="cix-installer:2026-12-02T00:00Z,other-lane:2026-11-30"``; each entry expires on its own.
TARGET_MOVING_ENV = "HIVE_CP_TARGET_MOVING"


def target_moving_until(lane_name: str, repo: str, env: Mapping[str, str] | None = None) -> float | None:
    """The epoch until which the lane's target is declared about to move, or ``None``."""
    from datetime import datetime

    raw = str((os.environ if env is None else env).get(TARGET_MOVING_ENV) or "")
    latest: float | None = None
    # every matching entry counts (lane name or repo), the latest time wins: an expired entry listed first never
    # masks an active one
    for part in raw.split(","):
        name, _, until = part.strip().partition(":")
        if not name or name not in (lane_name, repo) or not until:
            continue
        text = until.strip().replace("Z", "+00:00")
        try:
            stamp = datetime.fromisoformat(text)
        except ValueError:
            continue
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=UTC)
        latest = stamp.timestamp() if latest is None else max(latest, stamp.timestamp())
    return latest


#: kill switch for the clean-rebase rule (HCP-05): 0/off/false/no keeps the question path
REBASE_CLEAN_ENV = "HIVE_CP_REBASE_CLEAN"
#: kill switch for the snapshot-base rule (2026-11-25): 0/off/false/no keeps today's stacked path
SNAPSHOT_BASE_ENV = "HIVE_CP_SNAPSHOT_BASE"
STACKED_PREFIX = "stacked_on_unmerged_"

#: a topic snapshot of the lane target: ``<topic>-start-YYYYMMDD`` or ``<topic>-base-YYYYMMDD``
_DEFAULT_SNAPSHOT_SUFFIXES = (r"-start-\d{4}\d{2}\d{2}", r"-base-\d{4}\d{2}\d{2}")
#: the snapshot-name patterns override (comma-separated), see :func:`snapshot_suffixes`
SNAPSHOT_SUFFIXES_ENV = "HIVE_CP_SNAPSHOT_SUFFIXES"
#: a snapshot is a topic branch; the train never moves a deploy/rollout line onto a lane target
_NOT_SNAPSHOT_PREFIXES = ("deploy/", "rollout/", "deployment/")

HOLD_REVISIT_S = 1800.0
HOLD_MAX_ENV = "HIVE_CP_STACKED_HOLD_MAX_S"
HOLD_MAX_S = 86400.0
#: rows classified over git per tick (each is two to four read-only git calls)
CHECKS_PER_TICK = 30
#: ``HIVE_CP_MISMATCH_CHECKS_PER_TICK`` overrides the per-tick git budget (rows classified with fresh git reads)
CHECKS_PER_TICK_ENV = "HIVE_CP_MISMATCH_CHECKS_PER_TICK"
#: where the next tick starts in the candidate list (2026-11-25: with ticks longer than CACHE_TTL_S every row costs
#: budget each tick, so a fixed order classified the same first rows forever and the rest kept their old question)
_ROTATION = {"start": 0}
#: guards the rotation start when two classifications run at once
_ROTATION_LOCK = threading.Lock()


def checks_per_tick(env: Mapping[str, str] | None = None) -> int:
    raw = str((os.environ if env is None else env).get(CHECKS_PER_TICK_ENV) or "").strip()
    try:
        value = int(raw) if raw else CHECKS_PER_TICK
    except ValueError:
        return CHECKS_PER_TICK
    return value if value > 0 else CHECKS_PER_TICK


CACHE_TTL_S = 300.0


def hold_max_s(env: Mapping[str, str] | None = None) -> float:
    raw = str((os.environ if env is None else env).get(HOLD_MAX_ENV) or "").strip()
    try:
        value = float(raw)
    except ValueError:
        return HOLD_MAX_S
    return value if value > 0 else HOLD_MAX_S


def rebase_clean_enabled(env: Mapping[str, str] | None = None) -> bool:
    raw = str((os.environ if env is None else env).get(REBASE_CLEAN_ENV) or "on").strip().lower()
    return raw not in ("0", "off", "false", "no")


def _switch(name: str, env: Mapping[str, str] | None) -> bool:
    raw = str((os.environ if env is None else env).get(name) or "on").strip().lower()
    return raw not in ("0", "off", "false", "no")


def own_commits_enabled(env: Mapping[str, str] | None = None) -> bool:
    return _switch(OWN_COMMITS_ENV, env)


def rebase_onto_enabled(env: Mapping[str, str] | None = None) -> bool:
    return _switch(REBASE_ONTO_ENV, env)


def snapshot_base_enabled(env: Mapping[str, str] | None = None) -> bool:
    raw = str((os.environ if env is None else env).get(SNAPSHOT_BASE_ENV) or "on").strip().lower()
    return raw not in ("0", "off", "false", "no")


def _compiles(pattern: str) -> bool:
    """Whether ``pattern`` is usable as the anchored suffix regex :func:`is_snapshot_branch` builds from it."""
    try:
        re.compile(f"(?:{pattern})$")
    except (re.error, RecursionError, OverflowError):
        return False
    return True


def snapshot_suffixes(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """The configured snapshot-name patterns (regex, matched at the end of the base branch name).

    ``HIVE_CP_SNAPSHOT_SUFFIXES`` takes a comma-separated list, replacing the default ``-start-YYYYMMDD`` /
    ``-base-YYYYMMDD`` pair; an empty or unreadable value keeps the defaults, and a pattern that does not
    compile is dropped from the list (a bad configuration never turns the rule on for the wrong branch).  When
    nothing usable remains -- the value is empty, or every entry fails to compile -- the defaults are kept, so a
    typo can never silently stop ordinary snapshot branches from being recognised.
    """
    raw = str((os.environ if env is None else env).get(SNAPSHOT_SUFFIXES_ENV) or "").strip()
    if raw:
        # a comma inside a ``{m,n}`` quantifier is part of the pattern, not a separator
        chosen = tuple(part.strip() for part in re.split(r",(?![^{}]*\})(?![^\[\]]*\])", raw) if part.strip())
        usable = tuple(pattern for pattern in chosen if _compiles(pattern))
        if usable:
            return usable
    return _DEFAULT_SNAPSHOT_SUFFIXES


def is_snapshot_branch(base: str, suffixes: Iterable[str] | None = None) -> bool:
    """Whether ``base`` is named like a topic snapshot of a lane target (name only, no git read)."""
    name = _text(base)
    if not name or name.startswith(_NOT_SNAPSHOT_PREFIXES):
        return False
    for pattern in suffixes if suffixes is not None else _DEFAULT_SNAPSHOT_SUFFIXES:
        try:
            if re.search(f"(?:{pattern})$", name):
                return True
        except re.error:
            continue
    return False


def _text(value: Any) -> str:
    return str(value or "").strip()


def _tip(port: Any, repo: str, branch: str) -> tuple[str | None, str]:
    """``(sha, problem)``: ``(sha, "")``, ``(None, "missing")`` for an unknown ref, ``(None, "unreadable")``."""
    from hive.cp.live_mergetrain import MergeConflict, PortUnavailable

    try:
        sha = _text(port.current(repo, branch))
    except MergeConflict:
        return None, "missing"
    except (PortUnavailable, OSError, TimeoutError):
        return None, "unreadable"
    except Exception:  # noqa: BLE001 - a port failure is unknown, never a fact
        return None, "unreadable"
    return (sha, "") if sha else (None, "missing")


def _ancestor(port: Any, repo: str, ancestor: str, descendant: str) -> bool | None:
    try:
        return bool(port.is_ancestor(repo, ancestor, descendant))
    except Exception:  # noqa: BLE001
        return None


def carries_unmerged(port: Any, repo: str, base_sha: str, head_sha: str, target_sha: str) -> bool | None:
    """Whether ``head`` carries commits of its base that the target does not have (a stacked head).

    The reviewed range of a job is ``base..head``. Every commit in ``target..head`` is either in that range or in
    the base; the base's commits that the target lacks are exactly the ancestors of ``merge-base(base, head)``
    that the target lacks. So the head carries an unmerged line iff ``merge-base(base, head)`` is NOT an ancestor
    of the target. ``None`` when git cannot answer (a port without ``merge_base``, a failed read): unknown is
    never "own commits only". Uses only ``merge-base`` and ``merge-base --is-ancestor`` (the ARGONAS allowlist).
    """
    reader = getattr(port, "merge_base", None)
    if not callable(reader):
        return None
    try:
        point = _text(reader(repo, base_sha, head_sha))
    except Exception:  # noqa: BLE001 - unknown, never a fact
        return None
    if not point:
        # no common history: the head shares nothing with the base, so it carries none of the base's commits
        return False
    inside = _ancestor(port, repo, point, target_sha)
    return None if inside is None else not inside


def _clean(port: Any, repo: str, target_sha: str, head_sha: str) -> bool | None:
    check = getattr(port, "merge_clean", None)
    if not callable(check):
        return None
    try:
        answer = check(repo, target_sha, head_sha)
    except Exception:  # noqa: BLE001
        return None
    return answer if answer in (True, False) else None


def classify(
    row: Mapping[str, Any],
    lane: Any,
    port: Any,
    *,
    now: float,
    escalate_at: float | None,
) -> dict[str, Any]:
    """One decision entry (rule, action, tier, inputs, outcome) for a target-mismatched merge_ready row."""
    job_id = _text(row.get("job_id") or row.get("id"))
    repo = _text(row.get("repo"))
    branch = _text(row.get("head_branch"))
    base = _text(row.get("target_branch") or row.get("base_branch"))
    target = _text(lane.target)
    head = _text(row.get("head_sha"))
    apply = bool(getattr(lane, "apply", False))
    inputs = {
        "repo": repo,
        "base_branch": base,
        "head_branch": branch,
        "head_sha": head or None,
        "lane": getattr(lane, "name", repo),
        "apply": apply,
    }

    def entry(rule: str, action: str, tier: str = "automatic", **outcome: Any) -> dict[str, Any]:
        outcome.setdefault("target", target)
        if not apply and action not in ("wait", "ask_human"):
            outcome["intended"] = outcome.get("intended") or f"{action} onto {target}"
            outcome["dry_run_lane"] = True
        return {"job_id": job_id, "rule": rule, "action": action, "tier": tier, "inputs": inputs, "outcome": outcome}

    tip, tip_problem = _tip(port, repo, target)
    if tip and not head and branch:
        head = _tip(port, repo, branch)[0] or ""
        inputs["head_sha"] = head or None
    if tip and head and _ancestor(port, repo, head, tip) is True:
        evidence = {
            "kind": supersede.KIND_ALREADY_IN_LANE_TARGET,
            "head_sha": head,
            "target_tip": tip,
            "target_branch": target,
            "lane_target": target,
            "own_target": base,
            "via": "ancestor",
            "proof_source": "target_mismatch",
            "close_reason": f"superseded:{supersede.KIND_ALREADY_IN_LANE_TARGET}",
        }
        return entry(
            RULE_HEAD_IN_TARGET,
            supersede.ACT_CLOSE,
            reason=f"the delivered head {head[:12]} is already contained in {target}: superseded, nothing to merge",
            evidence=evidence,
        )
    why: str
    # HCP-05: only a self-based round may be rebased by a clean merge. A stacked branch (held, expired, or with
    # a vanished base) carries its base's commits, and a rebase would land them unreviewed: it keeps the question.
    rebaseable = False
    if not tip:
        why = f"the lane target {target} could not be read ({tip_problem})"
    elif base and base != branch:
        base_tip, problem = _tip(port, repo, base)
        recorded = _text(row.get("base_sha"))
        if not base_tip and problem == "missing" and recorded:
            # the base branch is gone (a deleted snapshot); the sha recorded at submit is the provenance
            base_tip, problem = recorded, ""
            inputs["base_sha_recorded"] = recorded
        if not base_tip and problem != "missing":
            return entry(
                RULE_UNREADABLE,
                "wait",
                reason=f"its base {base} could not be read ({problem}); re-read later",
                revisit_at=now + UNREADABLE_REVISIT_S,
            )
        if base_tip:
            snapshot = is_snapshot_branch(base, snapshot_suffixes()) and snapshot_base_enabled()
            # a snapshot cut from the lane target IS the lane target: move the row onto it (no authoring job).
            # A snapshot cut from another line is not contained, so it keeps the stacked path below.
            # a base known only by its recorded sha (the branch is gone) cannot take the snapshot move: its executor
            # re-reads the snapshot ref. The own-commits move below re-proves from the sha alone (review 2026-11-25).
            if snapshot and not inputs.get("base_sha_recorded") and _ancestor(port, repo, base_tip, tip) is True:
                return entry(
                    RULE_SNAPSHOT_BASE,
                    ACT_REBASE,
                    reason=(
                        f"its base {base} is a snapshot of {target} (contained): the row targets {target} itself; "
                        f"retarget, no authoring job"
                    ),
                    intended=f"move the row onto {target}; the merge path then merges it",
                    rebase_onto=target,
                    target_tip=tip,
                    previous_base=base,
                    snapshot_base=base,
                    snapshot_tip=base_tip,
                    merge_policy=_text(getattr(lane, "merge_policy", "")) or None,
                )
            merged = _ancestor(port, repo, base_tip, tip)
            if merged is True and inputs.get("base_sha_recorded") and own_commits_enabled():
                # the recorded base is in the target, so the head carries nothing of it the target lacks
                inputs["base_sha"] = base_tip
                inputs["carries_unmerged_line"] = False
                return entry(
                    RULE_OWN_COMMITS,
                    ACT_REBASE,
                    reason=(
                        f"its base {base} is gone; its recorded sha {base_tip[:12]} is in {target}: target..head is "
                        f"its own reviewed range; retarget onto {target}"
                    ),
                    intended=f"move the row onto {target}; the merge path then merges it",
                    rebase_onto=target,
                    target_tip=tip,
                    previous_base=base,
                    own_commits_base=base,
                    own_commits_base_sha=base_tip,
                    merge_policy=_text(getattr(lane, "merge_policy", "")) or None,
                )
            if merged is True:
                return entry(
                    RULE_BASE_MERGED,
                    ACT_RETARGET,
                    reason=f"base {base} is merged into {target}; retarget: one [refresh] merges {target} into {branch}",
                    intended=f"one [refresh] job merging {target} into {branch}, base_branch {target}",
                    refresh=True,
                )
            carries = carries_unmerged(port, repo, base_tip, head, tip) if merged is False and head else None
            if merged is None or carries is None:
                return entry(
                    RULE_UNREADABLE,
                    "wait",
                    reason=f"whether {branch} carries unmerged commits of {base} could not be read; re-read later",
                    revisit_at=now + UNREADABLE_REVISIT_S,
                )
            inputs["base_sha"] = base_tip
            inputs["carries_unmerged_line"] = carries
            if carries is False and own_commits_enabled():
                # 2026-11-25: the base is provenance only. target..head holds the job's own (reviewed) commits and
                # nothing of the base that the target lacks, so the row moves onto the lane target.
                return entry(
                    RULE_OWN_COMMITS,
                    ACT_REBASE,
                    reason=(
                        f"{branch} carries none of the unmerged commits of {base}: target..head is its own reviewed "
                        f"range; retarget onto {target}, no authoring job"
                    ),
                    intended=f"move the row onto {target}; the merge path then merges it",
                    rebase_onto=target,
                    target_tip=tip,
                    previous_base=base,
                    own_commits_base=base,
                    own_commits_base_sha=base_tip,
                    merge_policy=_text(getattr(lane, "merge_policy", "")) or None,
                )
            entered = float(row.get("entered_at") or now)
            if carries and now - entered < hold_max_s():
                return entry(
                    f"{STACKED_PREFIX}{base}",
                    "wait",
                    reason=f"stacked on {base}, which is not merged into {target} yet; held until it merges",
                    revisit_at=now + HOLD_REVISIT_S,
                    hold_until=entered + hold_max_s(),
                    carries_unmerged_line=True,
                )
            moving = target_moving_until(_text(getattr(lane, "name", "")), repo) if carries else None
            if carries and moving is not None and now < moving:
                return entry(
                    f"{STACKED_PREFIX}{base}",
                    "wait",
                    reason=(
                        f"stacked on {base}; {target} is declared about to move ({TARGET_MOVING_ENV}), so no rebase "
                        f"until the move settles"
                    ),
                    revisit_at=min(now + HOLD_REVISIT_S, moving),
                    hold_until=moving,
                    carries_unmerged_line=True,
                    target_moving=True,
                )
            if carries and rebase_onto_enabled():
                # never merge the carried line under this job's review, and never "refresh" it in (a merge of
                # the target keeps the carried commits): rebase ONLY base_sha..head onto the target, new head.
                return entry(
                    RULE_REBASE_ONTO,
                    ACT_REBASE_ONTO,
                    reason=(
                        f"{branch} carries unmerged commits of {base} (still not in {target} after "
                        f"{hold_max_s() / 3600:.0f} h): rebase only its own commits onto {target}"
                    ),
                    intended=(
                        f"one job: git rebase --onto {target} {base_tip[:12]} {head[:12]} into a new head branch "
                        f"(fresh review before merge); this row closes as superseded by it"
                    ),
                    rebase_onto=target,
                    target_tip=tip,
                    upstream_sha=base_tip,
                    previous_base=base,
                    carries_unmerged_line=True,
                )
            why = f"it is stacked on {base}, which is still not merged into {target} after {hold_max_s() / 3600:.0f} h"
        else:
            why = f"its base {base} no longer exists" if problem == "missing" else f"its base {base} is unreadable"
    else:
        rebaseable = True
        why = f"its base is the branch itself ({branch}): a fix-in-place round with no stacked base to follow"
    detail = ""
    clean = _clean(port, repo, tip, head) if tip and head else None
    if clean is True and rebaseable and rebase_clean_enabled():
        return entry(
            RULE_REBASE_CLEAN,
            ACT_REBASE,
            reason=f"{branch} is not on {target} ({why}) but merging {target} into it is clean: rebase onto {target}",
            intended=f"move the row onto {target}; the merge path then merges it",
            rebase_onto=target,
            target_tip=tip,
            previous_base=base or None,
            merge_policy=_text(getattr(lane, "merge_policy", "")) or None,
        )
    if clean is False and rebaseable and tip and head:
        # 2026-11-25: a fix-in-place round has no stacked base, so a refresh (merge the target into the branch)
        # carries nothing unreviewed: one [refresh] job, never a question.
        return entry(
            RULE_SELF_REFRESH,
            ACT_RETARGET,
            reason=f"{branch} is its own base and merging {target} into it conflicts: one [refresh] job",
            intended=f"one [refresh] job merging {target} into {branch}, base_branch {target}",
            refresh=True,
        )
    if not tip or (rebaseable and head and clean is None):
        return entry(
            RULE_UNREADABLE,
            "wait",
            reason=why if not tip else f"whether merging {target} into {branch} is clean could not be read",
            revisit_at=now + UNREADABLE_REVISIT_S,
        )
    if tip and head:
        if clean is False:
            detail = f" Merging {target} into it conflicts."
        elif clean is True:
            detail = f" Merging {target} into it is textually clean."
    if escalate_at is not None and now < float(escalate_at):
        return entry(
            RULE_ASK_PENDING,
            "wait",
            reason=f"{branch} is not on {target}: {why}; one question at escalate_at",
            revisit_at=float(escalate_at),
        )
    question = (
        f"{repo} {branch} ({job_id}, head {head[:12] or '?'}) is approved but not based on the lane target {target}: "
        f"{why}.{detail} Port the change onto {target} as a new job, retarget it by hand, or close it as superseded?"
    )
    return entry(RULE_ASK, "ask_human", "needs_approval", reason=why, human="operator", question=question)


# ---- the per-tick classification with a short cache ------------------------------------------------

_CACHE: dict[tuple[str, str, str, str], tuple[float, dict[str, Any]]] = {}


def clear_cache() -> None:
    _CACHE.clear()


def classify_rows(
    candidates: list[tuple[Mapping[str, Any], Any, float | None]],
    port: Any,
    *,
    now: float,
    budget: int | None = None,
) -> dict[str, dict[str, Any]]:
    """``job_id -> entry`` for ``(row, lane, escalate_at)`` candidates (blocking git: run in a thread).

    The git answers are reused for :data:`CACHE_TTL_S` per (job, head, base, target): ``classify`` runs every
    tick (escalation and hold expiry depend on the clock) against a replay of the recorded answers.  Rows past
    the git budget are left out; the caller keeps its old decision for them this tick.  The walk starts at the
    first row the previous tick's budget did not reach (2026-11-25: ticks outlive the cache, so a fixed order
    classified the same first rows forever), and the whole walk holds a lock so two callers never share a cursor.
    """
    budget = checks_per_tick() if budget is None else budget
    with _ROTATION_LOCK:
        out: dict[str, dict[str, Any]] = {}
        n = len(candidates)
        start = _ROTATION["start"] % n if n else 0
        checks = 0
        first_unreached: int | None = None
        for offset in range(n):
            index = (start + offset) % n
            row, lane, escalate_at = candidates[index]
            job_id = _text(row.get("job_id") or row.get("id"))
            key = (job_id, _text(row.get("head_sha")), _text(row.get("target_branch")), _text(lane.target))
            cached = _CACHE.get(key)
            if cached is not None and now - cached[0] < CACHE_TTL_S:
                port_view = _Replay(cached[1])
            else:
                if checks >= budget:
                    if first_unreached is None:
                        first_unreached = index
                    continue
                checks += 1
                port_view = _Recording(port)
            decided = classify(row, lane, port_view, now=now, escalate_at=escalate_at)
            if isinstance(port_view, _Recording):
                _CACHE[key] = (now, port_view.answers)
            out[job_id] = decided
        # every row reached: keep the cursor; otherwise resume exactly at the first row the budget missed
        if first_unreached is not None:
            _ROTATION["start"] = first_unreached
        return out


class _Recording:
    """A port wrapper that remembers every answer, so a tick inside the TTL replays them without git."""

    def __init__(self, port: Any):
        self.port = port
        self.answers: dict[tuple[str, ...], Any] = {}

    def current(self, repo: str, branch: str) -> str:
        try:
            value = self.port.current(repo, branch)
        except Exception as exc:
            self.answers[("current", branch)] = exc
            raise
        self.answers[("current", branch)] = value
        return value

    def is_ancestor(self, repo: str, ancestor: str, descendant: str) -> bool:
        value = self.port.is_ancestor(repo, ancestor, descendant)
        self.answers[("is_ancestor", ancestor, descendant)] = value
        return value

    def merge_clean(self, repo: str, target_sha: str, head_sha: str) -> bool | None:
        check = getattr(self.port, "merge_clean", None)
        value = check(repo, target_sha, head_sha) if callable(check) else None
        self.answers[("merge_clean", target_sha, head_sha)] = value
        return value

    def merge_base(self, repo: str, left: str, right: str) -> str | None:
        reader = getattr(self.port, "merge_base", None)
        if not callable(reader):
            raise AttributeError("merge_base")
        try:
            value = reader(repo, left, right)
        except Exception as exc:
            self.answers[("merge_base", left, right)] = exc
            raise
        self.answers[("merge_base", left, right)] = value
        return value


class _Replay:
    def __init__(self, answers: Mapping[tuple[str, ...], Any]):
        self.answers = answers

    def _get(self, key: tuple[str, ...]) -> Any:
        if key not in self.answers:
            from hive.cp.live_mergetrain import PortUnavailable

            raise PortUnavailable("not in the replay cache")
        value = self.answers[key]
        if isinstance(value, BaseException):
            raise value
        return value

    def current(self, repo: str, branch: str) -> str:
        return self._get(("current", branch))

    def is_ancestor(self, repo: str, ancestor: str, descendant: str) -> bool:
        return self._get(("is_ancestor", ancestor, descendant))

    def merge_clean(self, repo: str, target_sha: str, head_sha: str) -> bool | None:
        return self._get(("merge_clean", target_sha, head_sha))

    def merge_base(self, repo: str, left: str, right: str) -> str | None:
        return self._get(("merge_base", left, right))
