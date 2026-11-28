"""Live clean rebase onto the lane target (HCP-05, 2026-11-07).

:mod:`hive.cp.target_mismatch` decides ``rebase_onto_target`` for a
merge_ready row whose base is the branch itself (a fix-in-place round) when
merging the lane target into its delivered head is textually clean. Before
this, such a row got one question per head and waited for a person.

The rebase moves no git ref and submits no job. :func:`rebase_onto_target`
(the merge train's live handler) re-proves the clean merge against the
target's CURRENT tip and answers what the row should now be based on;
:func:`apply_rebased` (the runner, after the loops) moves the lifecycle row's
``target_branch`` onto the lane target with a compare-and-set on the old
base. From the next tick the row is an ordinary merge_ready row on its lane
target, and the merge path's own gates (approval, suite, secret gate, CAS on
the target, the lane's merge policy and ``HIVE_CP_MERGE_COMMIT``) decide
whether and how it merges.

Refused without any write: lane B; a lane with ``apply`` false or policy
``never``; no target or head; an unreadable target; a head already in the
target (``already_merged``); a merge that is no longer clean or cannot be
answered. Kill switches: ``HIVE_CP_REBASE_CLEAN`` (the decision rule) and the
merge train's own allow-list, ``HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN`` (the action
runs live only when ``rebase_onto_target`` is listed there).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any

from hive.cp import bus_client, live_registry, target_mismatch

LOGGER = logging.getLogger("hive.cp.live_rebase")

LOOP = "merge_train"
ACT_REBASE = target_mismatch.ACT_REBASE
#: how far back :func:`apply_rebased` reads live rebase rows (a tick that died before applying is caught up)
APPLY_WINDOW_S = 3600.0


def _map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


async def rebase_onto_target(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Re-prove the row may move onto the current tip; answer the new base (the runner writes it).

    Two decisions reach this handler. ``target_mismatch:rebase_clean`` (a self-based round) needs the merge of the
    target into the head to be textually clean once more. ``target_mismatch:snapshot_base`` (2026-11-25) needs no
    such proof: its base is a snapshot of the lane target, so the branch's own commits already sit on the target's
    history, and the move lands nothing unreviewed -- the handler re-reads that the snapshot is (a) the base the row
    and the decision still carry and (b) STILL contained in the current tip (``snapshot_base_changed`` /
    ``snapshot_not_contained`` otherwise). The base check closes the hole where the row's ``target_branch`` moved
    between classification and execution: the CAS would then land an unvalidated base onto the lane target. Both
    move no ref and submit no job: the ordinary merge path (approval at the verdict head, suite, secret gate, CAS on
    the target) decides from the next tick.

    The two rules carry separate kill switches and the handler checks only the one its entry answers to: a
    snapshot-base entry is governed by ``HIVE_CP_SNAPSHOT_BASE`` alone (``HIVE_CP_REBASE_CLEAN`` off never blocks
    it), and a clean-rebase entry is governed by ``HIVE_CP_REBASE_CLEAN``.
    """
    from hive.cp import live_mergetrain

    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs, outcome = _map(entry.get("inputs")), _map(entry.get("outcome"))
    repo = str(inputs.get("repo") or "").strip()
    if not repo:
        raise live_registry.Refused("no_repo")
    if (isinstance(row, Mapping) and row.get("lane_b_excluded")) or bus_client.exclusion_reason({"repo": repo}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason(row or {}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    snapshot = str(outcome.get("snapshot_base") or "").strip()
    own = str(outcome.get("own_commits_base") or "").strip()
    if snapshot:
        if not target_mismatch.snapshot_base_enabled():
            raise live_registry.Refused("snapshot_base_off")
    elif own:
        if not target_mismatch.own_commits_enabled():
            raise live_registry.Refused("own_commits_off")
    elif not target_mismatch.rebase_clean_enabled():
        raise live_registry.Refused("rebase_clean_off")
    if inputs.get("apply") is not True:
        raise live_registry.Refused("lane_not_applied")
    if str(outcome.get("merge_policy") or "") == live_mergetrain.POLICY_NEVER:
        raise live_registry.Refused("lane_policy_never")
    target = str(outcome.get("rebase_onto") or outcome.get("target") or "").strip()
    head = str((row or {}).get("head_sha") or inputs.get("head_sha") or "").strip()
    if not target or not head:
        raise live_registry.Refused("not_rebaseable")
    port = live_mergetrain.get_port()
    try:
        tip = str(port.current(repo, target) or "").strip()
    except (live_mergetrain.MergeConflict, live_mergetrain.PortUnavailable) as exc:
        raise live_registry.Refused("target_unreadable") from exc
    if not tip:
        raise live_registry.Refused("target_unreadable")
    try:
        if port.is_ancestor(repo, head, tip):
            raise live_registry.Refused("already_merged")
    except (live_mergetrain.MergeConflict, live_mergetrain.PortUnavailable) as exc:
        raise live_registry.Refused("target_unreadable") from exc
    snapshot = str(outcome.get("snapshot_base") or "").strip()
    if snapshot:
        row_base = str((row or {}).get("target_branch") or (row or {}).get("base_branch") or "").strip()
        decision_base = str(inputs.get("base_branch") or "").strip()
        if decision_base and decision_base != snapshot:
            raise live_registry.Refused("snapshot_base_changed")
        if row_base != snapshot:  # an empty row base is never proof of the snapshot (review 2026-11-25)
            raise live_registry.Refused("snapshot_base_changed")
        return _snapshot_answer(port, entry, row, repo=repo, target=target, tip=tip, snapshot=snapshot, head=head)
    if own:
        # 2026-11-25: re-prove at execution that the head still carries nothing of its base the target lacks
        row_base = str((row or {}).get("target_branch") or (row or {}).get("base_branch") or "").strip()
        if row_base != own:  # an empty row base is never proof of the base the decision checked
            raise live_registry.Refused("own_commits_base_changed")
        base_sha = str(outcome.get("own_commits_base_sha") or "").strip()
        if not base_sha:
            raise live_registry.Refused("not_rebaseable")
        carried = target_mismatch.carries_unmerged(port, repo, base_sha, head, tip)
        if carried is None:
            raise live_registry.Refused("ancestry_unknown")
        if carried is True:
            raise live_registry.Refused("carries_unmerged_line")
        return {
            "ok": True,
            "job_id": job_id,
            "repo": repo,
            "rebased_onto": target,
            "target_tip": tip,
            "head": head,
            "previous_base": own,
            "own_commits_base_sha": base_sha,
        }
    clean = live_mergetrain._merges_cleanly(port, repo, tip, head)
    if clean is not True:
        raise live_registry.Refused("rebase_not_clean" if clean is False else "rebase_unknown")
    previous = str((row or {}).get("target_branch") or inputs.get("base_branch") or "").strip()
    return {
        "ok": True,
        "job_id": job_id,
        "repo": repo,
        "rebased_onto": target,
        "target_tip": tip,
        "head": head,
        "previous_base": previous,
    }


live_registry.register(LOOP, ACT_REBASE, rebase_onto_target)


def _snapshot_answer(
    port: Any,
    entry: Mapping[str, Any],
    row: Mapping[str, Any],
    *,
    repo: str,
    target: str,
    tip: str,
    snapshot: str,
    head: str,
) -> dict[str, Any]:
    """The snapshot-base answer: the row moves onto the lane target once the snapshot is STILL contained in it.

    No merge-tree read: the snapshot's tip is in the target, so moving the row onto the target adds only the
    branch's own (reviewed-by-the-merge-path) commits. A snapshot that is no longer the row's base, whose ref
    vanished, or whose tip left the target (the line was rewritten or the name now points elsewhere) is refused;
    the next tick classifies the row again.
    """
    from hive.cp import live_mergetrain

    job_id = str(entry.get("job_id") or "").strip()
    try:
        snapshot_tip = str(port.current(repo, snapshot) or "").strip()
    except (live_mergetrain.MergeConflict, live_mergetrain.PortUnavailable) as exc:
        raise live_registry.Refused("snapshot_unreadable") from exc
    if not snapshot_tip:
        raise live_registry.Refused("snapshot_unreadable")
    try:
        contained = bool(port.is_ancestor(repo, snapshot_tip, tip))
    except (live_mergetrain.MergeConflict, live_mergetrain.PortUnavailable) as exc:
        raise live_registry.Refused("snapshot_unreadable") from exc
    if not contained:
        raise live_registry.Refused("snapshot_not_contained")
    previous = str((row or {}).get("target_branch") or _map(entry.get("inputs")).get("base_branch") or "").strip()
    return {
        "ok": True,
        "job_id": job_id,
        "repo": repo,
        "rebased_onto": target,
        "target_tip": tip,
        "head": head,
        "previous_base": previous or snapshot,
        "snapshot_base": snapshot,
        "snapshot_contained": True,
    }


async def apply_rebased(conn, *, now: float, window_s: float = APPLY_WINDOW_S) -> dict[str, Any]:
    """Move every row a live rebase answered onto its lane target (compare-and-set on the old base)."""
    cursor = await conn.execute(
        "SELECT job_id, outcome_json FROM decisions WHERE loop = ? AND action = ? AND mode = 'live' "
        "AND created_at >= ? ORDER BY created_at",
        (LOOP, ACT_REBASE, float(now) - float(window_s)),
    )
    fetched = cursor.fetchall()
    if hasattr(fetched, "__await__"):
        fetched = await fetched
    moved, unchanged = [], 0
    for job_id, outcome_json in fetched:
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        response = _map(_map(outcome).get("response"))
        target = str(response.get("rebased_onto") or "").strip()
        previous = str(response.get("previous_base") or "").strip()
        if _map(outcome).get("executed") is not True or not target:
            continue
        update = await conn.execute(
            "UPDATE lifecycle SET target_branch = ?, updated_at = ? WHERE job_id = ? AND COALESCE(target_branch, '') = ?",
            (target, float(now), str(job_id), previous),
        )
        if getattr(update, "rowcount", 0):
            moved.append(str(job_id))
            LOGGER.info("rebased %s onto %s (was %s)", job_id, target, previous or "-")
        else:
            unchanged += 1
    return {"moved": moved, "unchanged": unchanged}
