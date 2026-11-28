"""The class table and the merge-lane facts the dashboard boards read (operator 2026-11-07).

* :func:`class_rows` -- ``GET /v1/cp/lifecycle`` ``rows``: one row per Triage
  Queue class (``hive.core.triage_view.CATEGORIES`` keys, the same vocabulary
  as the filter chips), with the owner loop, the named human, the next action,
  when the owner acts next (``next_at``, the earliest lifecycle deadline) and
  when the human is paged (``escalate_at``). DSH-02.
* :func:`read_lane_facts` / :func:`enrich_lanes` -- the ``last_pass``,
  ``current`` and ``base_suite`` blocks of ``GET /v1/cp/lanes`` from the
  ``merge_train`` decisions and the ``base_suite_cache``. DSH-05.

Read-only; every reader answers "nothing known" (``{}`` / ``None``) when its
table is absent, never an error.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

from hive.core.triage_view import CATEGORIES
from hive.cp import lifecycle_view
from hive.cp.merge_train import decode_suite_failures

#: lifecycle state -> Triage Queue class. queued/placing/authoring are not on the board (nothing delivered
#: yet); merged and closed have left it. The mapping is published with each row (``states``).
STATE_CLASS = {
    "awaiting_review": "new",
    "stale_approval": "re_review",
    "verifying": "verifying",
    "review_changes_requested": "code_change",
    "empty_delivery_wip": "code_change",
    "merge_ready": "merge_ready",
    "stale_base": "stale_base",
    "blocked_infra": "owner_wait",
    "needs_human": "owner_wait",
    "lane_b_hold": "owner_wait",
}
_CATEGORY = {c["key"]: c for c in CATEGORIES}
#: decisions that are not a merge-train step (the train looked and left the row alone)
_IDLE_ACTIONS = frozenset({"wait", "skipped", "would_run", "withhold", "ask_human"})
LANE_DECISION_SCAN = 2000
#: a target tip read from a lifecycle row older than this is no longer "the tip": the lane shows it unknown
TARGET_TIP_MAX_AGE_S = 3600.0
REASON_TIP_UNKNOWN = "target tip unknown"
REASON_NO_TIP_ROW = "no suite row for the target tip"


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _most_common(values: Iterable[Any]) -> str:
    counted = Counter(str(v) for v in values if v not in (None, ""))
    return counted.most_common(1)[0][0] if counted else ""


def class_rows(
    rows: Iterable[Mapping[str, Any]] | None,
    *,
    now: float,
    ladder: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """One row per board class in display order (classes with no lifecycle row are left out).

    ``count`` is work items (``lifecycle_view.work_item_key``; a review or
    verify attempt is never an item), ``jobs`` the lifecycle rows behind them.

    ``ladder`` (job id -> :func:`hive.cp.escalation.row_view`) adds what the escalation ladder did: the
    class's highest rung (``escalation_rung``), the action of the newest ladder decision (``escalation_action``),
    when it was taken (``escalation_at``), what the next rung is (``escalation_next``), and how many rows sit at
    each rung (``escalation_rungs``). ``escalation_would`` is true while the newest decision is a dry-run record.
    """
    groups: dict[str, list[Mapping[str, Any]]] = {}
    for row in rows or []:
        cls = STATE_CLASS.get(str(row.get("state") or ""))
        if cls is not None:
            groups.setdefault(cls, []).append(row)
    out = []
    for category in CATEGORIES:
        members = groups.get(category["key"])
        if not members:
            continue
        items = set()
        for r in members:
            key = lifecycle_view.work_item_key(r)
            if key is None and str(r.get("kind") or "").startswith(lifecycle_view.ATTEMPT_KIND_PREFIXES):
                continue  # a review/verify/triage attempt: never a work item
            items.add(key or ("job", str(r.get("job_id") or "")))
        entered = [e for e in (_num(r.get("entered_at")) for r in members) if e is not None]
        deadlines = [d for d in (_num(r.get("deadline_at")) for r in members) if d is not None]
        escalations = [d for d in (_num(r.get("escalate_at")) for r in members) if d is not None]
        out.append(
            {
                "class": category["key"],
                "label": category["label"],
                "states": sorted({str(r.get("state")) for r in members}),
                "owner_loop": _most_common(r.get("owner") for r in members),
                "human": _most_common(r.get("human") for r in members),
                "waiting_for": _most_common(r.get("waiting_for") for r in members),
                "next_action": category["desc"],
                "count": len(items),
                "jobs": len(members),
                "oldest_sec": max(now - min(entered), 0.0) if entered else None,
                "age_basis": "entered_at",
                "next_at": min(deadlines) if deadlines else None,
                "escalate_at": min(escalations) if escalations else None,
                "needs_human": sum(1 for r in members if r.get("human")),
                **_escalation_fields(members, ladder),
            }
        )
    return out


def _escalation_fields(
    members: Iterable[Mapping[str, Any]], escalations: Mapping[str, Mapping[str, Any]] | None
) -> dict[str, Any]:
    """The ladder's per-class summary; empty when no ladder view was read (the fields are then absent)."""
    if escalations is None:
        return {}
    views = [v for v in (escalations.get(str(r.get("job_id") or "")) for r in members) if isinstance(v, Mapping)]
    if not views:
        return {
            "escalation_rung": 0,
            "escalation_action": None,
            "escalation_at": None,
            "escalation_next": None,
            "escalation_would": False,
            "escalation_rungs": {},
        }
    top = max(views, key=lambda v: (v.get("escalation_rung") or 0, v.get("escalation_at") or 0.0))
    counts = Counter(str(v.get("escalation_rung") or 0) for v in views)
    return {
        "escalation_rung": top.get("escalation_rung"),
        "escalation_action": top.get("escalation_action"),
        "escalation_at": top.get("escalation_at"),
        "escalation_next": top.get("escalation_next"),
        "escalation_would": bool(top.get("escalation_would")),
        "escalation_rungs": dict(sorted(counts.items())),
    }


async def _fetchall(cursor) -> list[Any]:
    return await lifecycle_view._fetchall(cursor)


def _obj(raw: Any) -> dict[str, Any]:
    try:
        value = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def lane_target_tips(
    rows: Iterable[Mapping[str, Any]] | None, lanes: Mapping[str, Any], *, now: float
) -> dict[str, str]:
    """lane repo -> the lane TARGET branch tip the merge train used, from the lifecycle rows' ``target_sha`` fact.

    The runner writes ``target_sha`` into a row's facts from the merge port's read of the row's target branch
    (``runner._target_tip``, the merge train's own ``port.current``), so this process needs no git access. The
    newest row on the lane's target wins; a tip last read more than :data:`TARGET_TIP_MAX_AGE_S` ago is unknown.
    A lane with no such row is absent from the answer (never a guess).
    """
    best: dict[str, tuple[float, str]] = {}
    for row in rows or ():
        repo = str(row.get("repo") or "")
        lane = lanes.get(repo)
        facts = row.get("facts") if isinstance(row.get("facts"), Mapping) else {}
        tip = str(facts.get("target_sha") or row.get("target_sha") or "").strip()
        updated = _num(row.get("updated_at")) or 0.0
        if lane is None or not tip or now - updated > TARGET_TIP_MAX_AGE_S:
            continue
        if str(row.get("target_branch") or "") != str(getattr(lane, "target", "") or ""):
            continue
        if repo not in best or updated > best[repo][0]:
            best[repo] = (updated, tip)
    return {repo: tip for repo, (_, tip) in best.items()}


async def read_lane_facts(
    conn, *, now: float, target_tips: Mapping[str, str] | None = None
) -> dict[str, dict[str, Any]]:
    """lane or repo -> ``{"last_pass", "current", "base_suite"}`` from the store; ``{}`` when nothing is recorded.

    * ``last_pass``: the newest ``merge_train`` tick that decided on the lane
      (a tick writes every decision with one timestamp): ``{"at",
      "candidates", "actions", "mode", "decision_mode", "executed_live",
      "observed"}``. ``mode`` is the merge_train LOOP's mode; ``executed_live``
      counts the decisions that really acted and ``observed`` the waits and
      refused actions (recorded ``dry_run``); ``decision_mode`` is the mode
      column of the first decision read (the old, misleading ``mode``).
      ``duration_sec`` is not recorded (``None``).
    * ``current``: in that tick, the first decision that was a step (merge,
      refresh, ...) and not a wait: ``{"job", "branch", "step", "since"}``.
    * ``base_suite``: the ``base_suite_cache`` row of the lane's TARGET tip (``target_tips``: repo -> tip sha,
      :func:`lane_target_tips`): ``{"sha", "result" green|red, "failures", "at", "cached": true}``. Never the
      newest row of the repo -- that is a candidate's merged-tree check, so master read "base red" beside a green
      tip row (2026-11-13). No tip known, or no row for it: ``base_suite`` is absent and ``base_suite_reason``
      says which (:data:`REASON_TIP_UNKNOWN`, :data:`REASON_NO_TIP_ROW`).
    """
    facts: dict[str, dict[str, Any]] = {}
    try:
        decided = await _fetchall(
            await conn.execute(
                "SELECT job_id, rule, action, mode, inputs_json, created_at FROM decisions "
                "WHERE loop = 'merge_train' AND created_at >= ? ORDER BY created_at DESC LIMIT ?",
                (now - lifecycle_view.DAY_S, LANE_DECISION_SCAN),
            )
        )
    except Exception:  # noqa: BLE001 - no decisions table: no pass recorded
        decided = []
    try:
        found = await _fetchall(await conn.execute("SELECT mode FROM loop_control WHERE loop = 'merge_train'"))
        loop_mode = str(found[0][0]) if found and found[0][0] else None
    except Exception:  # noqa: BLE001 - no loop_control table: the decision's own mode is all there is
        loop_mode = None
    ticks: dict[str, float] = {}
    for job, rule, action, mode, raw, created in decided:
        inputs = _obj(raw)
        lane = str(inputs.get("lane") or inputs.get("repo") or "")
        at = _num(created)
        if not lane or at is None or rule == "set_mode":
            continue
        tick = ticks.setdefault(lane, at)
        if at != tick:
            continue  # an older tick of a lane already seen
        entry = facts.setdefault(lane, {})
        last = entry.setdefault(
            "last_pass",
            {
                "at": at,
                "candidates": 0,
                "actions": {},
                # the LOOP's mode (what the operator set). A decision's own ``mode`` says whether THAT decision was
                # executed live; every wait and every refused action is recorded ``dry_run`` on a live loop, so
                # reading it as the pass's mode showed live lanes as dry_run (W2 drain, 2026-11-15)
                "mode": loop_mode or mode,
                "decision_mode": mode,
                "executed_live": 0,
                "observed": 0,
                "duration_sec": None,
            },
        )
        last["candidates"] += 1
        last["executed_live" if mode == "live" else "observed"] += 1
        last["actions"][str(action)] = last["actions"].get(str(action), 0) + 1
        if "current" not in entry and str(action) not in _IDLE_ACTIONS:
            entry["current"] = {
                "job": job,
                "branch": inputs.get("head_branch"),
                "step": f"{action}: {rule}",
                "since": at,
                "mode": mode,
            }
    tips = {str(repo): str(tip) for repo, tip in (target_tips or {}).items() if tip}
    try:
        suites = await _fetchall(
            await conn.execute(
                "SELECT repo, tip_sha, failures_json, recorded_at FROM base_suite_cache ORDER BY recorded_at DESC"
            )
        )
    except Exception:  # noqa: BLE001 - no suite cache yet
        suites = []
    for repo, tip, raw, recorded in suites:
        repo = str(repo)
        if tips.get(repo) != str(tip or ""):
            continue  # not the lane's target tip: a candidate's or an older tip's row
        entry = facts.setdefault(repo, {})
        if "base_suite" in entry:
            continue
        failures = decode_suite_failures(raw)
        entry["base_suite"] = {
            "sha": str(tip or "")[:12],
            "result": "unknown" if failures is None else ("green" if not failures else "red"),
            "failures": None if failures is None else len(failures),
            "at": _num(recorded),
            "cached": True,
            "host": None,
        }
    try:
        queued = await _fetchall(
            await conn.execute(
                "SELECT lane, tip_sha, enqueued_at FROM base_suite_enqueue ORDER BY enqueued_at DESC"
            )
        )
    except Exception:  # noqa: BLE001 - older stores have no enqueue ledger yet
        queued = []
    for lane, tip, enqueued_at in queued:
        lane, tip = str(lane), str(tip or "")
        if tips.get(lane) != tip:
            continue
        entry = facts.setdefault(lane, {})
        if "base_suite" not in entry and now - (_num(enqueued_at) or 0.0) <= 24 * 3600:
            entry["base_suite_reason"] = f"queued for {tip[:12]}"
    for repo in tips:
        entry = facts.setdefault(repo, {})
        if "base_suite" not in entry and "base_suite_reason" not in entry:
            entry["base_suite_reason"] = REASON_NO_TIP_ROW
    return facts


def enrich_lanes(body: dict[str, Any], facts: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """Fill each lane's ``last_pass`` / ``current`` / ``base_suite`` from ``facts`` (by lane, then repo)."""
    for lane in body.get("lanes") or []:
        found = facts.get(str(lane.get("lane") or "")) or facts.get(str(lane.get("repo") or "")) or {}
        repo_facts = facts.get(str(lane.get("repo") or "")) or {}
        for key in ("last_pass", "current"):
            if lane.get(key) is None and found.get(key) is not None:
                lane[key] = found[key]
        suite = found.get("base_suite") or repo_facts.get("base_suite")
        if lane.get("base_suite") is None and suite is not None:
            lane["base_suite"] = suite
        if lane.get("base_suite") is None:
            lane["base_suite_reason"] = (
                found.get("base_suite_reason") or repo_facts.get("base_suite_reason") or REASON_TIP_UNKNOWN
            )
    return body
