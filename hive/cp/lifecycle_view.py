"""Read models over the control-plane ``lifecycle`` table (operator 2026-11-06).

Two views the bus serves read-only (``hive.bus.routers.cp_lifecycle``):

* :func:`lifecycle_summary` -- every lifecycle phase as a group: its count,
  the oldest row's age and the newest job ids (``GET /v1/cp/lifecycle``);
* :func:`lanes_view` -- one merge lane per repository in the shape the
  dashboard's ``normLane()`` reads (``GET /v1/cp/lanes``), built from the
  lifecycle rows, the ``merge_lanes`` roster and the ``merge_train`` loop.

Nothing here writes. The readers accept a store without the additive
``inputs_json`` column or the ``lifecycle_repo`` table (both are created by the
runner's first tick, not by the bus), and answer "no store" when the
``lifecycle`` table itself is absent.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Iterable, Mapping
from typing import Any

from hive.cp.lifecycle import LIFECYCLE_STATES
from hive.cp.merge_lanes import SELECT_LANES, Lane
from hive.cp.merge_lanes import _row_to_lane as row_to_lane

SCHEMA_VERSION = 1
#: newest job ids listed per phase
PHASE_JOBS = 20
#: candidates listed per lane (the dashboard shows at most 50)
LANE_CANDIDATES = 50
#: a merge_train heartbeat older than this reads as stale on the lane card
LANE_STALE_AFTER_SEC = 600
DAY_S = 86400.0
#: route cache, shared by both listings (key -> {"at", "body"})
ROUTE_CACHE: dict[str, dict[str, Any]] = {}

#: lifecycle state -> the lane state the dashboard counts (merge_ready is split below)
_LANE_STATE = {
    "verifying": "waiting_review",
    "awaiting_review": "waiting_review",
    "review_changes_requested": "waiting_review",
    "merge_ready": "ready",
}


#: kinds that are attempts on a work item, never the work item itself (operator: count work, not reviews)
ATTEMPT_KIND_PREFIXES = ("review:", "verify:", "triage:")


def _branch_root(head_branch: Any) -> str:
    """``hv/x`` for ``hv/x`` and every ``hv/x-rN`` rework (the runner's ``branch_root``, kept import-free here)."""
    branch = str(head_branch or "").strip()
    while True:
        head, sep, tail = branch.rpartition("-")
        if not sep or len(tail) < 2 or tail[0] != "r" or not tail[1:].isdigit():
            return branch
        branch = head


def work_item_key(row: Mapping[str, Any]) -> tuple[str, str] | None:
    """``(repo, branch root)`` for an authored row; ``None`` for a review/verify/triage attempt or a bare row.

    A row with no kind and no head branch names no work item (the 2026-11-06 mnemos lane counted 45 such
    rows); a kind-less row WITH a branch is still the authored row of that branch.
    """
    kind = str(row.get("kind") or "")
    if kind.startswith(ATTEMPT_KIND_PREFIXES):
        return None
    root = _branch_root(row.get("head_branch"))
    if not root:
        return None if not kind else (str(row.get("repo") or ""), f"job:{row.get('job_id') or ''}")
    return str(row.get("repo") or ""), root


async def _fetchall(cursor) -> list[Any]:
    rows = cursor.fetchall()
    if inspect.isawaitable(rows):
        rows = await rows
    return list(rows or [])


async def _columns(conn, table: str) -> set[str]:
    try:
        return {str(row[1]) for row in await _fetchall(await conn.execute(f"PRAGMA table_info({table})"))}
    except Exception:  # noqa: BLE001 - a back end without PRAGMA: assume the base DDL only
        return set()


def _facts(raw: Any) -> dict[str, Any]:
    try:
        value = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


async def read_lifecycle_rows(conn) -> list[dict[str, Any]] | None:
    """Every lifecycle row with its repo and bus facts; ``None`` when there is no ``lifecycle`` table.

    ``repo`` is the one the bus row named (``lifecycle_repo``), else the lane
    whose target is the row's branch, else ``""`` (the runner's own rule).
    """
    columns = await _columns(conn, "lifecycle")
    base = (
        "job_id",
        "state",
        "owner",
        "waiting_for",
        "entered_at",
        "deadline_at",
        "escalate_at",
        "human",
        "target_branch",
        "updated_at",
    )
    names = list(base) + (["inputs_json"] if "inputs_json" in columns else [])
    try:
        raw_rows = await _fetchall(await conn.execute(f"SELECT {', '.join(names)} FROM lifecycle"))
    except Exception:  # noqa: BLE001 - absent table (any back end's spelling) is "no store"
        return None
    hints: dict[str, str] = {}
    try:
        for job_id, repo in await _fetchall(await conn.execute("SELECT job_id, repo FROM lifecycle_repo")):
            hints[str(job_id)] = str(repo or "")
    except Exception:  # noqa: BLE001 - no hints before the runner's first tick
        hints = {}
    lanes = await read_lanes(conn)
    rows = []
    for raw in raw_rows:
        row = dict(zip(names, tuple(raw), strict=True))
        facts = _facts(row.pop("inputs_json", None))
        job_id = str(row["job_id"])
        target = str(row.get("target_branch") or "")
        row["repo"] = hints.get(job_id) or next(
            (lane.name for lane in lanes.values() if target and lane.is_target(target)), ""
        )
        row["head_branch"] = facts.get("head_branch")
        row["kind"] = facts.get("kind")
        row["facts"] = facts
        rows.append(row)
    return rows


async def read_transitions(conn, *, since: float | None = None) -> list[dict[str, Any]] | None:
    """The state-change log (``lifecycle_transitions``, merge-ready drain), ``None`` when the store predates it.

    ``since`` bounds the read (the endpoint only ever asks for the last day):
    absence and emptiness are a real, reportable state, never an error.
    """
    if not await _columns(conn, "lifecycle_transitions"):
        return None
    sql = "SELECT job_id, from_state, to_state, at FROM lifecycle_transitions"
    args: tuple[Any, ...] = ()
    if since is not None:
        sql += " WHERE at >= ?"
        args = (float(since),)
    names = ("job_id", "from_state", "to_state", "at")
    return [dict(zip(names, tuple(raw), strict=True)) for raw in await _fetchall(await conn.execute(sql, args))]


async def read_lanes(conn) -> dict[str, Lane]:
    """The ``merge_lanes`` roster; ``{}`` when the table is absent."""
    try:
        cursor = await conn.execute(SELECT_LANES)
        fetched = await _fetchall(cursor)
        names = [str(column[0]) for column in cursor.description or ()]
    except Exception:  # noqa: BLE001 - a store without the lane table has no lanes
        return {}
    lanes = {}
    for raw in fetched:
        try:
            lane = row_to_lane(dict(zip(names, tuple(raw), strict=True)))
        except (TypeError, ValueError, KeyError):  # a malformed roster row is skipped, never a 500
            continue
        lanes[lane.name] = lane
    return lanes


async def read_loop(conn, loop: str) -> tuple[str, float | None]:
    """``(mode, heartbeat_at)`` of a loop; ``("off", None)`` without a row (the runner's default)."""
    try:
        rows = await _fetchall(
            await conn.execute("SELECT mode, heartbeat_at FROM loop_control WHERE loop = ?", (loop,))
        )
    except Exception:  # noqa: BLE001 - no loop table: the loop is off
        return "off", None
    if not rows:
        return "off", None
    mode, heartbeat = tuple(rows[0])
    return str(mode or "off"), (None if heartbeat is None else float(heartbeat))


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _age(entered: Any, now: float) -> float | None:
    at = _num(entered)
    return None if at is None else max(now - at, 0.0)


def _phase_order(rows: Iterable[Mapping[str, Any]]) -> list[str]:
    """The ten phases in lifecycle order, then any other stored state (reported, never dropped)."""
    extra = sorted({str(r.get("state") or "") for r in rows} - set(LIFECYCLE_STATES) - {""})
    return [*LIFECYCLE_STATES, *extra]


def merge_ready_drain(
    transitions: Iterable[Mapping[str, Any]] | None, *, now: float, hours: int = 24
) -> dict[str, Any]:
    """The merge-ready drain the digest reports (operator 2026-11-11 05:30Z item 4).

    ``in`` counts transitions TO ``merge_ready`` (a row became ready), ``out``
    transitions FROM it (merged, demoted, closed -- anything that left), per hour
    over the last ``hours`` hours, read from ``lifecycle_transitions`` (written by
    the state-change triggers: an exact event log, not a snapshot comparison).
    Buckets are oldest first, index -1 the current rolling hour (the
    ``throughput.hours`` convention). A store with no log (older schema) reads
    all zeros -- reported, never invented.
    """
    buckets = [0] * hours
    ins, outs = list(buckets), list(buckets)
    window = float(hours) * 3600.0
    for t in transitions or ():
        at = _num(t.get("at"))
        if at is None or not (now - window <= at <= now):
            continue
        slot = hours - 1 - min(hours - 1, int((now - at) // 3600.0))
        if str(t.get("to_state") or "") == "merge_ready":
            ins[slot] += 1
        if str(t.get("from_state") or "") == "merge_ready":
            outs[slot] += 1
    return {
        "hours": hours,
        "in_per_hour": ins,
        "out_per_hour": outs,
        "in_1h": ins[-1],
        "out_1h": outs[-1],
    }


def lifecycle_summary(
    rows: Iterable[Mapping[str, Any]] | None,
    *,
    now: float,
    store_present: bool,
    repo: str | None = None,
    per_phase: int = PHASE_JOBS,
    flows: Mapping[str, Mapping[str, Any]] | None = None,
    escalations: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Counts per phase overall and per repo; each phase with its newest jobs and oldest age.

    ``flows`` (job id -> :func:`hive.cp.flow_state.classify_flow` answer; ``None`` with ``HIVE_FLOW_STATE=off``)
    adds ``flow_state, reason, sla_s, due_at, owner_loop, next_action, since`` to every listed job, a per-phase
    ``flow`` count and a top-level ``flow`` count of WORK ITEMS (repo + branch root) per flow state.
    """
    listed = [r for r in (rows or []) if repo is None or str(r.get("repo") or "") == repo]
    phases = []
    counts: dict[str, int] = {}
    repos: dict[str, dict[str, int]] = {}
    for row in listed:
        name = str(row.get("repo") or "")
        state = str(row.get("state") or "")
        per = repos.setdefault(name, {})
        per[state] = per.get(state, 0) + 1
        per["total"] = per.get("total", 0) + 1
    for phase in _phase_order(listed):
        members = [r for r in listed if str(r.get("state") or "") == phase]
        counts[phase] = len(members)
        # newest first: the latest entry into the phase, the job id (UUIDv7: time order) breaking ties
        members.sort(key=lambda r: (_num(r.get("entered_at")) or 0.0, str(r.get("job_id") or "")), reverse=True)
        ages = [a for a in (_age(r.get("entered_at"), now) for r in members) if a is not None]
        phases.append(
            {
                "phase": phase,
                "count": len(members),
                "oldest_age_s": max(ages) if ages else None,
                "jobs": [
                    {
                        "job_id": str(r.get("job_id") or ""),
                        "repo": str(r.get("repo") or ""),
                        "head_branch": r.get("head_branch"),
                        "kind": r.get("kind"),
                        "entered_at": _num(r.get("entered_at")),
                        "age_s": _age(r.get("entered_at"), now),
                        "owner": r.get("owner"),
                        "waiting_for": r.get("waiting_for"),
                        "target_branch": r.get("target_branch"),
                        **_flow_fields(flows, r),
                        **_escalation_job_fields(escalations, r),
                    }
                    for r in members[:per_phase]
                ],
            }
        )
        if flows is not None:
            phases[-1]["flow"] = _flow_tally(flows, members)
    body = {
        "v": SCHEMA_VERSION,
        "generated_at": now,
        "store_present": store_present,
        "total": len(listed),
        "counts": counts,
        "repos": repos,
        "phases": phases,
    }
    if flows is not None:
        from hive.cp.flow_state import item_counts

        body["flow"] = item_counts(
            ({**r, "id": r.get("job_id")}, flows.get(str(r.get("job_id") or ""))) for r in listed
        )
    return body


#: the flow fields a listed lifecycle job carries (hive.cp.flow_state)
LIFECYCLE_FLOW_FIELDS = ("flow_state", "reason", "sla_s", "due_at", "owner_loop", "next_action", "since")


def _flow_fields(flows: Mapping[str, Mapping[str, Any]] | None, row: Mapping[str, Any]) -> dict[str, Any]:
    if flows is None:
        return {}
    flow = flows.get(str(row.get("job_id") or "")) or {}
    return {key: flow.get(key) for key in LIFECYCLE_FLOW_FIELDS}


#: what the escalation ladder says about a listed job (hive.cp.escalation.row_view)
ESCALATION_JOB_FIELDS = ("escalation_rung", "escalation_action", "escalation_at", "escalation_next", "escalation_would")


def _escalation_job_fields(
    escalations: Mapping[str, Mapping[str, Any]] | None, row: Mapping[str, Any]
) -> dict[str, Any]:
    if escalations is None:
        return {}
    view = escalations.get(str(row.get("job_id") or "")) or {}
    return {key: view.get(key) for key in ESCALATION_JOB_FIELDS}


def _flow_tally(flows: Mapping[str, Mapping[str, Any]], members: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    """Rows of one phase per flow state (rows, not items: a phase lists rows)."""
    out: dict[str, int] = {}
    for r in members:
        state = (flows.get(str(r.get("job_id") or "")) or {}).get("flow_state")
        if state:
            out[state] = out.get(state, 0) + 1
    return out


def _lane_mode(loop_mode: str, apply: bool) -> str:
    if loop_mode == "off":
        return "off"
    return "live" if loop_mode == "live" and apply else "dry_run"


def _empty_lane(name: str, lane: Lane | None, loop_mode: str, heartbeat: float | None) -> dict[str, Any]:
    apply = bool(lane.apply) if lane is not None else False
    return {
        "lane": name,
        "repo": (lane.repo or lane.name) if lane is not None else name,
        "target": lane.target if lane is not None else "",
        "apply": apply,
        "merge_policy": lane.merge_policy if lane is not None else None,
        "mode": _lane_mode(loop_mode, apply),
        "heartbeat_at": heartbeat,
        "stale_after_sec": LANE_STALE_AFTER_SEC,
        "last_pass": None,
        "base_suite": None,
        "current": None,
        "counts": {"waiting_review": 0, "blocked_tests": 0, "target_mismatch": 0, "ready": 0, "merged_24h": 0},
        "candidates": [],
        "throughput": {"hours": [0] * 24, "merged_per_hour": 0.0},
        "blocker": None,
        "configured": lane is not None,
        "work_items": 0,
    }


def lane_state(row: Mapping[str, Any], lane: Lane | None) -> str | None:
    """The lane state of one lifecycle row, or ``None`` when the lane does not count it.

    ``merge_ready`` splits three ways: a target the lane does not merge into as-is
    is ``target_mismatch``, a failed verification is ``blocked_tests``, else ``ready``.
    """
    state = str(row.get("state") or "")
    mapped = _LANE_STATE.get(state)
    if mapped != "ready":
        return mapped
    facts = row.get("facts") if isinstance(row.get("facts"), Mapping) else {}
    target = str(row.get("target_branch") or "")
    if lane is not None and target and not lane.is_target(target):
        return "target_mismatch"
    if facts.get("verification_failed") is True:
        return "blocked_tests"
    return "ready"


def lanes_view(
    rows: Iterable[Mapping[str, Any]] | None,
    lanes: Mapping[str, Lane],
    *,
    now: float,
    store_present: bool,
    loop_mode: str = "off",
    heartbeat_at: float | None = None,
) -> dict[str, Any]:
    """One lane object per repository: the roster's lanes plus any repo a counted row names."""
    out: dict[str, dict[str, Any]] = {
        name: _empty_lane(name, lane, loop_mode, heartbeat_at) for name, lane in lanes.items()
    }
    ordered = sorted(
        rows or [], key=lambda r: (_num(r.get("entered_at")) or 0.0, str(r.get("job_id") or "")), reverse=True
    )
    #: one count per work item: the newest authored row of a (repo, branch root) speaks for it
    seen_items: set[tuple[str, str]] = set()
    #: merged work items are counted once too: a review/verify attempt that finished ('done' reads as merged) and
    #: the older rows of a branch are not merges (operator 2026-11-07: 'merged 24 h 828' was an attempt count)
    seen_merged: set[tuple[str, str]] = set()
    for row in ordered:
        repo = str(row.get("repo") or "")
        lane = lanes.get(repo)
        state = str(row.get("state") or "")
        entered = _num(row.get("entered_at"))
        if state == "merged":
            if not repo or entered is None or now - entered > DAY_S or entered > now + 60:
                continue
            merged_item = work_item_key(row)
            if merged_item is None or merged_item in seen_merged:
                continue
            seen_merged.add(merged_item)
            entry = out.get(repo) or out.setdefault(repo, _empty_lane(repo, None, loop_mode, heartbeat_at))
            entry["counts"]["merged_24h"] += 1
            entry["throughput"]["hours"][23 - min(23, int(max(0.0, now - entered) // 3600))] += 1
            continue
        lstate = lane_state(row, lane)
        if lstate is None or not repo:
            continue
        item = work_item_key(row)
        if item is None or item in seen_items:
            continue  # a review/verify attempt, a bare row, or an older row of a counted work item
        seen_items.add(item)
        entry = out.get(repo) or out.setdefault(repo, _empty_lane(repo, None, loop_mode, heartbeat_at))
        entry["counts"][lstate] += 1
        entry["work_items"] += 1
        facts = row.get("facts") if isinstance(row.get("facts"), Mapping) else {}
        target = str(row.get("target_branch") or "")
        if lstate == "target_mismatch":
            wanted = entry["target"] or (", ".join(lane.targets) if lane is not None else "") or "?"
            reason = f"base {target} is not the lane target {wanted}"
        elif lstate == "blocked_tests":
            reason = "verification failed for the delivered head"
        else:
            reason = str(row.get("waiting_for") or state)
        # a mismatched base is exactly what the lane does NOT merge into: never adopt it as the target
        if not entry["target"] and target and lstate != "target_mismatch":
            entry["target"] = target
        if len(entry["candidates"]) < LANE_CANDIDATES:
            entry["candidates"].append(
                {
                    "job": str(row.get("job_id") or ""),
                    "kind": str(row.get("kind") or facts.get("kind") or ""),
                    "branch": str(row.get("head_branch") or ""),
                    "state": lstate,
                    "reason": reason,
                    "owner": str(row.get("owner") or ""),
                    "human": str(row.get("human") or ""),
                    "since": entered,
                    "escalate_at": _num(row.get("escalate_at")),
                }
            )
        if lstate in {"blocked_tests", "target_mismatch"}:
            blocker = entry["blocker"]
            if blocker is None or (entered if entered is not None else float("inf")) < (
                blocker["since"] if blocker["since"] is not None else float("inf")
            ):
                entry["blocker"] = {
                    "class": "target_mismatch" if lstate == "target_mismatch" else "tests",
                    "reason": reason,
                    "owner": str(row.get("owner") or (lane.repo_owner if lane is not None else "operator")),
                    "human": str(row.get("human") or ""),
                    "since": entered,
                    "job": str(row.get("job_id") or ""),
                }
    for entry in out.values():
        entry["throughput"]["merged_per_hour"] = entry["counts"]["merged_24h"] / 24
        blocker = entry["blocker"]
        if blocker is not None:
            # the blocker is the OLDEST stuck row, not a lane stop: say how many rows share its class and
            # whether the lane merged anything in the last hour (operator 2026-11-07)
            blocker["affected"] = entry["counts"][
                "target_mismatch" if blocker["class"] == "target_mismatch" else "blocked_tests"
            ]
            blocker["lane_flowing"] = entry["throughput"]["hours"][23] > 0
    listed = sorted(out.values(), key=lambda e: (e["blocker"] is None, e["repo"]))
    return {
        "v": SCHEMA_VERSION,
        "generated_at": now,
        "store_present": store_present,
        "loop": {"name": "merge_train", "mode": loop_mode, "heartbeat_at": heartbeat_at},
        "lanes": listed,
    }
