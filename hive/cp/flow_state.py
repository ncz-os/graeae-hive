"""Waiting vs stuck: ONE flow state per work row, from the control plane's own evidence (operator 2026-11-07).

Operator: *"32 jobs are showing in the dash as 'stuck' but are they really stuck or just awaiting review? we
need a better definition of 'stuck' versus 'waiting' in a queue for action to be taken"* and *"the 'waiting for
action' work needs to still be done"*.

Every in-flight row is exactly one of:

* ``waiting``   -- in a queue with a named owner loop (or worker) and a next action due within the state's SLA
  (``due_at``). Example: ``awaiting_review`` for 40 min, the reviewer loop submits the review next.
* ``active``    -- a worker is running it now (the row itself, or its review / verify child) and the claim
  lease is alive.
* ``stuck``     -- one of: no progress beyond the SLA; no owner loop or no next action (the owner loop is off,
  or the owner is a person with no escalation); a retry cap reached with no escalation; the base or a
  dependency is broken; a claim past its lease.
* ``needs_you`` -- ONLY an escalation the decision logic set: a named human and a deadline (after which the
  default action is taken). A role (``operator``, ``verifier``) or an escalation without a deadline is not one.

Terminal states (``merged``, ``deploying``, ``deployed``, ``closed``) carry no flow state (``None``): the work
item is merged or closed, and a deploy is the deployer's window, not work in the review/merge queue. A held
row (another row of the same work item carries its branch tip, or is still writing it) has the flow state
of its HOLDER, so one work item is never counted twice and a row is never stuck merely for being behind its
own newer delivery.

Each answer carries ``flow_state, reason, sla_s, due_at, owner_loop, next_action, since`` (``human`` and the
deadline as ``due_at`` for ``needs_you``). ``since`` is the last measured progress: the later of the row's entry
into its state, the owner loop's last EXECUTED action for it, and its live child's claim.

The SLA per lifecycle state (seconds) is :data:`SLA_S` -- review 2 h, queued 30 min, verifying 90 min,
merge-ready 1 h, everything else the disposition engine's ownership timeout -- and one state can be overridden
with ``HIVE_FLOW_SLA_<STATE>_S`` (for example ``HIVE_FLOW_SLA_AWAITING_REVIEW_S=5400``). Kill switch
``HIVE_FLOW_STATE=off``: the views add no flow fields and classify exactly as before.

Pure functions over dicts: no I/O. The readers that feed them (:func:`read_job_decisions`) are the only
async code, and they never raise.
"""

from __future__ import annotations

import inspect
import json
import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

SCHEMA_VERSION = 1

WAITING = "waiting"
ACTIVE = "active"
STUCK = "stuck"
NEEDS_YOU = "needs_you"
FLOW_STATES = (WAITING, ACTIVE, STUCK, NEEDS_YOU)

#: the per-state SLA in seconds: how long a row may wait for its owner's next action
SLA_S: dict[str, float] = {
    "queued": 30 * 60.0,
    "placing": 15 * 60.0,
    "authoring": 120 * 60.0,
    "verifying": 90 * 60.0,
    "awaiting_review": 120 * 60.0,
    "stale_approval": 120 * 60.0,
    "blocked_infra": 180 * 60.0,
    "review_changes_requested": 120 * 60.0,
    "empty_delivery_wip": 120 * 60.0,
    "merge_ready": 60 * 60.0,
    "merging": 90 * 60.0,
    "stale_base": 24 * 3600.0,
    "needs_human": 24 * 3600.0,
}
#: states that are not work in a queue: no flow state
TERMINAL_STATES = frozenset({"merged", "deployed", "deploying", "closed"})
#: the owner loop of each state (``hive.cp.disposition.OWNERSHIP``, kept import-free; a test pins them equal)
OWNER: dict[str, str] = {
    "queued": "placer",
    "placing": "placer",
    "authoring": "worker",
    "verifying": "verifier",
    "checking": "verifier",
    "in_review": "reviewer",
    "awaiting_review": "reviewer",
    "stale_approval": "reviewer",
    "blocked_infra": "reviewer",
    "stale_base": "human",
    "empty_delivery_wip": "disposition",
    "lane_b_hold": "lane_b",
    "review_changes_requested": "worker",
    "merge_ready": "merge_train",
    "merging": "merge_train",
    "needs_human": "human",
}
#: what the owner does next, per state
NEXT_ACTION: dict[str, str] = {
    "queued": "placer offers it to a capable host with headroom",
    "placing": "a worker claims the offer",
    "authoring": "the worker delivers",
    "verifying": "verifier runs the suites on base and head",
    "awaiting_review": "reviewer submits a review on a non-author route",
    "stale_approval": "reviewer re-reviews the delivered head",
    "blocked_infra": "reviewer retries once the review environment recovers",
    "review_changes_requested": "a fix round on the same branch",
    "empty_delivery_wip": "disposition verifies the delivery's WIP commits",
    "merge_ready": "merge train merges it into its target",
    "merging": "merge train finishes the merge",
    "stale_base": "a rebase onto the target",
    "needs_human": "a named person decides",
    "lane_b_hold": "the lane-B owner's session",
}
#: owners that are not control-plane loops: a person, the lane-B owner, a worker process
NON_LOOP_OWNERS = frozenset({"human", "lane_b", "worker"})
#: decision actions that are observations, not progress
NON_PROGRESS = frozenset(
    {"", "wait", "withhold", "ask_human", "decided", "decision_pending", "not_implemented", "set_slot_target"}
)
#: rules saying another row of the work item holds the branch (the holder decides the item)
HELD_RULES = frozenset(
    {
        "superseded_on_branch",
        "branch_in_flight",
        "merge_train:superseded_on_branch",
        "merge_train:branch_in_flight",
    }
)
#: rules that mean a retry budget is spent (stuck unless the decision logic escalated it)
CAP_RULES = frozenset(
    {
        "review_attempts_exhausted",
        "verification_exhausted",
        "merge_train:refresh_cap",
        "strong_review_exhausted",
        "retry_cap",
    }
)
#: rules that mean a dependency (build hosts, the base) is broken right now
BROKEN_RULES = frozenset({"no_build_hosts", "stale_base", "merge_train:merge_conflict", "merge_conflict"})
#: the merge train's refusals that mean "a person must record an approval first"
APPROVAL_REFUSALS = frozenset({"no_approval", "tier:needs_approval", "no_non_author_approval"})
LIVE_STATUSES = frozenset({"claimed", "running"})
#: bus statuses of a run that ended without a delivery
FAILED_STATUSES = frozenset({"failed", "failed_completion", "dead-letter"})
QUEUED_STATUSES = frozenset({"queued", "offered"})
LANE_B_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})


@dataclass(frozen=True)
class FlowConfig:
    enabled: bool = True
    sla_s: Mapping[str, float] = field(default_factory=lambda: dict(SLA_S))
    #: the decision logic's own deadline for a pending question (``HIVE_DECISION_PENDING_MAX_S``)
    pending_max_s: float = 3600.0

    def sla(self, state: str) -> float | None:
        return self.sla_s.get(state)


def enabled(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_FLOW_STATE`` is not ``off`` / ``0`` / ``false`` / ``no``."""
    source = os.environ if env is None else env
    return str(source.get("HIVE_FLOW_STATE") or "on").strip().lower() not in {"off", "0", "false", "no"}


def config(env: Mapping[str, str] | None = None) -> FlowConfig:
    source = os.environ if env is None else env
    sla = dict(SLA_S)
    for state in list(sla):
        raw = str(source.get(f"HIVE_FLOW_SLA_{state.upper()}_S") or "").strip()
        try:
            value = float(raw) if raw else None
        except ValueError:
            value = None
        if value is not None and value > 0:
            sla[state] = value
    try:
        pending = float(str(source.get("HIVE_DECISION_PENDING_MAX_S") or "").strip() or 3600.0)
    except ValueError:
        pending = 3600.0
    return FlowConfig(enabled=enabled(source), sla_s=sla, pending_max_s=pending if pending > 0 else 3600.0)


# ---------------------------------------------------------------------------
# Small readers over decision rows (the ``/v1/cp/decisions`` shape).
# ---------------------------------------------------------------------------


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _dict(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value or "{}")
        except (TypeError, ValueError):
            return {}
    return dict(value) if isinstance(value, Mapping) else {}


def _at(decision: Mapping[str, Any]) -> float:
    return _num(decision.get("created_at")) or 0.0


def newest_first(decisions: Iterable[Mapping[str, Any]] | None) -> list[Mapping[str, Any]]:
    return sorted((d for d in decisions or [] if isinstance(d, Mapping)), key=_at, reverse=True)


def latest_by_loop(decisions: Iterable[Mapping[str, Any]] | None) -> dict[str, Mapping[str, Any]]:
    """The newest decision of each loop for one job."""
    out: dict[str, Mapping[str, Any]] = {}
    for d in newest_first(decisions):
        out.setdefault(str(d.get("loop") or ""), d)
    return out


def is_progress(decision: Mapping[str, Any]) -> bool:
    """A decision that moved the row: an action that was executed, not an observation or a refused action."""
    if str(decision.get("action") or "") in NON_PROGRESS:
        return False
    outcome = _dict(decision.get("outcome"))
    if outcome.get("executed") is True:
        return True
    return str(decision.get("mode") or "") == "live" and not outcome.get("live_refused") and not outcome.get("dry_run")


def escalation(decisions: Iterable[Mapping[str, Any]] | None) -> dict[str, Any] | None:
    """The standing decision-logic escalation: the newest decision of some loop names a human AND a deadline."""
    best = None
    for loop, d in latest_by_loop(decisions).items():
        outcome = _dict(d.get("outcome"))
        human = str(outcome.get("human") or outcome.get("to") or "").strip()
        deadline = _num(outcome.get("deadline_at"))
        if (
            outcome.get("escalated")
            and human
            and deadline is not None
            and (best is None or deadline < best["deadline_at"])
        ):
            best = {
                "loop": loop,
                "human": human,
                "deadline_at": deadline,
                "question": str(outcome.get("question") or "")[:300],
                "default_action": str(outcome.get("default_action") or ""),
                "at": _at(d),
            }
    return best


def _streak_start(decided: list[Mapping[str, Any]], own: Mapping[str, Any]) -> float:
    """When the owner loop first recorded its current ``(rule, action)`` without a different decision since.

    A pending question is re-recorded every dedup window; its age is the first record of the run, else a
    question nobody decides would look fresh for ever.
    """
    loop, rule, action = own.get("loop"), own.get("rule"), own.get("action")
    start = _at(own)
    for d in decided:  # newest first
        if d.get("loop") != loop:
            continue
        if d.get("rule") != rule or d.get("action") != action:
            break
        start = _at(d)
    return start


def holder_of(decision: Mapping[str, Any] | None) -> str:
    """The job id a held-row decision names as the work item's holder; ``""`` when it is not a held decision."""
    if not decision or str(decision.get("rule") or "") not in HELD_RULES:
        return ""
    inputs = _dict(decision.get("inputs"))
    holder = str(inputs.get("holder") or _dict(decision.get("outcome")).get("holder") or "")
    if holder:
        return holder
    reason = str(_dict(decision.get("outcome")).get("reason") or inputs.get("reason") or "")
    for word in reason.replace("(", " ").split():
        if len(word) >= 32 and word.count("-") == 4:
            return word
    return "?"


def lane_b(row: Mapping[str, Any] | None) -> bool:
    if not isinstance(row, Mapping):
        return False
    repo = str(row.get("repo") or row.get("project") or "").lower().rsplit("/", 1)[-1].removesuffix(".git")
    branch = str(row.get("head_branch") or "").lower()
    return (
        repo in LANE_B_REPOS
        or any(branch.startswith(f"{name}/") for name in LANE_B_REPOS)
        or bool(row.get("lane_b_excluded"))
        or str(row.get("state") or "") == "lane_b_hold"
    )


def _hours(seconds: float) -> str:
    return f"{seconds / 3600:.1f} h" if seconds >= 3600 else f"{seconds / 60:.0f} min"


def _out(
    flow: str | None,
    reason: str,
    *,
    owner: str = "",
    next_action: str = "",
    since: float | None = None,
    sla_s: float | None = None,
    due_at: float | None = None,
    **extra: Any,
) -> dict[str, Any]:
    out = {
        "flow_state": flow,
        "reason": reason[:300],
        "sla_s": sla_s,
        "due_at": due_at,
        "owner_loop": owner or None,
        "next_action": next_action[:200] or None,
        "since": since,
    }
    out.update(extra)
    return out


def _lease(row: Mapping[str, Any] | None) -> float | None:
    if not isinstance(row, Mapping):
        return None
    return _num(row.get("claim_lease_expires_at")) or _num(row.get("lease_expires_at"))


def _claimed_at(row: Mapping[str, Any] | None) -> float | None:
    if not isinstance(row, Mapping):
        return None
    for key in ("claimed_at", "started_at", "created_at"):
        got = _num(row.get(key))
        if got is not None:
            return got
    return None


def _child_flow(child: Mapping[str, Any], *, now: float, cfg: FlowConfig, dead_hosts: frozenset[str]) -> dict:
    """The flow of a parent whose review / verify child is in flight."""
    kind = str(child.get("kind") or "")
    owner = "verifier" if kind.startswith("verify:") else "reviewer"
    status = str(child.get("status") or "")
    cid = str(child.get("id") or child.get("job_id") or "")[:13]
    started = _claimed_at(child)
    if status in LIVE_STATUSES:
        lease = _lease(child)
        host = str(child.get("claimed_by") or child.get("claimed_host") or "")
        if lease is not None and lease < now:
            dead = any(h and h in host for h in dead_hosts)
            return _out(
                STUCK,
                f"{owner} child {cid} claimed past its lease ({_hours(now - lease)} ago)"
                + (f" on a dead host ({host})" if dead else ""),
                owner=owner,
                next_action="the review timer closes the child and asks a fresh review elsewhere",
                since=started,
                due_at=lease,
            )
        return _out(
            ACTIVE,
            f"{owner} child {cid} is running",
            owner=owner,
            next_action=f"{owner} verdict lands",
            since=started,
            due_at=lease,
        )
    sla = cfg.sla("queued")
    due = None if started is None or sla is None else started + sla
    if kind.startswith("review:"):
        # Operator 2026-11-08: awaiting review is never stuck. A queued review child is waiting for the
        # placer, not a failed review, so its age never makes the parent or itself a stuck row.
        return _out(
            WAITING,
            f"review child {cid} queued for a host",
            owner="placer",
            next_action="placer offers the child to a capable host",
            since=started,
            sla_s=sla,
            due_at=due,
        )
    if due is not None and now > due:
        return _out(
            STUCK,
            f"{owner} child {cid} queued {_hours(now - started)} (SLA {_hours(sla)}): no host takes it",
            owner="placer",
            next_action="placer offers the child to a capable host",
            since=started,
            sla_s=sla,
            due_at=due,
        )
    return _out(
        WAITING,
        f"{owner} child {cid} queued for a host",
        owner="placer",
        next_action="placer offers the child to a capable host",
        since=started,
        sla_s=sla,
        due_at=due,
    )


def classify_flow(
    *,
    state: str | None,
    now: float,
    entered_at: float | None = None,
    owner: str | None = None,
    row: Mapping[str, Any] | None = None,
    decisions: Iterable[Mapping[str, Any]] | None = None,
    child: Mapping[str, Any] | None = None,
    loop_modes: Mapping[str, str] | None = None,
    human: str | None = None,
    escalate_at: float | None = None,
    holder_flow: Mapping[str, Any] | None = None,
    legacy: Mapping[str, Any] | None = None,
    dead_hosts: Iterable[str] = (),
    cfg: FlowConfig | None = None,
) -> dict[str, Any]:
    """The flow state of ONE row (see the module doc).

    ``state`` / ``entered_at`` / ``owner`` / ``human`` / ``escalate_at`` come from the lifecycle row; ``row`` is
    the bus job (status, claim lease, repo); ``decisions`` are this job's recent decision rows (any order);
    ``child`` its live review / verify child; ``loop_modes`` the loops' modes; ``holder_flow`` the flow of the
    row that holds its branch; ``legacy`` the retired doctor's ``result.triage`` annotation.
    """
    cfg = cfg or FlowConfig()
    row = row if isinstance(row, Mapping) else {}
    state = str(state or "")
    decided = newest_first(decisions)
    latest = latest_by_loop(decided)
    dead = frozenset(str(h) for h in dead_hosts if h)

    if lane_b(row) or state == "lane_b_hold":
        return _out(
            WAITING,
            "lane B: the owner's own session, no loop acts on it",
            owner="lane_b",
            next_action=NEXT_ACTION["lane_b_hold"],
            since=entered_at,
        )
    if state in TERMINAL_STATES:
        if state == "closed" and str(row.get("status") or "") in FAILED_STATUSES:
            # a failed row the disposition closed: nothing retries it. It is its work item's state only when the
            # item has no other open row (``item_counts``): a newer delivery of the same branch carries it.
            return _out(
                STUCK,
                f"{row.get('status')} and closed: no loop retries it",
                owner="disposition",
                next_action="resubmit the work item or abandon it",
                since=entered_at,
                closed_failure=True,
            )
        return _out(None, f"terminal: {state}", owner=OWNER.get(state, ""), since=entered_at)

    # NEEDS YOU: only the decision logic's escalation, with a named human and a deadline
    esc = escalation(decided)
    if esc is not None:
        overdue = now > esc["deadline_at"]
        return _out(
            NEEDS_YOU,
            f"escalated to {esc['human']}: {esc['question'] or 'decision needed'}"
            + (" (deadline passed: the default action is due)" if overdue else ""),
            owner=esc["loop"],
            next_action=f"{esc['human']} decides by the deadline, else {esc['default_action'] or 'the default action'}",
            since=esc["at"],
            due_at=esc["deadline_at"],
            human=esc["human"],
        )
    if state == "needs_human" and human and _num(escalate_at) is not None:
        return _out(
            NEEDS_YOU,
            f"escalated to {human}",
            owner="human",
            next_action=f"{human} decides",
            since=entered_at,
            due_at=_num(escalate_at),
            human=human,
        )

    # ACTIVE: the row itself is claimed by a worker with a live lease
    status = str(row.get("status") or "")
    if status in LIVE_STATUSES:
        lease = _lease(row)
        if lease is not None and lease < now:
            host = str(row.get("claimed_by") or "")
            return _out(
                STUCK,
                f"claimed past its lease ({_hours(now - lease)} ago)"
                + (f" on a dead host ({host})" if any(h in host for h in dead) else ""),
                owner="pool_manager",
                next_action="pool manager re-offers it elsewhere",
                since=_claimed_at(row),
                due_at=lease,
            )
        return _out(
            ACTIVE,
            "a worker is running it",
            owner="worker",
            next_action=NEXT_ACTION["authoring"],
            since=_claimed_at(row),
            due_at=lease,
        )

    # held: the newest decision of the owner names another row of the work item as the branch holder
    owner_loop = str(owner or OWNER.get(state, "") or "")
    newest = decided[0] if decided else None
    held_by = holder_of(latest.get(owner_loop) or newest)
    if held_by:
        if isinstance(holder_flow, Mapping) and holder_flow.get("flow_state"):
            return {
                **holder_flow,
                "reason": f"held by {held_by[:13]}: {holder_flow.get('reason') or ''}"[:300],
                "held_by": held_by,
            }
        return _out(
            WAITING,
            f"held by {held_by[:13]}, which carries the work item's branch",
            owner=owner_loop,
            next_action="settles with its holder (merged or closed with it)",
            since=entered_at,
            held_by=held_by,
        )

    # a live review / verify child
    if isinstance(child, Mapping) and str(child.get("status") or "") in LIVE_STATUSES | QUEUED_STATUSES:
        return _child_flow(child, now=now, cfg=cfg, dead_hosts=dead)
    own = latest.get(owner_loop)
    if child is None and own is not None and str(own.get("rule") or "") == "review_in_flight":
        inputs = _dict(own.get("inputs"))
        cstatus = str(inputs.get("review_child_status") or "")
        if cstatus in LIVE_STATUSES | QUEUED_STATUSES:
            return _child_flow(
                {"id": inputs.get("review_child"), "kind": "review:", "status": cstatus, "created_at": _at(own)},
                now=now,
                cfg=cfg,
                dead_hosts=dead,
            )

    if not state:
        if not decided:
            return _out(STUCK, "no lifecycle row and no loop decision: no loop owns it", since=entered_at)
        state = ""
    sla = cfg.sla(state)
    if not owner_loop:
        return _out(STUCK, f"state {state or 'unknown'} has no owner loop", since=entered_at)
    if owner_loop == "human":
        return _out(
            STUCK,
            f"{state}: waits on a person but no escalation names one with a deadline",
            owner="human",
            next_action="the decision logic decides or escalates it",
            since=entered_at,
        )
    mode = str((loop_modes or {}).get(owner_loop) or "") if owner_loop not in NON_LOOP_OWNERS else ""
    if loop_modes is not None and owner_loop not in NON_LOOP_OWNERS and mode in ("", "off"):
        return _out(
            STUCK,
            f"owner loop {owner_loop} is off: nothing acts on {state}",
            owner=owner_loop,
            next_action=NEXT_ACTION.get(state, ""),
            since=entered_at,
        )

    # progress: the state entry, the owner's (any loop's) last executed action, the newest child claim
    since = entered_at
    for d in decided:
        if is_progress(d):
            since = max(since or 0.0, _at(d))
            break
    child_at = _claimed_at(child) if isinstance(child, Mapping) else None
    if child_at is not None:
        since = max(since or 0.0, child_at)
    due = None if since is None or sla is None else since + sla
    detail = ""
    if own is not None:
        rule, action = str(own.get("rule") or ""), str(own.get("action") or "")
        refused = str(_dict(own.get("outcome")).get("live_refused") or "")
        detail = f"{owner_loop}: {rule}/{action}" + (
            f" (refused: {refused})" if refused and refused[:7] != "action_" else ""
        )
        if rule == "reviewer_unavailable":
            explanation = str(_dict(own.get("inputs")).get("reason") or "")
            if explanation:
                detail += f": {explanation}"
        if state == "merge_ready" and (refused in APPROVAL_REFUSALS or str(own.get("tier") or "") == "needs_approval"):
            # every lane's merge policy is "approval" (2026-11-07): the train waits for a recorded approval click
            detail = (
                f"merge train waits for a recorded merge approval ({refused or 'needs_approval'}); nobody was asked"
            )
        if rule in CAP_RULES:
            # A retry cap is the decision logic's question. Recorded as decision_pending it is in that queue
            # with a deadline (HIVE_DECISION_PENDING_MAX_S, after which the logic escalates); past it, or never
            # handed over (a bare ask_human), nothing decides it.
            asked_at = _streak_start(decided, own)
            pending_due = asked_at + cfg.pending_max_s
            if action == "decision_pending" and now <= pending_due:
                return _out(
                    WAITING,
                    f"retry cap reached ({rule}): the decision logic decides it",
                    owner="decision_logic",
                    next_action="decision logic: retry, abandon or escalate to a named person",
                    since=asked_at,
                    sla_s=cfg.pending_max_s,
                    due_at=pending_due,
                )
            return _out(
                STUCK,
                f"retry cap reached ({rule}) "
                + (
                    f"and the decision logic has not decided it in {_hours(now - asked_at)}"
                    if action == "decision_pending"
                    else "and no escalation"
                ),
                owner=owner_loop,
                next_action="the decision logic decides or escalates it",
                since=asked_at,
                sla_s=cfg.pending_max_s,
                due_at=pending_due,
            )
        if rule in BROKEN_RULES and due is not None and now > due:
            return _out(
                STUCK,
                f"dependency broken ({rule}) for {_hours(now - since)}",
                owner=owner_loop,
                next_action=NEXT_ACTION.get(state, ""),
                since=since,
                sla_s=sla,
                due_at=due,
            )
    if state == "awaiting_review":
        # Operator 2026-11-08: "Awaiting review should never count as stuck." The reviewer loop owns the row;
        # its age is information, not a failure. Only a failed review (cap, dead child, broken dependency, loop
        # off) is acted on, and those are handled above.
        waited = "an unknown time" if since is None else _hours(now - since)
        return _out(
            WAITING,
            f"awaiting review for {waited}; the reviewer loop owns it"
            + (f"; last {detail}" if detail else ""),
            owner=owner_loop or "reviewer",
            next_action=NEXT_ACTION["awaiting_review"],
            since=since,
            sla_s=sla,
            due_at=due,
        )
    if state == "stale_base":
        return _out(
            STUCK,
            "base broken: the head no longer merges into its target",
            owner=owner_loop,
            next_action=NEXT_ACTION["stale_base"],
            since=since,
            sla_s=sla,
            due_at=due,
        )
    if (
        owner_loop not in NON_LOOP_OWNERS
        and own is None
        and decisions is not None
        and (since is None or sla is None or now - since > sla)
    ):
        return _out(
            STUCK,
            f"owner loop {owner_loop} has not decided it",
            owner=owner_loop,
            next_action=NEXT_ACTION.get(state, ""),
            since=since,
            sla_s=sla,
            due_at=due,
        )
    legacy = legacy if isinstance(legacy, Mapping) else {}
    if not decided and legacy.get("scenario") and not legacy.get("resolved"):
        return _out(
            STUCK,
            f"only the retired doctor's {legacy.get('scenario')} note: no loop decision",
            owner=owner_loop,
            next_action=NEXT_ACTION.get(state, ""),
            since=since,
            sla_s=sla,
            due_at=due,
        )
    if due is not None and now > due:
        return _out(
            STUCK,
            f"no progress for {_hours(now - since)} in {state} (SLA {_hours(sla)})"
            + (f"; last {detail}" if detail else ""),
            owner=owner_loop,
            next_action=NEXT_ACTION.get(state, ""),
            since=since,
            sla_s=sla,
            due_at=due,
        )
    return _out(
        WAITING,
        f"{state} with {owner_loop}" + (f"; last {detail}" if detail else ""),
        owner=owner_loop,
        next_action=NEXT_ACTION.get(state, ""),
        since=since,
        sla_s=sla,
        due_at=due,
    )


# ---------------------------------------------------------------------------
# Work items.
# ---------------------------------------------------------------------------

#: precedence when one work item has rows in several flow states
_RANK = {NEEDS_YOU: 4, STUCK: 3, ACTIVE: 2, WAITING: 1}
ATTEMPT_KIND_PREFIXES = ("review:", "verify:", "triage:")


def branch_root(head_branch: Any) -> str:
    branch = str(head_branch or "").strip()
    while True:
        head, sep, tail = branch.rpartition("-")
        if not sep or len(tail) < 2 or tail[0] != "r" or not tail[1:].isdigit():
            return branch
        branch = head


def item_key(row: Mapping[str, Any]) -> str | None:
    """``repo\\0branch-root`` of an authored row; ``None`` for a review/verify/triage report row."""
    if str(row.get("kind") or "").startswith(ATTEMPT_KIND_PREFIXES):
        return None
    root = branch_root(row.get("head_branch"))
    if root:
        return f"{row.get('repo') or ''}\0{root}"
    return f"job:{row.get('id') or row.get('job_id') or ''}"


def item_states(pairs: Iterable[tuple[Mapping[str, Any], Mapping[str, Any] | None]]) -> dict[str, str]:
    """``item key -> flow state``: ``pairs`` is ``(row, flow)``; an item takes its worst row's state.

    Reports and rows with no flow state (terminal, kill switch) are not work items here. A closed failure
    (``closed_failure``) speaks for its item only when the item has no other row with a flow state.
    """
    worst: dict[str, str] = {}
    closed: dict[str, str] = {}
    for row, flow in pairs:
        state = (flow or {}).get("flow_state")
        key = item_key(row)
        if key is None or state not in _RANK:
            continue
        if (flow or {}).get("closed_failure"):
            closed[key] = state
            continue
        if key not in worst or _RANK[state] > _RANK[worst[key]]:
            worst[key] = state
    for key, state in closed.items():
        worst.setdefault(key, state)
    return worst


def item_counts(pairs: Iterable[tuple[Mapping[str, Any], Mapping[str, Any] | None]]) -> dict[str, Any]:
    """Work items per flow state (:func:`item_states`), plus ``items`` (their total)."""
    out: dict[str, Any] = {s: 0 for s in FLOW_STATES}
    states = item_states(pairs)
    for state in states.values():
        out[state] += 1
    out["items"] = len(states)
    return out


# ---------------------------------------------------------------------------
# The store reader (the bus routers call it; never raises).
# ---------------------------------------------------------------------------

#: decisions older than this are not read: a row's flow depends on its recent history only
DECISION_WINDOW_S = 48 * 3600.0
_CHUNK = 200


async def _fetchall(cursor) -> list[Any]:
    rows = cursor.fetchall()
    if inspect.isawaitable(rows):
        rows = await rows
    return list(rows or [])


async def read_job_decisions(conn, job_ids: Iterable[str], *, now: float) -> dict[str, list[dict[str, Any]]]:
    """``job_id -> [decision]`` for the jobs named, the last :data:`DECISION_WINDOW_S` only; ``{}`` on any error."""
    ids = sorted({str(j) for j in job_ids if j})
    out: dict[str, list[dict[str, Any]]] = {}
    try:
        for start in range(0, len(ids), _CHUNK):
            chunk = ids[start : start + _CHUNK]
            marks = ", ".join("?" for _ in chunk)
            cursor = await conn.execute(
                "SELECT job_id, loop, rule, action, mode, inputs_json, outcome_json, created_at FROM decisions "
                f"WHERE job_id IN ({marks}) AND created_at >= ?",
                (*chunk, float(now) - DECISION_WINDOW_S),
            )
            for job_id, loop, rule, action, mode, inputs, outcome, created in await _fetchall(cursor):
                out.setdefault(str(job_id), []).append(
                    {
                        "job_id": str(job_id),
                        "loop": loop,
                        "rule": rule,
                        "action": action,
                        "mode": mode,
                        "inputs": _dict(inputs),
                        "outcome": _dict(outcome),
                        "created_at": created,
                    }
                )
    except Exception:  # noqa: BLE001 - no decisions table: every row is classified without them
        return {}
    return out


async def read_loop_modes(conn) -> dict[str, str] | None:
    """``loop -> mode``; ``None`` when the table cannot be read (then no row is called stuck for a loop off)."""
    try:
        rows = await _fetchall(await conn.execute("SELECT loop, mode FROM loop_control"))
    except Exception:  # noqa: BLE001
        return None
    return {str(loop): str(mode or "off") for loop, mode in rows}


def _review_marker(job: Mapping[str, Any]) -> str | None:
    res = _dict(job.get("result"))
    rs = res.get("review_state")
    state = rs.get("state") if isinstance(rs, Mapping) else None
    return state if isinstance(state, str) else None


def derived_state(job: Mapping[str, Any]) -> str | None:
    """The lifecycle state of a bus row with no lifecycle row yet (``derive_lifecycle_state``), else ``None``."""
    from hive.cp.lifecycle import derive_lifecycle_state

    try:
        return derive_lifecycle_state(str(job.get("status") or ""), _review_marker(job))
    except ValueError:
        return None


def flow_map(
    lifecycle_rows: Iterable[Mapping[str, Any]] | None,
    *,
    now: float,
    jobs: Iterable[Mapping[str, Any]] = (),
    decisions: Mapping[str, list[Mapping[str, Any]]] | None = None,
    children: Mapping[str, Mapping[str, Any]] | None = None,
    loop_modes: Mapping[str, str] | None = None,
    dead_hosts: Iterable[str] = (),
    cfg: FlowConfig | None = None,
) -> dict[str, dict[str, Any]]:
    """``job_id -> flow`` for every lifecycle row and every bus row in ``jobs``; held rows take their holder's.

    ``lifecycle_rows`` is the ``read_lifecycle_rows`` shape (``None``: no store, every bus row's state is derived
    from its status); a bus row with no lifecycle row gets the derived state and no entry time (its own start).
    ``decisions`` ``None`` means "not read" (no rule that needs them fires), ``{}`` means "read, none".
    """
    by_id: dict[str, dict[str, Any]] = {}
    for r in lifecycle_rows or []:
        if isinstance(r, Mapping) and r.get("job_id"):
            by_id[str(r["job_id"])] = dict(r)
    bus: dict[str, Mapping[str, Any]] = {}
    for job in jobs or []:
        if not isinstance(job, Mapping):
            continue
        jid = str(job.get("id") or job.get("job_id") or "")
        if not jid:
            continue
        bus[jid] = job
        if jid not in by_id:
            by_id[jid] = {
                "job_id": jid,
                "state": derived_state(job),
                "owner": None,
                "entered_at": _num(job.get("started_at")) or _num(job.get("created_at")),
                "repo": job.get("repo"),
                "head_branch": job.get("head_branch"),
                "kind": job.get("kind"),
                "facts": {},
            }
    memo: dict[str, dict[str, Any]] = {}
    dead = tuple(dead_hosts)

    def one(job_id: str, depth: int) -> dict[str, Any]:
        if job_id in memo:
            return memo[job_id]
        r = by_id.get(job_id) or {}
        job = bus.get(job_id) or {}
        facts = r.get("facts") if isinstance(r.get("facts"), Mapping) else {}
        bus_row = {
            "repo": r.get("repo") or job.get("repo") or job.get("project"),
            "head_branch": r.get("head_branch") or job.get("head_branch"),
            "status": job.get("status") or facts.get("status"),
            "lane_b_excluded": facts.get("lane_b_excluded"),
            "state": r.get("state"),
            **{k: job[k] for k in ("claim_lease_expires_at", "claimed_at", "claimed_by", "started_at") if k in job},
        }
        decided = decisions.get(job_id, []) if decisions is not None else None
        holder_flow = None
        if decided:
            latest = latest_by_loop(decided)
            owner = str(r.get("owner") or OWNER.get(str(r.get("state") or ""), ""))
            held = holder_of(latest.get(owner) or newest_first(decided)[0])
            if held and held not in ("?", job_id) and depth < 3 and held in by_id:
                memo[job_id] = {"flow_state": WAITING, "reason": "cycle guard"}  # a holder cycle reads as waiting
                holder_flow = one(held, depth + 1)
        res = _dict(job.get("result"))
        memo[job_id] = classify_flow(
            state=r.get("state"),
            now=now,
            entered_at=_num(r.get("entered_at")),
            owner=r.get("owner"),
            row=bus_row,
            decisions=decided,
            child=(children or {}).get(job_id),
            loop_modes=loop_modes,
            human=r.get("human"),
            escalate_at=_num(r.get("escalate_at")),
            holder_flow=holder_flow,
            legacy=res.get("triage") if isinstance(res.get("triage"), Mapping) else None,
            dead_hosts=dead,
            cfg=cfg,
        )
        return memo[job_id]

    for job_id in list(by_id):
        one(job_id, 0)
    return memo


async def store_flows(
    jobs: Iterable[Mapping[str, Any]],
    *,
    now: float,
    children: Mapping[str, Mapping[str, Any]] | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[dict[str, dict[str, Any]] | None, dict[str, str]]:
    """``(job_id -> flow, job_id -> lifecycle state)`` for bus rows, read from the control-plane store.

    ``(None, {})`` with the kill switch off. A store that cannot be read is not an error: every row is then
    classified from its own status (derived state, no decisions), so the answer degrades, never 500s.
    """
    cfg = config(env)
    if not cfg.enabled:
        return None, {}
    jobs = [j for j in jobs if isinstance(j, Mapping)]
    lifecycle: list[dict[str, Any]] | None = None
    decisions: dict[str, list[dict[str, Any]]] | None = None
    modes: dict[str, str] | None = None
    try:
        from hive.bus.routers.cp_decisions import _store_unavailable
        from hive.cp import lifecycle_view
        from hive.cp.store import cp_connection

        if not _store_unavailable():
            async with cp_connection() as conn:
                lifecycle = await lifecycle_view.read_lifecycle_rows(conn)
                live = [r for r in lifecycle or [] if str(r.get("state") or "") not in TERMINAL_STATES]
                ids = {str(r.get("job_id") or "") for r in live} | {str(j.get("id") or "") for j in jobs}
                decisions = await read_job_decisions(conn, ids, now=now)
                modes = await read_loop_modes(conn)
                live_ids = {str(r.get("job_id") or "") for r in live}
                visible = {str(j.get("id") or "") for j in jobs}
                # terminal rows only for the jobs on the board (a failed row the disposition closed); never twice
                lifecycle = live + [
                    r
                    for r in lifecycle or []
                    if str(r.get("job_id") or "") in visible and str(r.get("job_id") or "") not in live_ids
                ]
    except Exception:  # noqa: BLE001 - no store on this back end: classify from the bus rows alone
        lifecycle, decisions, modes = None, None, None
    flows = flow_map(lifecycle, now=now, jobs=jobs, decisions=decisions, children=children, loop_modes=modes, cfg=cfg)
    states = {jid: str(r.get("state") or "") for jid, r in ((str(r.get("job_id")), r) for r in lifecycle or [])}
    return flows, states
