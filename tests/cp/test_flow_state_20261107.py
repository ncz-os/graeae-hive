"""Waiting vs stuck: one flow state per row, per work item on the board (operator 2026-11-07).

Live 2026-11-07 ~16:40 ET: the dashboard's STUCK card said 34; 31 of them were ``owner_wait`` rows whose only
annotation was the retired doctor's S1 ("attempted 3 time(s), cap 3: needs a person") or S6 ("review child
pushed ... to the author's branch") note, 11 of them already resolved, while the reviewer / verifier / merge
train loops were deciding them every tick. Every clock here is injected.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.core import triage_view
from hive.cp import disposition, flow_state, lifecycle_view
from hive.cp.flow_state import ACTIVE, NEEDS_YOU, STUCK, WAITING, classify_flow

NOW = 1_794_084_000.0
H = 3600.0


def _d(loop, rule, action, at, *, inputs=None, outcome=None, mode="dry_run", tier="automatic"):
    return {
        "loop": loop,
        "rule": rule,
        "action": action,
        "created_at": at,
        "inputs": inputs or {},
        "outcome": outcome or {"dry_run": True},
        "mode": mode,
        "tier": tier,
    }


# -- the definitions -----------------------------------------------------------------------------------------


def test_owner_table_matches_the_disposition_ownership():
    for state, (owner, _timeout) in disposition.OWNERSHIP.items():
        if state.value in flow_state.TERMINAL_STATES:
            continue
        assert flow_state.OWNER[state.value] == owner.value, state


def test_awaiting_review_inside_its_sla_is_waiting_with_owner_and_due_time():
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 40 * 60, decisions=[])
    assert f["flow_state"] == WAITING and f["owner_loop"] == "reviewer"
    assert f["sla_s"] == 2 * H and f["due_at"] == NOW - 40 * 60 + 2 * H and f["since"] == NOW - 40 * 60
    assert f["next_action"].startswith("reviewer submits")


def test_awaiting_review_past_its_sla_with_no_progress_is_never_stuck():
    decided = [_d("reviewer", "reviewer_unavailable", "wait", NOW - 3 * H)]
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 3 * H, decisions=decided)
    assert f["flow_state"] == WAITING and "awaiting review" in f["reason"]


def test_reviewer_unavailable_board_explanation_names_rejected_routes():
    reason = "no non-author route with headroom: route-a=author_family, route-b=no_free_slot"
    decision = _d("reviewer", "reviewer_unavailable", "wait", NOW, inputs={"reason": reason})
    flow = classify_flow(
        state="awaiting_review", now=NOW, entered_at=NOW - 60, decisions=[decision]
    )
    assert flow["flow_state"] == WAITING
    assert reason in flow["reason"]


def test_an_executed_owner_action_is_progress_and_restarts_the_sla():
    executed = _d("reviewer", "head_match", "submit_review", NOW - 30 * 60, outcome={"executed": True}, mode="live")
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 10 * H, decisions=[executed])
    assert f["flow_state"] == WAITING and f["since"] == NOW - 30 * 60


def test_a_refused_action_is_not_progress():
    refused = _d("reviewer", "head_match", "submit_review", NOW - 30 * 60, outcome={"live_refused": "review_exists"})
    f = classify_flow(state="stale_approval", now=NOW, entered_at=NOW - 10 * H, decisions=[refused])
    assert f["flow_state"] == STUCK and "refused: review_exists" in f["reason"]


@pytest.mark.parametrize(("state", "sla"), [("queued", 30 * 60), ("verifying", 90 * 60), ("merge_ready", H)])
def test_the_sla_per_state(state, sla):
    inside = classify_flow(state=state, now=NOW, entered_at=NOW - sla + 60, decisions=[])
    past = classify_flow(state=state, now=NOW, entered_at=NOW - sla - 60, decisions=[])
    assert inside["flow_state"] == WAITING and past["flow_state"] == STUCK and inside["sla_s"] == sla


def test_awaiting_review_keeps_its_sla_as_information_but_never_uses_it_to_be_stuck():
    inside = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 2 * H + 60, decisions=[])
    past = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 48 * H, decisions=[])
    assert inside["flow_state"] == past["flow_state"] == WAITING
    assert inside["sla_s"] == past["sla_s"] == 2 * H


def test_the_awaiting_review_sla_override_still_never_makes_it_stuck():
    cfg = flow_state.config({"HIVE_FLOW_SLA_AWAITING_REVIEW_S": "60"})
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 120, decisions=[], cfg=cfg)
    assert f["flow_state"] == WAITING and f["sla_s"] == 60


def test_a_running_review_child_with_a_live_lease_is_active():
    child = {
        "id": "c1",
        "kind": "review:build",
        "status": "running",
        "claimed_at": NOW - 300,
        "claim_lease_expires_at": NOW + 600,
    }
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 5 * H, child=child, decisions=[])
    assert f["flow_state"] == ACTIVE and f["owner_loop"] == "reviewer" and f["due_at"] == NOW + 600


def test_a_claim_past_its_lease_on_a_dead_host_is_stuck():
    row = {
        "status": "claimed",
        "claimed_at": NOW - 2 * H,
        "claim_lease_expires_at": NOW - H,
        "claimed_by": "urn:agent:zeroclaw:pool-dell:x",
    }
    f = classify_flow(state="authoring", now=NOW, row=row, dead_hosts=["pool-dell"])
    assert f["flow_state"] == STUCK and "past its lease" in f["reason"] and "dead host" in f["reason"]
    alive = classify_flow(state="authoring", now=NOW, row={**row, "claim_lease_expires_at": NOW + 60})
    assert alive["flow_state"] == ACTIVE


def test_a_queued_review_child_waits_for_the_placer_and_is_never_stuck():
    child = {"id": "c1", "kind": "review:", "status": "queued", "created_at": NOW - 10 * 60}
    assert classify_flow(state="awaiting_review", now=NOW, child=child)["owner_loop"] == "placer"
    late = classify_flow(state="awaiting_review", now=NOW, child={**child, "created_at": NOW - 48 * H})
    assert late["flow_state"] == WAITING and late["owner_loop"] == "placer"


def test_awaiting_review_48h_with_a_live_child_is_not_stuck_or_needs_you():
    child = {
        "id": "c1",
        "kind": "review:build",
        "status": "running",
        "claimed_at": NOW - H,
        "claim_lease_expires_at": NOW + H,
    }
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 48 * H, child=child, decisions=[])
    assert f["flow_state"] == ACTIVE
    counts = flow_state.item_counts([({"id": "j1", "repo": "r", "head_branch": "hv/x"}, f)])
    assert counts["stuck"] == 0 and counts["needs_you"] == 0


def test_needs_you_only_for_an_escalation_with_a_named_human_and_a_deadline():
    escalated = _d(
        "reviewer",
        "decision_logic:judge_escalate",
        "ask_human",
        NOW - 60,
        outcome={
            "escalated": True,
            "human": "jperlow",
            "deadline_at": NOW + 12 * H,
            "question": "split it?",
            "default_action": "abandon",
        },
    )
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 20 * H, decisions=[escalated])
    assert f["flow_state"] == NEEDS_YOU and f["human"] == "jperlow" and f["due_at"] == NOW + 12 * H
    # a role, or no deadline, is not an escalation: the row is judged on its own clock
    role = _d("disposition", "unknown", "ask_human", NOW - 60, outcome={"human": "operator", "question": "?"})
    assert (
        classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 20 * H, decisions=[role])["flow_state"]
        == WAITING
    )


def test_a_later_decision_of_the_same_loop_supersedes_the_escalation():
    escalated = _d(
        "reviewer",
        "decision_logic:x",
        "ask_human",
        NOW - H,
        outcome={"escalated": True, "human": "jperlow", "deadline_at": NOW + H},
    )
    later = _d("reviewer", "head_match", "submit_review", NOW - 60, outcome={"executed": True}, mode="live")
    f = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 5 * H, decisions=[escalated, later])
    assert f["flow_state"] == WAITING


def test_retry_cap_pending_in_the_decision_logic_waits_until_its_deadline_then_is_stuck():
    cap = _d("merge_train", "merge_train:refresh_cap", "decision_pending", NOW - 600)
    f = classify_flow(state="merge_ready", now=NOW, entered_at=NOW - 600, decisions=[cap])
    assert f["flow_state"] == WAITING and f["owner_loop"] == "decision_logic" and f["due_at"] == NOW - 600 + 3600
    late = classify_flow(state="merge_ready", now=NOW + 3600, entered_at=NOW - 600, decisions=[cap])
    assert late["flow_state"] == STUCK and "has not decided it" in late["reason"]


def test_retry_cap_never_handed_to_the_decision_logic_is_stuck():
    cap = _d("verifier", "verification_exhausted", "ask_human", NOW - 60, outcome={"human": "operator"})
    f = classify_flow(state="verifying", now=NOW, entered_at=NOW - 600, decisions=[cap], owner="verifier")
    assert f["flow_state"] == STUCK and "no escalation" in f["reason"]


def test_owner_is_a_person_without_escalation_is_stuck():
    f = classify_flow(state="stale_base", now=NOW, entered_at=NOW - 60, decisions=[])
    assert f["flow_state"] == STUCK


def test_owner_loop_off_is_stuck():
    f = classify_flow(
        state="awaiting_review", now=NOW, entered_at=NOW - 60, decisions=[], loop_modes={"reviewer": "off"}
    )
    assert f["flow_state"] == STUCK and "is off" in f["reason"]


def test_no_lifecycle_row_and_no_decision_is_stuck():
    assert classify_flow(state=None, now=NOW, decisions=[])["flow_state"] == STUCK


def test_merge_ready_waiting_for_an_approval_click_says_so():
    refused = _d(
        "merge_train",
        "base_is_target:merge",
        "merge",
        NOW - 5 * H,
        outcome={"live_refused": "tier:needs_approval"},
        tier="needs_approval",
    )
    f = classify_flow(state="merge_ready", now=NOW, entered_at=NOW - 5 * H, decisions=[refused])
    assert f["flow_state"] == STUCK and "merge approval" in f["reason"]


def test_lane_b_and_terminal_rows():
    assert classify_flow(state="awaiting_review", now=NOW, row={"repo": "riskyeats"})["owner_loop"] == "lane_b"
    assert classify_flow(state="merged", now=NOW)["flow_state"] is None


def test_a_held_row_takes_its_holders_flow():
    held = _d("reviewer", "superseded_on_branch", "wait", NOW - 60, inputs={"holder": "H1"})
    holder = {"flow_state": ACTIVE, "reason": "a worker is running it", "owner_loop": "worker"}
    f = classify_flow(state="stale_approval", now=NOW, entered_at=NOW - 30 * H, decisions=[held], holder_flow=holder)
    assert f["flow_state"] == ACTIVE and f["held_by"] == "H1" and f["reason"].startswith("held by H1")


def test_flow_map_resolves_holders_and_derives_bus_only_rows():
    lifecycle = [
        {
            "job_id": "OLD",
            "state": "stale_approval",
            "owner": "reviewer",
            "entered_at": NOW - 30 * H,
            "repo": "r",
            "head_branch": "hv/x",
            "kind": "build:zeroclaw",
            "facts": {},
        },
        {
            "job_id": "NEW",
            "state": "authoring",
            "owner": "worker",
            "entered_at": NOW - 600,
            "repo": "r",
            "head_branch": "hv/x-r1",
            "kind": "build:zeroclaw",
            "facts": {},
        },
    ]
    jobs = [
        {"id": "NEW", "status": "running", "claimed_at": NOW - 600, "claim_lease_expires_at": NOW + 600},
        {"id": "BARE", "status": "needs-review", "repo": "r", "head_branch": "hv/y", "created_at": NOW - 60},
    ]
    decisions = {"OLD": [_d("reviewer", "branch_in_flight", "wait", NOW - 60, inputs={"holder": "NEW"})]}
    flows = flow_state.flow_map(lifecycle, now=NOW, jobs=jobs, decisions=decisions)
    assert flows["NEW"]["flow_state"] == ACTIVE
    assert flows["OLD"]["flow_state"] == ACTIVE and flows["OLD"]["held_by"] == "NEW"
    assert flows["BARE"]["flow_state"] == WAITING and flows["BARE"]["owner_loop"] == "reviewer"


def test_work_items_count_once_and_take_the_worst_row():
    pairs = [
        ({"repo": "r", "head_branch": "hv/x", "kind": "build:z"}, {"flow_state": WAITING}),
        ({"repo": "r", "head_branch": "hv/x-r1", "kind": "build:z"}, {"flow_state": STUCK}),
        ({"repo": "r", "head_branch": "hv/y", "kind": "build:z"}, {"flow_state": ACTIVE}),
        ({"repo": "r", "head_branch": "hv/y", "kind": "review:build:z"}, {"flow_state": STUCK}),
        ({"repo": "r", "head_branch": "hv/z", "kind": "build:z"}, {"flow_state": None}),
    ]
    assert flow_state.item_counts(pairs) == {"waiting": 0, "active": 1, "stuck": 1, "needs_you": 0, "items": 2}


def test_kill_switch():
    assert flow_state.enabled({}) and not flow_state.enabled({"HIVE_FLOW_STATE": "off"})


# -- the triage board --------------------------------------------------------------------------------------


def _s1_row(job_id="01a1b4fc-bd1f-7000-8000-000000000001", *, resolved=False, scenario="S1"):
    triage = {
        "scenario": scenario,
        "action": "escalate",
        "owner": "operator",
        "next_action": f"{scenario} attempted 3 time(s), cap 3: needs a person",
    }
    if resolved:
        triage.update(resolved=True, resolution="verdict-only")
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/ty-config-20261102",
        "result": {"triage": triage},
    }


def test_old_board_without_flow_is_unchanged():
    (row,) = triage_view.triage_rows([_s1_row()], now=NOW)
    t = row["triage"]
    assert t["category"] == "owner_wait" and t["needs_human"] is True and "flow_state" not in t
    assert triage_view.flow_counts([row]) is None


def test_a_legacy_s1_note_on_a_row_the_reviewer_owns_is_a_review_not_a_persons_wait():
    flow = classify_flow(state="awaiting_review", now=NOW, entered_at=NOW - 600, decisions=[])
    jid = _s1_row()["id"]
    (row,) = triage_view.triage_rows([_s1_row()], now=NOW, flows={jid: flow}, states={jid: "awaiting_review"})
    t = row["triage"]
    assert t["category"] in ("new", "re_review") and t["needs_human"] is False
    assert t["flow_state"] == WAITING and t["flow"]["owner_loop"] == "reviewer" and t["flow"]["due_at"]
    assert "superseded" in t["sub"]
    assert triage_view.flow_counts([row]) == {"waiting": 1, "active": 0, "stuck": 0, "needs_you": 0, "items": 1}


def test_a_resolved_s6_note_goes_back_to_normal_review_even_without_a_lifecycle_row():
    row = _s1_row(resolved=True, scenario="S6")
    (out,) = triage_view.triage_rows([row], now=NOW, flows={row["id"]: {"flow_state": WAITING}})
    assert out["triage"]["category"] in ("new", "re_review") and out["triage"]["state"] == "scenario_S6_resolved"


def test_merge_ready_lifecycle_state_renders_ready_to_merge():
    jid = _s1_row()["id"]
    (row,) = triage_view.triage_rows(
        [_s1_row()], now=NOW, flows={jid: {"flow_state": STUCK}}, states={jid: "merge_ready"}
    )
    assert row["triage"]["category"] == "merge_ready" and row["triage"]["flow_state"] == STUCK


# -- /v1/cp/lifecycle ---------------------------------------------------------------------------------------


def test_lifecycle_summary_carries_flow_fields_and_item_counts():
    rows = [
        {
            "job_id": "A",
            "state": "awaiting_review",
            "owner": "reviewer",
            "entered_at": NOW - 600,
            "repo": "r",
            "head_branch": "hv/a",
            "kind": "build:z",
            "facts": {},
        },
        {
            "job_id": "B",
            "state": "merge_ready",
            "owner": "merge_train",
            "entered_at": NOW - 5 * H,
            "repo": "r",
            "head_branch": "hv/b",
            "kind": "build:z",
            "facts": {},
        },
        {
            "job_id": "C",
            "state": "merged",
            "owner": "deployer",
            "entered_at": NOW - H,
            "repo": "r",
            "head_branch": "hv/c",
            "kind": "build:z",
            "facts": {},
        },
    ]
    flows = flow_state.flow_map(rows[:2], now=NOW, decisions={})
    body = lifecycle_view.lifecycle_summary(rows, now=NOW, store_present=True, flows=flows)
    assert body["flow"] == {"waiting": 1, "active": 0, "stuck": 1, "needs_you": 0, "items": 2}
    jobs = {j["job_id"]: j for p in body["phases"] for j in p["jobs"]}
    assert set(lifecycle_view.LIFECYCLE_FLOW_FIELDS) <= set(jobs["A"])
    assert jobs["A"]["flow_state"] == WAITING and jobs["B"]["flow_state"] == STUCK and jobs["C"]["flow_state"] is None
    old = lifecycle_view.lifecycle_summary(rows, now=NOW, store_present=True)
    old_jobs = [j for p in old["phases"] for j in p["jobs"]]
    assert "flow" not in old and old_jobs and all("flow_state" not in j for j in old_jobs)


def test_store_flows_honours_the_kill_switch():
    flows, states = asyncio.run(flow_state.store_flows([{"id": "x"}], now=NOW, env={"HIVE_FLOW_STATE": "off"}))
    assert flows is None and states == {}


def test_a_failed_closed_row_is_stuck_only_when_its_item_has_no_open_row():
    dead = classify_flow(state="closed", now=NOW, row={"status": "failed"})
    assert dead["flow_state"] == STUCK and dead["closed_failure"] is True
    assert classify_flow(state="closed", now=NOW, row={"status": "cancelled"})["flow_state"] is None
    old = {"repo": "r", "head_branch": "hv/x", "kind": "build:z"}
    alone = flow_state.item_counts([(old, dead)])
    carried = flow_state.item_counts([(old, dead), ({**old, "head_branch": "hv/x-r1"}, {"flow_state": ACTIVE})])
    assert alone["stuck"] == 1 and carried == {"waiting": 0, "active": 1, "stuck": 0, "needs_you": 0, "items": 1}


def test_a_re_recorded_pending_question_ages_from_its_first_record():
    first = _d("merge_train", "merge_train:refresh_cap", "decision_pending", NOW - 3 * H)
    again = _d("merge_train", "merge_train:refresh_cap", "decision_pending", NOW - 60)
    f = classify_flow(state="merge_ready", now=NOW, entered_at=NOW - 4 * H, decisions=[first, again])
    assert f["flow_state"] == STUCK and f["since"] == NOW - 3 * H


def test_board_counts_a_closed_failure_only_when_its_item_has_no_open_row():
    old = {"id": "F1", "kind": "build:z", "status": "failed", "repo": "r", "head_branch": "hv/x", "result": {}}
    new = {
        "id": "N1",
        "kind": "build:z",
        "status": "needs-review",
        "repo": "r",
        "head_branch": "hv/x-r1",
        "result": {},
        "started_at": NOW - 60,
    }
    flows = flow_state.flow_map(
        [{"job_id": "F1", "state": "closed", "repo": "r", "head_branch": "hv/x", "facts": {}}],
        now=NOW,
        jobs=[old, new],
        decisions={},
    )
    rows = triage_view.triage_rows([old, new], now=NOW, flows=flows)
    assert triage_view.flow_counts(rows)["stuck"] == 0
    assert triage_view.flow_counts(rows[:1] if rows[0]["id"] == "F1" else rows[1:])["stuck"] == 1


def test_a_row_missing_from_the_flow_map_keeps_the_old_classification():
    (row,) = triage_view.triage_rows([_s1_row()], now=NOW, flows={"someone-else": {"flow_state": WAITING}})
    t = row["triage"]
    assert t["category"] == "owner_wait" and t["needs_human"] is True and "flow_state" not in t
    assert triage_view.flow_counts([row]) is None
