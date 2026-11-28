"""Review timers and the report disposition (operator 2026-11-07).

"We need a timer on reviews to unstick them as part of the review loop" and
"why aren't reports being read and cleared?". The live rows in
``fixtures/stranded_review_children_20261107.json`` are the seven review
children the doctor's S1 requeue stranded at attempt 3 and the one S17 left
deferred with no revisit; every clock here is injected.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hive.cp import review_timers as rt
from hive.cp.routes import Route

FIXTURE = Path(__file__).parent / "fixtures" / "stranded_review_children_20261107.json"
NOW = 1_794_071_247.0
HEAD = "2c0b4d03fd775eebf5788cb0dea155a514da2fc3"
CFG = rt.Config(head_attempts=3, refused_max_s=7200.0)


def _live_rows():
    return json.loads(FIXTURE.read_text())["rows"]


def _child(job_id="01a1b6e5-f745-7000-8000-000000000001", *, status="claimed", age=0.0, parent="P1", **extra):
    row = {
        "id": job_id,
        "kind": "review:build:zeroclaw",
        "status": status,
        "parent_job_id": parent,
        "claimed_at": NOW - age,
        "claimed_by": "urn:agent:zeroclaw:tydeus:abc",
        "claimed_model": "qwen38",
        "repo": "graeae-hive",
        "description": f"READ-ONLY review. Review branch hv/x at HEAD {HEAD} against base main.",
        "result": {},
    }
    row.update(extra)
    return row


def _parent(job_id="P1", *, status="needs-review", **result):
    state = {"state": "awaiting_review", "author": "deepseek-flash", "tried": [{"at": NOW - 600}]}
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": status,
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "result": {"head_sha": HEAD, "review_state": state, **result},
    }


def _approve(model="gemma4-31b"):
    return {
        "review_evidence": {"reviewers": [{"model": model, "verdict": "approve"}], "head_sha": HEAD},
        "head_sha": "f" * 40,
    }


# ── timer 1: review_ttl_expired ─────────────────────────────────────────────


def test_a_claimed_review_child_inside_its_ttl_is_left_alone():
    assert rt.ttl_expired(_child(age=CFG.ttl_s - 1), NOW, CFG) is None


def test_a_claimed_review_child_past_its_ttl_is_closed_with_age_model_and_host():
    got = rt.ttl_expired(_child(age=CFG.ttl_s + 1), NOW, CFG)
    assert got["close_reason"] == rt.RULE_TTL
    assert got["age_s"] == round(CFG.ttl_s + 1)
    assert got["model"] == "qwen38" and got["host"] == "tydeus"


def test_a_verify_child_is_timed_too():
    assert rt.ttl_expired(_child(kind="verify:build:zeroclaw", age=CFG.ttl_s + 5), NOW, CFG) is not None


def test_a_queued_child_is_not_timed():
    assert rt.ttl_expired(_child(status="queued", age=10 * CFG.ttl_s), NOW, CFG) is None


def test_a_needs_review_child_with_a_verdict_is_a_report_not_a_timeout():
    child = _child(status="needs-review", age=10 * CFG.ttl_s, result=_approve())
    assert rt.ttl_expired(child, NOW, CFG) is None


def test_the_ttl_reads_its_number_and_kill_switch_from_the_environment():
    assert rt.config({"HIVE_REVIEW_TTL_S": "60"}).ttl_s == 60.0
    assert rt.ttl_expired(_child(age=10_000), NOW, rt.config({"HIVE_REVIEW_TIMERS": "off"})) is None
    assert rt.ttl_expired(_child(age=10_000), NOW, rt.config({"HIVE_REVIEW_TTL_S": "0"})) is None
    assert rt.config({"HIVE_REVIEW_TTL_S": "junk"}).ttl_s == rt.DEFAULT_TTL_S


def test_the_seven_stranded_s1_rows_and_the_s17_row_all_get_one_close_decision():
    rows = _live_rows()
    assert len(rows) == 8
    assert sum(1 for r in rows if (r["result"].get("triage") or {}).get("scenario") == "S1") == 7
    decisions = rt.report_decisions(rows, now=NOW, env={"HIVE_REVIEW_TTL_S": "1800"})
    by_id = {d["job_id"]: d for d in decisions}
    # no parent in the listing: none is proven gone, so each closes on its TTL (no verdict, hours old)
    assert set(by_id) == {r["id"] for r in rows}
    assert {d["rule"] for d in decisions} == {rt.RULE_TTL}
    assert all(d["action"] == rt.ACT_CLOSE for d in decisions)
    s17 = by_id["01a1b5b3-5c8d-712a-aeba-06eba850591a"]["outcome"]["evidence"]
    assert s17["model"] == "deepseek-flash" and s17["host"] == "argos"


def test_a_stranded_row_whose_parent_the_bus_says_is_gone_is_report_dead():
    row = _live_rows()[0]
    decisions = rt.report_decisions([row], now=NOW, env={}, gone=[row["parent_job_id"]])
    assert decisions[0]["rule"] == rt.RULE_REPORT_DEAD
    assert decisions[0]["outcome"]["evidence"]["why"] == "parent_gone"


# ── report disposition: consumed / dead / attach ────────────────────────────


def test_a_verdict_whose_parent_is_done_and_past_review_is_consumed():
    parent = _parent(status="done")
    parent["result"].pop("review_state")
    child = _child(status="needs-review", age=60, result=_approve())
    (decision,) = rt.report_decisions([parent, child], now=NOW, env={})
    assert decision["rule"] == rt.RULE_REPORT_CONSUMED
    assert decision["outcome"]["evidence"]["why"] == "parent_done"


def test_a_verdict_with_a_newer_review_of_the_parent_is_consumed():
    old = _child("01a1b000-0000-7000-8000-000000000001", status="needs-review", age=60, result=_approve())
    new = _child("01a1b6ff-0000-7000-8000-000000000002", status="claimed", age=30)
    decisions = rt.report_decisions([_parent(), old, new], now=NOW, env={})
    (decision,) = [d for d in decisions if d["job_id"] == old["id"]]
    assert decision["rule"] == rt.RULE_REPORT_CONSUMED
    assert decision["outcome"]["evidence"]["newer_review"] == new["id"]


def test_a_verdict_the_open_parent_has_not_read_is_attached_once():
    child = _child(status="needs-review", age=60, result=_approve())
    (decision,) = rt.report_decisions([_parent(), child], now=NOW, env={})
    assert decision["rule"] == rt.RULE_REPORT_ATTACH
    attached = _parent(review_evidence={"review_job_id": child["id"], "verdict": "approve"})
    (again,) = rt.report_decisions([attached, child], now=NOW, env={})
    assert again["rule"] == rt.RULE_REPORT_CONSUMED  # then (1): never attached twice


def test_no_verdict_and_a_cancelled_parent_is_report_dead():
    child = _child(status="failed", age=60)
    (decision,) = rt.report_decisions([_parent(status="cancelled"), child], now=NOW, env={})
    assert decision["rule"] == rt.RULE_REPORT_DEAD


def test_no_verdict_young_and_an_open_parent_is_left_alone():
    assert rt.report_decisions([_parent(), _child(status="needs-review", age=60)], now=NOW, env={}) == []


def test_a_reviewer_unavailable_record_is_no_verdict():
    child = _child(
        status="needs-review",
        age=60,
        result={**_approve(), "failure_reason": "reviewer_unavailable"},
    )
    assert rt.usable_verdict(child) is None


def test_an_unlisted_parent_never_consumes_a_verdict():
    child = _child(status="needs-review", age=60, result=_approve(), parent="NOT-LISTED")
    assert rt.report_decisions([child], now=NOW, env={}) == []


@pytest.mark.parametrize("repo", ["riskyeats", "etlantis", "calliope"])
def test_lane_b_is_recorded_as_an_observation_only(repo):
    child = _child(age=10 * CFG.ttl_s, repo=repo)
    (decision,) = rt.report_decisions([child], now=NOW, env={})
    assert decision["mode_override"] == "dry_run"
    assert decision["outcome"]["lane_b_excluded"] is True


def test_the_report_kill_switch_leaves_reports_alone_but_keeps_the_ttl():
    env = {"HIVE_REPORT_DISPOSITION": "0"}
    parent = _parent(status="cancelled")
    assert rt.report_decisions([parent, _child(status="failed", age=60)], now=NOW, env=env) == []
    (ttl,) = rt.report_decisions([_child(age=CFG.ttl_s + 1)], now=NOW, env=env)
    assert ttl["rule"] == rt.RULE_TTL


# ── timers 2 and 3: the head budget and the stale parent ────────────────────


def _dead(n, **extra):
    return [
        _child(f"01a1b6{i:02d}-0000-7000-8000-00000000000{i}", status="cancelled", age=4000,
               result={"failure_reason": "review_ttl_expired"}, **extra) for i in range(n)
    ]


def test_the_head_budget_is_spent_at_three_dead_reviews_of_the_head():
    assert not rt.parent_timers(_parent(), _dead(2), now=NOW, cfg=CFG).exhausted
    got = rt.parent_timers(_parent(), _dead(3), now=NOW, cfg=CFG)
    assert got.exhausted and len(got.dead) == 3
    assert "3 dead review children" in rt.ask_human_question("P1", got)


def test_dead_reviews_of_an_older_head_do_not_spend_the_new_heads_budget():
    old = _dead(3, description="READ-ONLY review. Review branch hv/x at HEAD " + "a" * 40 + " against base main.")
    assert not rt.parent_timers(_parent(), old, now=NOW, cfg=CFG).exhausted


def test_a_child_expiring_this_tick_counts_against_the_budget():
    got = rt.parent_timers(_parent(), [*_dead(2), _child(age=CFG.ttl_s + 1)], now=NOW, cfg=CFG)
    assert got.exhausted


def test_the_parent_goes_stale_after_two_hours_with_no_live_review():
    young = _parent()
    old = _parent()
    old["result"]["review_state"]["tried"] = [{"at": NOW - CFG.awaiting_max_s - 1}]
    assert not rt.parent_timers(young, [], now=NOW, cfg=CFG).stale
    assert rt.parent_timers(old, [], now=NOW, cfg=CFG).stale
    assert not rt.parent_timers(old, [_child(age=60)], now=NOW, cfg=CFG).stale  # a live review: not stale
    assert rt.parent_timers(old, [], now=NOW, cfg=CFG, entered_at=NOW - 60).stale is False


def test_the_fresh_review_avoids_the_model_and_host_that_died():
    timers = rt.parent_timers(_parent(), _dead(1), now=NOW, cfg=CFG)
    routes = [
        Route(id="tydeus-qwen38", model="qwen38", family="alibaba"),
        Route(id="cerberus-gemma", model="gemma4-31b", family="google"),
        Route(id="tydeus-other", model="other", family="meta"),
    ]
    kept = rt.avoid_routes(routes, timers, {"tydeus-other": "tydeus", "cerberus-gemma": "cerberus"})
    assert [r.id for r in kept] == ["cerberus-gemma"]
    assert rt.avoid_routes(routes[:1], timers, {}) == routes[:1]  # never an empty pool


def test_counts_name_every_rule():
    decisions = rt.report_decisions(_live_rows(), now=NOW, env={"HIVE_REVIEW_TTL_S": "1800"})
    got = rt.counts(decisions)
    assert set(got) == set(rt.RULES)
    assert got[rt.RULE_TTL] == 8
