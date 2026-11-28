"""The reviewer loop's standing refusals on the 2026-11-12 backlog (real rows, slimmed).

Live 13:30Z: the fleet was idle (26 pool workers unused) while 154 rows sat
``needs-review`` (oldest 61 h) and every reviewer tick ended in the same
refusals: ``review_base_is_head`` 12, ``review_exists`` 17,
``tier:needs_approval`` 25, ``reviewer_unavailable`` 14 and
``decision_pending review_overreach`` 20. ``fixtures/reviewer_gates_20261112.json``
holds the bus rows behind each class, cut to the fields the rules read (tails,
attribution, model lists and host urns removed).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hive.cp import reviewer

FIXTURE = Path(__file__).parent / "fixtures" / "reviewer_gates_20261112.json"


@pytest.fixture(scope="module")
def rows():
    return json.loads(FIXTURE.read_text())


def _parent_row(parent):
    result = parent.get("result") or {}
    return {
        "job_id": parent["id"],
        "head_branch": parent.get("head_branch"),
        "head_sha": result.get("head_sha"),
        "repo": parent.get("repo"),
    }


# ---------------------------------------------------------------------------
# (4) review_overreach: 25 of 27 flagged rows were review children whose push moved nothing.
# ---------------------------------------------------------------------------


def test_a_review_child_whose_push_left_the_branch_where_it_found_it_is_not_overreach(rows):
    """Live: ``commits: []``, ``files_changed: []``, ``remote_sha == base_sha`` -- the branch tip had simply
    moved past the row's delivered head before the child ran; nothing of the child's is on the branch."""
    moved = 0
    for child in rows["overreach_noop_children"]:
        result = child["result"]
        assert result["pushed"] is True and result["commits"] == [] and result["files_changed"] == []
        assert result["remote_sha"] == result["base_sha"] == result["head_sha"]
        parent = _parent_row(rows["overreach_parents"][child["parent_job_id"]])
        moved += parent["head_sha"] != result["head_sha"]
        assert reviewer.review_overreach_decision(parent, [child]) is None, child["id"]
    assert moved >= 2, "the fixture keeps the live shape: the tip had moved past the row's delivered head"


def test_a_review_child_that_committed_code_onto_the_author_branch_is_still_the_s6_question(rows):
    child = rows["overreach_code_child"]
    parent = _parent_row(rows["overreach_parents"][child["parent_job_id"]])
    decision = reviewer.review_overreach_decision(parent, [child])
    assert decision is not None and decision["rule"] == reviewer.RULE_REVIEW_OVERREACH
    assert decision["inputs"]["non_artifact_files"] == ["batch_results.txt", "run_batches.sh"]
    assert decision["inputs"]["commit_count"] == 1


# ---------------------------------------------------------------------------
# (3) tier:needs_approval: not one live submit_review carried it; the 25 per tick were the S6 questions
# (``decision_pending`` at tier needs_approval), which the executor counted as refused actions.
# ---------------------------------------------------------------------------


def _route(route_id, model, family, concurrency=4, **flags):
    from hive.cp.routes import Route

    return Route(id=route_id, model=model, family=family, concurrency=concurrency, flags=flags)


def test_submit_review_for_an_ordinary_row_is_tier_automatic(rows):
    """The live ``head_match`` rows (author qwen38, no verdict yet) decide ``submit_review`` at tier automatic."""
    parent = rows["review_exists_rows"]["01a1ca33-9834-7662-80c2-77ceda01c171"]["parent"]
    row = reviewer.ReviewRow.from_job(
        {
            "id": parent["id"],
            "repo": parent["repo"],
            "head_branch": parent["head_branch"],
            "head_sha": parent["result"]["head_sha"],
            "claimed_model": parent["claimed_model"],
            "result": {"head_sha": parent["result"]["head_sha"]},
        }
    )
    routes = [
        _route("deepseek-flash", "deepseek-flash", "deepseek"),
        _route("muse", "muse-spark-1.3-contributor", "meta"),
    ]
    decision = reviewer.ReviewerLoop(mode="dry_run").decide(row, routes, now=1.0)
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW
    assert decision.tier == reviewer.TIER_AUTO
    # the same holds when the row carries a stale approval and a review child that failed (the live shape)
    stale = reviewer.ReviewRow.from_job(
        {
            "id": parent["id"],
            "repo": parent["repo"],
            "head_branch": parent["head_branch"],
            "head_sha": parent["result"]["head_sha"],
            "claimed_model": "cerberus-reviewer",
            "result": {
                "head_sha": parent["result"]["head_sha"],
                "review_evidence": {
                    "reviewers": [{"model": "nvidia/nemotron-3-ultra-550b-a55b", "verdict": "approve"}],
                    "head_sha": "b42924adf0c6fac1a9db3222849f721847bc6de3",
                },
            },
        }
    )
    decision = reviewer.ReviewerLoop(mode="dry_run").decide(stale, routes, now=1.0)
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW and decision.tier == reviewer.TIER_AUTO


def test_a_question_stopped_by_the_tier_gate_is_an_observation_not_a_refused_action():
    """``decision_pending`` / ``ask_human`` are never executable: the tier gate on them is not a gate on an action.
    Live: 20 S6 ``decision_pending`` rows a tick were itemised as ``live_refusals: {"tier:needs_approval": 20}``,
    burying the real refusals (``review_exists``, ``review_base_is_head``) of the same tick."""
    from hive.cp import live_executor

    assert live_executor.is_observation({"action": "decision_pending", "tier": "needs_approval"}, "tier:needs_approval")
    assert live_executor.is_observation({"action": "ask_human", "tier": "needs_approval"}, "tier:needs_approval")
    # an ACTION at the wrong tier is still a refusal worth itemising
    assert not live_executor.is_observation(
        {"action": "submit_review", "tier": "needs_approval"}, "tier:needs_approval"
    )
    assert not live_executor.is_observation({"action": "merge", "tier": "needs_approval"}, "tier:needs_approval")


# ---------------------------------------------------------------------------
# (5) reviewer_unavailable: the only floor-eligible non-author route was "avoided" because an earlier review
# child of the head on that route had been cancelled by the control plane's own bookkeeping.
# ---------------------------------------------------------------------------


def test_a_report_consumed_or_report_dead_cancel_is_not_a_route_that_died(rows):
    """Live row (author qwen38, critical tier): deepseek-flash reviews of the head ended ``report_consumed``
    (the report WAS read) and ``report_dead``; the timers listed deepseek-flash under ``avoid_models`` and the
    pick had no route left at the critical floor -- ``reviewer_unavailable`` on every tick, workers idle."""
    from hive.cp import review_timers as rt

    case = rows["unavailable_row"]
    parent, children = case["parent"], case["children"]
    head = parent["result"]["head_sha"]
    cancelled = {c["result"].get("failure_reason") for c in children if c["status"] == "cancelled"}
    assert cancelled == {"report_consumed", "report_dead"}, cancelled
    timers = rt.parent_timers(parent, children, now=1_794_490_000.0, cfg=rt.Config(), head=head)
    assert "deepseek-flash" not in timers.avoid_models
    assert timers.avoid_models == frozenset()


def test_a_cancel_that_names_a_route_fault_still_avoids_the_route(rows):
    from hive.cp import review_timers as rt

    case = rows["unavailable_row"]
    parent, children = case["parent"], case["children"]
    head = parent["result"]["head_sha"]
    faulted = [dict(c, result={**c["result"], "failure_reason": "review_ttl_expired"}) for c in children[:2]]
    timers = rt.parent_timers(parent, faulted + children[2:], now=1_794_490_000.0, cfg=rt.Config(), head=head)
    assert "deepseek-flash" in timers.avoid_models


def test_the_critical_row_gets_its_strong_route_once_the_bookkeeping_cancel_is_ignored(rows, monkeypatch):
    """End to end under the production policy (strength floors on): the critical, qwen38-authored row picks
    deepseek-flash -- the one non-author route at the 0.80 floor -- instead of waiting ``reviewer_unavailable``."""
    from hive import review_policy
    from hive.cp import review_timers as rt

    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(Path(__file__).parent.parent / "fixtures" / "model-strength.json"))
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "on")
    monkeypatch.delenv("HIVE_BUDGET_OVER_FILE", raising=False)
    case = rows["unavailable_row"]
    parent, children = case["parent"], case["children"]
    head = parent["result"]["head_sha"]
    tier = review_policy.tier_of({"result": parent["result"]})
    assert tier == "critical"
    routes = [
        _route("tydeus-gemma26", "tydeus-reviewer", "google", first_pass=["light", "standard"]),
        _route("cerberus-reviewer", "muse-glimmer-30b", "meta", 8, first_pass=["heavy", "critical"]),
        _route("deepseek-flash", "deepseek-flash", "deepseek", 8),
        _route("muse-spark-1.3-contributor", "muse-spark-1.3-contributor", "meta", 12),
        _route("eih-nemotron", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia", 2),
    ]
    timers = rt.parent_timers(parent, children, now=1_794_490_000.0, cfg=rt.Config(), head=head)
    pool = rt.avoid_routes(routes, timers, {"tydeus-gemma26": "host-a", "cerberus-reviewer": "host-b"})
    picked = reviewer.pick_route(
        pool, authors=[parent["claimed_model"]], now=1_794_490_000.0, tier=tier, strong_only=True
    )
    assert picked is not None and picked.id == "deepseek-flash"


# ---------------------------------------------------------------------------
# (1) review_base_is_head: every one of the 15 live rows was a fix-round child (base_branch == head_branch,
# "FIX ROUND 1/2 on branch ..."), a row whose delivery IS its parent's branch tip. It is settled, not re-picked.
# ---------------------------------------------------------------------------


def _lifecycle_row(job):
    return {
        "job_id": job["id"],
        "state": "awaiting_review",
        "status": job["status"],
        "kind": job["kind"],
        "repo": job["repo"],
        "head_branch": job["head_branch"],
        "head_sha": job["result"]["head_sha"],
        "claimed_model": job["claimed_model"],
        "target_branch": None,
    }


@pytest.mark.parametrize("case", ["01a1cdce-609a-7ceb-9789-ff9f3918c92c", "01a1cd45-ddbb-7419-ba05-1605d9557e31"])
def test_a_fix_round_child_is_settled_as_folded_into_its_parent(rows, case):
    child = rows["fix_round_rows"][case]["child"]
    parent = rows["fix_round_rows"][case]["parent"]
    assert child["base_branch"] == child["head_branch"] == parent["head_branch"]
    assert child["description"].startswith("FIX ROUND")
    decision = reviewer.fix_round_settlement(_lifecycle_row(child), child, parent)
    assert decision is not None
    assert decision["rule"] == reviewer.RULE_BASE_IS_HEAD == "review_base_is_head"
    assert decision["action"] == reviewer.ACT_CLOSE_FIX_ROUND == "close_fix_round_child"
    assert decision["tier"] == reviewer.TIER_AUTO
    assert decision["inputs"]["parent_job_id"] == parent["id"]
    assert decision["inputs"]["status"] == child["status"]
    evidence = decision["outcome"]["evidence"]
    head = child["result"]["head_sha"]
    assert evidence["reason"] == "superseded_on_branch"
    assert evidence["git_proven"] == "head is ancestor of branch tip"
    assert evidence["superseded_by"] == parent["id"]
    assert evidence["branch_tip"] == evidence["head_sha"] == head
    assert evidence["fix_round"] is True and evidence["head_branch"] == child["head_branch"]


def test_only_a_fix_round_child_with_a_verified_tip_is_settled(rows):
    case = rows["fix_round_rows"]["01a1cdce-609a-7ceb-9789-ff9f3918c92c"]
    child, parent = case["child"], case["parent"]
    row = _lifecycle_row(child)
    # an ordinary delivery (base is the lane target) is the reviewer's to pick
    assert reviewer.fix_round_settlement(row, {**child, "base_branch": "master"}, parent) is None
    # no parent row: not a fix round
    assert reviewer.fix_round_settlement(row, {**child, "parent_job_id": None}, None) is None
    # the parent is another branch's row: not this branch's fix round
    assert reviewer.fix_round_settlement(row, child, {**parent, "head_branch": "hv/other"}) is None
    # a report parent is never the item
    assert reviewer.fix_round_settlement(row, child, {**parent, "kind": "review:build:zeroclaw"}) is None
    # no worker-verified tip: no proof, no close
    unverified = {**child, "result": {**child["result"], "remote_verified": False}}
    assert reviewer.fix_round_settlement(row, unverified, parent) is None
    moved = {**child, "result": {**child["result"], "remote_sha": "0" * 40}}
    assert reviewer.fix_round_settlement(row, moved, parent) is None
    # a child still being written is not settled
    assert reviewer.fix_round_settlement({**row, "status": "running"}, {**child, "status": "running"}, parent) is None
    # the parent may be unknown to the tick's listing: the child's own facts still prove the fix round
    decision = reviewer.fix_round_settlement(row, child, None)
    assert decision is not None and decision["inputs"]["parent_status"] is None


def test_the_close_fix_round_handler_cancels_with_the_evidence_and_the_expected_status(rows):
    import asyncio

    from hive.cp import live_registry, live_reviewer

    case = rows["fix_round_rows"]["01a1cdce-609a-7ceb-9789-ff9f3918c92c"]
    child, parent = case["child"], case["parent"]
    row = _lifecycle_row(child)
    entry = {"job_id": child["id"], **reviewer.fix_round_settlement(row, child, parent)}
    assert live_registry.handler_for("reviewer", reviewer.ACT_CLOSE_FIX_ROUND) is live_reviewer.close_fix_round_child

    class Client:
        def __init__(self):
            self.calls = []

        def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
            self.calls.append((list(job_ids), status, reason, fields, expected_status))
            return {"ok": True, "updated": list(job_ids)}

    client = Client()
    out = asyncio.run(live_reviewer.close_fix_round_child(client, entry, row))
    assert out["ok"] is True
    (job_ids, status, reason, fields, expected_status) = client.calls[0]
    assert job_ids == [child["id"]] and status == "cancelled" and expected_status == child["status"] == "done"
    assert fields["closure_evidence"] == entry["outcome"]["evidence"]
    assert fields["failure_reason"] == "superseded"
    assert "review_base_is_head" in reason

    for bad_row, bad_entry, refusal in (
        ({**row, "repo": "riskyeats"}, entry, "lane_b_excluded"),
        ({**row, "kind": "review:build:zeroclaw"}, entry, "not_a_work_row"),
        ({**row, "status": "running"}, entry, "not_delivered:running"),
        (row, {**entry, "outcome": {}}, "no_proof"),
        (row, {**entry, "inputs": {**entry["inputs"], "base_branch": "master"}}, "base_is_not_head"),
    ):
        client = Client()
        with pytest.raises(live_registry.Refused) as exc:
            asyncio.run(live_reviewer.close_fix_round_child(client, bad_entry, bad_row))
        assert str(exc.value) == refusal
        assert client.calls == []


def test_the_reviewer_tick_settles_the_fix_round_child_instead_of_picking_a_route(rows, tmp_path):
    """The runner path: the fix-round child row (done, awaiting_review) gets the close decision, takes no route
    slot, and its parent -- the same branch's work item -- is still decided."""
    import asyncio
    from unittest import mock

    from hive.cp import routes as cp_routes
    from hive.cp import runner

    case = rows["fix_round_rows"]["01a1cdce-609a-7ceb-9789-ff9f3918c92c"]
    child, parent = case["child"], case["parent"]
    roster = [
        {
            "id": "r-deepseek",
            "model_id": "deepseek-flash",
            "family": "deepseek",
            "location": "hosted",
            "concurrency": 4,
        },
        {
            "id": "r-muse",
            "model_id": "muse-spark-1.3-contributor",
            "family": "meta",
            "location": "hosted",
            "concurrency": 4,
        },
    ]

    class Bus:
        jobs_ok = True
        rows = [child, parent]

    async def go():
        from hive.cp.store import cp_connection

        env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in roster],
            ):
                return await runner.decide_reviewer(conn, [_lifecycle_row(child)], now=1_794_490_000.0, bus=Bus())

    decisions, _reason = asyncio.run(go())
    mine = [d for d in decisions if d["job_id"] == child["id"]]
    assert len(mine) == 1
    assert mine[0]["rule"] == reviewer.RULE_BASE_IS_HEAD and mine[0]["action"] == reviewer.ACT_CLOSE_FIX_ROUND
    assert mine[0]["inputs"].get("route") is None
