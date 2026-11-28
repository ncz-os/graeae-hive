"""INBOX 40(3): the reviewer loop's inputs name the reviewed and delivered heads.

Live 2026-11-05 the loop's ``submit_review`` decisions carried
``delivered_head: ""``, ``verdict_head: ""``, ``reason: "no_verdict"`` -- the
lifecycle row had the facts (37 stores ``delivered_head``, ``verdict_head``,
``review_verdict``), but ``decide_reviewer`` built the row with an empty
``result`` and lost them. A stale approval therefore looked like a first review,
and no dashboard could show "approved for an older head".
"""

from __future__ import annotations

import asyncio
import json


from hive.cp import reviewer
from hive.cp import routes as cp_routes
from hive.cp import runner
from hive.cp.store import cp_connection

HEAD = "a" * 40
OLDER = "b" * 40

ROSTER = [
    {
        "id": "r-openai",
        "model_id": "gpt-oss-20b",
        "family": "openai",
        "location": "local",
        "provider_id": "local",
        "concurrency": 8,
        "flags": {"priority": 0},
    }
]


def _routes():
    return cp_routes.routes_from_roster(ROSTER, price_for=lambda model: None)


def _decide(tmp_path, *, delivered=HEAD, reviewed=OLDER, verdict="approve", author="qwen38", model="gpt-oss-20b"):
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def run():
        async with cp_connection(env) as conn:
            # the additive columns the runner owns (inputs_json)
            await runner.ensure_schema(conn)
            facts = {
                "status": "needs-review",
                "delivered_head": delivered,
                "verdict_head": reviewed,
                "review_verdict": verdict,
                "claimed_model": author,
                "head_branch": "hv/x",
                "review_model": model,
                "review_child": "c1",
                "review_child_status": "done",
            }
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("j1", "awaiting_review", "reviewer", "a review verdict", 1.0, "main", json.dumps(facts), 1.0),
            )
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_reviewer(conn, rows, now=2.0)

    return asyncio.run(run())


def _only(decisions):
    assert len(decisions) == 1, decisions
    return decisions[0]


def test_the_inputs_name_both_heads_and_the_stale_approval(tmp_path, monkeypatch):
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))

    decisions, reason = _decide(
        tmp_path, model="deepseek-flash"
    )  # a strong approve (a lone gpt-oss one is not a quorum, 2026-11-09)

    assert reason is None
    decision = _only(decisions)
    inputs = decision["inputs"]
    assert inputs["delivered_head"] == HEAD
    assert inputs["reviewed_head"] == OLDER
    assert inputs["review_verdict"] == "approve"
    assert inputs["stale_approval"] is True
    assert inputs["verdict_head"] == OLDER, "the loop decides against the head that was reviewed"
    assert decision["action"] == reviewer.ACT_SUBMIT_REVIEW, "a stale approval earns a re-review"


def test_a_verdict_without_a_named_reviewer_is_not_a_verdict(tmp_path, monkeypatch):
    """The model is what makes the verdict count (FB40): no model, no quorum."""
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))

    decisions, reason = _decide(tmp_path, model="")

    assert reason is None
    inputs = _only(decisions)["inputs"]
    assert inputs["delivered_head"] == HEAD
    assert inputs["reviewed_head"] == OLDER
    assert inputs["reviewed_head"] == OLDER, "the fact is still named"
    assert inputs["verdict_head"] == HEAD, "a model-less approve is no verdict: review the delivered head"
    assert inputs["stale_approval"] is True, "the stored approval is still for an older head"


def test_an_approval_at_the_delivered_head_is_not_stale(tmp_path, monkeypatch):
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))

    decisions, reason = _decide(tmp_path, reviewed=HEAD)

    assert reason is None
    inputs = _only(decisions)["inputs"]
    assert inputs["delivered_head"] == HEAD
    assert inputs["reviewed_head"] == HEAD
    assert "stale_approval" not in inputs
