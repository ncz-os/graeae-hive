"""Regression coverage for missing fix ownership and durable retry release."""

import asyncio
import json
from types import SimpleNamespace

import pytest

from hive.cp import live_reviewer, live_verify_fix, reviewer, routes, runner
from tests.cp.test_changes_requested_unowned_20261115 import _fix_child, _row
from tests.cp.test_verify_fix_round_20261111 import HEAD, JOB, NOW, _executed
from tests.cp.test_verify_fix_round_20261111 import _row as verify_row


async def review_tick(path, row, children=()):
    async with runner.sqlite_connection(str(path)) as conn:
        await runner.ensure_schema(conn)
        return (
            await runner.decide_reviewer(
                conn,
                [row],
                now=NOW,
                bus=SimpleNamespace(jobs_ok=True, rows=list(children)),
            )
        )[0]


@pytest.mark.parametrize("blocked", ["empty", "saturated"])
def test_changes_requested_produces_fix_without_reviewer(tmp_path, monkeypatch, blocked):
    pool = (
        []
        if blocked == "empty"
        else [routes.Route(id="down", model="deepseek-flash", family="deepseek", concurrency=0)]
    )
    monkeypatch.setattr(routes, "routes_from_roster", lambda: pool)
    row = _row(status="done", target_branch="main", claimed_model="qwen38")
    entries = asyncio.run(review_tick(tmp_path / "cp.db", row))
    assert len(entries) == 1
    assert entries[0]["action"] == reviewer.ACT_FIX_ROUND
    specs = []
    client = SimpleNamespace(submit_job=lambda spec: specs.append(spec) or {"id": "new-fix"})
    assert asyncio.run(live_reviewer.fix_round(client, entries[0], row)) == {"id": "new-fix"}
    assert len(specs) == 1 and specs[0]["parent_job_id"] == "j1"


@pytest.mark.parametrize("reason", ["round_cap", "attempt_cap", "protected_branch"])
def test_unfixable_changes_requested_has_terminal_owner(tmp_path, monkeypatch, reason):
    monkeypatch.setattr(routes, "routes_from_roster", lambda: [])
    row = _row(status="done", target_branch="main")
    children = []
    if reason == "round_cap":
        children = [_fix_child(id=f"f{i}") for i in range(reviewer.max_rounds())]
    elif reason == "attempt_cap":
        children = [_fix_child("failed", id=f"f{i}") for i in range(runner.FIX_ROUND_MAX_ATTEMPTS)]
    else:
        row["head_branch"] = "main"
    entries = asyncio.run(review_tick(tmp_path / "cp.db", row, children))
    assert len(entries) == 1
    assert entries[0]["action"] == "ask_human"
    assert entries[0]["outcome"]["human"] == "operator"


def test_no_route_outcome_preserves_each_rejection(tmp_path, monkeypatch):
    pool = [
        routes.Route(id="author", model="qwen38", family="alibaba"),
        routes.Route(id="full", model="deepseek-flash", family="deepseek", concurrency=0),
    ]
    monkeypatch.setattr(routes, "routes_from_roster", lambda: pool)
    row = _row(state="awaiting_review", review_verdict="", verdict_head="", claimed_model="qwen38", status="done")
    entries = asyncio.run(review_tick(tmp_path / "cp.db", row))
    (entry,) = entries
    assert entry["outcome"].get("reasons") == {"author": "author_family", "full": "no_free_slot"}, entry


@pytest.mark.parametrize("status", ["failed", "cancelled", "dead-letter", "done"])
def test_terminal_verify_fix_releases_parent_and_retries_once(tmp_path, status):
    parent = verify_row()
    child = {
        **parent,
        "job_id": "fix-1",
        "parent_job_id": JOB,
        "status": status,
        "state": "needs_human",
        "entered_at": NOW,
        "description": "[verify-fix]",
    }

    async def run():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            job, inputs, outcome = _executed()
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) VALUES (?, ?, 'verifier', 'verification_regression', 'submit_verify_fix', 'automatic', 'live', ?, ?, ?)",
                ("d1", job, inputs, outcome, NOW - 60),
            )
            entries = await runner.verify_fix_decisions(conn, [parent, child], now=NOW)
            (entry,) = [e for e in entries if e["job_id"] == JOB]
            assert entry["action"] == "submit_verify_fix"
            spec = live_verify_fix.fix_spec(entry)
            assert spec["idempotency_key"] != f"verify-fix:{JOB}:{HEAD[:12]}"
            again = await runner.verify_fix_decisions(conn, [parent, child], now=NOW + 1)
            assert live_verify_fix.fix_spec(again[0])["idempotency_key"] == spec["idempotency_key"]
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) VALUES (?, ?, 'verifier', 'verification_regression', 'submit_verify_fix', 'automatic', 'live', ?, ?, ?)",
                (
                    "d2",
                    JOB,
                    json.dumps(entry["inputs"]),
                    json.dumps({"executed": True, "response": {"id": "fix-2"}}),
                    NOW,
                ),
            )
            latest = await runner.verify_fix_decisions(conn, [parent, child], now=NOW + 2)
            assert latest[0]["rule"] == "verify_fix_submitted"
            second = {**child, "job_id": "fix-2"}
            capped = await runner.verify_fix_decisions(conn, [parent, child, second], now=NOW + 3)
            assert capped[0]["rule"] == "verify_fix_cap"
            assert capped[0]["action"] == "ask_human"

    asyncio.run(run())


def test_all_route_gate_reasons_survive_recording(tmp_path, monkeypatch):
    from hive.core import budget_gate, route_select

    expected = {
        "family": "author_family",
        "budget": "over_budget",
        "cap": "provider_at_cap",
        "grant": "plan_lease_unavailable",
        "unavailable": "model_not_served",
        "cooldown": "quota_or_circuit_window",
    }
    pool = [
        routes.Route(
            id=key,
            model="deepseek-flash" if key != "budget" else "budget-model",
            family="alibaba" if key == "family" else "deepseek",
            concurrency=2,
        )
        for key in expected
    ]
    candidates = [
        route_select.Candidate(
            id=key,
            model="deepseek-flash",
            provider=key,
            family="deepseek",
            capacity=0 if key == "cap" else 2,
            plan=key == "grant",
            served=key != "unavailable",
            blocked_until=NOW + 100 if key == "cooldown" else 0,
        )
        for key in ("cap", "grant", "unavailable", "cooldown")
    ]
    monkeypatch.setattr(budget_gate, "blocks", lambda model, tier: model == "budget-model")
    monkeypatch.setattr(route_select, "enabled", lambda: True)
    monkeypatch.setattr(route_select, "runtime_selector", lambda **kw: route_select.Selector(candidates))
    decision = reviewer.ReviewerLoop(mode="dry_run").decide(
        reviewer.ReviewRow("j", HEAD, authors=["qwen38"]), pool, now=NOW
    )
    assert decision.outcome["reasons"] == expected
    reviewer.ReviewerLoop(mode="dry_run").act(decision)
    assert decision.outcome["reasons"] == expected

    async def record():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            entry = {
                "job_id": "j",
                "rule": decision.rule,
                "action": decision.action,
                "tier": decision.tier,
                "inputs": decision.inputs,
                "outcome": decision.outcome,
            }
            await runner.record_decisions(conn, "reviewer", [entry], now=NOW, budget=100, used=0, window_start=NOW)
            cursor = await conn.execute("SELECT outcome_json FROM decisions WHERE job_id = 'j'")
            stored = await cursor.fetchone()
            assert json.loads(stored[0])["reasons"] == expected

    asyncio.run(record())
