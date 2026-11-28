"""The reviewer pick skips MiniMax while the Token Plan is spent (orchestrator 2026-11-10 20:28Z).

Three reviews in 30 min failed ``reviewer_route_unavailable`` on
MiniMax-M3.1-Flash: the pick kept offering the minimax rungs while the plan was
banned/429 until the weekly reset (2026-11-13T00:02Z). The control-plane pick
must skip minimax-m3 / minimax-m3-1-flash while the quota gate grants MiniMax
no review slots (the plan is spent: over budget or stopped) -- like the route
circuit skips a 429-burned route. An unreadable gate changes nothing (the
circuit and the worker gate still cover a walled plan).
"""

from __future__ import annotations

from hive.cp import reviewer
from hive.cp.routes import Route
from hive.core import minimax_budget

NOW = 1_700_000_000.0

SPENT_STOP = {"state": minimax_budget.STOP, "authoring": False, "review_slots": 0, "review_last_resort": True}
SPENT_OVER = {"state": minimax_budget.OVER_BUDGET, "authoring": False, "review_slots": 0, "review_last_resort": True}
HEALTHY = {"state": minimax_budget.UNDER_BUDGET, "authoring": True, "review_slots": 1, "review_last_resort": False}


def _route(rid, model, family, **kw):
    kw.setdefault("concurrency", 4)
    return Route(id=rid, model=model, family=family, **kw)


def _flags_ok(monkeypatch):
    monkeypatch.setattr(reviewer.review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)


def _gate(monkeypatch, verdict):
    monkeypatch.setattr(minimax_budget, "read_log_verdict", lambda path=None, now=None: verdict)


def _routes():
    return [
        _route("minimax-m3", "MiniMax-M3", "minimax", price_in=0.3, price_out=1.2),
        _route("minimax-m3-1-flash", "minimax-m3.1-flash", "minimax", price_in=0.2, price_out=0.8),
        _route("ds", "deepseek-flash", "deepseek", price_in=0.15, price_out=0.6),
    ]


def test_the_pick_offers_no_minimax_rung_while_the_plan_is_stopped(monkeypatch):
    _flags_ok(monkeypatch)
    _gate(monkeypatch, SPENT_STOP)
    picked = [r.id for r in reviewer.candidate_routes(_routes(), authors=["qwen38"], now=NOW)]
    assert picked == ["ds"]


def test_an_over_budget_plan_is_the_same_no_slots_gate(monkeypatch):
    _flags_ok(monkeypatch)
    _gate(monkeypatch, SPENT_OVER)
    picked = [r.id for r in reviewer.candidate_routes(_routes(), authors=["qwen38"], now=NOW)]
    assert picked == ["ds"]


def test_a_healthy_plan_keeps_the_minimax_rungs(monkeypatch):
    _flags_ok(monkeypatch)
    _gate(monkeypatch, HEALTHY)
    picked = {r.id for r in reviewer.candidate_routes(_routes(), authors=["qwen38"], now=NOW)}
    assert picked == {"minimax-m3", "minimax-m3-1-flash", "ds"}


def test_an_unreadable_quota_gate_changes_nothing(monkeypatch):
    _flags_ok(monkeypatch)
    _gate(monkeypatch, None)
    picked = {r.id for r in reviewer.candidate_routes(_routes(), authors=["qwen38"], now=NOW)}
    assert picked == {"minimax-m3", "minimax-m3-1-flash", "ds"}


def test_the_pick_never_returns_a_minimax_rung_while_the_plan_is_spent(monkeypatch):
    _flags_ok(monkeypatch)
    _gate(monkeypatch, SPENT_STOP)
    assert reviewer.pick_route(_routes(), authors=["qwen38"], now=NOW).id == "ds"
