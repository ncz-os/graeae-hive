"""The read-only fabric aggregates units and demand (operator 2026-11-08 18:45Z)."""

from __future__ import annotations

from hive.cp import fabric


def _hosts():
    return {
        "placer_mode": "off",
        "hosts": [
            {"host": "cerberus", "slots": 8, "state": "admitted", "classes": ["build", "general"]},
            {"host": "drain1", "slots": 4, "state": "admitted", "draining": 1, "classes": ["build"]},
            {"host": "q1", "slots": 2, "state": "quarantined", "quarantined_until": 200.0},
        ],
    }


def _routes(now=100.0):
    return {
        "routes": [
            {"id": "tydeus-qwen38", "model": "qwen38", "family": "alibaba", "location": "local", "concurrency": 13, "in_flight": 13, "headroom": 0},
            {"id": "deepseek", "model": "deepseek-flash", "family": "deepseek", "location": "hosted", "concurrency": 8, "in_flight": 2, "headroom": 6},
            {"id": "m3", "model": "MiniMax-M3", "family": "minimax", "location": "hosted", "concurrency": 5, "in_flight": 0, "headroom": 5},
            {"id": "burned", "model": "mimo", "family": "xiaomi", "location": "hosted", "concurrency": 4, "in_flight": 4, "headroom": 0, "burned": True},
        ]
    }


def test_worker_slots_and_route_headroom_become_units_with_health():
    out = fabric.build_fabric(
        _hosts(),
        _routes(),
        [{"state": "awaiting_review"}, {"state": "merge_ready"}, {"state": "authoring"}],
        now=100.0,
    )
    by_id = {u["id"]: u for u in out["units"]}
    assert by_id["worker:cerberus"]["free"] == 8
    assert by_id["worker:drain1"]["free"] == 0
    assert by_id["worker:drain1"]["health"] == "draining"
    assert by_id["worker:q1"]["health"] == "quarantined"
    assert by_id["route:tydeus-qwen38"]["free"] == 0
    assert by_id["route:tydeus-qwen38"]["hard_cap_reason"] == "gpu_slots"
    assert by_id["route:deepseek"]["free"] == 6
    assert by_id["route:m3"]["hard_cap_reason"] == "minimax_plan"
    assert by_id["route:burned"]["health"] == "burned"
    assert out["demand"] == {"author": 1, "review": 1, "verify": 0, "merge": 1, "deploy": 0}


def test_api_routes_are_not_given_a_fixed_cap_by_us():
    out = fabric.build_fabric(_hosts(), _routes(), [], now=100.0)
    api = [u for u in out["units"] if u["kind"] == "api_route" and u["family"] != "minimax"]
    assert api
    assert all(u["hard_cap_reason"] is None for u in api)


def test_idle_capacity_with_waiting_demand_is_the_slo():
    out = fabric.build_fabric(_hosts(), _routes(), [{"state": "awaiting_review"}], now=100.0)
    assert out["summary"]["free_capacity"] > 0
    assert out["summary"]["idle_capacity_with_backlog"] is True
    empty = fabric.build_fabric(_hosts(), _routes(), [], now=100.0)
    assert empty["summary"]["idle_capacity_with_backlog"] is False


def test_demand_carries_the_work_complexity_tag():
    out = fabric.build_fabric(
        _hosts(),
        _routes(),
        [
            {"state": "awaiting_review", "complexity": "critical"},
            {"state": "awaiting_review"},
            {"state": "queued", "complexity": "light"},
        ],
        now=100.0,
    )
    assert out["demand_by_complexity"] == {"light": 1, "standard": 1, "heavy": 0, "critical": 1}
    assert out["summary"]["critical_waiting"] == 1
