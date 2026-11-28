"""D6 (Astra Q1, 2026-11-15): a reviewer_unavailable decision names, per route, why the route was left out."""

from __future__ import annotations

import json

from hive.cp import reviewer
from hive.cp.routes import Route

NOW = 1_000.0


def _route(rid, family, **over):
    base = {"id": rid, "model": rid, "family": family, "concurrency": 2, "in_flight": 0}
    base.update(over)
    return Route(**base)


def _why(routes, **kw):
    reasons = {}
    picked = reviewer.candidate_routes(routes, authors=["qwen38"], now=NOW, reasons=reasons, **kw)
    return picked, reasons


def test_every_excluded_route_gets_a_reason_and_a_free_route_gets_none():
    routes = [
        _route("a", "alibaba"),
        _route("b", "deepseek", saturated_until=NOW + 60, last_signal="rate_limit"),
        _route("c", "openai", burned_until=NOW + 60, last_signal="quota"),
        _route("d", "meta", in_flight=2),
        _route("e", "zhipu"),
    ]
    picked, reasons = _why(routes)
    assert "e" not in reasons
    assert reasons["a"] == reviewer.ROUTE_AUTHOR_FAMILY
    assert reasons["b"] == f"{reviewer.ROUTE_SATURATED}:rate_limit"
    assert reasons["c"] == f"{reviewer.ROUTE_BURNED}:quota"
    assert reasons["d"] == reviewer.ROUTE_NO_SLOTS


def test_the_reasons_argument_is_optional_and_changes_nothing():
    routes = [_route("a", "alibaba"), _route("e", "zhipu")]
    assert [r.id for r in reviewer.candidate_routes(routes, authors=["qwen38"], now=NOW)] == [
        r.id for r in _why(routes)[0]
    ]


def test_route_selection_golden_cases_are_unchanged_by_diagnostics():
    cases = [
        ([_route("author", "openai")], ["gpt-oss-20b"], {}, set()),
        ([_route("author", "openai"), _route("free", "meta")], ["gpt-oss-20b"], {}, {"free"}),
        ([_route("busy", "meta", concurrency=2, in_flight=2), _route("free", "zhipu")], ["qwen38"], {}, {"free"}),
        ([_route("breaker", "meta", burned_until=NOW + 2), _route("free", "zhipu")], ["qwen38"], {}, {"free"}),
    ]
    for routes, authors, kwargs, expected in cases:
        baseline = reviewer.candidate_routes(routes, authors=authors, now=NOW, **kwargs)
        reasons = {}
        with_diagnostics = reviewer.candidate_routes(
            routes, authors=authors, now=NOW, reasons=reasons, **kwargs
        )
        assert {route.id for route in baseline} == expected
        assert [route.id for route in with_diagnostics] == [route.id for route in baseline]


def test_summary_is_stable_and_capped():
    reasons = {f"r{i:02d}": "saturated" for i in range(15)}
    text = reviewer.route_reason_summary(reasons, limit=3)
    assert text.startswith("r00=saturated, r01=saturated, r02=saturated") and text.endswith("(+12 more)")
    assert reviewer.route_reason_summary({}) == ""


def test_no_author_means_no_candidates_and_no_reasons():
    reasons = {}
    assert reviewer.candidate_routes([_route("a", "alibaba")], authors=[], now=NOW, reasons=reasons) == []
    assert reasons == {}


def test_typed_rejection_reasons_cover_the_picker_gates(monkeypatch):
    from hive.core import budget_gate
    from hive.cp import routes as route_module

    monkeypatch.setattr(reviewer, "_minimax_spent", lambda now: True)
    monkeypatch.setattr(reviewer, "engine_gated", lambda route: route.id == "engine")
    monkeypatch.setattr(route_module, "seat_live", lambda route: False)
    monkeypatch.setattr(budget_gate, "blocks", lambda model, tier: model == "quota")
    monkeypatch.setattr(reviewer.review_policy, "strength", lambda model: 0.1 if model == "floor" else 1.0)
    routes = [
        _route("family", "openai"),
        _route("quota", "meta", model="quota"),
        _route("engine", "meta"),
        _route("floor", "meta"),
        _route("breaker", "meta", saturated_until=NOW + 1),
        _route("full", "meta", concurrency=3, in_flight=3),
        _route("seat", "meta", flags={"opt_in": True}),
    ]
    reasons = {}
    picked = reviewer.candidate_routes(
        routes, authors=["gpt-oss-20b"], now=NOW, engine_ok=False,
        min_strength=0.5, reasons=reasons,
    )
    assert picked == []
    typed, omitted = reviewer.rejected_route_details(reasons, routes)
    by_route = {item["route"]: item for item in typed}
    assert by_route["family"]["reason"] == "family_conflict"
    assert by_route["quota"]["reason"] == "quota_exhausted"
    assert by_route["engine"]["reason"] == "engine_unavailable"
    assert by_route["floor"]["reason"] == "below_strength_floor"
    assert by_route["breaker"]["reason"] == "breaker_open"
    assert by_route["full"] == {
        "route": "full", "reason": "no_headroom", "configured_concurrency": 3, "in_flight": 3
    }
    assert by_route["seat"]["reason"] == "seat_unavailable"
    assert omitted == 0
    json.dumps(typed)


def test_unavailable_decision_carries_bounded_diagnostics_in_inputs_and_outcome():
    routes = [_route(f"r{i:02d}", "openai") for i in range(15)]
    decision = reviewer.ReviewerLoop(mode="dry_run").decide(
        reviewer.ReviewRow(job_id="job", delivered_head="a" * 40, authors=["gpt-oss-20b"]),
        routes,
        now=NOW,
    )
    expected = [{"route": f"r{i:02d}", "reason": "family_conflict"} for i in range(12)]
    assert decision.inputs["rejected_routes"] == expected
    assert decision.inputs["rejected_routes_omitted"] == 3
    outcome = reviewer.ReviewerLoop(mode="dry_run").act(decision)
    assert outcome["rejected_routes"] == expected
    assert outcome["rejected_routes_omitted"] == 3
    assert decision.inputs["reason"].startswith("no non-author route with headroom (burned, saturated or excluded): ")
