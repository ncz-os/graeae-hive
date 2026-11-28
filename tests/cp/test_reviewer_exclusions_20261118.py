from hive.cp import reviewer, routes
from hive.cp.reviewer_exclusions import exclusion_reasons_for_route

NOW = 1000.0


def route(name, **kwargs):
    return routes.Route(id=name, model=name, family="meta", **({"concurrency": 2} | kwargs))


def test_classifier_reasons_and_order():
    item = route("r", in_flight=2, flags={"opt_in": True})
    assert exclusion_reasons_for_route(
        item, now=NOW, blocked_families=["meta"], minimax_spent=True, is_minimax=True,
        engine_ok=False, is_engine_gated=True, min_strength=0.8, strength=0.5,
        budget_blocked=True, tier_ineligible=True, reviewable=False,
    ) == ["family_excluded_(meta)", "minimax_token_plan_spent", "engine_gated_(no_engine_room)",
          "opt_in_route_not_live", "below_strength_floor_(0.500<0.8)", "monthly_budget_blocked",
          "below_tier_review_floor", "not_reviewable_for_repo", "saturated_(2_of_2)"]
    assert exclusion_reasons_for_route(route("burn", burned_until=1100), now=NOW) == ["burned_budget_until_(1100)"]
    assert exclusion_reasons_for_route(route("timer", saturated_until=1100), now=NOW) == ["saturated_(0_of_2)_until_(1100)"]
    assert exclusion_reasons_for_route(route("operator", concurrency=0), now=NOW) == ["no_slots_(concurrency_0_operator_only)"]
    assert exclusion_reasons_for_route(route("seat", flags={"seat": {}, "opt_in": True}), now=NOW) == ["paused_seat"]
    assert exclusion_reasons_for_route(route("flag", flags={"operator_only": True}), now=NOW) == ["operator_only_route"]
    assert exclusion_reasons_for_route(route("live", flags={"seat": {}, "opt_in": True}), now=NOW, seat_live=True) == []


def test_decision_details_and_selection_do_not_change():
    items = [route("busy", in_flight=2), route("free")]
    before = reviewer.candidate_routes(items, authors=["qwen38"], now=NOW, use_band_selector=False)
    reasons = {}
    after = reviewer.candidate_routes(items, authors=["qwen38"], now=NOW, reasons=reasons, use_band_selector=False)
    assert [r.id for r in before] == [r.id for r in after] == ["free"]
    assert reviewer.candidate_routes_excluded(items, reasons, now=NOW, authors=["qwen38"]) == [
        {"route": "busy", "reasons": ["saturated_(2_of_2)"]}
    ]
    decision = reviewer.ReviewerLoop(mode="dry_run").decide(
        reviewer.ReviewRow(job_id="j", delivered_head="a" * 40, authors=["qwen38"]), [items[0]], now=NOW
    )
    assert decision.inputs["candidate_routes_excluded"] == [{"route": "busy", "reasons": ["saturated_(2_of_2)"]}]


def test_dashboard_exclusions_are_sorted_and_json_shaped():
    items = [route("z", in_flight=2), route("a", burned_until=1100), route("free")]
    assert routes.routes_excluded(items, now=NOW) == [
        {"route": "a", "reasons": ["burned_budget_until_(1100)"]},
        {"route": "z", "reasons": ["saturated_(2_of_2)"]},
    ]


def test_dashboard_payload_exposes_exclusions(monkeypatch):
    import asyncio
    from hive.bus.routers import cp_routes

    class Connection:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    async def ledger_rows(tx):
        return []

    monkeypatch.setattr(cp_routes, "cp_connection", Connection)
    monkeypatch.setattr(routes, "ledger_rows", ledger_rows)
    monkeypatch.setattr(routes, "routes_from_roster", lambda: [route("busy", in_flight=2)])
    payload = asyncio.run(cp_routes.build_routes(now=NOW))
    assert payload["routes_excluded"] == [{"route": "busy", "reasons": ["saturated_(2_of_2)"]}]
    assert payload["routes"][0]["headroom"] == 0
