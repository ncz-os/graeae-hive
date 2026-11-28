"""Alibaba Model Studio Token Plan registry data and cross-family reviewer guard."""

from __future__ import annotations

from hive.core.model_registry import load_registry
from hive.review_queue import family_of, load_roster, pick_reviewers


def test_alibaba_plan_registry_records_ranking_prices_without_emitting_rates():
    registry = load_registry()
    assert registry.providers["alibaba-plan"] == "B"
    expected = {
        "alibaba-plan/qwen4-max": (1.413, 4.24),
        "alibaba-plan/qwen3.8-max": (1.65, 4.951),
        "alibaba-plan/glm-5.3": (1.40, 4.40),
    }
    for key, prices in expected.items():
        entry = registry.by_key(key)
        assert entry is not None
        assert (entry.price_in, entry.price_out) == prices
        assert not entry.emit_rate
        assert "ranking only" in entry.notes
        assert entry.endpoint == ""
        assert "Endpoint:" in entry.notes

    assert registry.by_key("alibaba-plan/qwen3.8-flash") is None


def test_alibaba_plan_roster_routes_use_existing_families_and_concurrency():
    roster = load_roster()
    routes = {entry["id"]: entry for entry in roster if entry["id"].startswith("alibaba-plan-")}
    assert set(routes) == {
        "alibaba-plan-qwen4-max",
        "alibaba-plan-qwen3.8-max",
        "alibaba-plan-glm-5.3",
    }
    for entry in routes.values():
        assert entry["concurrency"] == 3
        assert entry["flags"]["provider"] is True
        assert entry["family"] == family_of(entry["model_id"])

    assert family_of("qwen38") == "alibaba"
    assert family_of("tydeus-coder") == "alibaba"
    assert family_of("Arete") == "alibaba"
    assert family_of("alibaba-plan-qwen4-max") == "alibaba"
    assert family_of("alibaba-plan-glm-5.3") == "zhipu"


def test_deepseek_is_absent_from_alibaba_plan_registry_and_roster():
    registry = load_registry()
    assert not any(entry.provider == "alibaba-plan" and "deepseek" in entry.model.lower() for entry in registry.models)
    assert not any(
        route["provider_id"] == "alibaba-plan" and "deepseek" in route["model_id"].lower() for route in load_roster()
    )


def test_every_alibaba_plan_roster_route_has_a_registry_model():
    registry = load_registry()
    routes = (entry for entry in load_roster() if entry["id"].startswith("alibaba-plan-"))

    for route in routes:
        assert registry.by_key(f"{route['provider_id']}/{route['model_id']}") is not None


def test_real_reviewer_picker_enforces_qwen_family_in_both_directions():
    roster = load_roster()
    qwen_plan_routes = {
        "alibaba-plan-qwen4-max",
        "alibaba-plan-qwen3.8-max",
    }
    plan_glm_route = "alibaba-plan-glm-5.3"

    qwen_authors = (
        "qwen38",
        "tydeus-coder",
        "Arete",
        "qwen4-max",
        "qwen3.8-max",
        "qwen3.8-flash",
    )
    for author in qwen_authors:
        picked = {route["id"] for route in pick_reviewers(author, roster=roster)}
        assert picked.isdisjoint(qwen_plan_routes)
        assert picked.isdisjoint(route["id"] for route in roster if route["family"] == "alibaba")
        assert plan_glm_route in picked

    glm_authored = {route["id"] for route in pick_reviewers("zai-org/glm-5.3", roster=roster)}
    assert qwen_plan_routes <= glm_authored
