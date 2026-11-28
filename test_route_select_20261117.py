from collections import Counter
from datetime import UTC, datetime

import pytest

from hive.core.model_bands import ModelBands
from hive.core.route_select import Candidate, Selector


@pytest.fixture(autouse=True)
def real_scores(monkeypatch):
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", "tests/fixtures/model-strength-20261117.json")


NOW = datetime(2026, 11, 17, 2, tzinfo=UTC).timestamp()


def route(provider, model="qwen38", **kwargs):
    return Candidate(
        id=provider, model=model, provider=provider, family=kwargs.pop("family", "qwen"), capacity=3, **kwargs
    )


def selector(routes, **kwargs):
    return Selector(routes, bands=ModelBands(), **kwargs)


def test_twelve_jobs_spread_and_respect_caps():
    routes = [route(p) for p in ("a", "b", "c", "d")]
    jobs = []
    counts = Counter()
    for i in range(12):
        result = selector(routes, jobs=jobs).select("S2", "coding", "", [], NOW, job_id=str(i))
        chosen = result[0]
        counts[chosen["provider"]] += 1
        jobs.append({"status": "running", "claimed_model": chosen["model"], "claimed_provider": chosen["provider"]})
    assert sorted(counts.values()) == [3, 3, 3, 3]
    s = selector(routes, jobs=jobs)
    assert not s.select("S2", "coding", "", [], NOW)
    assert {r["reason"] for r in s.skipped} == {"provider_at_cap"}


def test_plan_requires_lease_and_shared_cap():
    r = route("alibaba-plan", plan=True)
    s = selector([r], host="worker")
    assert not s.select("S2", "coding", "", [], NOW)
    assert s.skipped[0]["reason"] == "plan_lease_unavailable"
    for lease, reason in [
        ({"holder": "other", "expires_at": NOW + 10}, "plan_lease_other_host"),
        ({"holder": "worker", "expires_at": NOW + 10, "in_flight": 3, "capacity": 3}, "plan_lane_at_cap"),
    ]:
        s = selector([r], host="worker", plan_lease=lease)
        assert not s.select("S2", "coding", "", [], NOW)
        assert s.skipped[0]["reason"] == reason


def test_provider_slots_override_legacy_plan_count_and_cap():
    routes = [route("alibaba-plan", plan=True), route("mimo-plan", plan=True)]
    s = selector(
        routes,
        host="worker",
        plan_lease={"holder": "worker", "expires_at": NOW + 10, "in_flight": 4, "capacity": 3},
        provider_slots={"alibaba-plan": {"cap": 8, "held": 4}, "mimo-plan": {"cap": 4, "held": 4}},
    )
    (alibaba,) = s.select("S2", "coding", now=NOW)
    assert (alibaba["provider"], alibaba["capacity"], alibaba["in_flight"]) == ("alibaba-plan", 8, 4)
    assert s.skipped[0]["reason"] == "plan_lane_at_cap"


def test_plan_slots_are_available_without_a_host_lease():
    s = selector(
        [route("alibaba-plan", plan=True), route("mimo-plan", plan=True)],
        host="worker",
        plan_lease={"holder": None, "ledger_only": True},
        provider_slots={"alibaba-plan": {"cap": 4, "held": 0}, "mimo-plan": {"cap": 4, "held": 4}},
    )
    assert [r["provider"] for r in s.select("S2", "coding", now=NOW)] == ["alibaba-plan"]
    assert s.skipped[0]["reason"] == "plan_lane_at_cap"


def test_deepseek_peak_bulk_only():
    s = selector([route("deepseek", "deepseek-flash", family="deepseek")])
    assert not s.select("S1", "bulk", "", [], NOW)
    assert s.skipped[0]["reason"] == "deepseek_peak_bulk"
    assert s.select("S1", "hard", "", [], NOW)


@pytest.mark.parametrize("family,author", [("qwen", "qwen"), ("meta", "meta"), ("mimo", "qwen")])
def test_review_family(family, author):
    s = selector([route("test", family=family)])
    assert not s.select("S2", "review", author, [], NOW)


def test_escalation_only_when_empty():
    s = selector([route("a"), route("b", "deepseek-flash")])
    assert [r["id"] for r in s.select("S2", "coding", "", [], NOW)] == ["a"]
    assert [r["id"] for r in s.select("S2", "coding", "", ["a"], NOW)] == ["b"]
    assert not s.select("S1", "coding", "", ["b"], NOW)


def test_weekly_spent():
    s = selector([route("minimax", "MiniMax-M3", weekly_spent=True)])
    assert not s.select("S3", "coding", "", [], NOW)
    assert s.skipped[0]["reason"] == "minimax_weekly_spent"


@pytest.mark.parametrize(
    "fields,reason",
    [
        ({"enabled": False}, "provider_disabled"),
        ({"served": False}, "model_not_served"),
        ({"rpm": 150, "rpm_cap": 150}, "rpm_at_cap"),
        ({"daily_remaining": 0}, "daily_budget_spent"),
    ],
)
def test_availability(fields, reason):
    s = selector([route("test", **fields)])
    assert not s.select("S2", "coding", "", [], NOW)
    assert s.skipped[0]["reason"] == reason


def test_qwen_spelling_matches_alibaba_family():
    s = selector([route("a", family="alibaba")])
    assert not s.select("S2", "review", "qwen", [], NOW)
    assert s.skipped[0]["reason"] == "author_family"


def test_weights_bias_load_but_never_raise_cap():
    s = selector([route("a", in_flight=2), route("b", in_flight=1)], weights={"a": 4})
    assert s.select("S2", "coding", "", [], NOW)[0]["id"] == "a"
    s = selector([route("a", in_flight=3), route("b", in_flight=1)], weights={"a": 100})
    assert [r["id"] for r in s.select("S2", "coding", "", [], NOW)] == ["b"]


def test_tie_break_is_stable_and_varies_by_job():
    s = selector([route("a"), route("b"), route("c"), route("d")])
    choices = [s.select("S2", "coding", "", [], NOW, job_id=str(i))[0]["id"] for i in range(100)]
    assert set(choices) == {"a", "b", "c", "d"}
    assert choices == [s.select("S2", "coding", "", [], NOW, job_id=str(i))[0]["id"] for i in range(100)]


def test_queued_and_finished_jobs_do_not_consume_provider_capacity():
    s = selector(
        [route("a")],
        jobs=[
            {"status": status, "claimed_provider": "a", "claimed_model": "qwen38"}
            for status in ["queued", "done", "failed"]
        ],
    )
    assert s.select("S2", "coding", "", [], NOW)[0]["load_ratio"] == 0


def test_minimax_empty_five_hour_window_excludes_reviews(monkeypatch):
    from hive.core import minimax_budget, route_select
    from hive.cp.routes import Route

    monkeypatch.setattr(
        minimax_budget,
        "read_log_verdict",
        lambda **kwargs: {"weekly": 50, "interval": 0, "review_slots": 1, "authoring": False},
    )
    s = route_select.runtime_selector(
        lane="review",
        now=NOW,
        state={},
        routes=[Route("minimax", "MiniMax-M3", "minimax", provider="minimax", concurrency=1)],
    )
    assert not s.select("S3", "review", "alibaba", (), NOW)
    assert s.skipped[0]["reason"] == "minimax_5h_spent"


def test_review_band_selection_preserves_existing_hard_lane_budget_exception(monkeypatch):
    from hive.core import budget_gate
    from hive.cp import reviewer
    from hive.cp.routes import Route

    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(budget_gate, "blocks", lambda model, tier: tier not in ("heavy", "critical"))
    routes = [Route("deepseek", "deepseek-flash", "deepseek", provider="deepseek", concurrency=3)]
    assert reviewer.candidate_routes(routes, authors=["qwen38"], now=NOW, tier="heavy", min_strength=0.85)
