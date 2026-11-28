"""Muse Code (`muse exec`, subscription CLI) is a PLAN rung (operator 2026-11-25).

Ladder: ... MiniMax > Muse Code > Muse API (muse-spark-1.3-contributor) > MiMo
(gated) > DeepSeek. A Muse Code review route ranks as a PLAN (with MiniMax and
the Alibaba plan), keeps family meta for the author-family rule, and is NOT
excluded by ``review_queue.never_reviews`` (which bars only the hosted Muse
prefixes muse-spark/muse-wonder/muse-ember). The bus slot ledger caps it at
learned seed 2 (with the configured ceiling of 2): ``/v1/slots/acquire`` takes
provider ``muse-code`` and returns 409 when the learned cap is full.
"""

import pytest

from hive import review_policy, review_queue
from hive.core import provider_slots
from hive.workers import doctor_review


def _entry(rid, model, family, **flags):
    return {"id": rid, "model_id": model, "family": family, "location": "provider", "flags": flags}


def test_slot_ledger_seeds_muse_code_at_two():
    assert provider_slots.DEFAULT_CAPS["muse-code"] == 2
    assert provider_slots.seeds()["muse-code"] == 2
    assert provider_slots.SLOT_ROUTES["muse-code"] == frozenset({"muse-code"})
    assert provider_slots.canonical("musecode") == "muse-code"
    assert provider_slots.canonical("muse-code") == "muse-code"
    assert provider_slots.claim_provider("muse-code", "muse-code") == "muse-code"
    assert provider_slots.claim_provider("musecode", "musecode") == "muse-code"
    # the hosted Muse ids resolve through a different account, never the muse-code ledger
    assert provider_slots.claim_provider("muse-spark-1.3-contributor", "muse_contrib") != "muse-code"
    assert provider_slots.canonical("muse-spark-1.3-contributor") != "muse-code"


def test_muse_code_ranks_as_a_plan_with_minimax():
    flash = review_queue.review_rank("MiniMax-M3.1-Flash", "minimax-m3-1-flash")
    assert review_queue.review_rank("muse-code", "muse-code") == flash
    assert review_queue.review_rank("musecode", "musecode") == flash
    assert review_queue.review_rank("muse-code") == review_queue.review_rank(
        "qwen4-max", "alibaba-plan-qwen4-max"
    )
    assert flash < review_queue.review_rank("deepseek-flash", "deepseek-flash")
    assert flash < review_queue.review_rank("muse-spark-1.3-contributor")


@pytest.mark.parametrize("model, rid", [("muse-code", "muse-code"), ("musecode", "musecode")])
def test_muse_code_is_not_hosted_muse(model, rid):
    assert not review_queue.never_reviews(model, rid)
    assert review_queue._reviewable(_entry(rid, model, "meta"), repo="graeae-hive", author_routes=set())


def test_hosted_muse_still_never_reviews():
    for model, rid in [
        ("muse-spark-1.3-contributor", "muse-spark-1.3-contributor"),
        ("muse-wonder-1.0", "meta-muse-wonder"),
        ("muse-ember-0.9", "x"),
        ("other-model", "muse-spark-route"),
    ]:
        assert review_queue.never_reviews(model, rid)


def test_muse_code_keeps_family_meta_for_the_author_family_rule():
    assert review_queue.family_of("muse-code") == "meta"
    assert review_queue.family_of("musecode") == "meta"
    picked = {
        route["id"]
        for route in review_queue.pick_reviewers("muse-code", roster=[
            _entry("muse-code", "muse-code", "meta"),
            _entry("deepseek-flash", "deepseek-flash", "deepseek"),
        ])
    }
    assert picked == {"deepseek-flash"}


def test_muse_code_route_is_a_subscription():
    assert review_policy.route_cost_class("muse-code", "muse-code") == review_policy.PLAN_ROUTE_COST_CLASS == 2
    assert review_policy.route_cost_class("musecode", "musecode") == 2
    assert review_policy.PLAN_ROUTE_PREFIXES[:1] == ("alibaba-plan",)
    assert set(review_policy.PLAN_ROUTE_PREFIXES) >= {"alibaba-plan", "muse-code", "musecode"}
    assert doctor_review.PLAN_ROUTE_PREFIXES == review_policy.PLAN_ROUTE_PREFIXES or set(
        doctor_review.PLAN_ROUTE_PREFIXES
    ) >= {"alibaba-plan", "muse-code"}


def test_the_doctor_orders_muse_code_with_the_plans(monkeypatch):
    rv = doctor_review.DoctorReviewer.__new__(doctor_review.DoctorReviewer)
    rv.doc = {}
    rv.route_in_flight = {}
    monkeypatch.setattr(
        doctor_review,
        "profile_for",
        lambda route, doc: type("P", (), {"tier": 0, "last_resort": False, "track_health": False})(),
    )
    routes = [
        {"id": "deepseek-direct", "model": "deepseek-flash", "family": "deepseek", "api_key_env": "K"},
        {"id": "muse-code", "model": "muse-code", "family": "meta", "api_key_env": "K"},
        {"id": "alibaba-plan-qwen4-max", "model": "qwen4-max", "family": "alibaba", "api_key_env": "K"},
        {"id": "minimax-m3", "model": "MiniMax-M3", "family": "minimax", "api_key_env": "K"},
    ]
    order = [r["id"] for r in sorted(routes, key=lambda r: rv._order_key(r, 0.0))]
    assert set(order[:3]) == {"muse-code", "alibaba-plan-qwen4-max", "minimax-m3"}
    assert order[-1] == "deepseek-direct"



def test_muse_code_ranks_as_a_plan_not_as_the_local_meta_route(monkeypatch):
    """Family meta, but a PLAN: rank -1 like alibaba-plan, never the local muse-glimmer rank -2 ahead of the plans."""
    rv = doctor_review.DoctorReviewer.__new__(doctor_review.DoctorReviewer)
    rv.doc = {}
    rv.route_in_flight = {}
    monkeypatch.setattr(
        doctor_review,
        "profile_for",
        lambda route, doc: type("P", (), {"tier": 0, "last_resort": False, "track_health": False})(),
    )
    rank = lambda r: rv._order_key(r, 0.0)[3]  # noqa: E731
    muse_code = {"id": "muse-code", "model": "muse-code", "family": "meta", "api_key_env": "K"}
    plan = {"id": "alibaba-plan-qwen4-max", "model": "qwen4-max", "family": "alibaba", "api_key_env": "K"}
    glimmer = {"id": "muse-glimmer-30b", "model": "muse-glimmer-30b", "family": "meta", "api_key_env": "K"}
    assert rank(muse_code) == rank(plan) == -1
    assert rank(glimmer) == -2
