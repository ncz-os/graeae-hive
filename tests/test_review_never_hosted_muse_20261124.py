"""Review escalation 2026-11-24 (operator): "minimax and alibaba are the first in our escalation chain before APIs";
"we are escalating to muse, which should not happen".

Hosted Muse tiers never review (the decision-logic judge keeps them); the local muse-glimmer on cerberus stays a
reviewer; every alibaba-plan-* route is a subscription ranked with MiniMax, ahead of the metered APIs; the doctor's
rotation leads with the plans.
"""

import pytest

from hive import review_policy, review_queue
from hive.workers import doctor_review


def _entry(rid, model, family, **flags):
    return {"id": rid, "model_id": model, "family": family, "location": "provider", "flags": flags}


@pytest.mark.parametrize(
    "model, rid",
    [
        ("muse-spark-1.3-contributor", "muse-spark-1.3-contributor"),
        ("muse-wonder-1.0", "meta-muse-wonder"),
        ("muse-ember-0.9", "x"),
        ("other-model", "muse-spark-route"),
    ],
)
def test_hosted_muse_never_reviews(model, rid):
    assert review_queue.never_reviews(model, rid)
    assert not review_queue._reviewable(_entry(rid, model, "meta"), repo="graeae-hive", author_routes=set())


def test_the_judge_keeps_hosted_muse():
    entry = _entry("muse-spark-1.3-contributor", "muse-spark-1.3-contributor", "meta")
    assert review_queue._reviewable(entry, repo="graeae-hive", author_routes=set(), purpose="judge")


def test_the_local_muse_glimmer_still_reviews():
    for rid, model in (("cerberus-reviewer", "muse-glimmer-30b"), ("muse-glimmer-30b", "muse-glimmer-30b")):
        assert not review_queue.never_reviews(model, rid)
        assert review_queue._reviewable(_entry(rid, model, "meta"), repo="graeae-hive", author_routes=set())


def test_hosted_muse_has_no_review_rank():
    assert review_queue.review_rank("muse-spark-1.3-contributor") == review_queue.DEFAULT_REVIEW_RANK
    assert review_queue.review_rank("muse-wonder-1.0") == review_queue.DEFAULT_REVIEW_RANK


def test_alibaba_plan_routes_rank_with_minimax_ahead_of_the_metered_apis():
    flash = review_queue.review_rank("MiniMax-M3.1-Flash", "minimax-m3-1-flash")
    for model in ("qwen4-max", "qwen3.8-max", "glm-5.3"):
        rank = review_queue.review_rank(model, f"alibaba-plan-{model}")
        assert rank == flash
        assert rank < review_queue.review_rank("deepseek-flash", "deepseek-flash")


def test_a_plan_route_is_a_subscription_whatever_its_model(monkeypatch):
    monkeypatch.setattr(review_policy, "cost_class", lambda model, now=None: 5)  # every model metered
    assert review_policy.route_cost_class("alibaba-plan-glm-5.3", "glm-5.3") == review_policy.PLAN_ROUTE_COST_CLASS == 2
    assert review_policy.route_cost_class("arcee-glm", "glm-5.3") == 5  # the metered twin keeps its class
    plan = review_policy.route_order_key("alibaba-plan-qwen4-max", "qwen4-max")
    metered = review_policy.route_order_key("deepseek-flash", "deepseek-flash")
    assert plan < metered


def test_the_doctor_rotation_leads_with_the_plans_and_puts_meta_last():
    order = doctor_review.FAMILY_ORDER
    assert order[0] == "minimax" and order[-1] == "meta"
    assert order.index("minimax") < order.index("deepseek") < order.index("nvidia")
    assert doctor_review.PLAN_ROUTE_PREFIXES[:1] == ("alibaba-plan",)
    assert set(doctor_review.PLAN_ROUTE_PREFIXES) >= {"alibaba-plan", "muse-code"}


def _reviewer():
    return doctor_review.DoctorReviewer.__new__(doctor_review.DoctorReviewer)


def test_strength_is_judged_with_the_row():
    seen = []
    rv = _reviewer()
    rv.is_strong = lambda model, *, job=None: seen.append((model, job)) or job is not None
    row = {"id": "r1", "repo": "graeae-hive"}
    assert rv._strong_for("qwen4-max", row) is True
    assert seen == [("qwen4-max", row)]


def test_a_single_argument_strength_double_is_asked_the_old_way():
    rv = _reviewer()
    rv.is_strong = lambda model: model == "MiniMax-M3"
    assert rv._strong_for("MiniMax-M3", {"id": "r1"}) is True
    assert rv._strong_for("qwen4-max", {"id": "r1"}) is False


def test_the_doctor_orders_local_glimmer_then_the_plans_then_the_metered_apis(monkeypatch):
    rv = _reviewer()
    rv.doc = {}
    rv.route_in_flight = {}
    monkeypatch.setattr(
        doctor_review,
        "profile_for",
        lambda route, doc: type("P", (), {"tier": 0, "last_resort": False, "track_health": False})(),
    )
    routes = [
        {"id": "deepseek-direct", "model": "deepseek-flash", "family": "deepseek", "api_key_env": "K"},
        {"id": "alibaba-plan-qwen4-max", "model": "qwen4-max", "family": "alibaba", "api_key_env": "K"},
        {"id": "minimax-m3", "model": "MiniMax-M3", "family": "minimax", "api_key_env": "K"},
        {"id": "cerberus-reviewer", "model": "muse-glimmer-30b", "family": "meta"},
    ]
    order = [r["id"] for r in sorted(routes, key=lambda r: rv._order_key(r, 0.0))]
    assert order == ["cerberus-reviewer", "alibaba-plan-qwen4-max", "minimax-m3", "deepseek-direct"]
