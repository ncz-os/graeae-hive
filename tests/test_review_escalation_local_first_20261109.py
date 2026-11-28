"""Review escalation: local reviewers first, then the APIs (operator 2026-11-09).

"GPT-OSS, then gemini, then qwen, THEN APIs". Live before the fix: 30 reviews in flight on Muse (cap 12) and 7/8 on
DeepSeek while the 12-slot local gpt-oss route had 0, because the doctor's ``_strong_first`` put every strong API
family ahead of the local routes and the cp reviewer loop ranked hosted routes first.
"""

import pytest  # noqa: E402

from hive import review_queue
from hive.workers import doctor

FIXTURE = __import__("pathlib").Path(__file__).resolve().parent / "fixtures" / "model-strength.json"


@pytest.fixture(autouse=True)
def _fleet_strength_snapshot(monkeypatch):
    from hive import review_policy

    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(FIXTURE))
    review_policy._CACHE["key"] = None


def _r(rid, model, family, location="local", **flags):
    provider = "local" if location == "local" else {"nvidia": "nvidia-eih", "meta": "meta"}.get(family, family)
    return {"id": rid, "model_id": model, "family": family, "provider_id": provider, "location": location,
            "concurrency": 4, "flags": flags}


LIVE = [
    _r("tydeus-qwen38", "qwen38", "alibaba"),
    _r("cerberus-gemma", "gemma4-31b", "google"),
    _r("tydeus-gemma26", "tydeus-reviewer", "google"),
    _r("cerberus-reviewer", "gpt-oss-20b", "openai"),
    _r("minimax-m3", "MiniMax-M3", "minimax", "provider", priority=-5),
    _r("minimax-m3-1-flash", "MiniMax-M3.1-Flash", "minimax", "provider", priority=-5),
    _r("deepseek-flash", "deepseek-flash", "deepseek", "provider"),
    _r("muse-spark-1.3-contributor", "muse-spark-1.3-contributor", "meta", "provider"),
    _r("eih-nemotron", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia", "eih", priority=-10, slow={"s": 39}),
]


def test_the_rank_table_is_local_then_the_plans_then_deepseek():
    # 2026-11-24 (operator): the plans (MiniMax, Alibaba) are the first escalation after the local routes, and hosted
    # Muse is no longer a rung (it never reviews: review_queue.never_reviews); it ranks as an unknown route.
    ranks = [review_queue.review_rank(r["model_id"], r["id"]) for r in LIVE]
    by_id = dict(zip([r["id"] for r in LIVE], ranks, strict=True))
    assert by_id["cerberus-reviewer"] < by_id["cerberus-gemma"] < by_id["tydeus-qwen38"]
    assert by_id["tydeus-qwen38"] < by_id["minimax-m3-1-flash"] < by_id["minimax-m3"]
    assert review_queue.review_rank("qwen4-max", "alibaba-plan-qwen4-max") == by_id["minimax-m3-1-flash"]
    assert by_id["minimax-m3"] < by_id["deepseek-flash"] < by_id["eih-nemotron"] == review_queue.DEFAULT_REVIEW_RANK
    assert by_id["muse-spark-1.3-contributor"] == review_queue.DEFAULT_REVIEW_RANK


def test_the_doctor_pick_asks_every_local_route_before_any_api(monkeypatch):
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    order = [r["id"] for r in doctor._escalation_order(list(reversed(LIVE)))]
    local = {"cerberus-reviewer", "cerberus-gemma", "tydeus-gemma26", "tydeus-qwen38"}
    assert set(order[:4]) == local and order[0] == "tydeus-qwen38"  # strongest local first
    assert order[4:6] == ["minimax-m3", "minimax-m3-1-flash"]  # subscription, stronger first
    assert order.index("eih-nemotron") < order.index("deepseek-flash")  # included routes precede metered ones


def test_the_doctor_pick_end_to_end_asks_only_reviewers_that_meet_the_tier(monkeypatch):
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    monkeypatch.setattr(doctor, "_codex_worker_online", lambda: False)
    job = {"repo": "graeae-hive", "result": {"files_changed": ["hive/bus/app.py"]}}  # standard
    picked = doctor._pick_routes("claude-opus-5-5", job, LIVE, lambda _r: True, lambda _r: 0, [])
    ids = [r["id"] for r in picked]
    assert ids[0] == "tydeus-qwen38"  # the one local route strong enough for standard work leads
    assert "cerberus-reviewer" not in ids and "muse-spark-1.3-contributor" not in ids
    assert "minimax-m3" in ids and "deepseek-flash" not in ids  # doctor has no claimed budget transport
    qwen_authored = doctor._pick_routes("qwen38", job, LIVE, lambda _r: True, lambda _r: 0, [])
    assert qwen_authored[0]["id"] == "minimax-m3"  # author family excluded: the cheapest eligible API next


def test_every_lane_uses_the_same_ladder_with_slow_routes_last(monkeypatch):
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    routes = list(reversed(LIVE))
    assert doctor._escalation_order(routes, lane=review_queue.LANE_HARD) == doctor._escalation_order(routes)
    ids = [r["id"] for r in doctor._escalation_order(routes)]
    assert ids.index("minimax-m3") < ids.index("eih-nemotron") < ids.index("deepseek-flash")


# ---- cp reviewer loop: fewest reviews ---------------------------------------

from hive.cp import reviewer  # noqa: E402
from hive.cp.routes import Route  # noqa: E402

HEAD = "a" * 40


def test_one_local_gpt_oss_approve_is_not_a_quorum():
    v = reviewer.Verdict(family="openai", verdict="approve", head_sha=HEAD, reviewer="gpt-oss-20b")
    assert not reviewer.quorum([v], HEAD).met
    codex = reviewer.Verdict(family="openai", verdict="approve", head_sha=HEAD, reviewer="gpt-6-luna")
    assert reviewer.quorum([codex], HEAD).basis == reviewer.QUORUM_STRONG


def test_two_local_families_make_a_quorum_without_any_api():
    a = reviewer.Verdict(family="openai", verdict="approve", head_sha=HEAD, reviewer="gpt-oss-20b")
    b = reviewer.Verdict(family="google", verdict="approve", head_sha=HEAD, reviewer="gemma4-31b")
    assert reviewer.quorum([a, b], HEAD).basis == reviewer.QUORUM_TWO_INDEPENDENT


def test_after_a_weak_local_approve_the_next_review_is_another_local_family(monkeypatch):
    monkeypatch.setattr(reviewer.review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)
    routes = [
        Route(id="gpt", model="gpt-oss-20b", family="openai", concurrency=12),
        Route(id="gemma", model="gemma4-31b", family="google", concurrency=2),
        Route(id="ds", model="deepseek-flash", family="deepseek", concurrency=8),
    ]
    row = reviewer.ReviewRow(
        job_id="j",
        delivered_head=HEAD,
        authors=["qwen38"],
        verdicts=[reviewer.Verdict(family="openai", verdict="approve", head_sha=HEAD, reviewer="gpt-oss-20b")],
    )
    decision = reviewer.ReviewerLoop().decide(row, routes, now=1_700_000_000.0)
    assert decision.inputs["route"] == "gemma"
    assert decision.inputs["second_family_for"] == ["openai"]


def test_a_refresh_is_unpinned_so_it_starts_at_the_local_coder():
    from hive.cp import live_mergetrain

    spec = live_mergetrain.refresh_spec(repo="r", branch="b", target="main", target_tip="a" * 40, job_id="j")
    assert spec["preferred_models"] is None
