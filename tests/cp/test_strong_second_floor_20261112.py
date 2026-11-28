"""CRITICAL rows: DeepSeek at the top floor, Muse as the second family (operator 2026-11-12).

Operator 2026-11-12, asked who the strong reviewers of the rows held ``needs_strong_review`` are:
"Deepseek or higher level muse". The live snapshot scores deepseek-flash 0.864, gemini-4-argon
0.861 and muse-spark-1.3-contributor 0.744; the CRITICAL tier needed two distinct non-author
families at 0.80 with one at 0.85, and no routed model besides deepseek-flash reaches 0.80, so a
CRITICAL row could never close (measured 2026-11-12: 25 CRITICAL rows held, 8 of them with a
deepseek-flash approve at the exact head and no second family at 0.80).

The tier gains a ``second`` floor (0.74): with ``reviews`` > 1, one approval must meet ``top``
and every other counted approval must meet ``second``. The non-author-family and distinct-family
rules are unchanged, and so is every tier with one review. Each floor can be overridden per
tier with ``HIVE_REVIEW_FLOOR_<TIER>_<KEY>``.

The row shapes below are the live ones (approving models at the delivered head, author model).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hive import review_policy as rp
from hive import review_queue
from hive.cp import reviewer, runner
from hive.cp import routes as cp_routes

HEAD = "c" * 40
NOW = 1_700_000_000.0

#: the scores of the live snapshot for the models these rows name (never invented: copied from the
#: corpus-built snapshot of 2026-11-11), plus one synthetic model just below the second floor
STRENGTH = {
    "schema_version": 1,
    "aliases": {
        "cerberus-reviewer": "muse-glimmer-30b",
        "tydeus-gemma26": "tydeus-reviewer",
        "muse": "muse-spark-1.3-contributor",
    },
    "models": {
        "deepseek-flash": {"score": 0.864},
        "gemini-4-argon": {"score": 0.861},
        "qwen38": {"score": 0.763},
        "muse-spark-1.3-contributor": {"score": 0.744},
        "deepseek-v4.1-flash": {"score": 0.71},
        "nvidia/nemotron-3-ultra-550b-a55b": {"score": 0.69},
        "zai-org/glm-5.3": {"score": 0.669},
        "MiniMax-M3": {"score": 0.648},
        "mimo-v2.6-flash": {"score": 0.642},
        "muse-glimmer-30b": {"score": 0.64},
        "tydeus-reviewer": {"score": 0.431},
        "gemini-3.8-flash": {"score": 0.739},
    },
    "cost": {
        "qwen38": {"class": 0},
        "tydeus-reviewer": {"class": 1},
        "nvidia/nemotron-3-ultra-550b-a55b": {"class": 1},
        "MiniMax-M3": {"class": 2},
        "deepseek-flash": {"class": 5},
        "muse-spark-1.3-contributor": {"class": 5},
    },
}

FLOOR_ENVS = [rp.floor_env_name(tier, key) for tier in rp.TIERS for key in rp.FLOOR_KEYS]


@pytest.fixture(autouse=True)
def strength(tmp_path, monkeypatch):
    path = Path(tmp_path) / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv(rp.STRENGTH_ENV, str(path))
    monkeypatch.delenv(rp.POLICY_ENV, raising=False)
    for name in FLOOR_ENVS:
        monkeypatch.delenv(name, raising=False)
    rp._CACHE["key"] = None
    return path


def _meet(models, author, tier=rp.CRITICAL):
    fam = review_queue.family_of
    return rp.approvals_meet(models, tier, family_of=fam, author_families=[fam(author)])


def _gate(models, author, tier="critical"):
    """The merge gate on a live lifecycle row shape (``runner.needs_strong_review``)."""
    row = {
        "state": "merge_ready",
        "review_verdict": "approve",
        "delivered_head": HEAD,
        "verdict_head": HEAD,
        "complexity": tier,
        "author_model": author,
        "approve_models_at_head": list(models),
    }
    return not runner.needs_strong_review(row)


# -- the floors ------------------------------------------------------------------------------------------------


def test_critical_takes_deepseek_at_the_top_and_muse_as_the_second_family():
    f = rp.floors(rp.CRITICAL)
    assert (f["reviews"], f["top"], f["review"], f["second"]) == (2, 0.85, 0.80, 0.74)
    # every other tier keeps one review and no lower second floor
    for tier in (rp.LIGHT, rp.STANDARD, rp.HEAVY):
        assert rp.floors(tier)["reviews"] == 1
        assert rp.floors(tier)["second"] == rp.floors(tier)["review"]


# the live shapes that close once Muse counts as the second family (author, approvals at the head)
LIVE_MEETS = [
    (
        "mimo-v2.6-flash",
        ["muse-spark-1.3-contributor", "nvidia/nemotron-3-ultra-550b-a55b", "deepseek-flash", "tydeus-reviewer"],
    ),
    (
        "qwen38",
        [
            "nvidia/nemotron-3-ultra-550b-a55b",
            "muse-spark-1.3-contributor",
            "deepseek-flash",
            "cerberus-reviewer",
            "tydeus-reviewer",
        ],
    ),
    ("qwen38", ["nvidia/nemotron-3-ultra-550b-a55b", "muse-spark-1.3-contributor", "deepseek-flash"]),
]


@pytest.mark.parametrize(("author", "models"), LIVE_MEETS)
def test_the_live_critical_shapes_with_deepseek_and_muse_now_meet_the_tier(author, models):
    assert _meet(models, author)
    assert _gate(models, author)


# the live shapes that must still wait (author, approvals at the head)
LIVE_WAITS = [
    # Muse alone: nothing at the top floor
    ("qwen38", ["muse-spark-1.3-contributor"]),
    ("qwen38", ["muse-spark-1.3-contributor", "tydeus-reviewer", "nvidia/nemotron-3-ultra-550b-a55b"]),
    # DeepSeek with only a below-0.74 second family (Nemotron 0.69, Glimmer 0.64)
    ("cerberus-reviewer", ["deepseek-flash", "nvidia/nemotron-3-ultra-550b-a55b"]),
    ("muse-ember-1.0", ["deepseek-flash", "nvidia/nemotron-3-ultra-550b-a55b", "cerberus-reviewer", "tydeus-reviewer"]),
    # a Muse-authored row: the Muse family's own approve never counts
    ("muse-spark-1.3-contributor", ["deepseek-flash", "nvidia/nemotron-3-ultra-550b-a55b", "gemini-3.8-flash"]),
    # a DeepSeek-authored row: Muse cannot be the top approval
    ("deepseek-flash", ["muse-spark-1.3-contributor", "tydeus-reviewer"]),
    # nothing at the head
    ("mimo-v2.6-flash", []),
]


@pytest.mark.parametrize(("author", "models"), LIVE_WAITS)
def test_the_live_critical_shapes_without_both_still_wait(author, models):
    assert not _meet(models, author)
    if models:
        assert not _gate(models, author)


def test_an_author_family_approval_never_counts_as_the_second():
    # Muse authored it: DeepSeek + Muse is one countable family
    assert not _meet(["deepseek-flash", "muse-spark-1.3-contributor"], "muse-spark-1.3-contributor")
    # the Glimmer route is the Muse family too
    assert not _meet(["deepseek-flash", "muse-spark-1.3-contributor"], "cerberus-reviewer")


def test_a_duplicate_family_is_one_approval():
    # two DeepSeek-family models (0.864 and an alias of the same family) are one family
    assert not _meet(["deepseek-flash", "deepseek-v4.1-flash"], "qwen38")
    assert not _meet(["deepseek-flash", "deepseek"], "qwen38")


def test_a_second_family_below_the_second_floor_does_not_count():
    # 0.739 is just below 0.74
    assert not _meet(["deepseek-flash", "gemini-3.8-flash"], "qwen38")
    # Muse at 0.744 is at/above it
    assert _meet(["deepseek-flash", "muse-spark-1.3-contributor"], "qwen38")


def test_one_approval_still_needs_the_top_floor_and_two_sub_top_ones_do_not_meet():
    assert not _meet(["deepseek-flash"], "qwen38")
    # qwen38 0.763 and Muse 0.744 both clear the second floor but neither is at the top floor
    assert not _meet(["qwen38", "muse-spark-1.3-contributor"], "mimo-v2.6-flash")
    # Gemini 4 Argon (0.861) is also a top approval
    assert _meet(["gemini-4-argon", "muse-spark-1.3-contributor"], "deepseek-flash")


def test_heavy_is_unchanged_muse_alone_does_not_close_it():
    assert not _meet(["muse-spark-1.3-contributor"], "qwen38", tier=rp.HEAVY)
    assert _meet(["deepseek-flash"], "qwen38", tier=rp.HEAVY)
    assert not _gate(["muse-spark-1.3-contributor"], "qwen38", tier="heavy")
    assert rp.advisory("muse-spark-1.3-contributor", rp.HEAVY)
    assert not rp.reviewer_eligible("muse-spark-1.3-contributor", rp.HEAVY)


def test_muse_is_askable_and_not_advisory_on_critical_but_nemotron_still_is():
    assert rp.reviewer_eligible("muse-spark-1.3-contributor", rp.CRITICAL)
    assert not rp.advisory("muse-spark-1.3-contributor", rp.CRITICAL)
    assert rp.reviewer_eligible("deepseek-flash", rp.CRITICAL)
    assert not rp.reviewer_eligible("nvidia/nemotron-3-ultra-550b-a55b", rp.CRITICAL)
    assert rp.advisory("nvidia/nemotron-3-ultra-550b-a55b", rp.CRITICAL)


# -- the env overrides -----------------------------------------------------------------------------------------


def test_the_second_floor_is_env_overridable(monkeypatch):
    monkeypatch.setenv("HIVE_REVIEW_FLOOR_CRITICAL_SECOND", "0.80")
    assert rp.floors(rp.CRITICAL)["second"] == 0.80
    # back to the 2026-11-09 rule: Muse no longer counts on critical work
    assert not _meet(["deepseek-flash", "muse-spark-1.3-contributor"], "qwen38")
    assert not rp.reviewer_eligible("muse-spark-1.3-contributor", rp.CRITICAL)
    # an explicit env mapping wins over the process env
    assert rp.floors(rp.CRITICAL, env={})["second"] == 0.74


def test_every_floor_key_is_env_overridable():
    env = {
        "HIVE_REVIEW_FLOOR_HEAVY_TOP": "0.74",
        "HIVE_REVIEW_FLOOR_HEAVY_REVIEW": "0.74",
        "HIVE_REVIEW_FLOOR_CRITICAL_REVIEWS": "3",
        "HIVE_REVIEW_FLOOR_LIGHT_AUTHOR": "0.6",
    }
    assert rp.floors(rp.HEAVY, env=env)["top"] == 0.74
    assert rp.floors(rp.HEAVY, env=env)["review"] == 0.74
    assert rp.floors(rp.CRITICAL, env=env)["reviews"] == 3
    assert rp.floors(rp.LIGHT, env=env)["author"] == 0.6
    fam = review_queue.family_of
    assert rp.approvals_meet(["muse-spark-1.3-contributor"], rp.HEAVY, family_of=fam, env=env)
    assert not rp.approvals_meet(["deepseek-flash", "muse-spark-1.3-contributor"], rp.CRITICAL, family_of=fam, env=env)


@pytest.mark.parametrize("raw", ["", "  ", "abc", "nan", "1.5", "-0.1", "inf"])
def test_an_unreadable_floor_override_keeps_the_code_default(raw):
    env = {"HIVE_REVIEW_FLOOR_CRITICAL_SECOND": raw, "HIVE_REVIEW_FLOOR_CRITICAL_TOP": raw}
    assert rp.floors(rp.CRITICAL, env=env)["second"] == 0.74
    assert rp.floors(rp.CRITICAL, env=env)["top"] == 0.85


@pytest.mark.parametrize("raw", ["0", "-1", "two", "1.5"])
def test_an_unreadable_reviews_override_keeps_the_code_default(raw):
    assert rp.floors(rp.CRITICAL, env={"HIVE_REVIEW_FLOOR_CRITICAL_REVIEWS": raw})["reviews"] == 2


def test_a_second_floor_on_a_one_review_tier_changes_nothing(strength):
    env = {rp.STRENGTH_ENV: str(strength), "HIVE_REVIEW_FLOOR_HEAVY_SECOND": "0.50"}
    assert not rp.reviewer_eligible("muse-spark-1.3-contributor", rp.HEAVY, env=env)
    assert rp.advisory("muse-spark-1.3-contributor", rp.HEAVY, env=env)
    fam = review_queue.family_of
    assert not rp.approvals_meet(["muse-spark-1.3-contributor"], rp.HEAVY, family_of=fam, env=env)


# -- the merge gate never counts an approve its own reviewer withdrew --------------------------------------------


def _child(model, word, at, head=HEAD):
    return {
        "id": f"01c-{model}-{word}-{at}",
        "kind": "review:build:test",
        "parent_job_id": "01p",
        "ended_at": at,
        "result": {"verdict": {"verdict": word, "head": head, "model": model}},
    }


def test_a_later_request_changes_from_the_same_reviewer_withdraws_its_approve():
    # live shape (hv/bl-ct-route-breaker): DeepSeek and Muse approved, then both asked for changes at the same head
    parent = {"id": "01p", "result": {"head_sha": HEAD}}
    children = [
        _child("deepseek-flash", "approve", 100.0),
        _child("muse-spark-1.3-contributor", "approve", 110.0),
        _child("deepseek-flash", "request_changes", 200.0),
        _child("muse-spark-1.3-contributor", "request_changes", 210.0),
        _child("nvidia/nemotron-3-ultra-550b-a55b", "approve", 300.0),
    ]
    assert runner.approve_models_at_head(parent, children, head=HEAD) == ["nvidia/nemotron-3-ultra-550b-a55b"]
    # listing order does not matter: the newest verdict of each reviewer decides
    assert runner.approve_models_at_head(parent, list(reversed(children)), head=HEAD) == [
        "nvidia/nemotron-3-ultra-550b-a55b"
    ]


def test_an_approve_after_the_same_reviewers_request_changes_counts_and_comments_do_not_withdraw():
    parent = {"id": "01p", "result": {"head_sha": HEAD}}
    children = [
        _child("deepseek-flash", "request_changes", 100.0),
        _child("deepseek-flash", "approve", 200.0),
        _child("muse-spark-1.3-contributor", "approve", 150.0),
        _child("muse-spark-1.3-contributor", "comment", 250.0),
        # another reviewer's objection is not this rule's business (the reviewer loop's quorum owns it)
        _child("zai-org/glm-5.3", "request_changes", 300.0),
        # a request_changes on another head withdraws nothing here
        _child("muse-spark-1.3-contributor", "request_changes", 400.0, head="d" * 40),
    ]
    assert runner.approve_models_at_head(parent, children, head=HEAD) == [
        "deepseek-flash",
        "muse-spark-1.3-contributor",
    ]


# -- the ask: a critical row with a DeepSeek approve asks Muse, not "no route" -----------------------------------

ROSTER = [
    {
        "id": "tydeus-gemma26",
        "model_id": "tydeus-reviewer",
        "family": "google",
        "location": "local",
        "provider_id": "local",
        "concurrency": 4,
        "flags": {"priority": 0},
    },
    {
        "id": "eih-nemotron",
        "model_id": "nvidia/nemotron-3-ultra-550b-a55b",
        "family": "nvidia",
        "location": "eih",
        "provider_id": "eih",
        "concurrency": 2,
        "flags": {"priority": 0},
    },
    {
        "id": "deepseek-flash",
        "model_id": "deepseek-flash",
        "family": "deepseek",
        "location": "provider",
        "provider_id": "deepseek",
        "concurrency": 8,
        "flags": {"priority": 0},
    },
    {
        "id": "muse-spark-1.3-contributor",
        "model_id": "muse-spark-1.3-contributor",
        "family": "meta",
        "location": "provider",
        "provider_id": "meta",
        "concurrency": 12,
        "flags": {"priority": 0},
    },
]


def _prices(model):
    return {"deepseek-flash": (0.14, 0.28), "muse-spark-1.3-contributor": (0.1, 0.2)}.get(model, (0.0, 0.0))


def _decide(verdicts, authors=("mimo-v2.6-flash",)):
    row = reviewer.ReviewRow(
        job_id="01a1cb21-1043",
        delivered_head=HEAD,
        authors=list(authors),
        head_branch="freebuff/FB860-20261107",
        repo="graeae-hive",
        verdicts=verdicts,
        tier=rp.CRITICAL,
    )
    routes = cp_routes.routes_from_roster(ROSTER, price_for=_prices)
    return reviewer.ReviewerLoop(mode="off").decide(row, routes, now=NOW)


def _v(family, model, word="approve"):
    return reviewer.Verdict(family=family, verdict=word, head_sha=HEAD, reviewer=model)


def test_with_the_floor_policy_on_a_critical_row_asks_deepseek_first(monkeypatch):
    monkeypatch.setenv(reviewer.CP_POLICY_ENV, "on")
    decision = _decide([])
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW
    assert decision.inputs["route"] == "deepseek-flash"


def test_with_the_floor_policy_on_a_deepseek_approve_asks_muse_for_the_second_family(monkeypatch):
    monkeypatch.setenv(reviewer.CP_POLICY_ENV, "on")
    decision = _decide([_v("deepseek", "deepseek-flash")])
    # before 2026-11-12 no route above 0.80 was left: reviewer_unavailable for ever
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW
    assert decision.inputs["route"] == "muse-spark-1.3-contributor"
    assert decision.inputs["second_family_for"] == ["deepseek"]


def test_with_the_floor_policy_on_a_muse_approve_asks_deepseek_for_the_top(monkeypatch):
    monkeypatch.setenv(reviewer.CP_POLICY_ENV, "on")
    decision = _decide([_v("meta", "muse-spark-1.3-contributor")])
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW
    assert decision.inputs["route"] == "deepseek-flash"


def test_deepseek_and_muse_approves_close_a_critical_row_in_the_reviewer_quorum():
    out = reviewer.quorum(
        [_v("deepseek", "deepseek-flash"), _v("meta", "muse-spark-1.3-contributor")], HEAD, tier=rp.CRITICAL
    )
    assert out.met
    decision = _decide([_v("deepseek", "deepseek-flash"), _v("meta", "muse-spark-1.3-contributor")])
    assert decision.action == reviewer.ACT_MERGE_READY
