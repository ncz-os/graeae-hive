"""Muse Wonder as the strong reviewer the held rows wait for (operator 2026-11-12).

Operator 2026-11-12: "There is a frontier level muse above spark". ``muse-wonder-1.0`` is Meta's frontier Muse
(metered $4.00 / $20.00 per MTok, standard tier); its strength is operator-declared at 0.86 in the fleet strength
snapshot. The rows the merge gate holds ``needs_strong_review`` wait for an approval at the top floor (heavy 0.80
alone; critical 0.85 plus a second distinct non-author family at 0.74), and only deepseek-flash (over its monthly
budget) and gemini-4-argon (no roster route) met it.

Pinned here:
  * Wonder is the META family, like Spark, Ember and Glimmer: a Wonder approve and a Spark approve are one family,
    and Wonder never reviews Meta-authored work;
  * the roster carries Wonder and Gemini 4 Argon (the third strong family a Qwen- or Meta-authored critical row
    still needs) as ordinary provider review routes, priced from the master registry;
  * the reviewer loop asks, for a row that already has approvals at the head but does not meet its tier, ONLY a
    reviewer whose approve can complete it (the top floor while no counted approval reaches it, else the counting
    floor), and a family whose only approvals are advisory is not excluded (a 0.71 Freebuff DeepSeek approve no
    longer hides the 0.864 deepseek-flash route).
"""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pytest

from hive import review_policy as rp
from hive import review_queue
from hive.core import model_registry
from hive.cp import reviewer
from hive.cp import routes as cp_routes

HEAD = "e" * 40
NOW = 1_700_000_000.0
WONDER, ARGON = "muse-wonder-1.0", "gemini-4-argon"

#: scores of the 2026-11-12 snapshot (fleet-ops build_model_strength.py; Wonder from the operator overlay)
STRENGTH = {
    "schema_version": 1,
    "aliases": {"cerberus-reviewer": "muse-glimmer-30b", "muse_wonder": WONDER, "meta/muse-wonder-1.0": WONDER},
    "models": {
        "deepseek-flash": {"score": 0.864},
        ARGON: {"score": 0.861},
        WONDER: {"score": 0.86},
        "qwen38": {"score": 0.763},
        "muse-spark-1.3-contributor": {"score": 0.744},
        "deepseek-v4.1-flash": {"score": 0.71},
        "nvidia/nemotron-3-ultra-550b-a55b": {"score": 0.69},
        "mimo-v2.6-flash": {"score": 0.642},
        "muse-glimmer-30b": {"score": 0.64},
        "muse-ember-1.0": {"score": 0.64},
    },
    "cost": {
        "qwen38": {"class": 0},
        "muse-glimmer-30b": {"class": 0},
        "nvidia/nemotron-3-ultra-550b-a55b": {"class": 1},
        "deepseek-flash": {"class": 5},
        "muse-spark-1.3-contributor": {"class": 5},
        WONDER: {"class": 5},
        ARGON: {"class": 5},
    },
}

FLOOR_ENVS = [rp.floor_env_name(tier, key) for tier in rp.TIERS for key in rp.FLOOR_KEYS]


@pytest.fixture(autouse=True)
def strength(tmp_path, monkeypatch):
    path = Path(tmp_path) / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv(rp.STRENGTH_ENV, str(path))
    monkeypatch.delenv(rp.POLICY_ENV, raising=False)
    monkeypatch.delenv(reviewer.CP_POLICY_ENV, raising=False)
    for name in FLOOR_ENVS:
        monkeypatch.delenv(name, raising=False)
    rp._CACHE["key"] = None
    return path


def _meet(models, author, tier=rp.CRITICAL):
    fam = review_queue.family_of
    return rp.approvals_meet(models, tier, family_of=fam, author_families=[fam(author)])


# -- the family ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", [WONDER, "muse-wonder", "muse-ember-1.0", "muse-spark-1.3-contributor"])
def test_every_muse_model_is_the_meta_family(name):
    assert review_queue.family_of(name) == "meta"


def test_wonder_and_spark_are_one_family_never_two():
    assert not _meet([WONDER, "muse-spark-1.3-contributor"], "qwen38")
    assert not _meet([WONDER, "muse-spark-1.3-contributor"], "deepseek-flash")


def test_wonder_is_a_top_approval_with_any_other_family_at_the_second_floor():
    assert _meet([WONDER, "qwen38"], "deepseek-flash")
    assert _meet([WONDER, "qwen38"], "mimo-v2.6-flash")
    assert _meet([WONDER, ARGON], "qwen38")
    # heavy: one approval at 0.80
    assert _meet([WONDER], "qwen38", tier=rp.HEAVY)
    assert rp.reviewer_eligible(WONDER, rp.HEAVY) and rp.reviewer_eligible(WONDER, rp.CRITICAL)


@pytest.mark.parametrize("author", ["muse-spark-1.3-contributor", "cerberus-reviewer", "muse-ember-1.0"])
def test_wonder_never_counts_on_meta_authored_work(author):
    assert not _meet([WONDER, "qwen38"], author)
    assert not _meet([WONDER], author, tier=rp.HEAVY)


# -- the roster and the price ----------------------------------------------------------------------------------


def test_the_roster_carries_wonder_and_argon_as_plain_provider_review_routes():
    routes = {r["id"]: r for r in review_queue.load_roster()}
    for route_id, family in ((WONDER, "meta"), (ARGON, "google")):
        row = routes[route_id]
        assert row["model_id"] == route_id and row["family"] == family and row["location"] == "provider"
        assert review_queue.launch_name(row) == route_id
        # askable by the loop: not opt-in, not a seat, not a cheap first pass; a small burst cap
        assert not row["flags"].get("opt_in") and not row["flags"].get("first_pass")
        assert row["concurrency"] == 2
        assert review_queue._reviewable(row, repo="graeae-hive", author_routes=set())


def test_the_master_registry_prices_wonder_and_argon():
    assert model_registry.price_for(WONDER) == (4.0, 20.0)
    assert model_registry.price_for(ARGON) == (2.0, 10.0)


# -- the reviewer loop -----------------------------------------------------------------------------------------

ROSTER = [
    {
        "id": "tydeus-qwen38",
        "model_id": "qwen38",
        "family": "alibaba",
        "location": "local",
        "provider_id": "tydeus-coder",
        "concurrency": 4,
        "flags": {"priority": 0},
    },
    {
        "id": "cerberus-reviewer",
        "model_id": "muse-glimmer-30b",
        "roles": ["cerberus-reviewer"],
        "family": "meta",
        "location": "local",
        "provider_id": "local",
        "concurrency": 8,
        "flags": {"priority": 0, "first_pass": ["heavy", "critical"]},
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
    {
        "id": WONDER,
        "model_id": WONDER,
        "family": "meta",
        "location": "provider",
        "provider_id": "meta",
        "concurrency": 2,
        "flags": {"priority": 0},
    },
    {
        "id": ARGON,
        "model_id": ARGON,
        "family": "google",
        "location": "provider",
        "provider_id": "google-gemini-argon",
        "concurrency": 2,
        "flags": {"priority": 0},
    },
]

PRICES = {
    "deepseek-flash": (0.14, 0.28),
    "muse-spark-1.3-contributor": (0.1, 0.2),
    WONDER: (4.0, 20.0),
    ARGON: (2.0, 10.0),
}


def _routes(saturated=()):
    out = cp_routes.routes_from_roster(ROSTER, price_for=lambda m: PRICES.get(m, (0.0, 0.0)))
    return [dataclasses.replace(r, in_flight=r.concurrency) if r.id in saturated else r for r in out]


def _decide(verdicts, authors, tier=rp.CRITICAL, saturated=()):
    row = reviewer.ReviewRow(
        job_id="01a1c6d8-e6d4",
        delivered_head=HEAD,
        authors=list(authors),
        head_branch="hv/bl-ct-branch-sweep-20261107",
        repo="graeae-hive",
        verdicts=verdicts,
        tier=tier,
    )
    return reviewer.ReviewerLoop(mode="off").decide(row, _routes(saturated), now=NOW)


def _v(model, word="approve"):
    return reviewer.Verdict(family=review_queue.family_of(model), verdict=word, head_sha=HEAD, reviewer=model)


def _asked(decision):
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW, decision.inputs
    return decision.inputs["route"]


@pytest.fixture(params=["off", "on"])
def cp_policy(request, monkeypatch):
    """Both reviewer-loop policies: off is the live setting (no HIVE_CP_REVIEW_POLICY), on applies the floors."""
    if request.param == "on":
        monkeypatch.setenv(reviewer.CP_POLICY_ENV, "on")
    return request.param


def test_a_deepseek_authored_critical_row_with_a_qwen_approve_asks_a_top_reviewer(cp_policy):
    # before: Muse Spark (rank 6, 0.744) was asked again and again; it can never be the top approval
    route = _asked(_decide([_v("qwen38")], ["deepseek-flash"]))
    assert route in (WONDER, ARGON)
    assert _decide([_v("qwen38")], ["deepseek-flash"]).inputs["review_floor"] == 0.85


def test_a_qwen_authored_critical_row_with_a_spark_approve_asks_a_non_meta_top_reviewer(cp_policy):
    # Wonder would make Meta the top, but Meta is already the second family: DeepSeek or Argon closes the row
    assert _asked(_decide([_v("muse-spark-1.3-contributor")], ["qwen38"])) == "deepseek-flash"
    assert _asked(_decide([_v("muse-spark-1.3-contributor")], ["qwen38"], saturated={"deepseek-flash"})) == ARGON


def test_a_weak_same_family_approve_no_longer_hides_the_strong_route(cp_policy):
    # live shape (01a1c6d8): a 0.71 Freebuff DeepSeek approve and a Spark approve; deepseek-flash 0.864 is the answer
    verdicts = [_v("deepseek-v4.1-flash"), _v("muse-spark-1.3-contributor"), _v("nvidia/nemotron-3-ultra-550b-a55b")]
    decision = _decide(verdicts, ["qwen38"])
    assert _asked(decision) == "deepseek-flash"
    assert decision.inputs["second_family_for"] == ["meta"]


def test_a_meta_authored_critical_row_never_asks_wonder(cp_policy):
    for author in ("cerberus-reviewer", "muse-spark-1.3-contributor", "muse-ember-1.0"):
        assert _asked(_decide([_v("qwen38")], [author], saturated={"deepseek-flash"})) == ARGON
        assert _asked(_decide([_v("qwen38")], [author])) == "deepseek-flash"


def test_a_heavy_row_with_an_advisory_approve_asks_only_a_top_reviewer(cp_policy):
    decision = _decide([_v("muse-glimmer-30b")], ["mimo-v2.6-flash"], tier=rp.HEAVY, saturated={"deepseek-flash"})
    # live order (policy off): Wonder ranks with DeepSeek, Argon after it; with the floors on, the stronger first
    assert _asked(decision) == (WONDER if cp_policy == "off" else ARGON)
    assert decision.inputs["review_floor"] == 0.80
    # a DeepSeek-authored heavy row: Wonder, never Spark (0.744 is advisory on heavy)
    assert _asked(_decide([_v("muse-spark-1.3-contributor")], ["deepseek-flash"], tier=rp.HEAVY)) in (WONDER, ARGON)


def test_a_top_approve_asks_the_second_family_at_the_counting_floor_not_a_first_pass(cp_policy):
    decision = _decide([_v("deepseek-flash")], ["mimo-v2.6-flash"])
    route = _asked(decision)
    # Glimmer (0.64, first pass) or Nemotron (0.69) cannot be the second family; qwen38 (0.763, local) can
    assert route == "tydeus-qwen38"
    assert decision.inputs["review_floor"] == 0.74


def test_no_strong_route_left_is_reviewer_unavailable_with_the_floor_named(cp_policy):
    decision = _decide([_v("qwen38")], ["muse-spark-1.3-contributor"], saturated={"deepseek-flash", ARGON})
    assert decision.rule == reviewer.RULE_REVIEWER_UNAVAILABLE
    assert decision.inputs["review_floor"] == 0.85


def test_the_first_ask_of_a_row_without_approvals_is_unchanged(cp_policy):
    decision = _decide([], ["mimo-v2.6-flash"])
    assert "review_floor" not in decision.inputs
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW


def test_wonder_plus_qwen_closes_the_critical_row_in_the_reviewer_quorum():
    out = reviewer.quorum([_v(WONDER), _v("qwen38")], HEAD, tier=rp.CRITICAL, author_families=["deepseek"])
    assert out.met


def test_next_review_floor_helper():
    fam = review_queue.family_of
    assert rp.next_review_floor([], rp.CRITICAL, family_of=fam) is None
    assert rp.next_review_floor(["qwen38"], rp.CRITICAL, family_of=fam, author_families=["deepseek"]) == 0.85
    assert rp.next_review_floor(["deepseek-flash"], rp.CRITICAL, family_of=fam, author_families=["xiaomi"]) == 0.74
    assert rp.next_review_floor([WONDER, "qwen38"], rp.CRITICAL, family_of=fam, author_families=["deepseek"]) is None
    assert rp.next_review_floor(["muse-glimmer-30b"], rp.HEAVY, family_of=fam, author_families=["xiaomi"]) == 0.80
    assert rp.counted_families(
        ["deepseek-v4.1-flash", "muse-spark-1.3-contributor"], rp.CRITICAL, family_of=fam, author_families=["alibaba"]
    ) == {"meta"}


def test_policy_off_means_no_floor(monkeypatch):
    monkeypatch.setenv(rp.POLICY_ENV, "off")
    assert rp.next_review_floor(["qwen38"], rp.CRITICAL, family_of=review_queue.family_of) is None
