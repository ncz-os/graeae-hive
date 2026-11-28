"""AMD TokenLab review routes: the strong DeepSeek reviewer without the direct key, and overflow (operator 2026-11-12).

Operator 2026-11-12: "use this for what we can" and "we should be using 4.1 direct". TokenLab is one metered key for
the whole fleet (20 requests a minute, USD 10 per 30 days; prices measured from usage.cost, USD per MTok in / out):

  * ``DeepSeek-V4.1-Flash`` (0.28 / 0.56): the model the direct ``deepseek-flash`` id serves (DeepSeek's pricing page,
    2026-11-12: deepseek-flash = DeepSeek-V4.1-Flash-1017), so the snapshot scores it as deepseek-flash's twin (0.864)
    and it closes the rows the merge gate holds for a top-floor approval (heavy 0.80, critical 0.85) without spending
    the direct key, which is over its monthly budget. Its roster route id is ``tokenlab-deepseek-v41``; the lower-cased
    model id is also the Freebuff seat's model id, so in-flight counts and the route circuit resolve a pin by its
    route's LAUNCH name first (``routes.launch_owners``), and the seat keeps its own 0.71 score (the score lookup is
    exact-case first: the seat's verdicts name ``deepseek-v4.1-flash``, TokenLab's ``DeepSeek-V4.1-Flash``);
  * ``DeepSeek-V4-Flash``: the older V4 weights (retired upstream as deepseek-v4-flash): not on the roster, unscored;
  * ``Qwen3.8-27B`` and ``Gemma-4-31B-IT`` (0.035 / 0.07): overflow for the local routes, asked only after them.

The snapshot (fleet-ops build_model_strength.py) gives the TokenLab ids their own rows in cost class 4, after every
free local, EIH and subscription route and before the metered APIs (class 5); the live reviewer ladder
(``review_queue.REVIEW_ORDER``, policy off) ranks every TokenLab route after the local routes, MiniMax and Muse Spark
and ahead of the direct DeepSeek and Muse Wonder rung.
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

HEAD = "f" * 40
NOW = 1_700_000_000.0
TL_DS, TL_QWEN, TL_GEMMA = "DeepSeek-V4.1-Flash", "Qwen3.8-27B", "Gemma-4-31B-IT"
TL_V4 = "DeepSeek-V4-Flash"
ROUTE_DS, ROUTE_QWEN, ROUTE_GEMMA = "tokenlab-deepseek-v41", "tokenlab-qwen3.8-27b", "tokenlab-gemma-4-31b"
SEAT = "studio-freebuff-reviewer"

#: the rows of the 2026-11-12 fleet-ops snapshot these tests read (scores from the 2026-11-07 corpus)
STRENGTH = {
    "schema_version": 1,
    "aliases": {"cerberus-reviewer": "muse-glimmer-30b", "tydeus-coder": "qwen38", "arete-27b": "qwen38"},
    "models": {
        "deepseek-flash": {"score": 0.864},
        TL_DS: {"score": 0.864},
        "muse-wonder-1.0": {"score": 0.86},
        "qwen38": {"score": 0.763},
        TL_QWEN: {"score": 0.763},
        "muse-spark-1.3-contributor": {"score": 0.744},
        "deepseek-v4.1-flash": {"score": 0.71},
        "muse-glimmer-30b": {"score": 0.64},
        "gemma4-31b": {"score": 0.449},
        TL_GEMMA: {"score": 0.449},
        "tydeus-reviewer": {"score": 0.431},
    },
    "cost": {
        "qwen38": {"class": 0},
        "muse-glimmer-30b": {"class": 0},
        "tydeus-reviewer": {"class": 1},
        "deepseek-v4.1-flash": {"class": 4},
        TL_DS: {"class": 4},
        TL_QWEN: {"class": 4},
        TL_GEMMA: {"class": 4},
        "deepseek-flash": {"class": 5},
        "muse-spark-1.3-contributor": {"class": 5},
        "muse-wonder-1.0": {"class": 5},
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
    monkeypatch.delenv("HIVE_BUDGET_OVER_FILE", raising=False)
    for name in FLOOR_ENVS:
        monkeypatch.delenv(name, raising=False)
    rp._CACHE["key"] = None
    return path


@pytest.fixture(params=["off", "on"])
def cp_policy(request, monkeypatch):
    """Both reviewer-loop policies: off is the live setting, on orders by the snapshot's cost class and strength."""
    if request.param == "on":
        monkeypatch.setenv(reviewer.CP_POLICY_ENV, "on")
    return request.param


def _meet(models, author, tier=rp.CRITICAL):
    fam = review_queue.family_of
    return rp.approvals_meet(models, tier, family_of=fam, author_families=[fam(author)])


# -- families, strength, prices --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "model,family",
    [(TL_DS, "deepseek"), (TL_V4, "deepseek"), (TL_QWEN, "alibaba"), (TL_GEMMA, "google"), (ROUTE_DS, "deepseek")],
)
def test_tokenlab_models_are_their_vendor_family(model, family):
    assert review_queue.family_of(model) == family


def test_tokenlab_deepseek_is_a_top_approval_and_never_counts_on_deepseek_work():
    assert rp.strength(TL_DS) == rp.strength("deepseek-flash") == 0.864
    # exact case first: the Freebuff seat (its verdicts name deepseek-v4.1-flash) keeps its own 0.71
    assert rp.canonical(TL_DS) == TL_DS and rp.canonical("deepseek-v4.1-flash") == "deepseek-v4.1-flash"
    assert rp.strength("deepseek-v4.1-flash") == 0.71
    # the old V4 weights are unscored: never a top approval
    assert rp.strength(TL_V4) is None and not _meet([TL_V4], "qwen38", tier=rp.HEAVY)
    assert _meet([TL_DS], "qwen38", tier=rp.HEAVY)
    assert _meet([TL_DS, "muse-spark-1.3-contributor"], "qwen38")
    assert _meet([TL_DS, "qwen38"], "muse-glimmer-30b")
    for author in ("deepseek-flash", "deepseek-v4.1-flash", TL_DS):
        assert not _meet([TL_DS], author, tier=rp.HEAVY)
    # one family: the direct and the TokenLab DeepSeek approvals are never two families
    assert not _meet([TL_DS, "deepseek-flash"], "qwen38")


def test_tokenlab_qwen_is_the_qwen_family_and_scores_like_qwen38():
    assert rp.strength(TL_QWEN) == rp.strength("qwen38") == 0.763
    assert rp.canonical(TL_QWEN) == TL_QWEN  # its own row: cost class 4, not the local route's 0
    assert rp.cost_class(TL_QWEN) == 4 and rp.cost_class("qwen38") == 0
    assert not _meet([TL_QWEN], "qwen38", tier=rp.STANDARD)
    assert not _meet([TL_QWEN], "arete-27b", tier=rp.STANDARD)


def test_the_master_registry_prices_the_tokenlab_routes():
    assert model_registry.price_for(TL_DS) == (0.28, 0.56)
    assert model_registry.price_for(TL_QWEN) == (0.035, 0.07)
    assert model_registry.price_for(TL_GEMMA) == (0.035, 0.07)
    assert model_registry.price_for("amd-tokenlab/DeepSeek-V4-Flash") == (0.14, 0.28)


def test_the_roster_carries_three_tokenlab_provider_routes():
    routes = {r["id"]: r for r in review_queue.load_roster()}
    want = {ROUTE_DS: (TL_DS, "deepseek", 3), ROUTE_QWEN: (TL_QWEN, "alibaba", 2), ROUTE_GEMMA: (TL_GEMMA, "google", 2)}
    for route_id, (model, family, concurrency) in want.items():
        row = routes[route_id]
        assert row["model_id"] == model and row["family"] == family and row["location"] == "provider"
        assert review_queue.launch_name(row) == model
        assert row["concurrency"] == concurrency
        assert not row["flags"].get("opt_in") and not row["flags"].get("first_pass")
        assert review_queue._reviewable(row, repo="graeae-hive", author_routes=set())
    # the old V4 weights are not a roster route; the TokenLab V4.1 route and the Freebuff seat share a lower-cased
    # model id but not a launch name, which is what pins resolve by first
    assert not [r for r in routes.values() if r["model_id"].lower() == TL_V4.lower()]
    assert routes[SEAT]["model_id"].lower() == TL_DS.lower()
    assert review_queue.launch_name(routes[SEAT]) != review_queue.launch_name(routes[ROUTE_DS])
    # the shared key is 20 RPM: every TokenLab child at once stays under it at the per-host cap of 2
    assert sum(r["concurrency"] for r in routes.values() if str(r["id"]).startswith("tokenlab-")) * 2 <= 20


def test_the_live_ladder_ranks_tokenlab_after_local_and_before_the_direct_key():
    rank = review_queue.review_rank
    assert rank("qwen38", "tydeus-qwen38") < rank(TL_QWEN, ROUTE_QWEN)
    assert rank("tydeus-reviewer", "tydeus-gemma26") < rank(TL_GEMMA, ROUTE_GEMMA)
    # Gemma (0.449) can only close light rows: in the live ladder it is the last resort, after every other route
    assert rank(TL_QWEN, ROUTE_QWEN) < rank("deepseek-flash", "deepseek-flash") < rank(TL_GEMMA, ROUTE_GEMMA)
    assert rank("muse-spark-1.3-contributor") < rank(TL_DS, ROUTE_DS) < rank("deepseek-flash", "deepseek-flash")
    assert rank(TL_DS, ROUTE_DS) < rank("muse-wonder-1.0", "muse-wonder-1.0")


def test_a_tokenlab_route_is_never_gated_on_the_local_engine():
    local, tl = _routes_by_id()["tydeus-qwen38"], _routes_by_id()[ROUTE_QWEN]
    assert reviewer.engine_gated(local)
    assert not reviewer.engine_gated(tl)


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
        "id": "tydeus-gemma26",
        "model_id": "tydeus-reviewer",
        "roles": ["tydeus-reviewer"],
        "family": "google",
        "location": "local",
        "provider_id": "local",
        "concurrency": 4,
        "flags": {"priority": 0, "first_pass": ["light", "standard"]},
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
        "id": "muse-wonder-1.0",
        "model_id": "muse-wonder-1.0",
        "family": "meta",
        "location": "provider",
        "provider_id": "meta",
        "concurrency": 2,
        "flags": {"priority": 0},
    },
    {
        "id": ROUTE_DS,
        "model_id": TL_DS,
        "family": "deepseek",
        "location": "provider",
        "provider_id": "amd-tokenlab",
        "concurrency": 3,
        "flags": {"priority": 0, "provider": True},
    },
    {
        "id": ROUTE_QWEN,
        "model_id": TL_QWEN,
        "family": "alibaba",
        "location": "provider",
        "provider_id": "amd-tokenlab",
        "concurrency": 2,
        "flags": {"priority": 0, "provider": True},
    },
    {
        "id": ROUTE_GEMMA,
        "model_id": TL_GEMMA,
        "family": "google",
        "location": "provider",
        "provider_id": "amd-tokenlab",
        "concurrency": 2,
        "flags": {"priority": 0, "provider": True},
    },
]

PRICES = {
    "deepseek-flash": (0.14, 0.28),
    "muse-spark-1.3-contributor": (0.1, 0.2),
    "muse-wonder-1.0": (4.0, 20.0),
    TL_DS: (0.14, 0.28),
    TL_QWEN: (0.035, 0.07),
    TL_GEMMA: (0.035, 0.07),
}


def _routes(saturated=()):
    out = cp_routes.routes_from_roster(ROSTER, price_for=lambda m: PRICES.get(m, (0.0, 0.0)))
    return [dataclasses.replace(r, in_flight=r.concurrency) if r.id in saturated else r for r in out]


def _routes_by_id():
    return {r.id: r for r in _routes()}


def _decide(verdicts, authors, tier=rp.CRITICAL, saturated=(), engine_ok=True):
    row = reviewer.ReviewRow(
        job_id="01a1d127-6760",
        delivered_head=HEAD,
        authors=list(authors),
        head_branch="hv/tokenlab-routes-20261112",
        repo="graeae-hive",
        verdicts=verdicts,
        tier=tier,
    )
    return reviewer.ReviewerLoop(mode="off").decide(row, _routes(saturated), now=NOW, engine_ok=engine_ok)


def _v(model, word="approve"):
    return reviewer.Verdict(family=review_queue.family_of(model), verdict=word, head_sha=HEAD, reviewer=model)


def _asked(decision):
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW, decision.inputs
    return decision.inputs["route"]


def test_a_held_critical_row_asks_tokenlab_deepseek_before_the_direct_key(cp_policy):
    # the live held shape: a Glimmer-authored critical row with a qwen38 approve waits for a 0.85 approval
    decision = _decide([_v("qwen38")], ["cerberus-reviewer"])
    assert decision.inputs["review_floor"] == 0.85
    assert _asked(decision) == ROUTE_DS
    # TokenLab saturated (the key's 20 RPM, the model pool): the direct key is still there
    assert _asked(_decide([_v("qwen38")], ["cerberus-reviewer"], saturated={ROUTE_DS})) == "deepseek-flash"


def test_a_held_heavy_row_asks_tokenlab_deepseek(cp_policy):
    decision = _decide([_v("muse-glimmer-30b")], ["qwen38"], tier=rp.HEAVY)
    assert decision.inputs["review_floor"] == 0.80
    assert _asked(decision) == ROUTE_DS


def test_tokenlab_deepseek_never_reviews_deepseek_work(cp_policy):
    for author in ("deepseek-flash", "deepseek-v4.1-flash"):
        asked = _asked(_decide([_v("qwen38")], [author]))
        assert asked not in (ROUTE_DS, "deepseek-flash")


def test_local_first_tokenlab_qwen_only_when_the_local_route_is_full(cp_policy):
    # a standard row authored by a non-qwen family: the local qwen38 route first
    busy = {"tydeus-gemma26", "cerberus-reviewer"}
    assert _asked(_decide([], ["deepseek-flash"], tier=rp.STANDARD, saturated=busy)) == "tydeus-qwen38"
    # the local engine has no room after authoring: its rung is gated, and the TokenLab overflow is not
    asked = _asked(_decide([], ["deepseek-flash"], tier=rp.STANDARD, saturated=busy, engine_ok=False))
    assert asked != "tydeus-qwen38"
    full = {"tydeus-gemma26", "tydeus-qwen38", "cerberus-reviewer", "muse-spark-1.3-contributor"}
    assert _asked(_decide([], ["deepseek-flash"], tier=rp.STANDARD, saturated=full)) == ROUTE_QWEN


def test_tokenlab_qwen_never_reviews_qwen_work(cp_policy):
    full = {"tydeus-gemma26", "cerberus-reviewer", "muse-spark-1.3-contributor"}
    for author in ("qwen38", "arete-27b", "tydeus-coder"):
        asked = _asked(_decide([], [author], tier=rp.STANDARD, saturated=full))
        assert asked not in (ROUTE_QWEN, "tydeus-qwen38")


def test_tokenlab_deepseek_plus_spark_closes_a_qwen_authored_critical_row():
    out = reviewer.quorum(
        [_v(TL_DS), _v("muse-spark-1.3-contributor")], HEAD, tier=rp.CRITICAL, author_families=["alibaba"]
    )
    assert out.met


def test_the_alternate_fixer_never_authors_on_a_review_only_route():
    """A fix round is an agentic loop of many calls: the shared 20-RPM key reviews, it never authors."""
    from hive.workers import doctor_remediation as dr

    roster = {r["id"]: r for r in review_queue.load_roster()}
    assert all(roster[rid]["flags"].get("review_only") for rid in (ROUTE_DS, ROUTE_QWEN, ROUTE_GEMMA))
    routes = [roster[ROUTE_DS], roster["deepseek-flash"]]
    pick = dr._alternate_fixer(routes, set(), "openai", now=NOW)
    assert pick is not None and pick["model"] == "deepseek-flash"
    assert dr._alternate_fixer([roster[ROUTE_DS], roster[ROUTE_QWEN]], set(), "openai", now=NOW) is None


def _seat_and_tokenlab():
    seat = cp_routes.route_from_roster(
        {
            "id": SEAT,
            "provider_id": "freebuff",
            "roles": [SEAT],
            "model_id": "deepseek-v4.1-flash",
            "family": "deepseek",
            "location": "seat",
            "concurrency": 1,
            "flags": {},
        },
        price_for=lambda _m: None,
    )
    tl = cp_routes.route_from_roster(
        {
            "id": ROUTE_DS,
            "provider_id": "amd-tokenlab",
            "model_id": TL_DS,
            "family": "deepseek",
            "location": "provider",
            "concurrency": 3,
            "flags": {},
        },
        price_for=lambda _m: None,
    )
    return seat, tl


def test_a_pin_resolves_by_launch_name_first_so_the_seat_and_tokenlab_never_share_load():
    seat, tl = _seat_and_tokenlab()
    owners = cp_routes.launch_owners([seat, tl])
    counts = {"deepseek-v4.1-flash": 2}
    assert cp_routes.in_flight_for(tl, counts, owners) == 2
    assert cp_routes.in_flight_for(seat, counts, owners) == 0
    assert cp_routes.in_flight_for(seat, {SEAT: 1}, owners) == 1
    # without the owners map (the old behaviour) the seat read TokenLab's children as its own
    assert cp_routes.in_flight_for(seat, counts) == 2


def test_a_route_circuit_opens_only_for_the_route_that_owns_the_pin():
    seat, tl = _seat_and_tokenlab()
    owners = cp_routes.launch_owners([seat, tl])
    opened = {"deepseek-v4.1-flash": NOW + 600}
    assert cp_routes.breaker_until(tl, opened, owners) == NOW + 600
    assert cp_routes.breaker_until(seat, opened, owners) == 0.0
    assert cp_routes.breaker_until(seat, {SEAT: NOW + 60}, owners) == NOW + 60
    # a launch name two routes share has no single owner: both keep reading it (the old behaviour)
    assert cp_routes.launch_owners([tl, dataclasses.replace(tl, id="twin")]) == {}
