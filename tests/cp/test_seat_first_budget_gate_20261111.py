"""The cp reviewer fills the free STUDIO seats first, and an over-budget model serves the hard lane only (2026-11-11).

Operator 2026-11-11 16:10Z: DeepSeek month-to-date $256.64 against the $100/month ceiling; "I would try to make more
use out of agy and freebuff to lower burn rate". Measured the hour before: the reviewer loop executed 28 Muse and 16
DeepSeek reviews and no seat review -- both seat routes were opt_in and the legacy reviewability rule refused every
seat, so only the seat daemon's own submits reached them, and it found the rows already taken.

* a seat joins the cp reviewer pick only while its daemon is live: an online agent advertising the seat capability,
  heartbeat at most 180 s old, and not naming the seat in ``metadata.seats_unavailable`` (agy quota spent);
* a live seat sorts like any route (the strength snapshot's cost class): the agy seat is the first pass on light and
  standard rows, the Freebuff seat (DeepSeek V4.1 Flash, cost class 4) before Muse/DeepSeek (class 5);
* a child pinned to a seat whose daemon is not live moves after the short reroute window;
* ``HIVE_BUDGET_OVER_FILE`` lists the models over their monthly ceiling: such a model is offered for its hard-lane
  tiers only (default heavy, critical), never to a caller without a tier (pool fall-through), and the free
  Freebuff seat model is never blocked by the metered DeepSeek entry.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive import review_queue
from hive.core import budget_gate, model_registry, role_slots
from hive.cp import gpu_slots, reviewer, routes, runner
from hive.cp.routes import Route

NOW = 1_800_000_000.0
ROSTER_PATH = Path(__file__).resolve().parents[2] / "hive" / "core" / "reviewer-roster.json"

STRENGTH = {
    "schema_version": 1,
    "aliases": {"deepseek": "deepseek-flash", "deepseek-direct": "deepseek-flash"},
    "models": {
        "gemini-3.8-flash": {"score": 0.535},
        "deepseek-v4.1-flash": {"score": 0.71},
        "muse-spark-1.3-contributor": {"score": 0.744},
        "deepseek-flash": {"score": 0.864},
    },
    "cost": {
        "gemini-3.8-flash": {"class": 2},
        "deepseek-v4.1-flash": {"class": 4},
        "muse-spark-1.3-contributor": {"class": 5},
        "deepseek-flash": {"class": 5},
    },
}

AGY_CAP = "review-seat:agy"
FB_CAP = "review-seat:freebuff"


@pytest.fixture(autouse=True)
def _policy(tmp_path, monkeypatch):
    # Keep these ranking tests independent of stop dates in the live registry.
    monkeypatch.setattr(model_registry, "off_until_active", lambda *names, **kwargs: None)
    path = tmp_path / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(path))
    monkeypatch.setenv(reviewer.CP_POLICY_ENV, "on")
    monkeypatch.delenv(budget_gate.ENV, raising=False)
    monkeypatch.setattr(reviewer, "_minimax_spent", lambda now: False)
    yield


def _over(tmp_path, monkeypatch, over):
    path = tmp_path / "budget-over.json"
    path.write_text(json.dumps({"schema_version": 1, "at": "2026-11-11T16:20:00Z", "over": over}))
    monkeypatch.setenv(budget_gate.ENV, str(path))
    return path


def _agy(in_flight=0):
    return Route(
        id="studio-agy-reviewer",
        provider="agy",
        model="gemini-3.8-flash",
        launch="studio-agy-reviewer",
        family="google",
        location="seat",
        concurrency=6,
        in_flight=in_flight,
        flags={"opt_in": True, "first_pass": ["light", "standard"], "seat": {"capability": AGY_CAP}},
    )


def _freebuff(in_flight=0):
    return Route(
        id="studio-freebuff-reviewer",
        provider="freebuff",
        model="deepseek-v4.1-flash",
        launch="studio-freebuff-reviewer",
        family="deepseek",
        location="seat",
        concurrency=1,
        in_flight=in_flight,
        flags={"opt_in": True, "seat": {"capability": FB_CAP}},
    )


def _paid():
    return [
        Route(
            id="muse-spark-1.3-contributor",
            model="muse-spark-1.3-contributor",
            family="meta",
            provider="meta",
            concurrency=4,
        ),
        Route(id="deepseek-flash", model="deepseek-flash", family="deepseek", provider="deepseek", concurrency=4),
    ]


def _agent(caps, *, age=10.0, status="online", down=()):
    return {
        "urn": "urn:agent:claude-code:studio:x",
        "status": status,
        "last_heartbeat": NOW - age,
        "capabilities": list(caps),
        "metadata": {"seats_unavailable": list(down)} if down else {"role": "seat-reviewer"},
    }


def _ids(picked):
    return [r.id for r in picked]


# ---------------------------------------------------------------- liveness


def test_a_fresh_online_seat_daemon_serves_its_capabilities():
    assert routes.live_seat_capabilities([_agent([AGY_CAP, FB_CAP, "review"])], NOW) == {AGY_CAP, FB_CAP}


@pytest.mark.parametrize(
    "agent",
    [
        _agent([AGY_CAP], age=600.0),
        _agent([AGY_CAP], status="stale"),
        _agent([AGY_CAP], down=[AGY_CAP]),
        {"status": "online", "last_heartbeat": "never", "capabilities": [AGY_CAP]},
    ],
)
def test_a_stale_offline_or_self_declared_unavailable_seat_is_not_live(agent):
    assert routes.live_seat_capabilities([agent], NOW) == frozenset()


def test_no_listing_means_no_live_seat():
    assert routes.live_seat_capabilities(None, NOW) == frozenset()


def test_the_gate_marks_only_live_seats_and_leaves_other_routes_alone():
    gated = routes.gate_seat_routes([_agy(), _freebuff(), *_paid()], {AGY_CAP})
    by_id = {r.id: r for r in gated}
    assert routes.seat_live(by_id["studio-agy-reviewer"])
    assert not routes.seat_live(by_id["studio-freebuff-reviewer"])
    assert by_id["deepseek-flash"].flags == {}
    # a mark from an earlier tick is cleared when the daemon is gone
    again = routes.gate_seat_routes(gated, set())
    assert not any(routes.seat_live(r) for r in again)


def test_bus_reads_lists_agents_once_and_a_failed_read_offers_no_seat():
    calls = []

    def fetch(base):
        calls.append(base)
        return [_agent([AGY_CAP])]

    reads = runner.BusReads([], base_url="http://bus", agents_fetcher=fetch, default_host_caps_file=False)
    assert reads.live_seat_capabilities(NOW) == {AGY_CAP}
    assert reads.live_seat_capabilities(NOW) == {AGY_CAP}
    assert calls == ["http://bus"]

    def broken(base):
        raise OSError("bus down")

    reads = runner.BusReads([], base_url="http://bus", agents_fetcher=broken, default_host_caps_file=False)
    assert reads.live_seat_capabilities(NOW) == frozenset()


# ---------------------------------------------------------------- the pick


def test_a_seat_is_never_offered_while_its_daemon_is_not_live():
    picked = reviewer.candidate_routes([_agy(), _freebuff(), *_paid()], authors=["qwen38"], now=NOW, tier="standard")
    assert not {"studio-agy-reviewer", "studio-freebuff-reviewer"} & set(_ids(picked))


def test_agy_is_the_first_pass_on_light_and_standard_rows():
    pool = routes.gate_seat_routes([_agy(), _freebuff(), *_paid()], {AGY_CAP, FB_CAP})
    for tier in ("light", "standard"):
        picked = reviewer.candidate_routes(pool, authors=["qwen38"], now=NOW, tier=tier)
        assert _ids(picked)[0] == "studio-agy-reviewer", tier


def test_freebuff_comes_before_the_metered_routes_when_agy_is_full():
    pool = routes.gate_seat_routes([_agy(in_flight=6), _freebuff(), *_paid()], {AGY_CAP, FB_CAP})
    picked = reviewer.candidate_routes(pool, authors=["qwen38"], now=NOW, tier="standard")
    assert _ids(picked)[:1] == ["studio-freebuff-reviewer"]
    assert set(_ids(picked)[1:]) == {"muse-spark-1.3-contributor", "deepseek-flash"}


def test_after_an_advisory_agy_approve_the_strong_review_is_freebuff_not_agy():
    pool = routes.gate_seat_routes([_agy(), _freebuff(), *_paid()], {AGY_CAP, FB_CAP})
    picked = reviewer.candidate_routes(pool, authors=["qwen38"], now=NOW, tier="standard", strong_only=True)
    assert _ids(picked)[0] == "studio-freebuff-reviewer"
    assert "studio-agy-reviewer" not in _ids(picked)


def test_agy_is_not_offered_on_heavy_rows():
    pool = routes.gate_seat_routes([_agy(), _freebuff(), *_paid()], {AGY_CAP, FB_CAP})
    picked = reviewer.candidate_routes(pool, authors=["qwen38"], now=NOW, tier="heavy")
    assert _ids(picked) == ["deepseek-flash"]  # 0.864 is the only model at the heavy floor (0.80)


def test_the_author_family_rule_holds_for_a_live_seat():
    pool = routes.gate_seat_routes([_agy(), _freebuff(), *_paid()], {AGY_CAP, FB_CAP})
    picked = reviewer.candidate_routes(pool, authors=["deepseek-flash"], now=NOW, tier="standard")
    assert "studio-freebuff-reviewer" not in _ids(picked)
    picked = reviewer.candidate_routes(pool, authors=["gemini-3.8-flash"], now=NOW, tier="standard")
    assert "studio-agy-reviewer" not in _ids(picked)


def test_the_doctor_pick_still_never_offers_a_seat():
    data = json.loads(ROSTER_PATH.read_text())
    roster = data["routes"] if isinstance(data, dict) else data
    for author in ("qwen38", "muse-spark-1.3-contributor", "MiniMax-M3"):
        picked = review_queue.pick_reviewers(author, roster, repo="graeae-hive")
        assert not [p["id"] for p in picked if p["id"].startswith("studio-")], author


def test_the_roster_agy_route_is_the_first_pass_with_six_slots():
    data = json.loads(ROSTER_PATH.read_text())
    agy = next(r for r in data["routes"] if r["id"] == "studio-agy-reviewer")
    assert agy["concurrency"] == 6
    assert agy["flags"]["first_pass"] == ["light", "standard"]
    assert agy["flags"]["opt_in"] is True
    assert agy["flags"]["seat"]["capability"] == AGY_CAP


# ---------------------------------------------------------------- reroute


class _Bus:
    jobs_ok = True

    def __init__(self, jobs):
        self.rows = jobs


def _uuid7(ts):
    ms = f"{int(ts * 1000):012x}"
    return f"{ms[:8]}-{ms[8:12]}-7000-8000-000000000001"


def _child(age_s, pin):
    return {
        "id": _uuid7(NOW - age_s),
        "kind": "review:build:zeroclaw",
        "status": "queued",
        "repo": "mnemos",
        "parent_job_id": "p1",
        "preferred_models": [pin],
    }


def test_a_child_on_a_seat_whose_daemon_is_gone_moves_after_the_short_window():
    pool = routes.gate_seat_routes([_agy(), _freebuff(), *_paid()], {FB_CAP})
    out = runner.reroute_stuck_reviews(
        _Bus([_child(200, "studio-agy-reviewer")]), [{"job_id": "p1", "claimed_model": "qwen38"}], pool, now=NOW, automatic=True
    )
    assert len(out) == 1 and out[0]["inputs"]["from_model"] == "studio-agy-reviewer"
    assert out[0]["inputs"]["route"] == "studio-freebuff-reviewer"


def test_an_over_budget_model_never_takes_a_reroute(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    _over(tmp_path, monkeypatch, {"deepseek-flash": {}})
    pool = routes.gate_seat_routes([_agy(), *_paid()], set())
    out = runner.reroute_stuck_reviews(
        _Bus([_child(200, "studio-agy-reviewer")]), [{"job_id": "p1", "claimed_model": "qwen38"}], pool, now=NOW, automatic=True
    )
    assert out == []  # both direct providers require reserved weekly spend


def test_a_child_on_a_live_seat_with_room_waits_for_it():
    pool = routes.gate_seat_routes([_agy(in_flight=1), *_paid()], {AGY_CAP})
    out = runner.reroute_stuck_reviews(
        _Bus([_child(200, "studio-agy-reviewer")]), [{"job_id": "p1", "claimed_model": "qwen38"}], pool, now=NOW
    )
    assert out == []


# ---------------------------------------------------------------- budget gate


def test_no_budget_file_blocks_nothing():
    assert not budget_gate.blocks("deepseek-flash", "standard")
    assert not budget_gate.blocks("deepseek-flash", None)


def test_an_over_budget_model_serves_its_hard_lane_only(tmp_path, monkeypatch):
    _over(tmp_path, monkeypatch, {"deepseek-flash": {"mtd_usd": 256.64, "ceiling_usd": 100}})
    for tier in ("light", "standard", None, ""):
        assert budget_gate.blocks("deepseek-flash", tier), tier
    for tier in ("heavy", "critical"):
        assert not budget_gate.blocks("deepseek-flash", tier), tier
    # aliases resolve through the snapshot; the free Freebuff seat model is a different model
    assert budget_gate.blocks("deepseek", "standard")
    assert budget_gate.blocks("DeepSeek-Direct", "standard")
    assert not budget_gate.blocks("deepseek-v4.1-flash", "standard")
    assert not budget_gate.blocks("muse-spark-1.3-contributor", "standard")


def test_an_entry_can_name_its_own_hard_lane(tmp_path, monkeypatch):
    _over(tmp_path, monkeypatch, {"deepseek-flash": {"hard_lane_tiers": ["critical"]}})
    assert budget_gate.blocks("deepseek-flash", "heavy")
    assert not budget_gate.blocks("deepseek-flash", "critical")


def test_an_unreadable_budget_file_blocks_nothing(tmp_path, monkeypatch):
    path = tmp_path / "budget-over.json"
    path.write_text("{not json")
    monkeypatch.setenv(budget_gate.ENV, str(path))
    assert not budget_gate.blocks("deepseek-flash", "standard")
    monkeypatch.setenv(budget_gate.ENV, str(tmp_path / "missing.json"))
    assert not budget_gate.blocks("deepseek-flash", "standard")


def test_the_reviewer_pick_skips_an_over_budget_model_below_the_hard_lane(tmp_path, monkeypatch):
    _over(tmp_path, monkeypatch, {"deepseek-flash": {"mtd_usd": 256.64}})
    picked = reviewer.candidate_routes(_paid(), authors=["qwen38"], now=NOW, tier="standard")
    assert _ids(picked) == ["muse-spark-1.3-contributor"]
    picked = reviewer.candidate_routes(_paid(), authors=["qwen38"], now=NOW, tier="heavy")
    assert _ids(picked) == ["deepseek-flash"]


def test_the_budget_file_is_reread_when_it_changes(tmp_path, monkeypatch):
    path = _over(tmp_path, monkeypatch, {"deepseek-flash": {}})
    assert budget_gate.blocks("deepseek-flash", "standard")
    path.write_text(json.dumps({"schema_version": 1, "over": {}, "note": "month rolled over"}))
    os.utime(path, ns=(path.stat().st_mtime_ns + 10**9, path.stat().st_mtime_ns + 10**9))
    assert not budget_gate.blocks("deepseek-flash", "standard")


def test_the_pool_never_falls_through_onto_an_over_budget_model(tmp_path, monkeypatch):
    role = role_slots.RoleSlot(
        name="author.local-gpu",
        capabilities=frozenset({"author"}),
        cost_class="local",
        spill_rank=10,
        hard_cap_reason="gpu_slots",
        models=("qwen38",),
        providers=("local",),
        metadata={"pool_default": True},
    )
    args = {
        "queued_at": NOW - 3600,
        "now": NOW,
        "wait_s": 900.0,
        "allowed": {"deepseek-flash", "muse-spark-1.3-contributor"},
    }
    assert gpu_slots.fallthrough_model(["qwen38", "deepseek-flash"], role, "build:zeroclaw", **args) == "deepseek-flash"
    _over(tmp_path, monkeypatch, {"deepseek-flash": {}})
    assert gpu_slots.fallthrough_model(["qwen38", "deepseek-flash"], role, "build:zeroclaw", **args) is None
    assert (
        gpu_slots.fallthrough_model(
            ["qwen38", "deepseek-flash", "muse-spark-1.3-contributor"], role, "build:zeroclaw", **args
        )
        == "muse-spark-1.3-contributor"
    )
