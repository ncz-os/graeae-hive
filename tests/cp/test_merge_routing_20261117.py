"""Tiered eligibility preserves the ordinary approved merge path."""

import asyncio
import re
import sqlite3
from pathlib import Path

import pytest

from hive.cp import bus_client, live_registry, merge_lanes, merge_queue
from hive.cp import live_mergetrain as train
from tests.cp.test_merge_lane_lease_20261116 import CAND, HEAD, Client, Port, _entry, _row


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    monkeypatch.setenv("HIVE_CP_MERGE_VERIFY_MODE", "tiered")
    for attr in ("_LANE_LEASE", "_CLEAN_CACHE", "_REFRESH_SUBMITTED"):
        monkeypatch.setattr(train, attr, {})
    monkeypatch.setattr(train, "_PORT", None)

    async def load(*args):
        return {}

    monkeypatch.setattr(merge_queue, "load", load)


def review_row(model):
    return {
        **_row("j1"),
        "review_verdict": "approve",
        "verdict_head": HEAD,
        "author_model": "gpt-6.2-astra",
        "review_model": model,
    }


@pytest.mark.parametrize("model", ["tydeus-reviewer", "qwen38", None])
def test_unscored_review_verifies_then_lands(model):
    port, client = Port(), Client()
    train.set_port(port)
    row = review_row(model)
    assert not train.tiered_review_ok(row)
    first = asyncio.run(train.merge(client, _entry("j1"), row))
    assert first["merged_tree_verification_submitted"]
    assert len(client.specs) == 1 and not port.landed
    port.suites[CAND] = True
    result = asyncio.run(train.merge(client, _entry("j1"), row))
    assert result["sha"] == CAND
    assert port.landed == [CAND] and len(client.specs) == 1


def test_qualifying_review_routes_to_queue(monkeypatch):
    from hive import review_policy, review_queue

    monkeypatch.setattr(review_policy, "strength", lambda model: 0.95)
    monkeypatch.setattr(review_queue, "family_of", lambda model: model)
    row = review_row("scored-reviewer")
    assert train.tiered_review_ok(row)

    async def queued(client, entry, actual):
        assert actual == row
        return {"queued": True}

    monkeypatch.setattr(merge_queue, "merge", queued)
    train.set_port(Port())
    assert asyncio.run(train.merge(Client(), _entry("j1"), row)) == {"queued": True}


@pytest.mark.parametrize("gate", ["approval", "review", "protected", "secret", "suite", "hold"])
def test_fallback_preserves_gates(monkeypatch, gate):
    port, client, entry = Port(), Client(), _entry("j1")
    expected = {
        "approval": "no_approval",
        "review": "no_non_author_approval",
        "protected": "protected_target",
        "secret": "secret_gate_not_clean",
        "suite": "suite_red",
        "hold": "post_merge_red",
    }[gate]
    if gate == "approval":
        entry["inputs"]["approved_by"] = ""
    elif gate == "review":
        entry["inputs"]["review_approved"] = False
    elif gate == "protected":
        entry["outcome"]["target"] = "rollout/prod"
    elif gate == "secret":
        port.secrets_clean = lambda *args: False
    elif gate == "suite":
        port.suites[HEAD] = False
    elif gate == "hold":

        async def held(*args):
            return {"hold": {"reason": "post_merge_red"}}

        monkeypatch.setattr(merge_queue, "load", held)
    train.set_port(port)
    with pytest.raises(live_registry.Refused, match=expected):
        asyncio.run(train.merge(client, entry, review_row("tydeus-reviewer")))
    assert not port.landed


def test_shipped_lane_main_survives_store_round_trip():
    path = Path(__file__).parent / "fixtures/merge-pass-policy-20261107.toml"
    lanes = merge_lanes.load_lanes_toml(path)
    with sqlite3.connect(":memory:") as conn:
        merge_lanes.sync_lanes(conn, lanes, mode="live", allow_policy_auto=list(lanes))
        stored = merge_lanes.load_lanes(conn)
    for base in ("main", "deploy/integrate-20261017"):
        decision = merge_lanes.decide_retarget({"id": "j1", "repo": "graeae-hive", "base_branch": base}, stored)
        assert decision.rule == "base_is_target"
        assert decision.outcome == "merge" and decision.target == base
    assert stored["graeae-hive"].target == "main"
    assert not stored["graeae-hive"].is_target("rollout/prod")


def test_documented_live_allowlist_includes_head_in_target_close():
    doc = (Path(__file__).parents[2] / "docs/control-plane/RUNNER.md").read_text()
    match = re.search(r"^HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN=(.+)$", doc, re.M)
    assert match, "document the standard live merge-train allow-list"
    env = {"HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN": match[1]}
    assert bus_client.loop_allows("close_supersede", env, loop="merge_train")
    assert bus_client.loop_allows("merge", env, loop="merge_train")
    assert not bus_client.loop_allows("close_supersede", {}, loop="merge_train")


def test_low_band_review_uses_verified_candidate(monkeypatch):
    from hive import review_policy

    monkeypatch.setattr(review_policy, "strength", lambda model: 0.1)
    port = Port(suites={CAND: True})
    train.set_port(port)
    row = review_row("low-band-reviewer")
    assert not train.tiered_review_ok(row)
    result = asyncio.run(train.merge(Client(), _entry("j1"), row))
    assert result["tree_verified"] and port.landed == [CAND]


def test_fallback_cas_conflict_never_reports_landing():
    port = Port(suites={CAND: True})

    def moved(*args, **kwargs):
        raise train.MergeConflict("target moved")

    port.land_candidate = moved
    train.set_port(port)
    with pytest.raises(live_registry.Refused, match="cas_conflict"):
        asyncio.run(train.merge(Client(), _entry("j1"), review_row("tydeus-reviewer")))
    assert not port.landed
