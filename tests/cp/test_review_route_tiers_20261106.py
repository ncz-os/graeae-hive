"""(Order superseded 2026-11-09: local first, then APIs.) Reviews go to the fast routes first and a generic job is never pinned to one host (2026-11-06).

Evidence: all live reviews were on the local gpt-oss-20b route (median 23 min, max 113) because the
route key sorted by price (local = free) first, and the placer pinned queued review jobs to ARGOS
(eligible_hosts) so they waited behind its full worker slots while eight hosts idled.
"""

import asyncio

import pytest

from hive.cp import live_registry, reviewer
from hive.cp.live_placer import offer
from hive.cp.routes import Route

NOW = 1_700_000_000.0


def _route(rid, model, family, **kw):
    return Route(id=rid, model=model, family=family, concurrency=kw.pop("concurrency", 4), **kw)


def _flags_ok(monkeypatch):
    monkeypatch.setattr(reviewer.review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)


def test_the_local_routes_come_before_the_hosted_apis(monkeypatch):
    # Superseded 2026-11-09 (operator: "GPT-OSS, then gemini, then qwen, THEN APIs"): the fast-hosted-first
    # order sent the bulk of reviews to Muse/DeepSeek while the 12-slot local gpt-oss route idled.
    _flags_ok(monkeypatch)
    routes = [
        _route("mm", "MiniMax-M3", "minimax", price_in=0.3, price_out=1.2),
        _route("muse", "muse-spark-1.3-contributor", "meta", price_in=0.1, price_out=0.2),
        _route("qwen", "qwen38", "alibaba", price_in=0.0, price_out=0.0),
        _route("gemma", "gemma4-31b", "google", price_in=0.0, price_out=0.0),
        _route("local-gpt", "gpt-oss-20b", "openai", price_in=0.0, price_out=0.0),
        _route("ds", "deepseek-flash", "deepseek", price_in=0.15, price_out=0.6),
    ]
    order = [r.id for r in reviewer.candidate_routes(routes, authors=["claude-opus-5-5"], now=NOW)]
    assert order == ["local-gpt", "gemma", "qwen", "mm", "muse", "ds"]


def test_a_saturated_local_route_yields_to_the_next_rung(monkeypatch):
    _flags_ok(monkeypatch)
    routes = [
        _route("local-gpt", "gpt-oss-20b", "openai", price_in=0.0, price_out=0.0, in_flight=4),  # no headroom
        _route("muse", "muse-spark-1.3-contributor", "meta", price_in=0.1, price_out=0.2),
        _route("gemma", "gemma4-31b", "google", price_in=0.0, price_out=0.0),
    ]
    assert reviewer.pick_route(routes, authors=["qwen38"], now=NOW).id == "gemma"


def test_the_tier_table_ranks_unknown_models_after_every_named_rung():
    unknown = _route("x", "brand-new-model", "other")
    assert reviewer.route_tier(unknown) == reviewer.DEFAULT_ROUTE_TIER
    assert max(rank for _, rank in reviewer.ROUTE_TIERS) < reviewer.DEFAULT_ROUTE_TIER
    assert reviewer.route_tier(_route("b", "gpt-oss-20b", "openai")) < reviewer.route_tier(
        _route("a", "MiniMax-M3", "minimax")
    )


class _Client:
    def __init__(self):
        self.calls = []

    def offer(self, job_id, hosts, reason):
        self.calls.append((job_id, hosts))
        return {"ok": True}


def _entry(requirement):
    return {
        "job_id": "j1",
        "inputs": {"host": "argos", "requirement": requirement, "host_state": {"draining": False}},
        "outcome": {},
    }


# The repo runs async code without pytest-asyncio (pyproject.toml), so these drive the coroutine with asyncio.run.
def test_a_job_with_no_requirement_is_not_pinned_to_a_host():
    client = _Client()
    with pytest.raises(live_registry.Refused) as info:
        asyncio.run(offer(client, _entry({}), {}))
    assert "any_host" in str(info.value)
    assert client.calls == []


def test_a_job_with_a_hard_requirement_is_still_offered():
    client = _Client()
    asyncio.run(offer(client, _entry({"arch": "arm64"}), {}))
    assert client.calls == [("j1", ["argos"])]
