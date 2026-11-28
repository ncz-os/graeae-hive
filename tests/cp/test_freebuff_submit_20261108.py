"""Live freebuff feeder: plan -> one review:freebuff submit (operator 2026-11-08 18:10Z)."""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, freebuff_feed, live_registry, live_reviewer

LOOP = "reviewer"
ACTION = "feed_freebuff"


class FakeClient:
    actor_urn = "urn:agent:cp:test"

    def __init__(self):
        self.specs: list[dict] = []

    def submit_job(self, spec):
        self.specs.append(dict(spec))
        return {"id": "review-1"}


def _entry(parent="p1", repo="graeae-hive"):
    feed = freebuff_feed.Feed(parent_job_id=parent, repo=repo, head_branch="hv/b1", base_branch="deploy/integrate-20261017")
    decision = freebuff_feed.decisions(freebuff_feed.FeedPlan(feeds=(feed,)))[0]
    return decision


def test_the_plan_becomes_one_queued_review_job():
    client = FakeClient()
    out = asyncio.run(live_reviewer.feed_freebuff(client, _entry(), {"repo": "graeae-hive"}))
    assert out == {"id": "review-1"}
    spec = client.specs[0]
    assert spec["kind"] == "review:freebuff"
    assert spec["parent_job_id"] == "p1"
    assert spec["eligible_kinds"] == ["freebuff"]
    assert spec["idempotency_key"] == "cp-freebuff-feed:p1:hv/b1:deploy/integrate-2026101"
    assert spec["submitter_urn"] == "urn:agent:cp:test"


def test_owner_lane_and_bad_refs_are_refused_without_a_call():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.feed_freebuff(client, _entry(repo="riskyeats"), {"repo": "riskyeats"}))
    assert str(exc.value) == bus_client.LANE_B_REASON
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.feed_freebuff(client, _entry(), {"repo": "graeae-hive", "lane_b_excluded": True}))
    assert str(exc.value) == bus_client.LANE_B_REASON
    assert client.specs == []


def test_a_duplicate_review_is_a_refusal_not_a_failure():
    class Duplicate(FakeClient):
        def submit_job(self, spec):
            raise bus_client.BusCallError("HTTP 409 duplicate", status=409, detail="duplicate")

    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.feed_freebuff(Duplicate(), _entry(), {"repo": "graeae-hive"}))
    assert str(exc.value) == "freebuff_review_open"
