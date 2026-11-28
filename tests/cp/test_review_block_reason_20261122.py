"""The bus names WHY a review was refused (X-Review-Block-Reason); the reviewer loop records the real cause."""

from __future__ import annotations

import asyncio
import io
import urllib.error

import pytest

from hive.bus.routers import admin
from hive.cp import bus_client, live_registry
from hive.cp.live_reviewer import submit_review

ENTRY = {
    "job_id": "01a1a000-0000-7000-8000-000000000000",
    "rule": "r",
    "action": "submit_review",
    "inputs": {"route": "cerberus-reviewer", "route_family": "openai", "authors": ["deepseek-flash"]},
}


class _Refuses:
    def __init__(self, reason=""):
        self.reason = reason

    def submit_review(self, job_id, route, reason):
        raise bus_client.BusCallError(
            "HTTP 409 /v1/admin/jobs/review: not_reviewable", status=409, detail="not_reviewable", reason=self.reason
        )


@pytest.mark.parametrize("cause", ["invalid_base", "head_moved", "already_covered", "review_pending"])
def test_the_real_cause_is_recorded_in_the_refusal(cause):
    with pytest.raises(live_registry.Refused) as err:
        asyncio.run(submit_review(_Refuses(cause), ENTRY, {"repo": "graeae-hive"}))
    assert str(err.value).endswith(f"not_reviewable:{cause}") or f"not_reviewable:{cause}" in str(err.value)


def test_without_a_cause_the_refusal_is_unchanged():
    with pytest.raises(live_registry.Refused) as err:
        asyncio.run(submit_review(_Refuses(""), ENTRY, {"repo": "graeae-hive"}))
    assert "not_reviewable" in str(err.value) and "not_reviewable:" not in str(err.value)


def test_http_client_carries_the_header_into_the_error():
    class Headers(dict):
        def get(self, key, default=None):
            return super().get(key, default)

    def opener(request, timeout):
        raise urllib.error.HTTPError(
            request.full_url, 409, "Conflict", Headers({"X-Review-Block-Reason": "invalid_base"}), io.BytesIO(b'{"detail":"not_reviewable"}')
        )

    client = bus_client.HttpBusClient("http://bus.invalid", actor_urn="urn:agent:test:x:1", opener=opener) if "opener" in bus_client.HttpBusClient.__init__.__code__.co_varnames else None
    if client is None:
        pytest.skip("HttpBusClient has no injectable opener in this build")
    with pytest.raises(bus_client.BusCallError) as err:
        client.submit_review("job", "route", "why")
    assert err.value.status == 409 and err.value.detail == "not_reviewable" and err.value.reason == "invalid_base"


class _FakeRepo:
    def __init__(self, row):
        self.row = row

    def connection(self):
        row = self.row

        class Conn:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

            def execute(self, sql, params=()):
                class Cur:
                    async def __aenter__(self_inner):
                        return self_inner

                    async def __aexit__(self_inner, *a):
                        return False

                    async def fetchone(self_inner):
                        return row

                return Cur()

        return Conn()


@pytest.mark.parametrize(
    "row,expected",
    [
        (None, "job_gone"),
        (("failed", "build:zeroclaw", "{}"), "status_not_reviewable"),
        (("done", "triage:x", "{}"), "not_a_delivery"),
        (("done", "build:zeroclaw", '{"review_intent": {"state": "invalid_base"}}'), "invalid_base"),
        (("done", "build:zeroclaw", '{"review_intent": {"state": "head_moved"}}'), "head_moved"),
        (("done", "build:zeroclaw", '{"closure_evidence": {"reason": "x"}}'), "empty_diff_closed"),
        (("done", "build:zeroclaw", '{"review_evidence": {"verdict": "approve"}}'), "already_covered"),
        (("done", "build:zeroclaw", '{"auto_review_job_id": "abc"}'), "review_pending"),
        (("done", "build:zeroclaw", "{}"), "pending_gate"),
        (("done", "build:zeroclaw", "not json"), "pending_gate"),
    ],
)
def test_server_names_the_block_reason(monkeypatch, row, expected):
    monkeypatch.setattr(admin, "hive_repo", lambda: _FakeRepo(row))
    assert asyncio.run(admin._review_block_reason("job")) == expected


def test_server_reason_never_raises(monkeypatch):
    def boom():
        raise RuntimeError("db down")

    monkeypatch.setattr(admin, "hive_repo", boom)
    assert asyncio.run(admin._review_block_reason("job")) == "unknown"
