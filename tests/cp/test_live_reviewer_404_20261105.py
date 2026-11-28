"""A bus 404 (the job is gone) is a refusal for the live reviewer, not a failed live action (INBOX 32)."""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, live_registry
from hive.cp.live_reviewer import submit_review


class _Gone:
    def submit_review(self, job_id, route, reason):
        raise bus_client.BusCallError("HTTP 404 /v1/admin/jobs/review: not_found", status=404, detail="not_found")


class _Boom:
    def submit_review(self, job_id, route, reason):
        raise bus_client.BusCallError("HTTP 500 /v1/admin/jobs/review: x", status=500, detail="")


ENTRY = {
    "job_id": "01a1a000-0000-7000-8000-000000000000",
    "rule": "r",
    "action": "submit_review",
    "inputs": {"route": "cerberus-reviewer", "route_family": "openai", "authors": ["deepseek-flash"]},
}


def test_404_is_a_refusal_job_gone():
    with pytest.raises(live_registry.Refused) as err:
        asyncio.run(submit_review(_Gone(), ENTRY, {"repo": "graeae-hive"}))
    assert "job_gone" in str(err.value)


def test_500_is_still_a_failure():
    with pytest.raises(bus_client.BusCallError):
        asyncio.run(submit_review(_Boom(), ENTRY, {"repo": "graeae-hive"}))
