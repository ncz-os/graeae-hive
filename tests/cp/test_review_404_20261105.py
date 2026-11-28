"""INBOX 32: a stale lifecycle row (bus 404) is a refusal, not a failed action.

The reviewer canary met a lifecycle row whose job was gone: the bus answered
404, the handler raised, and the executor counted a FAILED live action and
spent one of the three hourly units plus a failure cooldown. A job that no
longer exists is nothing to act on -- a refusal.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, live_registry, live_reviewer


def _entry():
    return {
        "job_id": "j1",
        "rule": "head_match",
        "action": "submit_review",
        "tier": "automatic",
        "inputs": {"route": "cerberus-reviewer", "route_family": "openai", "authors": ["qwen38"]},
        "outcome": {},
    }


class Client:
    def __init__(self, error):
        self.error = error
        self.calls = []
        self.actor_urn = "urn:test"

    def submit_review(self, job_id, reviewer_route, reason):
        self.calls.append(job_id)
        raise self.error


def _run(client):
    return asyncio.run(live_reviewer.submit_review(client, _entry(), {}))


def test_a_detailed_not_found_is_a_gone_job_refusal():
    with pytest.raises(live_registry.Refused) as exc:
        _run(Client(bus_client.BusCallError("HTTP 404", status=404, detail="not_found")))
    assert str(exc.value) == "job_gone"


def test_a_bare_404_is_a_gone_job_refusal_too():
    """The bus has more than one 404 shape; the STATUS is the fact, not the body."""
    with pytest.raises(live_registry.Refused) as exc:
        _run(Client(bus_client.BusCallError("HTTP 404 /v1/admin/jobs/review: Job not found", status=404)))
    assert str(exc.value) == "job_gone"


def test_a_500_is_still_a_failure():
    with pytest.raises(bus_client.BusCallError):
        _run(Client(bus_client.BusCallError("HTTP 500: boom", status=500)))
