"""Freebuff jobs route to the registered seat on submit and claim."""

import pytest

from hive.bus.domain.eligibility import agent_kind_aliases, job_agent_eligible
from test_submitter_controls_20261025 import _BusCase


def agent(kind, capabilities=(), host="hydra", provider="unknown"):
    return {
        "kind": kind,
        "runtime": kind,
        "host": host,
        "capabilities": capabilities,
        "eligible_aliases": agent_kind_aliases(kind, kind),
        "cost_tier": "C",
        "provider": provider,
    }


@pytest.mark.parametrize("kind", ["freebuff", "freebuff:task"])
@pytest.mark.parametrize("kinds", [None, [], ["*"], ["zeroclaw"]])
def test_ordinary_worker_cannot_claim_freebuff(kind, kinds):
    assert not job_agent_eligible({"kind": kind, "eligible_kinds": kinds, "max_cost_tier": "C"}, agent("zeroclaw"))[0]


def test_seat_and_capability_match_and_other_constraints_remain():
    job = {"kind": "freebuff", "eligible_hosts": ["macstudio"]}
    seat = agent("freebuff", host="macstudio")
    assert job_agent_eligible(job, seat)[0]
    assert job_agent_eligible(job, agent("zeroclaw", ["freebuff"], host="macstudio"))[0]
    assert not job_agent_eligible({**job, "eligible_hosts": ["elsewhere"]}, seat)[0]
    assert not job_agent_eligible({**job, "required_capabilities": ["hard:missing"]}, seat)[0]
    assert not job_agent_eligible({**job, "eligible_kinds": ["zeroclaw"]}, seat)[0]
    assert job_agent_eligible({"kind": "docs:note", "max_cost_tier": "C"}, agent("zeroclaw"))[0]
    assert not job_agent_eligible({"kind": "docs:note"}, seat)[0]


class FreebuffBusTests(_BusCase):
    async def test_submit_pin_and_both_claim_paths(self):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "hydra")
        response = await self.client.post(
            "/v1/agents/register",
            json={"kind": "freebuff", "runtime": "freebuff", "host": "macstudio", "capabilities": ["code"]},
        )
        self.assertEqual(response.status_code, 200, response.text)
        seat = response.json()["urn"]
        job = await self._submit(submitter, kind="freebuff", eligible_hosts=["macstudio"])
        denied = await self.client.post(f"/v1/jobs/{job['id']}/claim", params={"by": worker})
        self.assertEqual(denied.status_code, 403, denied.text)
        empty = await self.client.post("/v1/jobs/next", params={"agent_urn": worker})
        self.assertEqual(empty.status_code, 204, empty.text)
        claimed = await self.client.post("/v1/jobs/next", params={"agent_urn": seat})
        self.assertEqual(claimed.status_code, 200, claimed.text)
        self.assertEqual(claimed.json()["id"], job["id"])
