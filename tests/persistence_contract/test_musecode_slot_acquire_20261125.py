"""Muse Code slot acquire on the bus: 200 up to the cap of 2, then 409."""

import httpx
import pytest

import agent_bus
from hive.bus import deps


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "oracle", "db2"], indirect=True)
def test_slots_acquire_accepts_muse_code_and_refuses_past_cap(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/agents/register",
                json={"kind": "opencode", "host": backend.uid(), "status": "online"},
            )
            assert response.status_code == 200, response.text
            headers = {"X-Hive-Actor": response.json()["urn"]}
            ttl = dict(provider="muse-code", holder_kind="tool", host="test", ttl_s=30)

            first = await client.post("/v1/slots/acquire", headers=headers,
                                      json=dict(holder="h1", **ttl))
            second = await client.post("/v1/slots/acquire", headers=headers,
                                       json=dict(holder="h2", **ttl))
            assert first.status_code == 200, first.text
            assert second.status_code == 200, second.text
            third = await client.post("/v1/slots/acquire", headers=headers,
                                      json=dict(holder="h3", **ttl))
            assert third.status_code == 409, third.text
            assert third.json()["held"] == 2
            summary = (await client.get("/v1/slots/muse-code")).json()
            assert (summary["cap"], summary["held"], summary["free"]) == (2, 2, 0)
            for lease in (first.json()["lease_id"], second.json()["lease_id"]):
                assert (await client.post(f"/v1/slots/{lease}/release", headers=headers)).status_code == 200

    backend.run(run())
