"""The placer loop's live handler (2026-11-05, INBOX item 23 / TASK C).

The placer emits one `offer` per job and host; the handler turns it into
`POST /v1/admin/jobs/offer`. These tests pin the handler's own guards (lane B,
no host, draining, quarantined) and that a refusal is not a failed call.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, live_executor, live_placer, live_registry, runner

LOOP = "placer"
ACTION = "offer"


def _run(coro):
    return asyncio.run(coro)


def _entry(job_id="j1", *, host="hydra", draining=False, quarantined_until=0.0, offered_at=1_800_000_000.0):
    return {
        "job_id": job_id,
        "rule": f"placed:{host}",
        "action": ACTION,
        "tier": "automatic",
        "inputs": {
            "host": host,
            "repo": "graeae-hive",
            "host_state": {"draining": draining, "quarantined_until": quarantined_until},
        },
        "outcome": {"would_offer": True, "offered_at": offered_at},
    }


class FakeClient:
    def __init__(self, error=None):
        self.calls = []
        self.error = error
        self.actor_urn = "urn:test"

    def offer(self, job_id, hosts, reason):
        self.calls.append((job_id, tuple(hosts), reason))
        if self.error is not None:
            raise self.error
        return {"ok": True, "hosts": list(hosts)}


def test_the_placer_handler_is_registered():
    assert live_registry.handler_for(LOOP, ACTION) is live_placer.offer
    assert live_registry.has_handlers(LOOP) is True


def test_a_successful_offer_asks_the_bus_for_one_host():
    client = FakeClient()
    out = _run(live_placer.offer(client, _entry(), {}))
    assert client.calls == [("j1", ("hydra",), "placed:hydra")]
    assert out["ok"] is True


def test_a_lane_b_row_is_refused_without_a_call():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_placer.offer(client, _entry(), {"repo": "riskyeats", "head_branch": "riskyeats/x"}))
    assert str(exc.value) == bus_client.LANE_B_REASON
    assert client.calls == []


def test_an_entry_without_a_host_is_refused():
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_placer.offer(FakeClient(), _entry(host=""), {}))
    assert str(exc.value) == "no_host"


def test_a_draining_host_is_refused():
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_placer.offer(FakeClient(), _entry(draining=True), {}))
    assert str(exc.value) == "host_draining"


def test_a_quarantined_host_is_refused():
    with pytest.raises(live_registry.Refused) as exc:
        _run(
            live_placer.offer(
                FakeClient(),
                _entry(quarantined_until=1_800_000_030.0, offered_at=1_800_000_000.0),
                {},
            )
        )
    assert str(exc.value) == "host_quarantined"


def test_an_expired_quarantine_is_not_a_refusal():
    client = FakeClient()
    out = _run(
        live_placer.offer(
            client,
            _entry(quarantined_until=1_799_999_000.0, offered_at=1_800_000_000.0),
            {},
        )
    )
    assert out["ok"] is True and client.calls


def test_a_bus_refusal_maps_to_a_registry_refusal():
    client = FakeClient(error=bus_client.BusCallError("HTTP 409 /v1/admin/jobs/offer: pinned", status=409, detail="pinned"))
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_placer.offer(client, _entry(), {}))
    assert str(exc.value) == "pinned"


def test_any_other_bus_error_is_a_failure():
    client = FakeClient(error=bus_client.BusCallError("HTTP 500 /v1/admin/jobs/offer: boom", status=500))
    with pytest.raises(bus_client.BusCallError):
        _run(live_placer.offer(client, _entry(), {}))


# ── the executor: budget, refusal, and the loop's own allow-list ──────────


async def _with_db(path: str, work):
    async with runner.sqlite_connection(path) as conn:
        await runner.ensure_schema(conn)
        await conn.commit()
        return await work(conn)


def _execute(conn, entries, client):
    async def go():
        return await live_executor.execute(
            conn,
            entries,
            loop=LOOP,
            client=client,
            rows={entry["job_id"]: {} for entry in entries},
            budget=10,
            used=0,
            window_start=1_800_000_000.0 - 60,
            now=1_800_000_000.0,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )

    return go()


def test_a_live_offer_is_recorded_and_spends_one_unit(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_PLACER", ACTION)
    client = FakeClient()
    out = _run(_with_db(str(tmp_path / "cp.db"), lambda conn: _execute(conn, [_entry()], client)))
    assert out["live_executed"] == 1
    assert out["actions_in_window"] == 1
    assert client.calls[0][0] == "j1"


def test_a_handler_refusal_spends_nothing(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_PLACER", ACTION)
    client = FakeClient()
    out = _run(_with_db(str(tmp_path / "cp.db"), lambda conn: _execute(conn, [_entry(draining=True)], client)))
    assert out["live_executed"] == 0 and out["live_failed"] == 0
    assert out["live_refused"] == 1
    assert out["live_refusals"] == {"host_draining": 1}
    assert out["actions_in_window"] == 0
    assert client.calls == []


def test_the_placer_action_needs_its_own_allow_list(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_PLACER", raising=False)
    client = FakeClient()
    out = _run(_with_db(str(tmp_path / "cp.db"), lambda conn: _execute(conn, [_entry()], client)))
    assert out["live_executed"] == 0 and client.calls == []
