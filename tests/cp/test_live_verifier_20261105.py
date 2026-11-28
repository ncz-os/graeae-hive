"""The live verifier: decide, refuse, submit (INBOX override item 2).

A delivered row with no verification becomes a read-only build job; the exit
is refused for lane B, an already-verified head, an open verification, no
delivery facts and no build host -- never a call.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import live_executor, live_registry, live_verifier, runner

HEAD = "a" * 40
NOW = 1_800_000_000.0


def _row(**facts):
    return {"job_id": "j1", "id": "j1", "state": "awaiting_review", "status": "needs-review", "repo": "graeae-hive", "head_branch": "hv/x", "target_branch": "main", "head_sha": HEAD, **facts}


class FakeClient:
    def __init__(self, error=None):
        self.calls = []
        self.error = error
        self.actor_urn = "urn:test"

    def submit_job(self, spec):
        self.calls.append(spec)
        if self.error:
            raise self.error
        return {"id": "build-1", "kind": spec.get("kind")}


def _entry(**overrides):
    entry = {
        "job_id": "j1",
        "rule": "verification_unsubmitted",
        "action": "submit_verification",
        "tier": "automatic",
        "inputs": {"repo": "graeae-hive", "base_branch": "main", "head_sha": HEAD, "build_hosts": ["hydra"]},
        "outcome": {},
    }
    entry["inputs"].update(overrides.pop("inputs", {}))
    entry.update(overrides)
    return entry


def test_the_handler_is_registered():
    assert live_registry.handler_for("verifier", "submit_verification") is live_verifier.submit_verification


def test_a_verification_submits_a_read_only_build():
    client = FakeClient()
    out = asyncio.run(live_verifier.submit_verification(client, _entry(), _row()))
    spec = client.calls[0]
    assert spec["kind"] == "verify:build:zeroclaw"
    assert spec["parent_job_id"] == "j1"
    assert "[verify]" in spec["description"] and "read-only" in spec["description"]
    assert spec["idempotency_key"] == f"verify-head:graeae-hive:{HEAD[:12]}"
    assert out["id"] == "build-1"


def test_lane_b_is_refused_without_a_call():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_verifier.submit_verification(client, _entry(inputs={"repo": "riskyeats"}), _row()))
    assert str(exc.value) == "lane_b_excluded"
    assert client.calls == []


def test_an_already_verified_head_is_refused():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_verifier.submit_verification(client, _entry(), _row(verified_head=HEAD)))
    assert str(exc.value) == "verified_at_head"
    assert client.calls == []


def test_an_open_verification_is_refused():
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_verifier.submit_verification(FakeClient(), _entry(), _row(verification_open=True)))
    assert str(exc.value) == "verification_open"


def test_no_build_host_is_refused():
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_verifier.submit_verification(FakeClient(), _entry(inputs={"build_hosts": []}), _row()))
    assert str(exc.value) == "no_build_hosts"


# ── the decision ─────────────────────────────────────────────────────────


class FakeBus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra", "load": {"load_1min": 1.0}}]


def _decide(rows, bus=None):
    decisions, reason = live_verifier.decide_verifier(rows, now=NOW, bus=bus)
    return decisions


def test_a_delivered_row_is_submitted_for_verification():
    decisions = _decide([_row()], FakeBus())
    assert [d["action"] for d in decisions] == ["submit_verification"]
    assert decisions[0]["tier"] == "automatic"
    assert decisions[0]["inputs"]["head_sha"] == HEAD
    assert decisions[0]["inputs"]["build_hosts"] == ["hydra"]


def test_a_verified_head_waits():
    decisions = _decide([_row(verified_head=HEAD)], FakeBus())
    assert [d["action"] for d in decisions] == ["wait"]
    assert decisions[0]["rule"] == "verified_at_head"


def test_an_open_verification_waits():
    decisions = _decide([_row(verification_open=True)], FakeBus())
    assert decisions[0]["rule"] == "verification_open"


def test_no_build_host_waits():
    decisions = _decide([_row()], None)
    assert decisions[0]["rule"] == "no_build_hosts"


def test_a_row_with_no_delivery_waits():
    decisions = _decide([{**_row(), "head_sha": ""}], FakeBus())
    assert decisions[0]["rule"] == "nothing_delivered"


def test_a_row_outside_the_delivered_states_is_ignored():
    assert _decide([{**_row(), "state": "authoring"}], FakeBus()) == []


# ── the backfill reads a finished verification child ─────────────────────


def _child(**overrides):
    child = {
        "id": "b1",
        "kind": "verify:build:zeroclaw",
        "status": "done",
        "parent_job_id": "j1",
        "description": f"[verify] read-only verification of {HEAD[:12]}. Run the suite.",
        "started_at": 5.0,
        "result": {"head_sha": HEAD, "tests_base": {"passed": 10}, "tests_head": {"passed": 10}},
    }
    child.update(overrides)
    return child


def test_the_backfill_records_the_verified_head_and_counts(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await runner.backfill_lifecycle(conn, [_row(), _child()], now=NOW)
            await conn.commit()
            async with await conn.execute("SELECT inputs_json FROM lifecycle WHERE job_id='j1'") as cur:
                return (await cur.fetchone())[0]

    facts = json.loads(asyncio.run(work()) or "{}")
    assert facts["verified_head"] == HEAD
    assert facts["tests_head"] == {"passed": 10}
    assert facts["verification_open"] is False


def test_a_finished_child_without_a_head_records_no_verified_head():
    """The description names the head the verifier ASKED for, not one the child proved."""
    child = _child(result={"tests_head": {"passed": 10}})
    facts = runner.verification_facts(_row(), child)
    assert "verified_head" not in facts
    assert facts["verification_open"] is False


def test_a_running_verification_is_open(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await runner.backfill_lifecycle(conn, [_row(), _child(status="claimed")], now=NOW)
            await conn.commit()
            async with await conn.execute("SELECT inputs_json FROM lifecycle WHERE job_id='j1'") as cur:
                return (await cur.fetchone())[0]

    facts = json.loads(asyncio.run(work()) or "{}")
    assert facts["verification_open"] is True and "verified_head" not in facts


# ── the executor's allow-list ────────────────────────────────────────────


def test_the_verifier_action_needs_its_own_allow_list(tmp_path, monkeypatch):
    client = FakeClient()

    async def work(conn):
        return await live_executor.execute(
            conn,
            [_entry()],
            loop="verifier",
            client=client,
            rows={"j1": _row()},
            budget=10,
            used=0,
            window_start=NOW - 60,
            now=NOW,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )

    async def run(path):
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            return await work(conn)

    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_VERIFIER", raising=False)
    out = asyncio.run(run(str(tmp_path / "a.db")))
    assert out["live_executed"] == 0 and client.calls == []

    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_VERIFIER", "submit_verification")
    out = asyncio.run(run(str(tmp_path / "b.db")))
    assert out["live_executed"] == 1 and client.calls


def test_the_deploy_facts_do_not_replace_the_live_verifier_decider():
    table = runner._tick_deciders(deploy_facts=lambda: {}, delivery_facts=lambda row: {})
    assert table["verifier"] is runner.decide_verifier_live


def test_the_submitted_job_names_its_submitter_and_a_build_kind():
    client = FakeClient()
    asyncio.run(live_verifier.submit_verification(client, _entry(), _row()))
    spec = client.calls[0]
    assert spec["submitter_urn"] == "urn:test"
    assert spec["eligible_kinds"] == ["zeroclaw"]
