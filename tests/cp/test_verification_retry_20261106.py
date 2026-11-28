"""Failed builds must leave the in-flight state and retry finitely."""

import asyncio

import pytest

from hive.cp import live_registry, live_verifier, runner
from tests.cp.test_live_verifier_20261105 import HEAD, NOW, FakeBus, FakeClient, _child, _entry, _row


@pytest.mark.parametrize("status", ["failed", "failed_completion", "cancelled", "dead-letter"])
def test_terminal_verification_is_not_open(status):
    facts = runner.verification_facts(_row(), _child(status=status, finished_at=NOW))
    assert facts["verification_open"] is False
    assert facts["verification_failed"] is True
    assert "verified_head" not in facts


@pytest.mark.parametrize("attempts", [1, 2])
def test_failed_build_backoff(attempts):
    row = _row(
        verification_attempts=attempts, verification_failed=True, verification_finished_at=NOW, verification_head=HEAD
    )
    entries, _ = live_verifier.decide_verifier([row], now=NOW + 299, bus=FakeBus())
    assert entries[0]["rule"] == "verification_backoff"
    assert entries[0]["outcome"]["retry_at"] == NOW + 300 * 2 ** (attempts - 1)
    entries, _ = live_verifier.decide_verifier([row], now=NOW + 601, bus=FakeBus())
    assert entries[0]["action"] == "submit_verification"


def test_exhausted_builds_ask_a_precise_question():
    row = _row(verification_attempts=3, verification_failed=True, verification_head=HEAD)
    entries, _ = live_verifier.decide_verifier([row], now=NOW, bus=FakeBus())
    assert entries[0]["action"] == "ask_human"
    assert "j1" in entries[0]["outcome"]["human"]
    assert HEAD in entries[0]["outcome"]["human"]


def test_handler_independently_refuses_exhaustion():
    client = FakeClient()
    with pytest.raises(live_registry.Refused, match="verification_exhausted"):
        asyncio.run(
            live_verifier.submit_verification(
                client, _entry(), _row(verification_attempts=3, verification_failed=True, verification_head=HEAD)
            )
        )
    assert not client.calls


def test_retry_has_distinct_stable_idempotency_key():
    row = _row(verification_attempts=1, verification_failed=True, verification_head=HEAD)
    first = live_verifier.verification_spec(row, head=HEAD, base="main", repo="graeae-hive")
    second = live_verifier.verification_spec(row, head=HEAD, base="main", repo="graeae-hive")
    assert first["idempotency_key"] == second["idempotency_key"]
    assert first["idempotency_key"] != f"verify:j1:{HEAD[:12]}"


def test_backfill_counts_failed_attempts_at_current_head(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            children = [
                _child(id=f"v{i}", status="failed", started_at=NOW - i, finished_at=NOW - i, result={})
                for i in range(3)
            ]
            await runner.backfill_lifecycle(conn, [_row(), *children], now=NOW)
            rows = await runner.lifecycle_rows(conn)
            return next(r for r in rows if r["job_id"] == "j1")

    row = asyncio.run(work())
    assert row["verification_attempts"] == 3
    entries, _ = live_verifier.decide_verifier([row], now=NOW, bus=FakeBus())
    assert entries[0]["action"] == "ask_human"


def test_retry_history_survives_partial_bus_listing(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            for i in range(3):
                child = _child(id=f"v{i}", status="failed", started_at=NOW + i, finished_at=NOW + i, result={})
                await runner.backfill_lifecycle(conn, [_row(), child], now=NOW + i)
            rows = await runner.lifecycle_rows(conn)
            return next(r for r in rows if r["job_id"] == "j1")

    row = asyncio.run(work())
    assert row["verification_attempts"] == 3


def test_backoff_uses_bus_ended_at_not_start_time():
    child = _child(status="failed", started_at=NOW - 3600, ended_at=NOW)
    facts = runner.verification_facts(_row(), child)
    assert facts["verification_finished_at"] == NOW


def test_worker_instructions_pin_the_full_delivered_head():
    spec = live_verifier.verification_spec(_row(), head=HEAD, base="main", repo="graeae-hive")
    assert HEAD in spec["description"]
