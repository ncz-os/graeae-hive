"""An infrastructure failure burns no job retry and backs the host off (2026-11-09 18:00Z item 3).

A preflight/infra failure (daemon socket, hook install, disk gate) is the HOST's
fault, not a failed work attempt:

* the job's retries stay intact -- the row returns to the queue with its full
  submitter budget ("Parking must not burn retries", 2026-11-09 18:12Z);
* the HOST is quarantined on the FIRST fault (N minutes,
  ``HIVE_CP_HOST_QUARANTINE_S``, default 300) so the row is not re-offered to
  it instantly;
* once the host keeps failing (``HIVE_CP_HOST_FAULT_ALERT_N``, default 5) an
  alert decision (``host:quarantine_alert``) is recorded.
"""

import asyncio
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "persistence_contract"))
import contract_support as cs  # noqa: E402

from hive.bus.routers import jobs as jobs_router  # noqa: E402
from hive.bus.schemas import JobUpdate  # noqa: E402
from hive.cp import host_caps, placer_bus  # noqa: E402
from hive.persistence.factory import get_hive_repository  # noqa: E402

CLAIMANT = "urn:agent:zeroclaw:minos:1111"
OTHER = "urn:agent:zeroclaw:achilles:2222"

INFRA_RESULT = {
    "failure_reason": "daemon_lost",
    "error": "daemon.sock preflight failed: ConnectionRefusedError: [Errno 111] Connection refused",
    "retryable": True,
}


def _new_repo(tmp: str):
    return get_hive_repository(backend="sqlite", db_path=str(Path(tmp) / "t.db"))


async def _seed_claimed_job(repo, now: float, job_id: str, *, claimed_by: str = CLAIMANT, max_retries: int = 2):
    async with repo.connection() as tx:
        # production gets host_caps from the CP lifecycle DDL; the reference
        # backend's CP scope is the bus file itself, so create it here.
        await host_caps.ensure_schema(tx)
        for urn in (CLAIMANT, OTHER):
            row = await (await tx.execute("SELECT 1 FROM agents WHERE urn=?", (urn,))).fetchone()
            if row is None:
                await repo.register_agent(tx, **cs.agent_fields(urn, urn.rsplit(":", 1)[-1], now))
        await repo.submit_job(tx, **cs.job_fields(job_id, claimed_by, now))
        await tx.execute(
            "UPDATE jobs SET status='claimed', claimed_by=?, claim_lease_expires_at=?, max_retries=? WHERE id=?",
            (claimed_by, now + 600, max_retries, job_id),
        )
        await tx.commit()


def test_an_infra_failure_does_not_burn_the_job_retries(monkeypatch):
    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _new_repo(tmp)
            await repo.init()
            now = time.time()
            await _seed_claimed_job(repo, now, "job-infra", max_retries=2)
            monkeypatch.setattr(jobs_router, "hive_repo", lambda: repo)
            await jobs_router.update_job(
                "job-infra",
                JobUpdate(status="failed", claimed_by=CLAIMANT, result=dict(INFRA_RESULT)),
            )
            async with repo.connection() as tx:
                row = await (
                    await tx.execute("SELECT status, retry_count FROM jobs WHERE id=?", ("job-infra",))
                ).fetchone()
            await repo.close()
            return row

    status, retry_count = asyncio.run(scenario())
    # an infrastructure attempt is not a work failure: the row re-queues and the
    # submitter's retry budget is untouched
    assert status == "queued"
    assert int(retry_count or 0) == 0


def test_a_work_failure_still_burns_a_retry(monkeypatch):
    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _new_repo(tmp)
            await repo.init()
            now = time.time()
            await _seed_claimed_job(repo, now, "job-work", max_retries=2)
            monkeypatch.setattr(jobs_router, "hive_repo", lambda: repo)
            await jobs_router.update_job(
                "job-work",
                JobUpdate(
                    status="failed",
                    claimed_by=CLAIMANT,
                    result={"failure_reason": "tests_failed", "error": "1 test failed", "retryable": True},
                ),
            )
            async with repo.connection() as tx:
                row = await (
                    await tx.execute("SELECT status, retry_count FROM jobs WHERE id=?", ("job-work",))
                ).fetchone()
            await repo.close()
            return row

    status, retry_count = asyncio.run(scenario())
    assert status == "queued"
    assert int(retry_count or 0) == 1  # an author/work failure still spends the budget


def test_the_first_host_fault_quarantines_the_host(monkeypatch):
    monkeypatch.setenv("HIVE_CP_HOST_QUARANTINE_S", "300")

    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _new_repo(tmp)
            await repo.init()
            now = time.time()
            await _seed_claimed_job(repo, now, "job-f1")
            async with repo.connection() as tx:
                out = await placer_bus.record_outcome(
                    tx,
                    job_id="job-f1",
                    claimed_by=CLAIMANT,
                    status="queued",
                    host_fault=True,
                    result=dict(INFRA_RESULT),
                    now=now,
                    mode="live",
                )
                await tx.commit()
            await repo.close()
            return out, now

    out, now = asyncio.run(scenario())
    ledger = out.get("ledger") or {}
    # the host is backed off on the FIRST fault, not only after the second
    assert ledger.get("quarantined_until") is not None
    assert float(ledger["quarantined_until"]) >= now + 290
    assert int(ledger.get("consecutive_failures") or 0) == 1


def test_an_alert_fires_after_m_faults(monkeypatch):
    monkeypatch.setenv("HIVE_CP_HOST_FAULT_ALERT_N", "3")

    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _new_repo(tmp)
            await repo.init()
            now = time.time()
            outs = []
            for i in range(3):
                await _seed_claimed_job(repo, now, f"job-a{i}")
                async with repo.connection() as tx:
                    outs.append(
                        await placer_bus.record_outcome(
                            tx,
                            job_id=f"job-a{i}",
                            claimed_by=CLAIMANT,
                            status="queued",
                            host_fault=True,
                            result=dict(INFRA_RESULT),
                            now=now,
                            mode="live",
                        )
                    )
                    await tx.commit()
            async with repo.connection() as tx:
                rows = await (
                    await tx.execute("SELECT COUNT(*) FROM decisions WHERE rule='host:quarantine_alert'")
                ).fetchone()
            await repo.close()
            return outs, int(rows[0] or 0)

    outs, alert_rows = asyncio.run(scenario())
    assert not (outs[0].get("ledger") or {}).get("alert")
    assert not (outs[1].get("ledger") or {}).get("alert")
    assert (outs[2].get("ledger") or {}).get("alert") is True
    assert alert_rows >= 1  # the alert is a recorded decision, not just a log line


def test_a_done_outcome_resets_the_ledger(monkeypatch):
    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _new_repo(tmp)
            await repo.init()
            now = time.time()
            await _seed_claimed_job(repo, now, "job-done")
            async with repo.connection() as tx:
                await placer_bus.record_outcome(
                    tx,
                    job_id="job-done",
                    claimed_by=CLAIMANT,
                    status="queued",
                    host_fault=True,
                    result=dict(INFRA_RESULT),
                    now=now,
                    mode="live",
                )
                await tx.commit()
            async with repo.connection() as tx:
                out = await placer_bus.record_outcome(
                    tx,
                    job_id="job-done",
                    claimed_by=CLAIMANT,
                    status="done",
                    host_fault=False,
                    result={"ok": True},
                    now=now + 60,
                    mode="live",
                )
                await tx.commit()
            async with repo.connection() as tx:
                row = await (
                    await tx.execute(
                        "SELECT consecutive_failures, quarantined_until FROM host_caps WHERE host='minos'"
                    )
                ).fetchone()
            await repo.close()
            return out, row

    out, row = asyncio.run(scenario())
    assert out.get("ledger") == "reset"
    assert int(row[0] or 0) == 0  # a healthy report clears the streak


def test_result_only_usage_preserves_previously_reported_token_columns(monkeypatch, tmp_path):
    async def scenario():
        repo = _new_repo(str(tmp_path))
        await repo.init()
        await _seed_claimed_job(repo, time.time(), "job-usage")
        monkeypatch.setattr(jobs_router, "hive_repo", lambda: repo)
        await jobs_router.update_job(
            "job-usage", JobUpdate(status="running", claimed_by=CLAIMANT, tokens_in=1000, tokens_out=100)
        )
        await jobs_router.update_job(
            "job-usage", JobUpdate(status="running", claimed_by=CLAIMANT, result={"tokens_in": 2000, "tokens_out": 200})
        )
        async with repo.connection() as tx:
            row = await (await tx.execute("SELECT tokens_in, tokens_out FROM jobs WHERE id=?", ("job-usage",))).fetchone()
        await repo.close()
        return tuple(row)

    assert asyncio.run(scenario()) == (1000, 100)
