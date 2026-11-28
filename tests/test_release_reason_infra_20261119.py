"""A release_reason=infra_release keeps the job's retry budget (2026-11-19).

A worker that claims a job but cannot start it — daemon preflight failed,
every ladder rung full, host paused — returns it to the queue with an explicit
``release_reason`` of ``infra_release``. Those releases are infrastructure
skips, not failed attempts, so they do not consume the submitter's retry
budget, while failed-status retries and expiry still spend it.

Verified current production behaviour: a claimed->queued release sends
``status="queued"`` (no failed-status auto-retry), so ``retry_count`` is not
advanced in the release path itself. The fix makes that explicit and keeps it
for infra releases, while every existing caller that sends no reason is left
exactly as before.

Covered here (sqlite reference backend, isolated per-test repositories):

* the explicit field (``release_reason="infra_release"``) on a claimed->queued
  release does not advance ``retry_count``;
* the additive form ``infra_release:<detail>`` is recognised and stamped;
* the same token in ``result.worker_error`` is recognised (legacy result shape);
* an existing caller that sends NO reason gets exactly the old behaviour
  (release keeps the counter);
* a failed-status write still spends the budget (auto-retry);
* repeated infra releases never exhaust the budget, and a subsequent real
  failure still spends it once.

No module-level database handles are kept between tests; each scenario builds
its own temporary sqlite repository and closes it.
"""

from __future__ import annotations

import asyncio
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "persistence_contract"))
import contract_support as cs  # noqa: E402

from hive.bus.routers import jobs as jobs_router  # noqa: E402
from hive.bus.schemas import JobUpdate  # noqa: E402
from hive.persistence.factory import get_hive_repository  # noqa: E402

CLAIMANT = "urn:agent:zeroclaw:minos:1111"
OTHER = "urn:agent:zeroclaw:achilles:2222"


def _repo(tmp: str):
    return get_hive_repository(backend="sqlite", db_path=str(Path(tmp) / "budget.db"))


async def _seed_claimed(repo, job_id: str, now: float, *, max_retries: int = 2, retry_count: int = 0) -> None:
    async with repo.connection() as tx:
        for urn in (CLAIMANT, OTHER):
            row = await (await tx.execute("SELECT 1 FROM agents WHERE urn=?", (urn,))).fetchone()
            if row is None:
                await repo.register_agent(tx, **cs.agent_fields(urn, urn.rsplit(":", 1)[-1], now))
        await repo.submit_job(tx, **cs.job_fields(job_id, CLAIMANT, now))
        await tx.execute(
            "UPDATE jobs SET status='claimed', claimed_by=?, claim_lease_expires_at=?, "
            "max_retries=?, retry_count=? WHERE id=?",
            (CLAIMANT, now + 600, max_retries, retry_count, job_id),
        )
        await tx.commit()


async def _row(repo, job_id: str) -> tuple:
    async with repo.connection() as tx:
        row = await (await tx.execute("SELECT status, retry_count FROM jobs WHERE id=?", (job_id,))).fetchone()
    await repo.close()
    return tuple(row)


async def _patch(repo, job_id: str, update: JobUpdate) -> dict:
    return await jobs_router.update_job(job_id, update)


# --- isolated hive_repo patch: no pytest fixture coupling, restored per test ---
import contextlib  # noqa: E402


@contextlib.contextmanager
def _patched_hive_repo(repo):
    original = jobs_router.hive_repo
    jobs_router.hive_repo = lambda: repo
    try:
        yield
    finally:
        jobs_router.hive_repo = original


def _run(job_id: str, update: JobUpdate, *, max_retries: int = 2, retry_count: int = 0, seed_result: dict | None = None):
    """One isolated scenario: seed a claimed row, apply the PATCH, read back."""

    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _repo(tmp)
            await repo.init()
            now = time.time()
            await _seed_claimed(repo, job_id, now, max_retries=max_retries, retry_count=retry_count)
            if seed_result is not None:
                import json as _json

                async with repo.connection() as tx:
                    await tx.execute("UPDATE jobs SET result=? WHERE id=?", (_json.dumps(seed_result), job_id))
                    await tx.commit()
            with _patched_hive_repo(repo):
                await _patch(repo, job_id, update)
                async with repo.connection() as tx:
                    row = await (
                        await tx.execute("SELECT status, retry_count, result FROM jobs WHERE id=?", (job_id,))
                    ).fetchone()
            await repo.close()
            return tuple(row)

    return asyncio.run(scenario())


def test_explicit_release_reason_preserves_the_budget():
    status, retry_count, result = _run(
        "job-budget-1",
        JobUpdate(
            status="queued",
            claimed_by=CLAIMANT,
            result={"worker_error": "daemon preflight failed"},
            release_reason="infra_release",
        ),
    )
    assert status == "queued"
    assert int(retry_count or 0) == 0
    # The reason is persisted inside the row's result JSON (review round 1:
    # extracted but never stamped -- the stamped value must be present, not
    # merely logged).
    assert result is not None and "infra_release" in result
    import json as _json

    parsed = _json.loads(result)
    assert parsed.get("last_release_reason") == "infra_release"


def test_release_reason_with_detail_preserves_the_budget_and_stamps_it():
    status, retry_count, result = _run(
        "job-budget-2",
        JobUpdate(
            status="queued",
            claimed_by=CLAIMANT,
            result={"error": "host paused"},
            release_reason="infra_release:host_paused",
        ),
    )
    assert status == "queued"
    assert int(retry_count or 0) == 0
    assert "infra_release:host_paused" in result
    import json as _json

    parsed = _json.loads(result)
    assert parsed.get("last_release_reason") == "infra_release:host_paused"


def test_worker_error_token_also_preserves_the_budget():
    status, retry_count, result = _run(
        "job-budget-3",
        JobUpdate(
            status="queued",
            claimed_by=CLAIMANT,
            result={"worker_error": "infra_release:daemon_lost"},
        ),
    )
    assert status == "queued"
    assert int(retry_count or 0) == 0
    import json as _json

    parsed = _json.loads(result) if result else {}
    # The prefixed token is stamped verbatim (review round 2: the persisted
    # reason must be the prefixed form, not a bare or missing value).
    assert parsed.get("last_release_reason") == "infra_release:daemon_lost"


def test_bare_worker_error_token_is_stamped_in_prefixed_form():
    """A legacy worker that sends only ``worker_error="infra_release"`` (no
    detail suffix) is stamped with the canonical prefixed value so every
    recognition path persists one consistent reason shape."""
    status, retry_count, result = _run(
        "job-budget-8",
        JobUpdate(
            status="queued",
            claimed_by=CLAIMANT,
            result={"worker_error": "infra_release"},
        ),
    )
    assert status == "queued"
    assert int(retry_count or 0) == 0
    import json as _json

    parsed = _json.loads(result) if result else {}
    assert parsed.get("last_release_reason") == "infra_release"


def test_seeded_budget_survives_an_infra_release_untouched():
    """A row already holding a spent retry is never zeroed or advanced by an
    infra release: the observed budget value is preserved exactly."""
    status, retry_count, result = _run(
        "job-budget-7",
        JobUpdate(
            status="queued",
            claimed_by=CLAIMANT,
            result={"worker_error": "daemon preflight failed"},
            release_reason="infra_release",
        ),
        retry_count=1,
    )
    assert status == "queued"
    assert int(retry_count or 0) == 1
    assert result is not None and "infra_release" in result


def test_repeated_infra_releases_never_exhaust_the_budget_then_failure_spends():
    """Several infra releases keep retry_count at 0; the first real failure spends it once."""

    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _repo(tmp)
            await repo.init()
            now = time.time()
            await _seed_claimed(repo, "job-budget-4", now, max_retries=2)
            with _patched_hive_repo(repo):
                for _ in range(3):
                    await jobs_router.update_job(
                        "job-budget-4",
                        JobUpdate(
                            status="queued",
                            claimed_by=CLAIMANT,
                            result={"worker_error": "daemon preflight failed"},
                            release_reason="infra_release",
                        ),
                    )
                    # claim it back to keep the release path legal
                    async with repo.connection() as tx:
                        await tx.execute(
                            "UPDATE jobs SET status='claimed', claimed_by=?, claim_lease_expires_at=? WHERE id=?",
                            (CLAIMANT, now + 600, "job-budget-4"),
                        )
                        await tx.commit()
                # now a real failure: the budget is still intact, so it is spent once
                async with repo.connection() as tx:
                    await tx.execute(
                        "UPDATE jobs SET status='claimed', claimed_by=?, claim_lease_expires_at=? WHERE id=?",
                        (CLAIMANT, now + 600, "job-budget-4"),
                    )
                    await tx.commit()
                await jobs_router.update_job(
                    "job-budget-4",
                    JobUpdate(
                        status="failed",
                        claimed_by=CLAIMANT,
                        result={"failure_reason": "tests_failed", "retryable": True},
                    ),
                )
                async with repo.connection() as tx:
                    row = await (await tx.execute("SELECT status, retry_count FROM jobs WHERE id=?", ("job-budget-4",))).fetchone()
            await repo.close()
            return tuple(row)

    status, retry_count = asyncio.run(scenario())
    assert status == "queued"  # the failure was auto-retried (budget was intact)
    assert int(retry_count or 0) == 1  # exactly one spend: the real failure


def test_failed_status_still_spends_the_budget():
    status, retry_count, _result = _run(
        "job-budget-5",
        JobUpdate(
            status="failed",
            claimed_by=CLAIMANT,
            result={"failure_reason": "tests_failed", "error": "1 test failed", "retryable": True},
        ),
    )
    assert status == "queued"  # auto-retried under max_retries
    assert int(retry_count or 0) == 1


def test_a_release_with_no_reason_keeps_the_legacy_behaviour():
    """Every existing caller sends no release_reason: behaviour must be identical.

    Verified current production behaviour of ``update_job`` for a claimed->queued
    release with no reason sent: the row returns to ``queued`` with the claim
    cleared and ``last_release_reason`` stamped, but ``retry_count`` is NOT
    written in the release ``sets`` block (it is only advanced on the failed
    status / expiry paths). Seeding a non-zero budget makes "left untouched"
    meaningful: the counter is observed exactly as it was, neither incremented
    nor zeroed.
    """
    status, retry_count, result = _run(
        "job-budget-6",
        JobUpdate(
            status="queued",
            claimed_by=CLAIMANT,
            result={"worker_error": "released_by_host"},
        ),
        retry_count=1,
    )
    assert status == "queued"
    assert int(retry_count or 0) == 1  # observed and unchanged: legacy path is identical
    assert result is not None and "last_release_reason" in result



def test_unfunded_direct_review_is_deferred_at_claim_and_keeps_its_budget(monkeypatch):
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = _repo(tmp)
            await repo.init()
            now = time.time()
            job_id = "unfunded-review"
            await _seed_claimed(repo, job_id, now, max_retries=3, retry_count=2)
            with _patched_hive_repo(repo):
                result = await _patch(repo, job_id, JobUpdate(status="queued", claimed_by=CLAIMANT,
                    result={"worker_error": "infra_release:awaiting budget reservation", "note": "awaiting budget reservation"}))
            assert not result["dead_lettered"]
            async with repo.connection() as tx:
                status, count, declines, until = await (await tx.execute(
                    "SELECT status,retry_count,decline_count,retry_backoff_until FROM jobs WHERE id=?", (job_id,))).fetchone()
                assert (status, count, declines or 0) == ("queued", 2, 0)
                assert now < until <= now + 361
                assert not await repo.queued_candidates(tx, agent_urn=CLAIMANT, now=now, limit=10)
                assert job_id in [r[0] for r in await repo.queued_candidates(tx, agent_urn=CLAIMANT, now=until, limit=10)]
            await repo.close()
    asyncio.run(scenario())
