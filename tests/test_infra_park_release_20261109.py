"""An infrastructure-parked job is released after a TTL instead of being shelved forever (2026-11-09).

Live: 75 of 78 queued jobs carried result.infrastructure_parked=true (failure_class engine_unavailable,
failure_reason daemon_lost: one host's zeroclaw daemon socket refused for a while). _claim_health refused every
parked job for every worker and nothing ever cleared the flag, so the queue sat while 39 of 68 slots idled.
"""

import asyncio
import json
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "persistence_contract"))
import contract_support as cs  # noqa: E402

from hive.bus.routers import jobs as jobs_router  # noqa: E402
from hive.persistence.factory import get_hive_repository  # noqa: E402

FAILED_HOST_URN = "urn:agent:zeroclaw:minos:1111"
OTHER_HOST_URN = "urn:agent:zeroclaw:achilles:2222"


def _run(result_doc):
    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = get_hive_repository(backend="sqlite", db_path=str(Path(tmp) / "t.db"))
            await repo.init()
            now = time.time()
            async with repo.connection() as tx:
                for urn in (FAILED_HOST_URN, OTHER_HOST_URN):
                    await repo.register_agent(tx, **cs.agent_fields(urn, urn[-4:], now))
                await repo.submit_job(tx, **cs.job_fields("job-parked", OTHER_HOST_URN, now))
                await tx.execute("UPDATE jobs SET result=? WHERE id=?", (json.dumps(result_doc), "job-parked"))
                await tx.commit()
            async with repo.connection() as tx:
                same = await jobs_router._claim_health(tx, "job-parked", FAILED_HOST_URN)
                other = await jobs_router._claim_health(tx, "job-parked", OTHER_HOST_URN)
            await repo.close()
            return same, other

    return asyncio.run(scenario())


def _parked(parked_at):
    doc = {
        "failure_class": "engine_unavailable",
        "failure_reason": "daemon_lost",
        "last_failed_claimant": FAILED_HOST_URN,
        "infrastructure_parked": True,
    }
    if parked_at is not None:
        doc["parked_at"] = parked_at
    return doc


def test_a_fresh_park_still_holds_the_job_back(monkeypatch):
    monkeypatch.setenv("HIVE_INFRA_PARK_TTL_S", "900")
    assert _run(_parked(time.time())) == (False, False)


def test_an_expired_park_is_claimable_by_another_host_but_not_the_failed_one(monkeypatch):
    monkeypatch.setenv("HIVE_INFRA_PARK_TTL_S", "900")
    assert _run(_parked(time.time() - 901)) == (False, True)


def test_a_legacy_park_without_a_timestamp_is_released_to_other_hosts(monkeypatch):
    monkeypatch.delenv("HIVE_INFRA_PARK_TTL_S", raising=False)
    assert _run(_parked(None)) == (False, True)


def test_ttl_zero_restores_the_old_park_forever_behaviour(monkeypatch):
    monkeypatch.setenv("HIVE_INFRA_PARK_TTL_S", "0")
    assert _run(_parked(time.time() - 10_000)) == (False, False)
    assert os.environ["HIVE_INFRA_PARK_TTL_S"] == "0"
