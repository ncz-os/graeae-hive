"""Hosted-API-pinned holders do not consume the GPU pool's slots (2026-11-09).

Live: of 10 qwen38 pool holders, 6 were verify jobs pinned to mimo-v2.6-flash and 1 a mimo-v2.6-pro build; they
were claimed by workers registered on qwen38 but never loaded the engine (2-4 running of 16), so the reserve read
full and local-reviewer-pinned reviews could not claim.
"""

import asyncio
import json
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "persistence_contract"))
import contract_support as cs  # noqa: E402

from hive.cp import gpu_slots  # noqa: E402
from hive.persistence.factory import get_hive_repository  # noqa: E402


def test_the_exclusion_clause_names_every_api_prefix():
    clause = gpu_slots.api_pin_exclusion_sql()
    for prefix in gpu_slots.API_PIN_PREFIXES:
        assert f'[\\"{prefix}%' in clause or f'["{prefix}%' in clause


def test_api_pinned_holders_are_not_pool_occupancy():
    async def scenario():
        with tempfile.TemporaryDirectory() as tmp:
            repo = get_hive_repository(backend="sqlite", db_path=str(Path(tmp) / "t.db"))
            await repo.init()
            now = time.time()
            urn = "urn:agent:zeroclaw:minos:1"
            async with repo.connection() as tx:
                await repo.register_agent(tx, **cs.agent_fields(urn, "1", now))
                for i, pin in enumerate((["mimo-v2.6-flash"], ["deepseek-flash"], ["cerberus-reviewer"], None)):
                    jid = f"job-{i}"
                    await repo.submit_job(tx, **cs.job_fields(jid, urn, now))
                    await tx.execute(
                        "UPDATE jobs SET status='claimed', claimed_model='qwen38', claimed_by=?, "
                        "claim_lease_expires_at=?, preferred_models=? WHERE id=?",
                        (urn, now + 600, json.dumps(pin) if pin else None, jid),
                    )
                await tx.commit()
            async with repo.connection() as tx:
                rows = await repo.pool_occupancy(tx, provider=None, model="qwen38", now=now)
            await repo.close()
            return sorted(r[1] for r in rows)

    # the local-reviewer pin and the unpinned job load the engine; the two API pins do not
    assert asyncio.run(scenario()) == ["job-2", "job-3"]


def test_a_review_pinned_to_another_local_engine_takes_no_pool_slot():
    """The worker runs such a review on the pinned engine (2026-11-09); other kinds keep the coder agent."""
    from hive.core import role_slots

    role = gpu_slots.route_pool_role(role_slots.load_default(), "qwen38")
    if role is None:  # the shipped registry names no pool models; the overlay does
        role = role_slots.RoleSlot(
            name="author.local-gpu",
            capabilities=frozenset({"author"}),
            cost_class="local",
            spill_rank=10,
            hard_cap_reason="gpu_slots",
            models=("qwen38",),
            providers=(),
            metadata={},
        )
    assert not gpu_slots.job_wants_role(["cerberus-reviewer"], role, "review:build:zeroclaw")
    assert gpu_slots.job_wants_role(["cerberus-reviewer"], role, "build:zeroclaw")
    assert not gpu_slots.job_wants_role(["cerberus-reviewer"], role, "verify:build:zeroclaw")
    assert gpu_slots.job_wants_role(["qwen38"], role, "review:build:zeroclaw")
    assert gpu_slots.job_wants_role(None, role, "review:build:zeroclaw")
    assert not gpu_slots.job_wants_role(["deepseek-flash"], role, "build:zeroclaw")
