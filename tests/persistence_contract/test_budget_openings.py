"""Operator-funded partial weeks and external overruns use the real accounting path."""

from datetime import UTC, datetime

import pytest

from hive.bus import budget
from hive.tools import budget_policy as policy


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_weekly_opening_separates_external_charges_excluded_credits_and_reservations(backend):
    now = datetime(2026, 11, 27, 12, tzinfo=UTC).timestamp()
    handoff = policy.read_json(policy.HANDOFF)
    mi = budget.MICRO

    async def run():
        repo = backend.repo
        baseline = policy.template(policy.buckets(handoff, now))
        baseline["apply_before"] = "2026-11-28T00:00:00Z"
        baseline["buckets"] = [row for row in baseline["buckets"] if row["account"] == "fleet"]
        row = baseline["buckets"][0]
        row.update(net_cap_usd=160, external_counted_usd=40, external_as_of="2026-11-27T12:00:00Z")
        assert (await policy.apply_policy(repo, handoff, baseline, clock=lambda: now))[0]["revision"] == 1
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd) VALUES (?,?,?,?)",
                ("deepseek", now, "available", 199),
            )
            for account, state, usd in (
                ("anthropic-credit", "settled", 50),
                ("openai-api-credit", "held", 8),
                ("mimo-direct", "settled", 6),
                ("meta-muse-api", "uncertain", 2),
                ("deepseek-direct", "held", 1),
                ("historical-unclassified", "settled", 1),
            ):
                await tx.execute(
                    "INSERT INTO hive_budget_calls (attempt_id,job_id,actor,claim_stamp,provider,model,"
                    "in_bound,out_bound,account,in_price,out_price,amount_micro,state,created_at,expires_at) "
                    "VALUES (?,?,?,1,?,?,1,1,?,'1','1',?,?,?,?)",
                    (backend.uid(), "job", "actor", "provider", "model", account, usd * mi, state, now - 4, now + 40),
                )
            await tx.commit()
        inspected = await policy.inspect_policy(repo, handoff, clock=lambda: now)
        fleet = next(x for x in inspected if x["account"] == "fleet")
        assert fleet["external_micro"] == 40 * mi
        assert fleet["recorded_micro_by_state"] == {"held": mi, "settled": 7 * mi, "uncertain": 2 * mi}
        async with repo.connection() as tx:
            status = await budget.fleet_week(tx, now)
            assert status["remaining_micro"] == 150 * mi
            assert status["counted_total_micro"] == 50 * mi
            assert await budget.available(tx, "deepseek-direct", now, 150 * mi)
            assert await budget.available(tx, "deepseek-direct", now, 150 * mi + 1) is None
        row.update(net_cap_usd=0, expected_revision=1, external_counted_usd=220)
        for expected_action in ("updated", "unchanged"):
            applied = await policy.apply_policy(repo, handoff, baseline, clock=lambda: now)
            assert applied[0]["action"] == expected_action
        async with repo.connection() as tx:
            status = await budget.fleet_week(tx, now)
            assert status["state"] == "red" and status["counted_total_micro"] == 230 * mi
            assert await budget.available(tx, "deepseek-direct", now, 1) is None
            assert (await budget.one(tx, "SELECT COUNT(*) FROM messages WHERE topic=?", ("fleet.alert",)))[0] == 1

    backend.run(run())
