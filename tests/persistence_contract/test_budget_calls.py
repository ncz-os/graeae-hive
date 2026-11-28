"""One shared dollar pool across workers and independently opened connections."""

import asyncio
import json
import time
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

from hive.bus import budget
from hive.bus.routers.slots import BillableUsage, BudgetRequest

pytestmark = pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
T = datetime(2026, 11, 27, 12, tzinfo=UTC).timestamp()
ACTOR = "urn:hive:worker:hydra:test"
PROVIDER = "deepseek-direct"
MODEL = "deepseek-flash"


async def seed(repo, job, cap, balance, monthly=100_000_000):
    week = budget.window(T, "week")
    month = budget.window(T, "month")
    async with repo.connection() as tx:
        await tx.execute(
            "INSERT INTO jobs (id,submitter_urn,kind,status,started_at,claimed_at,claimed_by,"
            "claim_lease_expires_at,claimed_provider,claimed_model) VALUES (?,?,?,'claimed',?,?,?,?,?,?)",
            (job, ACTOR, "review:fixture", T, T, ACTOR, T + 9999, PROVIDER, MODEL),
        )
        await tx.execute(
            "UPDATE jobs SET parent_job_id=?,required_capabilities=? WHERE id=?",
            ("fixture-parent", '["hard:budgeted-review-deepseek"]', job),
        )
        for account, period, times, cents in (("fleet", "week", week, cap), (PROVIDER, "month", month, monthly)):
            await tx.execute(
                "INSERT INTO hive_budget_limits (account,period,begins_at,ends_at,cap_micro) VALUES (?,?,?,?,?)",
                (account, period, *times, cents),
            )
        await tx.execute("UPDATE hive_budget_limits SET external_as_of=? WHERE account='fleet'", (T,))
        await tx.execute(
            "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd) VALUES (?,?,?,?)",
            ("deepseek", T, "available", balance),
        )
        await tx.commit()


async def txcall(repo, fn, actor, *args, now=T):
    async with repo.connection() as tx:
        result = await fn(repo, tx, actor, *args, clock=lambda: now)
        await tx.commit()
        return result


def request(job, attempt):
    return BudgetRequest(
        job_id=job, attempt_id=attempt, provider=PROVIDER, model=MODEL, max_input_tokens=100, max_output_tokens=100
    )


def test_concurrent_reserve_and_start(backend):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 84, 94.75)
        requests = [request(job, backend.uid()) for _ in range(6)]
        rows = await asyncio.gather(*(txcall(repo, budget.reserve, ACTOR, r) for r in requests))
        assert sorted(r["state"] for r in rows) == ["held"] + ["parked"] * 5
        index = next(i for i, r in enumerate(rows) if r["state"] == "held")
        req = requests[index]
        assert rows[index]["reserved_micro"] == 84
        assert (await txcall(repo, budget.reserve, ACTOR, req))["state"] == "held"
        assert await txcall(repo, budget.reserve, ACTOR, req.model_copy(update={"max_output_tokens": 2})) == budget.PARK
        assert await txcall(repo, budget.change, "other", req.attempt_id, "start") == budget.PARK
        starts = await asyncio.gather(*(txcall(repo, budget.change, ACTOR, req.attempt_id, "start") for _ in range(3)))
        assert sorted(r["state"] for r in starts) == ["parked", "parked", "started"]
        assert await txcall(repo, budget.change, ACTOR, req.attempt_id, "release") == budget.PARK
        assert (
            await txcall(
                repo, budget.change, ACTOR, req.attempt_id, "settle", BillableUsage(input_tokens=7, output_tokens=2)
            )
        )["charged_micro"] == 2
        assert (
            await txcall(
                repo, budget.change, ACTOR, req.attempt_id, "settle", BillableUsage(input_tokens=0, output_tokens=0)
            )
        )["charged_micro"] == 2

    backend.run(run())


def test_funded_doctor_child_keeps_its_reservation_contract_across_rollbacks(backend, monkeypatch):
    from hive import review_queue
    from hive.core import doctor_core
    from hive.workers import doctor

    roster = [entry for entry in review_queue.load_roster() if entry["id"] == "deepseek-flash"]
    parent = {"id": "fixture-parent", "repo": "fixture", "kind": "build:zeroclaw"}
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    agents = [{"status": "online", "kind": "zeroclaw", "last_heartbeat": time.time(), "capabilities": []}]
    monkeypatch.setattr(doctor, "_http", lambda *args, **kw: (200, {"agents": agents}))
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")

    def pick():
        return doctor._pick_routes("qwen38", parent, roster, lambda r: True, lambda r: 0, [])

    assert not pick()
    agents[0]["capabilities"] = ["budgeted-review-deepseek"]
    chosen = pick()
    assert [entry["id"] for entry in chosen] == ["deepseek-flash"]
    job, spec = doctor_core.review_queue_submit(
        parent, {"author": "qwen38"}, chosen, now=T, refusal=lambda _: "",
        author_branch=lambda *_: "work", head_of=lambda *_: "a" * 40,
        submit=lambda _: (201, {"id": backend.uid()}), children_by_key=lambda *_: [],
    )
    assert spec["eligible_kinds"] == ["zeroclaw"] and spec["preferred_models"] == ["deepseek-flash"]

    async def run():
        repo = backend.repo
        req = request(job, backend.uid())
        await seed(repo, job, 100, 95)
        async with repo.connection() as tx:
            await tx.execute(
                "UPDATE jobs SET required_capabilities=?,parent_job_id=? WHERE id=?",
                (json.dumps(spec["required_capabilities"]), spec["parent_job_id"], job),
            )
            await tx.execute("DELETE FROM hive_budget_limits WHERE account='fleet'")
            await tx.commit()
        assert await txcall(repo, budget.reserve, ACTOR, req) == budget.PARK
        monkeypatch.delenv("HIVE_PAID_REVIEW_ADMISSION")
        assert await txcall(repo, budget.reserve, ACTOR, req) == budget.PARK
        monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO hive_budget_limits (account,period,begins_at,ends_at,cap_micro,external_as_of) "
                "VALUES ('fleet','week',?,?,?,?)", (*budget.window(T, "week"), 100, T),
            )
            await tx.commit()
        funded = request(job, backend.uid())
        assert (await txcall(repo, budget.reserve, ACTOR, funded))["state"] == "held"
        monkeypatch.delenv("HIVE_PAID_REVIEW_ADMISSION")
        assert (await txcall(repo, budget.change, ACTOR, funded.attempt_id, "start"))["state"] == "started"

    backend.run(run())


def test_expiry_and_late_usage(backend):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 84, 94.75)
        first, second = request(job, backend.uid()), request(job, backend.uid())
        assert (await txcall(repo, budget.reserve, ACTOR, first))["state"] == "held"
        assert (await txcall(repo, budget.reserve, ACTOR, second, now=T + 121))["state"] == "held"
        assert await txcall(repo, budget.change, ACTOR, first.attempt_id, "start", now=T + 121) == budget.PARK
        # A delayed release of the expired UUID cannot release its replacement.
        assert (await txcall(repo, budget.change, ACTOR, first.attempt_id, "release", now=T + 121))["state"] == "released"
        assert (await txcall(repo, budget.change, ACTOR, second.attempt_id, "start", now=T + 121))["state"] == "started"
        assert await txcall(repo, budget.reserve, ACTOR, request(job, backend.uid()), now=T + 246) == budget.PARK
        result = await txcall(repo, budget.change, ACTOR, second.attempt_id, "settle", BillableUsage(), now=T + 247)
        assert result == {"state": "uncertain", "charged_micro": 84}
        assert (
            await txcall(
                repo,
                budget.change,
                ACTOR,
                second.attempt_id,
                "settle",
                BillableUsage(input_tokens=0, output_tokens=0),
                now=T + 248,
            )
        )["charged_micro"] == 0

    backend.run(run())


@pytest.mark.parametrize(
    "weekly,monthly,balance,elapsed",
    [(41, 100, 95, 0), (100, 100, 0.000041, 0), (100, 100, 95, 901), (100, 100, 0, 0)],
)
def test_every_required_limit_applies(backend, weekly, monthly, balance, elapsed):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, weekly, balance, monthly)
        assert await txcall(repo, budget.reserve, ACTOR, request(job, backend.uid()), now=T + elapsed) == budget.PARK

    backend.run(run())


def test_lost_claim_or_lowered_funding_refuses_start(backend):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 84, 94.75)
        req = request(job, backend.uid())
        assert (await txcall(repo, budget.reserve, ACTOR, req))["state"] == "held"
        async with repo.connection() as tx:
            await tx.execute("UPDATE hive_budget_limits SET cap_micro=0 WHERE account='fleet'")
            await tx.commit()
        assert await txcall(repo, budget.change, ACTOR, req.attempt_id, "start") == budget.PARK
        async with repo.connection() as tx:
            await tx.execute("UPDATE hive_budget_limits SET cap_micro=84 WHERE account='fleet'")
            await tx.execute("UPDATE jobs SET claimed_at=? WHERE id=?", (T + 1, job))
            await tx.commit()
        assert await txcall(repo, budget.change, ACTOR, req.attempt_id, "start") == budget.PARK
        assert (await txcall(repo, budget.change, ACTOR, req.attempt_id, "release"))["state"] == "released"

    backend.run(run())


def test_registry_price_and_physical_account(backend):
    config = {"endpoint": "https://api.deepseek.com/v1", "billing": "metered", "concurrency_cap": 1}
    row = {"provider": PROVIDER, "price_out": 2.4}
    manifest = SimpleNamespace(providers={PROVIDER: config}, resolve=lambda *args: (MODEL, row))
    assert budget.price_route(manifest, PROVIDER, MODEL) == (PROVIDER, Decimal("2.4"), Decimal("2.4"))
    row.clear()
    row["provider"] = PROVIDER
    assert budget.price_route(manifest, PROVIDER, MODEL) is None
    row["price_in"] = 1
    config["endpoint"] = "https://proxy.invalid/v1"
    assert budget.price_route(manifest, PROVIDER, MODEL) is None


def test_public_routes_require_authenticated_mode_and_single_start(backend, monkeypatch):
    import httpx

    import agent_bus
    from hive.bus import deps

    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)
    monkeypatch.setattr(budget, "reserve", bind_clock(budget.reserve))
    monkeypatch.setattr(budget, "change", bind_clock(budget.change))

    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 84, 94.75)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as c:
            reg = await c.post("/v1/agents/register", json={"kind": "opencode", "host": "hydra", "status": "online"})
            assert reg.status_code == 200
            actor = reg.json()["urn"]
            headers = {"X-Hive-Actor": actor}
            async with repo.connection() as tx:
                await tx.execute("UPDATE jobs SET claimed_by=? WHERE id=?", (actor, job))
                await tx.commit()
            req = request(job, backend.uid())
            reserve = "/v1/slots/budget/reserve"
            start = f"/v1/slots/budget/{req.attempt_id}/start"
            data = req.model_dump()
            assert (await c.post(reserve, json=data, headers=headers)).json() == budget.PARK
            monkeypatch.setenv("HIVE_SHARED_SECRET", "fixture-only")
            assert (await c.post(reserve, json=data, headers=headers)).status_code == 401
            headers["X-Hive-Token"] = "fixture-only"
            first = await c.post(reserve, json=data, headers=headers)
            assert first.status_code == 200, first.text
            assert (await c.post(start, headers=headers)).status_code == 200
            assert (await c.post(start, headers=headers)).status_code == 409
            assert (
                await c.post(
                    f"/v1/slots/budget/{req.attempt_id}/settle",
                    headers=headers,
                    json={"input_tokens": 7, "output_tokens": 2},
                )
            ).json()["charged_micro"] == 2

    backend.run(run())


def bind_clock(fn):
    async def at_contract_time(*args):
        return await fn(*args, clock=lambda: T)

    return at_contract_time


def test_credit_expiry_soft_warning_and_cross_provider_week(backend):
    async def run():
        repo = backend.repo
        await seed(repo, backend.uid(), 1000, 94.75)
        day = budget.window(T, "day_soft")
        rows = [
            ("anthropic-credit", "credit", T - 10, T + 60, 300),
            ("anthropic-credit", "day_soft", *day, 20),
            ("openai-api-credit", "credit", T - 10, T + 30, 100),
        ]
        async with repo.connection() as tx:
            for row in rows:
                await tx.execute(
                    "INSERT INTO hive_budget_limits (account,period,begins_at,ends_at,cap_micro) VALUES (?,?,?,?,?)",
                    row,
                )
            await tx.commit()
        async with repo.connection() as tx:
            assert await budget.available(tx, "openai-api-credit", T, 101) is None
            assert await budget.available(tx, "openai-api-credit", T + 30, 1) is None
            ok = await budget.available(tx, "anthropic-credit", T, 21)
            assert ok and ok[0] == T + 60 and "daily soft budget exceeded" in ok[1]
            assert await budget.available(tx, "anthropic-credit", T, 301) is None
            await tx.execute("UPDATE hive_budget_limits SET cap_micro=50 WHERE account='fleet'")
            await tx.commit()
        async with repo.connection() as tx:
            assert await budget.available(tx, "anthropic-credit", T, 51) is not None

    backend.run(run())


@pytest.mark.parametrize("changed", ["latest_balance", "claim_expiry", "capability", "manual"])
def test_changed_authority_cannot_start(backend, changed):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 84, 94.75)
        req = request(job, backend.uid())
        assert (await txcall(repo, budget.reserve, ACTOR, req))["state"] == "held"
        async with repo.connection() as tx:
            if changed == "latest_balance":
                await tx.execute(
                    "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd) "
                    "VALUES ('deepseek',?,'unavailable',0)",
                    (T + 1,),
                )
            elif changed == "claim_expiry":
                await tx.execute("UPDATE jobs SET claim_lease_expires_at=? WHERE id=?", (T + 1, job))
            elif changed == "capability":
                await tx.execute("UPDATE jobs SET required_capabilities='[]' WHERE id=?", (job,))
            else:
                await tx.execute("UPDATE jobs SET parent_job_id=NULL WHERE id=?", (job,))
            await tx.commit()
        assert await txcall(repo, budget.change, ACTOR, req.attempt_id, "start", now=T + 1) == budget.PARK

    backend.run(run())


def test_orphaned_charge_reconciles_once_against_receipt(backend):
    from hive.tools.budget_policy import PolicyError, reconcile_receipt

    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 500, 94.75)
        other = backend.uid()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id,submitter_urn,kind,status,started_at,claimed_at,claimed_by,claim_lease_expires_at,"
                "claimed_provider,claimed_model,parent_job_id,required_capabilities) SELECT ?,submitter_urn,kind,status,"
                "started_at,claimed_at,claimed_by,claim_lease_expires_at,claimed_provider,claimed_model,parent_job_id,"
                "required_capabilities FROM jobs WHERE id=?",
                (other, job),
            )
            await tx.commit()
        a, b = (request(id_, backend.uid()) for id_ in (job, other))
        for req in (a, b):
            assert (await txcall(repo, budget.reserve, ACTOR, req))["state"] == "held"
            assert (await txcall(repo, budget.change, ACTOR, req.attempt_id, "start"))["state"] == "started"
        proof = {"attempt_id": a.attempt_id, "receipt_sha256": "1" * 64, "input_tokens": 3, "output_tokens": 1}
        with pytest.raises(PolicyError):
            await reconcile_receipt(repo, proof, clock=lambda: T + 1)
        result = await reconcile_receipt(repo, proof, clock=lambda: T + 122)
        assert result == {"state": "settled", "charged_micro": 1}
        assert await reconcile_receipt(repo, proof, clock=lambda: T + 123) == result
        for invalid in (
            dict(proof, attempt_id=b.attempt_id),
            dict(proof, input_tokens=0),
            dict(proof, receipt_sha256="2" * 64),
        ):
            with pytest.raises(PolicyError):
                await reconcile_receipt(repo, invalid, clock=lambda: T + 124)
        async with repo.connection() as tx:
            assert await budget.one(
                tx, "SELECT used_in,used_out,receipt_sha256 FROM hive_budget_calls WHERE attempt_id=?", (a.attempt_id,)
            ) == (3, 1, "1" * 64)

    backend.run(run())


def test_live_deepseek_ignores_old_month_and_counts_only_new_money(backend):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 84, 94.75, monthly=0)
        req = request(job, backend.uid())
        # The superseded empty monthly policy must not strand a funded call.
        assert (await txcall(repo, budget.reserve, ACTOR, req))["state"] == "held"
        async with repo.connection() as tx:
            await tx.execute(
                "UPDATE hive_budget_calls SET account='openai-api-credit' WHERE attempt_id=?", (req.attempt_id,)
            )
            status = await budget.weekly_status(tx, T)
            assert status["held_micro"] == 0 and status["counted_total_micro"] == 0
            assert status["providers"]["openai-api-credit"]["counted"] is False
            assert status["providers"]["deepseek-direct"]["balance_micro"] == 94_750_000
            assert await budget.available(tx, "deepseek-direct", T, 84)
            await tx.execute("UPDATE hive_budget_calls SET account='mimo-direct' WHERE attempt_id=?", (req.attempt_id,))
            status = await budget.weekly_status(tx, T)
            assert status["held_micro"] == 84 and await budget.available(tx, "deepseek-direct", T, 1) is None

    backend.run(run())


def test_external_cash_drops_topups_and_manual_reconciliation(backend):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 200_000_000, 94.75)
        async with repo.connection() as tx:
            await tx.execute(
                "UPDATE hive_budget_limits SET external_micro=?,external_as_of=? WHERE account='fleet'",
                (130_000_000, T),
            )
            for when, balance in [(1, 74.75), (2, 174.75), (3, 119.75)]:
                await tx.execute(
                    "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd) "
                    "VALUES ('deepseek',?,'available',?)",
                    (T + when, balance),
                )
            assert (await budget.weekly_status(tx, T + 1))["state"] == "amber"
            result = await budget.weekly_status(tx, T + 3)
            assert result["state"] == "red" and result["external_micro"] == 205_000_000
            assert result["held_micro"] == 0
            assert await budget.available(tx, PROVIDER, T + 3, 1) is None
            # Reconciliation includes all cash up through the named observation.
            await tx.execute(
                "UPDATE hive_budget_limits SET external_micro=?,external_as_of=? WHERE account='fleet'",
                (150_000_000, T + 1),
            )
            assert (await budget.weekly_status(tx, T + 3))["external_micro"] == 205_000_000

    backend.run(run())


def test_measured_worker_debit_is_not_counted_twice(backend):
    async def run():
        repo, job = backend.repo, backend.uid()
        await seed(repo, job, 200_000_000, 94.75)
        req = request(job, backend.uid())
        assert (await txcall(repo, budget.reserve, ACTOR, req))["state"] == "held"
        assert (await txcall(repo, budget.change, ACTOR, req.attempt_id, "start", now=T + 1))["state"] == "started"
        settled = await txcall(
            repo,
            budget.change,
            ACTOR,
            req.attempt_id,
            "settle",
            BillableUsage(input_tokens=100, output_tokens=100),
            now=T + 3,
        )
        assert settled["charged_micro"] == 42
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd) "
                "VALUES ('deepseek',?,'available',?)",
                (T + 2, 94.749958),
            )
            result = await budget.weekly_status(tx, T + 4)
            assert result["spent_micro"] == 42 and result["external_micro"] == 0
            await tx.execute(
                "UPDATE jobs SET status='queued',result=? WHERE id=?",
                ('{"last_release_reason":"infra_release:awaiting budget reservation"}', job),
            )
            assert (await budget.weekly_status(tx, T + 4))["parked_jobs"] == 1

    backend.run(run())


def test_two_independent_credit_children_share_one_active_direct_call(backend):
    import json

    async def run():
        repo = backend.repo
        account, model = "anthropic-credit", "claude-sonnet-5-5"
        children = [backend.uid(), backend.uid()]
        async with repo.connection() as tx:
            for child in children:
                parent = backend.uid()
                await tx.execute(
                    "INSERT INTO jobs(id,submitter_urn,kind,status,repo,claimed_model,started_at,result) "
                    "VALUES(?,?,'build:zeroclaw','needs-review','fixture','qwen38',?,?)",
                    (parent, ACTOR, T, json.dumps({"auto_review_job_id": child})),
                )
                await tx.execute(
                    "INSERT INTO jobs(id,submitter_urn,kind,status,started_at,claimed_at,claimed_by,"
                    "claim_lease_expires_at,claimed_provider,claimed_model,parent_job_id,required_capabilities,preferred_models) "
                    "VALUES(?,?,'review:fixture','claimed',?,?,?,?,?,?,?,?,?)",
                    (
                        child,
                        ACTOR,
                        T,
                        T,
                        ACTOR,
                        T + 999,
                        account,
                        model,
                        parent,
                        json.dumps(["hard:budgeted-review-anthropic"]),
                        json.dumps([model]),
                    ),
                )
            await tx.execute(
                "INSERT INTO hive_budget_limits(account,period,begins_at,ends_at,cap_micro) VALUES(?,'credit',?,?,?)",
                (account, T - 30, T + 999, 90_000_000),
            )
            await tx.commit()
        requests = [
            request(child, backend.uid()).model_copy(update={"provider": account, "model": model}) for child in children
        ]
        answers = await asyncio.gather(*(txcall(repo, budget.reserve, ACTOR, req) for req in requests))
        assert sorted(a["state"] for a in answers) == ["held", "parked"]
        winner = next(i for i, a in enumerate(answers) if a["state"] == "held")
        assert (await txcall(repo, budget.change, ACTOR, requests[winner].attempt_id, "release"))["state"] == "released"
        assert (await txcall(repo, budget.reserve, ACTOR, requests[1 - winner]))["state"] == "held"

    backend.run(run())
