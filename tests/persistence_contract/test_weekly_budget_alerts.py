import asyncio
import json

import pytest

from hive.bus import budget

pytestmark = pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)


def test_only_one_fleet_alert_per_red_episode_and_none_from_get(backend, monkeypatch):
    from hive.bus import budget_alerts
    from hive.bus.routers import spend

    async def scenario():
        repo = backend.repo
        monkeypatch.setattr(spend, "hive_repo", lambda: repo)
        state = {"state": "amber", "ceiling_micro": 200000000, "counted_total_micro": 200000000}

        async def status(tx, now):
            return dict(state)

        monkeypatch.setattr(budget, "weekly_status", status, raising=False)
        monkeypatch.setattr(budget, "fleet_week", status)
        now = 1795800000
        state["week_start"] = budget.window(now, "week")[0]
        for level in ("amber", "red", "red", "unknown", "red", "ok", "red"):
            state["state"] = level
            await spend.weekly_spend_status()
            async with repo.connection() as tx:
                await repo.lock_provider_slots(tx)
                await budget_alerts.commit_status(repo, tx, now)
        async with repo.connection() as tx:
            rows = await (await tx.execute("SELECT payload FROM messages WHERE topic='fleet.alert'")).fetchall()
            events = await (await tx.execute("SELECT payload FROM events WHERE kind='message'")).fetchall()
        assert len(rows) == len(events) == 2
        assert all(json.loads(r[0])["kind"] == "weekly-budget" for r in rows)
        assert all(json.loads(r[0])["topic"] == "fleet.alert" for r in events)

    backend.run(scenario())


def test_external_spend_alert_is_atomic_and_concurrent_checks_do_not_repeat_it(backend, monkeypatch):
    from unittest.mock import patch

    from hive.bus import budget_alerts

    async def run():
        repo = backend.repo
        now = 1795800000
        start, end = budget.window(now, "week")
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO hive_budget_limits(account,period,begins_at,ends_at,cap_micro,external_micro,external_as_of) "
                "VALUES('fleet','week',?,?,0,205000000,?)",
                (start, end, now),
            )
            await tx.commit()

        async def check():
            async with repo.connection() as tx:
                await repo.lock_provider_slots(tx)
                await budget_alerts.commit_status(repo, tx, now)

        async def counts():
            async with repo.connection() as tx:
                return [
                    int((await (await tx.execute("SELECT COUNT(*) FROM " + table)).fetchone())[0])
                    for table in ("messages", "events", "hive_budget_alerts")
                ]

        with patch.object(budget_alerts, "commit_events", side_effect=RuntimeError("fixture failure")):
            with pytest.raises(RuntimeError, match="fixture failure"):
                await check()
        assert await counts() == [0, 0, 0]
        import httpx
        from fastapi import FastAPI

        from hive.bus.routers import spend

        app = FastAPI()
        app.include_router(spend.router)
        monkeypatch.setattr(spend, "hive_repo", lambda: repo)
        monkeypatch.setattr(spend, "time", type("FixtureClock", (), {"time": staticmethod(lambda: now)}))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://fixture.invalid"
        ) as client:
            for _ in range(2):
                response = await client.get("/v1/stats/spend/weekly")
                assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
                current = response.json()
                assert current["state"] == "red" and current["operator_external_micro"] == 205000000
        assert await counts() == [0, 0, 0]
        await asyncio.gather(check(), check(), check())
        assert await counts() == [1, 1, 1]

    backend.run(run())


def test_balance_collector_posts_when_outside_spend_crosses_ceiling(backend, monkeypatch):
    from hive.tools import spend_collect

    async def scenario():
        repo = backend.repo
        now = 1795800000
        start, end = budget.window(now, "week")
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO hive_budget_limits(account,period,begins_at,ends_at,cap_micro,external_micro,external_as_of) "
                "VALUES('fleet','week',?,?,10000000,190000000,?)",
                (start, end, now - 30),
            )
            await tx.commit()
        balances = iter([95, 83, 83])

        def reading(provider, stamp, **kw):
            if provider == "deepseek":
                return spend_collect.DEEPSEEK_AVAILABLE, next(balances), None
            return "unconfigured", None, None

        monkeypatch.setattr(spend_collect, "read_provider", reading)
        for t in (now, now + 60, now + 120):
            await spend_collect.collect(repo, stamp=t, env={})
        async with repo.connection() as tx:
            current = await budget.weekly_status(tx, now + 120)
            assert current["state"] == "red" and current["counted_total_micro"] == 202000000
            (count,) = await (await tx.execute("SELECT COUNT(*) FROM messages WHERE topic='fleet.alert'")).fetchone()
        assert count == 1

    backend.run(scenario())


def test_parked_count_tracks_the_current_pin_and_reads_legacy_rows(backend):
    async def run():
        repo = backend.repo
        reason = {"worker_error": "infra_release:awaiting budget reservation"}
        pinned = {**reason, "parked_review_route": "deepseek-flash"}
        rows = (
            ("legacy", reason, [], "queued"),
            ("same", pinned, ["DeepSeek-Flash"], "queued"),
            ("blank-prefix", pinned, [None, 42, "", " ", " DeepSeek-Flash "], "queued"),
            ("removed", pinned, [], "queued"),
            ("moved", pinned, ["minimax-m3"], "queued"),
            ("running", pinned, ["deepseek-flash"], "running"),
            ("other", {"note": "temporary runner error"}, [], "queued"),
        )
        async with repo.connection() as tx:
            for ident, result, prefs, status in rows:
                await tx.execute(
                    "INSERT INTO jobs(id,kind,description,status,started_at,submitter_urn,result,preferred_models) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (
                        ident,
                        "review:source",
                        "fixture",
                        status,
                        1795800000,
                        "fixture",
                        json.dumps(result),
                        json.dumps(prefs),
                    ),
                )
            assert (await budget.weekly_status(tx, 1795800000))["parked_jobs"] == 3

    backend.run(run())
