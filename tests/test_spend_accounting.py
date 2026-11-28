import asyncio
import hashlib
import json
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi import FastAPI

from hive.bus import deps
from hive.bus.domain import spend
from hive.bus.routers import jobs
from hive.bus.routers import spend as router
from hive.persistence import spend as schema
from hive.persistence.sqlite import SqliteHiveRepository
from hive.tools import spend_collect, spend_ship

NOW = datetime(2026, 11, 18, 17, tzinfo=UTC).timestamp()
HOST = "cerberus"
ACTOR = "urn:agent:system:cerberus:test"
CLAIMANT = "urn:agent:codex:cerberus:test"


def call(key, provider="deepseek", model="deepseek-flash", **fields):
    return {
        "event_id": hashlib.sha256(key.encode()).hexdigest(),
        "observed_at": NOW - 100,
        "calls": 1,
        "provider": provider,
        "model": model,
        "tokens_in": 1_000_000,
        "tokens_out": 200_000,
        "cache_hit_tokens": 500_000,
        **fields,
    }


def test_balance_topups_and_unknown_zero():
    first = NOW - 1200
    cutoff = NOW - 1000
    assert spend.balance_window([], cutoff, NOW)["usd"] is None
    assert spend.balance_window([(NOW, 8)], cutoff, NOW)["usd"] is None
    assert spend.balance_window([(first, 8), (NOW, 8)], cutoff, NOW)["usd"] == 0
    windows = spend.balance_window([(first, 8), (NOW - 800, 6), (NOW - 400, 16), (NOW, 15)], cutoff, NOW)
    assert windows == {"usd": 3, "coverage": "observed", "top_ups": 1}
    assert spend.balance_window([(NOW - 400, 16), (NOW, 15)], cutoff, NOW)["coverage"] == "partial"
    # The guard must not raise TypeError regardless of covered_from state.
    # A fully stale baseline (no sample near the cutoff) yields unknown, not an error.
    stale_base = cutoff - (spend.POLL_TOLERANCE + 600)
    result = spend.balance_window([(stale_base, 8), (NOW, 6)], cutoff, NOW)
    assert result == {"usd": None, "coverage": "unknown", "top_ups": None}


def test_provider_adapters_mocked():
    day = spend_collect.day_start(NOW)
    requests = []

    def fetch(url, headers):
        requests.append((url, headers))
        parsed = urlsplit(url)
        page = parse_qs(parsed.query).get("page")
        if parsed.hostname == "api.deepseek.com":
            assert headers["Authorization"] == "Bearer deep-test"
            return {
                "is_available": True,
                "balance_infos": [
                    {"currency": "CNY", "total_balance": "999"},
                    {"currency": "USD", "total_balance": "2.5"},
                ]
            }
        if parsed.hostname == "api.anthropic.com":
            assert headers["x-api-key"] == "anthropic-admin-test"
            return {
                "data": [
                    {
                        "starting_at": datetime.fromtimestamp(day, UTC).isoformat(),
                        "results": [{"amount": "250.5", "currency": "USD"}],
                    }
                ],
                "has_more": False,
            }
        assert parsed.hostname == "api.openai.com"
        assert headers["Authorization"] == "Bearer openai-admin-test"
        return {
            "data": [
                {"start_time": day if page else day - 86400, "results": [{"amount": {"value": 3, "currency": "usd"}}]}
            ],
            "has_more": not page,
            "next_page": "next" if not page else None,
        }

    env = {
        "DEEPSEEK_API_KEY": "deep-test",
        "ANTHROPIC_ADMIN_API_KEY": "anthropic-admin-test",
        "ANTHROPIC_API_KEY": "ordinary-test",
        "OPENAI_API_KEY": "openai-admin-test",
        "MUSE_API_KEY": "muse-test",
    }

    def read(provider, config=env):
        return spend_collect.read_provider(provider, NOW, env=config, fetch=fetch)

    state, balance, report = read("deepseek")
    assert (state, balance) == ("ok", 2.5)
    assert json.loads(report)["is_available"] is True
    assert json.loads(read("anthropic")[2]) == {str(day): 2.505}
    assert json.loads(read("openai")[2]) == {str(day - 86400): 3, str(day): 3}
    assert read("muse") == ("unknown", None, None)
    for provider in spend_collect.PROVIDERS:
        assert read(provider, {}) == ("unconfigured", None, None)
    assert len(requests) == 4
    assert spend_collect.read_provider("deepseek", NOW, env=env, fetch=lambda *_: {}) == ("error", None, None)


def test_report_window_requires_boundary_and_distinguishes_zero():
    day = spend_collect.day_start(NOW)
    cutoff = NOW - 86400
    latest = (NOW, {day - 86400: 5, day: 3})
    assert spend.report_window([latest], cutoff, NOW)["usd"] is None
    assert spend.report_window([(cutoff - 500, {day - 86400: 2}), latest], cutoff, NOW)["usd"] == 6
    assert spend.report_window([(NOW, {})], spend_collect.month_start(NOW), NOW, calendar_month=True)["usd"] == 0


def test_registry_pricing_and_codex_totals():
    assert spend.price_call("custom.deepseek", "deepseek-flash", 1_000_000, 200_000, 500_000) == (
        "deepseek",
        "metered",
        pytest.approx(0.1275),
    )
    assert spend.price_call("custom.muse_contrib", "muse_contrib", 1_000_000, 200_000, 500_000) == (
        "muse",
        "metered",
        pytest.approx(0.091),
    )
    assert spend.price_call("anthropic", "claude-opus-4-7", 1_000, 0, 0)[2] > 0
    assert spend.price_call("anthropic", "claude-opus-4-7", 1_000, 0, 0, auth_method="subscription")[2] == 0
    for provider in ("custom.minimax-flash", "mimo-plan", "custom.alibaba_plan_qwen", "tydeus", "cerberus"):
        assert spend.price_call(provider, "unknown", 1000, 50, 0)[2] == 0
    assert spend.codex_tokens("output\ntokens used\n1,203\n") == 1203
    assert spend.codex_tokens("output\n2,439 tokens used\n") == 2439
    assert spend.codex_tokens("no footer") is None
    assert spend.price_call("codex", "gpt-5.5", 0, 0, 0, 1_000_000) == ("openai", "plan", 0)
    assert spend.price_call("codex", "gpt-5.5", 0, 0, 0, 1_000_000, codex_credits=True) == ("openai", "metered", 30)
    assert spend.price_call("codex", "gpt-6-astra", 0, 0, 0, 1_000_000, codex_credits=True) == ("openai", "metered", 60)
    assert spend.price_call("codex", "gpt-unpriced", 0, 0, 0, 100, codex_credits=True) == ("openai", "metered", None)


def test_shipper_only_ships_calls_and_checkpoints_after_ack(tmp_path):
    ledger = tmp_path / "ledger.jsonl"
    checkpoint = tmp_path / "checkpoint.json"
    row = {
        "calls": 1,
        "provider": "deepseek",
        "model": "deepseek-flash",
        "ts": NOW,
        "tokens_in": 1200,
        "tokens_out": 20,
        "cost_usd": 999,
        "tags": {"cache_hit_tokens": 70, "job_id": "job-a", "other": "private-value"},
    }
    ledger.write_text(json.dumps(row | {"calls": 47, "tokens_in": 306_000_000}) + "\n" + json.dumps(row) + "\n")
    rejected = []

    def fail(batch):
        rejected.extend(batch)
        raise OSError("offline")

    with pytest.raises(OSError):
        spend_ship.ship_ledger(ledger, checkpoint, HOST, fail, now=NOW)
    assert not checkpoint.exists()
    accepted = []
    assert spend_ship.ship_ledger(ledger, checkpoint, HOST, accepted.extend, now=NOW) == 1
    assert accepted == rejected
    assert accepted[0]["tokens_in"] == 1200 and accepted[0]["cache_hit_tokens"] == 70
    assert accepted[0]["job_id"] == "job-a"
    assert "cost_usd" not in accepted[0] and "private-value" not in str(accepted)
    assert spend_ship.ship_ledger(ledger, checkpoint, HOST, accepted.extend, now=NOW) == 0


def test_spend_migration_is_repeatable_on_existing_sqlite(tmp_path):
    async def run():
        repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
        await repo.init()
        async with repo.connection() as tx:
            for name in schema.TABLES:
                await tx.execute(f"DROP TABLE {name}")
            await tx.commit()
        await repo.init()
        await spend_collect.collect(repo, stamp=NOW, env={})
        await repo.init()
        async with repo.connection() as tx:
            names = await spend.rows(tx, "SELECT name FROM sqlite_master WHERE name LIKE 'hive_spend_%' OR name LIKE 'hive_budget_%'")
            assert {n[0] for n in names} == schema.TABLES.keys() | schema.INDEXES.keys()
            assert (await spend.rows(tx, "SELECT COUNT(*) FROM hive_spend_snapshots"))[0][0] == 4

    asyncio.run(run())


def test_stats_and_ingest_endpoints(tmp_path, monkeypatch):
    repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
    monkeypatch.setattr(router, "hive_repo", lambda: repo)
    clock = [NOW]
    monkeypatch.setattr(router.time, "time", lambda: clock[0])
    monkeypatch.setattr(
        router.minimax_budget, "read_log_verdict", lambda **_: {"fresh": True, "interval": 40, "weekly": 10}
    )
    monkeypatch.setattr(
        router.route_select,
        "read_state",
        lambda: {
            "expires_at": NOW + 600,
            "providers": {"mimo-plan": {"daily_remaining": 0}},
        },
    )
    monkeypatch.setenv("MIMO_DAILY_CREDIT_BUDGET", "20")
    monkeypatch.setenv("HIVE_MINIMAX_MONTHLY_FEE_USD", "30")
    monkeypatch.setenv("HIVE_SPEND_INGEST_TOKEN", "spend-test")
    monkeypatch.setenv("HIVE_BUS_ADMIN_TOKEN", "admin-test")
    app = FastAPI()
    app.include_router(router.router)
    app.include_router(jobs.router)
    app.dependency_overrides[deps.require_mutation_actor] = lambda: ACTOR
    app.dependency_overrides[deps.require_orchestrator_actor] = lambda: ACTOR
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)

    async def run():
        await repo.init()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, kind, description, status, started_at, claimed_at, ended_at, claimed_by, submitter_urn) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                ("job-a", "build:test", "test", "done", NOW - 5000, NOW - 300, NOW - 30, CLAIMANT, ACTOR),
            )
            await tx.execute(
                "INSERT INTO jobs (id, kind, description, status, started_at, submitter_urn) VALUES (?,?,?,?,?,?)",
                ("codex-credit", "investigation", "test", "queued", NOW - 5000, ACTOR),
            )
            await tx.commit()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            stats = "/v1/stats/spend"
            ingest = stats + "/calls"
            initial = (await client.get(stats)).json()
            assert initial["metered"]["deepseek"]["windows"]["24h"]["usd"] is None
            assert initial["metered"]["muse"]["state"] == "unknown"
            assert initial["local"]["24h"] is None
            clock[0] = NOW - 600
            grant = await client.post(
                "/v1/jobs/codex-credit/codex-authorization",
                json={"model": "gpt-6-astra", "billing": "credits"},
                headers={"Authorization": "Bearer admin-test"},
            )
            assert grant.status_code == 200, grant.text
            clock[0] = NOW
            async with repo.connection() as tx:
                await tx.execute(
                    "UPDATE jobs SET status='running', claimed_at=?, claimed_by=?, claimed_model=? WHERE id=?",
                    (NOW - 300, CLAIMANT, "gpt-6-astra", "codex-credit"),
                )
                await tx.commit()
            completion = await client.patch(
                "/v1/jobs/codex-credit",
                json={
                    "status": "done",
                    "claimed_by": CLAIMANT,
                    "result": {"driver": "codex", "tail": "tokens used\n1,200"},
                },
            )
            assert completion.status_code == 200, completion.text
            assert completion.json()["estimated_cost_usd"] == pytest.approx(0.072)
            headers = {"X-Hive-Spend-Token": "spend-test"}
            codex_replay = call(
                "codex-replay",
                "codex",
                "gpt-6-astra",
                tokens_in=0,
                tokens_out=0,
                cache_hit_tokens=0,
                tokens_total=1200,
                job_id="codex-credit",
            )
            duplicate = await client.post(ingest, json=[codex_replay], headers=headers)
            assert duplicate.json()["inserted"] == 0

            data = [
                call("real", job_id="job-a", cost_usd=900),
                call("aggregate", calls=47, job_id="job-a", tokens_in=306_000_000),
                call("plan", "minimax", "minimax-m3"),
                call("local", "local", "qwen38"),
                call("untagged"),
            ]
            assert (await client.post(ingest, json=data)).status_code == 403
            inserted = await client.post(ingest, json=data, headers=headers)
            assert inserted.json() == {"inserted": 4, "ignored": 1, "linked_jobs": 1}
            duplicate = await client.post(ingest, json=data, headers=headers)
            assert duplicate.json()["inserted"] == 0
            assert (await client.post(ingest, json=[call("bad", tokens_in=-1)], headers=headers)).status_code == 422

            def balance(*_):
                return {"is_available": True, "balance_infos": [{"currency": "USD", "total_balance": "8"}]}

            await spend_collect.collect(repo, stamp=NOW - 600, env={"DEEPSEEK_API_KEY": "test"}, fetch=balance)
            await spend_collect.collect(repo, stamp=NOW, env={"DEEPSEEK_API_KEY": "test"}, fetch=balance)
            report = (await client.get(stats)).json()
            assert report.keys() == {"generated_at", "metered", "local", "plans"}
            assert set(report["metered"]) == {"deepseek", "muse", "anthropic", "openai"}
            assert report["metered"]["openai"]["state"] == "unconfigured"
            openai = report["metered"]["openai"]["windows"]["24h"]
            assert openai["usd"] is None and openai["attributed_usd"] == pytest.approx(0.072)
            assert openai["tokens_total"] == 1200
            window = report["metered"]["deepseek"]["windows"]["24h"]
            assert window["usd"] == 0 and window["coverage"] == "partial"
            assert window["attributed_usd"] == pytest.approx(0.1275)
            assert window["unattributed_calls"] == 1
            assert report["local"]["24h"]["tokens_total"] == 1_200_000
            assert report["plans"]["minimax"]["marginal_usd"] == 0
            assert report["plans"]["minimax"]["monthly_fee_usd"] == 30
            assert report["plans"]["mimo"]["daily_credit_remaining"] == 0

            day = spend_collect.day_start(NOW)
            openai_key = {"OPENAI_ADMIN_KEY": "test"}

            def previous_report(*_):
                return {
                    "data": [{"start_time": day - 86400, "results": [{"amount": {"value": 1, "currency": "USD"}}]}],
                    "has_more": False,
                }

            def latest_report(*_):
                return {
                    "data": [
                        {"start_time": day - 86400, "results": [{"amount": {"value": 2, "currency": "USD"}}]},
                        {"start_time": day, "results": [{"amount": {"value": 3, "currency": "USD"}}]},
                    ],
                    "has_more": False,
                }

            await spend_collect.collect(repo, stamp=NOW - 86400 - 60, env=openai_key, fetch=previous_report)
            clock[0] = NOW + 30
            await spend_collect.collect(repo, stamp=clock[0], env=openai_key, fetch=latest_report)
            window = (await client.get(stats)).json()["metered"]["openai"]["windows"]["24h"]
            assert window["usd"] == 4
            assert window["reconciliation_gap_usd"] == pytest.approx(3.928)

        async with repo.connection() as tx:
            found = (
                await spend.rows(tx, "SELECT estimated_cost_usd, tokens_in, tokens_out FROM jobs WHERE id='job-a'")
            )[0]
            assert tuple(found) == (pytest.approx(0.1275), 1_000_000, 200_000)

    asyncio.run(run())


def test_update_job_terminal_codex_resolves_model_explicitly(tmp_path, monkeypatch):
    """The terminal Codex capture must resolve the run's model explicitly.

    It reads the model from the request provenance first, then the result-
    reported author, then the pre-read row value -- never an implicit
    ``sets.get("claimed_model", mod)`` fallback that is stale when this PATCH
    does not update provenance.
    """
    repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
    monkeypatch.setattr(jobs, "hive_repo", lambda: repo)
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    clock = [NOW]
    monkeypatch.setattr(jobs.time, "time", lambda: clock[0])

    app = FastAPI()
    app.include_router(jobs.router)
    app.dependency_overrides[deps.require_mutation_actor] = lambda: ACTOR
    app.dependency_overrides[deps.require_orchestrator_actor] = lambda: ACTOR

    async def run():
        await repo.init()
        async with repo.connection() as tx:
            # Running Codex job whose row holds a STALE model: the run actually
            # used a different one, which the PATCH reports via provenance.
            await tx.execute(
                "INSERT INTO jobs (id, kind, description, status, started_at, claimed_at, claimed_by, claimed_model, submitter_urn) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                ("job-m", "build:test", "test", "running", NOW - 1000, NOW - 300, CLAIMANT, "gpt-5.5-stale", ACTOR),
            )
            await tx.commit()
        captured = {}

        async def fake_capture(tx, *, job_id, claimant, model, result, now):
            captured.update(job_id=job_id, claimant=claimant, model=model, result=result, now=now)
            return None

        original = jobs.spend.capture_codex_result
        jobs.spend.capture_codex_result = fake_capture
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                done = await client.patch(
                    "/v1/jobs/job-m",
                    json={
                        "status": "done",
                        "claimed_by": CLAIMANT,
                        "claimed_model": "gpt-6-astra",
                        "claimed_provider": "openai",
                        "result": {"driver": "codex", "tail": "tokens used\n1,200"},
                    },
                )
                assert done.status_code == 200, done.text
        finally:
            jobs.spend.capture_codex_result = original

        assert captured.get("job_id") == "job-m"
        assert captured.get("claimant") == CLAIMANT
        # The request-reported model wins over the stale row value.
        assert captured.get("model") == "gpt-6-astra"
        assert captured["model"] != "gpt-5.5-stale"

    asyncio.run(run())


def test_capture_codex_result_uses_claim_stamp_identity(tmp_path):
    """capture_codex_result must ingest under the claim-stamp event id.

    The canonical identity is sha256("codex:{host}:{job_id}:{started}"), shared
    with the worker's result/shipped ledger. A deterministic placeholder
    (e.g. a ":result" suffix) is rejected: it would be overwritten by ``ingest``
    or, if that override logic changed, silently break deduplication.
    """
    repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
    started = NOW - 300

    async def run():
        await repo.init()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, kind, description, status, started_at, claimed_at, claimed_by, submitter_urn) "
                "VALUES (?,?,?,?,?,?,?,?)",
                ("job-c", "build:test", "test", "running", NOW - 3000, started, CLAIMANT, ACTOR),
            )
            await tx.commit()
        captured = {}
        calls = []

        async def fake_ingest(tx, host, call_list, now):
            calls.append((host, call_list))
            captured.update(call_list[0])
            return {"inserted": 1, "ignored": 0, "linked_jobs": 1}

        async with repo.connection() as tx:
            original = spend.ingest
            spend.ingest = fake_ingest
            try:
                await spend.capture_codex_result(
                    tx,
                    job_id="job-c",
                    claimant=CLAIMANT,
                    model="gpt-6-astra",
                    result={"driver": "codex", "tail": "tokens used\n1,200"},
                    now=NOW,
                )
            finally:
                spend.ingest = original

        assert len(calls) == 1
        host, payload = calls[0]
        assert host == HOST
        expected = hashlib.sha256(f"codex:{HOST}:job-c:{started}".encode()).hexdigest()
        # The canonical claim-stamp id, not a ":result" placeholder.
        assert captured["event_id"] == expected
        assert captured["event_id"] != hashlib.sha256(f"codex:{HOST}:job-c:result".encode()).hexdigest()
        # The call carries tokens_total so ``ingest`` prices it as a Codex run.
        assert captured["tokens_total"] == 1200
        assert captured["job_id"] == "job-c"

        # Without a linked claim the capture is refused: no call is ingested,
        # because the canonical event identity cannot be derived.
        async with repo.connection() as tx:
            await tx.execute("DELETE FROM jobs WHERE id='job-c'")
            await tx.commit()
        calls.clear()
        async with repo.connection() as tx:
            spend.ingest = fake_ingest
            try:
                await spend.capture_codex_result(
                    tx,
                    job_id="job-c",
                    claimant=CLAIMANT,
                    model="gpt-6-astra",
                    result={"driver": "codex", "tail": "tokens used\n1,200"},
                    now=NOW,
                )
            finally:
                spend.ingest = original
        assert calls == []

    asyncio.run(run())


def test_shipped_codex_matches_capture_and_deduplicates(tmp_path):
    repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
    started = NOW - 300
    output = tmp_path / "codex.log"
    output.write_text("tokens used\n1,200")
    import os
    os.utime(output, (NOW, NOW))
    shipped = []
    spend_ship.ship_codex(output, "job-c", "gpt-6-astra", HOST, shipped.extend, started=started)

    async def run():
        await repo.init()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, kind, description, status, started_at, claimed_at, claimed_by, submitter_urn) "
                "VALUES (?,?,?,?,?,?,?,?)",
                ("job-c", "build:test", "test", "running", NOW - 3000, started, CLAIMANT, ACTOR),
            )
            original = spend.ingest
            captured = []

            async def record_ingest(tx, host, calls, now):
                captured.extend(calls)
                return await original(tx, host, calls, now)

            spend.ingest = record_ingest
            try:
                await spend.capture_codex_result(
                    tx, job_id="job-c", claimant=CLAIMANT, model="gpt-6-astra",
                    result={"driver": "codex", "tail": "tokens used\n1,200"}, now=NOW,
                )
            finally:
                spend.ingest = original
            assert shipped[0]["event_id"] == captured[0]["event_id"]
            assert await spend.ingest(tx, HOST, shipped, NOW) == {
                "inserted": 0, "ignored": 1, "linked_jobs": 0,
            }
            assert (await spend.rows(tx, "SELECT COUNT(*) FROM hive_spend_calls"))[0][0] == 1

    asyncio.run(run())


def test_mysql_spend_indexes_are_guarded():
    ddl = schema.portable_ddl("mysql")
    for name, target in schema.INDEXES.items():
        assert f"CREATE INDEX {name} ON {target}" in ddl
        assert f"index_name = '{name}'" in ddl
    assert ddl.count("FROM information_schema.statistics") == len(schema.INDEXES)
    assert ddl.count("EXECUTE hive_index_stmt") == len(schema.INDEXES)
    assert "CREATE INDEX IF NOT EXISTS" not in ddl


def test_spend_routes_are_registered_on_the_bus_app():
    from hive.bus.app import app

    paths = {(route.path, method) for route in app.routes for method in getattr(route, "methods", ())}
    assert ("/v1/stats/spend", "GET") in paths
    assert ("/v1/stats/spend/calls", "POST") in paths
