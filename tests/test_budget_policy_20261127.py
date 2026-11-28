"""Operator openings use explicit, period-bound absolute limits in synthetic databases."""

import asyncio
import copy
import json
from datetime import UTC, datetime

import pytest

from hive.bus import budget
from hive.bus.domain import spend
from hive.persistence.sqlite import SqliteHiveRepository
from hive.tools import budget_policy as policy
from hive.tools import spend_collect

NOW = datetime(2026, 11, 27, 12, tzinfo=UTC).timestamp()
HANDOFF = policy.read_json(policy.HANDOFF)


def opening(amounts, *, revision=None, now=NOW, external=0):
    data = policy.template(policy.buckets(HANDOFF, now))
    data["apply_before"] = datetime.fromtimestamp(now + 86400, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = []
    for row in data["buckets"]:
        key = row["account"], row["period"]
        if key in amounts:
            row["net_cap_usd"] = amounts[key]
            row["expected_revision"] = revision
            row["ends_at"] = row["ends_at"] or "2027-01-01"
            if key == ("fleet", "week"):
                row["external_counted_usd"] = external
                row["external_as_of"] = datetime.fromtimestamp(now, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            rows.append(row)
    data["buckets"] = rows
    return data


def test_blank_template_and_default_preview_open_no_database(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(policy.time, "time", lambda: NOW)
    monkeypatch.setattr(policy, "get_hive_repository", lambda *a, **kw: pytest.fail("opened database"))
    assert policy.main([]) == 0
    blank = json.loads(capsys.readouterr().out)
    rows = {(r["account"], r["period"]): r for r in blank["buckets"]}
    assert {k: v["maximum_usd"] for k, v in rows.items()} == {
        ("fleet", "week"): "200",
        ("anthropic-credit", "credit"): "175",
        ("anthropic-credit", "day_soft"): "20",
        ("openai-api-credit", "credit"): "100",
        ("mimo-direct", "credit"): "40",
        ("meta-muse-api", "week"): "0",
    }
    assert all(r["net_cap_usd"] is None for r in rows.values())
    assert rows["fleet", "week"]["external_counted_usd"] is None
    assert rows["fleet", "week"]["external_as_of"] is None
    path = tmp_path / "baseline.json"
    path.write_text(json.dumps(opening({("fleet", "week"): "12.345678"})))
    assert policy.main([str(path)]) == 0
    assert json.loads(capsys.readouterr().out)[0]["cap_micro"] == 12345678
    assert not (tmp_path / "agents.db").exists()


def test_required_bounds_expiry_and_exact_money():
    data = opening({("openai-api-credit", "credit"): 100})
    assert data["buckets"][0]["ends_at"] == "2026-12-26"
    expired = policy.utc_date("2026-12-26")
    assert ("openai-api-credit", "credit") not in policy.buckets(HANDOFF, expired)
    for key, val in (
        ("begins_at", "2026-11-26"),
        ("ends_at", "2026-12-27"),
        ("net_cap_usd", True),
        ("net_cap_usd", "NaN"),
        ("net_cap_usd", "100.000000000000000000000000000000000000001"),
        ("expected_revision", True),
        ("net_cap_usd", 101),
        ("account", "eih"),
    ):
        bad = copy.deepcopy(data)
        bad["buckets"][0][key] = val
        with pytest.raises(ValueError):
            policy.proposals(HANDOFF, bad, NOW)
    with pytest.raises(ValueError):
        policy.proposals(HANDOFF, {**data, "apply_before": "2026-11-27T12:00:00Z"}, NOW)
    with pytest.raises(ValueError):
        policy.proposals(HANDOFF, {**data, "buckets": data["buckets"] * 2}, NOW)


def test_meta_never_automatically_reopens_after_december_first():
    from hive.core.model_registry import price_for
    from hive.core.provider_manifest import load_manifest

    manifest = load_manifest()
    provider = manifest.providers["meta"]
    assert provider["billing"] == "metered" and provider["concurrency_cap"] == 0
    ember = manifest.models["muse-ember-1.0"]
    assert (ember["price_in"], ember["price_out"]) == price_for("muse-ember-1.0") == (0.10, 0.50)
    later = policy.utc_date("2026-12-01")
    key = "meta-muse-api", "week"
    for now in (NOW, later):
        with pytest.raises(ValueError):
            policy.proposals(HANDOFF, opening({key: "1"}, now=now), now)
    revised = copy.deepcopy(HANDOFF)
    revised["providers"]["meta-muse-api"]["ceiling_usd"] = 7
    with pytest.raises(ValueError):
        policy.proposals(revised, opening({key: "1"}), NOW)
    assert policy.proposals(revised, opening({key: "2"}, now=later), later)[key][2] == 2 * budget.MICRO


async def add_call(tx, attempt, account, amount, state):
    await tx.execute(
        "INSERT INTO hive_budget_calls (attempt_id,job_id,actor,claim_stamp,provider,model,in_bound,out_bound,"
        "account,in_price,out_price,amount_micro,state,created_at,expires_at,ended_at) "
        "VALUES (?, 'job','actor',1,'provider','model',1,1,?,'1','1',?,?,?, ?,?)",
        (attempt, account, amount, state, NOW - 4, NOW + 40, NOW - 2 if state == "settled" else None),
    )


def test_cas_and_exposure_are_atomic_and_replays_do_not_reset_spend(tmp_path):
    async def check():
        repo = SqliteHiveRepository(str(tmp_path / "db"))
        await repo.init()
        fleet = ("fleet", "week")
        provider = ("mimo-direct", "credit")

        async def apply(amounts, rev=None):
            return await policy.apply_policy(repo, HANDOFF, opening(amounts, revision=rev), clock=lambda: NOW)

        assert [r["revision"] for r in await apply({fleet: 20, provider: 12})] == [1, 1]
        async with repo.connection() as tx:
            await add_call(tx, "s", provider[0], 3 * budget.MICRO, "settled")
            await add_call(tx, "h", provider[0], 2 * budget.MICRO, "held")
            await add_call(tx, "u", provider[0], 1 * budget.MICRO, "uncertain")
            await tx.commit()
        assert all(r["action"] == "unchanged" for r in await apply({fleet: 20, provider: 12}))
        assert (await apply({provider: 10}, 1))[0]["revision"] == 2
        assert (await apply({provider: 12}, 2))[0]["revision"] == 3
        with pytest.raises(policy.PolicyError, match="revision conflict"):
            await apply({fleet: 1, provider: 10}, 1)
        before = await policy.inspect_policy(repo, HANDOFF, clock=lambda: NOW)
        rows = {(row["account"], row["period"]): row for row in before}
        assert rows[fleet]["revision"] == 1 and rows[fleet]["cap_micro"] == 20 * budget.MICRO
        assert rows[provider]["recorded_micro_by_state"] == {"settled": 3000000, "held": 2000000, "uncertain": 1000000}
        async with repo.connection() as tx:
            assert await budget.available(tx, provider[0], NOW, 6 * budget.MICRO)
            assert await budget.available(tx, provider[0], NOW, 6 * budget.MICRO + 1) is None
        # Two isolated connections with the same expected revision may not both change the cap.
        results = await asyncio.gather(apply({provider: 8}, 3), apply({provider: 9}, 3), return_exceptions=True)
        assert sum(isinstance(result, policy.PolicyError) for result in results) == 1
        assert sum(isinstance(result, list) for result in results) == 1
        await repo.close()

    asyncio.run(check())


def test_apply_rechecks_expiry_after_waiting_for_reservation_mutex(tmp_path):
    async def check():
        repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
        await repo.init()
        waiting = asyncio.Event()

        class WaitingRepository(SqliteHiveRepository):
            async def lock_provider_slots(self, tx):
                waiting.set()
                await super().lock_provider_slots(tx)

        other = WaitingRepository(repo.db_path)
        now = [NOW]
        async with repo.connection() as tx:
            await repo.lock_provider_slots(tx)
            task = asyncio.create_task(
                policy.apply_policy(
                    other,
                    HANDOFF,
                    opening({("fleet", "week"): 12}),
                    clock=lambda: now[0],
                )
            )
            await asyncio.wait_for(waiting.wait(), timeout=5)
            assert not task.done()
            now[0] += 86400
            await tx.rollback()
        with pytest.raises(policy.PolicyError, match="expired"):
            await task
        assert all(x["revision"] is None for x in await policy.inspect_policy(repo, HANDOFF, clock=lambda: NOW))
        await repo.close()

    asyncio.run(check())


def test_deepseek_requires_checked_fresh_latest_balance(tmp_path):
    def sample(flag, amount="94.75", currency="USD"):
        payload = {"balance_infos": [{"currency": currency, "total_balance": amount}]}
        if flag is not None:
            payload["is_available"] = flag
        return spend_collect.read_provider(
            "deepseek", NOW, env={"DEEPSEEK_API_KEY": "fixture"}, fetch=lambda *_: payload
        )

    state, balance, report = sample(True)
    assert (state, balance) == ("ok", 94.75)
    assert json.loads(report)["is_available"] is True
    for amount in ("94.75", "0"):
        assert sample(False, amount)[:2] == ("unavailable", float(amount))
    assert sample(False, "-1") == sample(False, "NaN") == sample(False, "10", "CNY") == ("unavailable", None, None)
    assert sample("true") == sample(None) == ("error", None, None)

    async def check():
        repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
        await repo.init()
        plan = opening({("fleet", "week"): 200})
        await policy.apply_policy(repo, HANDOFF, plan, clock=lambda: NOW)
        async with repo.connection() as tx:

            async def put(offset, state, amount, report=None):
                await tx.execute(
                    "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd,daily_report) "
                    "VALUES ('deepseek',?,?,?,?)",
                    (NOW + offset, state, amount, report),
                )

            async def admitted(extra):
                return await budget.available(tx, "deepseek-direct", NOW, extra)

            await put(-1200, "available", 99)
            assert await admitted(1) is None
            await put(-840, "ok", 99)
            assert await admitted(1) is None
            for offset, invalid in enumerate(('{"is_available":false}', '{"is_available":"true"}', "broken", "[]"), 1):
                await put(-840 + offset, "ok", 99, invalid)
                assert await admitted(1) is None
            await put(-700, "available", 94.75)
            assert await admitted(94750000)
            assert await admitted(94750001) is None
            await put(-10, "unavailable", 99)
            assert await admitted(1) is None
            await put(1, "available", 99)
            assert await admitted(1) is None
        await repo.close()

    asyncio.run(check())


@pytest.mark.parametrize(("available", "amount", "state", "balance"), [
    (True, "94.75", "ok", 94.75),
    (False, "94.75", "unavailable", 94.75),
    (False, "invalid", "unavailable", None),
    (True, "0", "ok", 0),
])
def test_deepseek_snapshot_health_and_balance(tmp_path, available, amount, state, balance):
    async def check():
        repo = SqliteHiveRepository(str(tmp_path / "snapshot.db"))
        await repo.init()
        payload = {"is_available": available, "balance_infos": [{"currency": "USD", "total_balance": amount}]}
        states = await spend_collect.collect(
            repo, stamp=NOW, env={"DEEPSEEK_API_KEY": "fixture"}, fetch=lambda *_: payload,
        )
        assert states["deepseek"] == state
        async with repo.connection() as tx:
            sql = "SELECT state,balance_usd FROM hive_spend_snapshots WHERE provider='deepseek'"
            assert [tuple(row) for row in await spend.rows(tx, sql)] == [(state, balance)]
            healthy = await spend.rows(tx, sql + " AND state='ok'")
            assert [tuple(row) for row in healthy] == ([(state, balance)] if available else [])
            totals = (await spend.provider_totals(tx, NOW))["deepseek"]
            assert totals["state"] == state
            assert totals["last_success_at"] == (NOW if available else None)
            assert await budget.cash_reading(tx, NOW) == ((balance * budget.MICRO, 0, NOW) if available else None)
        await repo.close()

    asyncio.run(check())


def test_deepseek_collector_keeps_old_balance_sql_and_cutover_debits(tmp_path):
    async def check():
        repo = SqliteHiveRepository(str(tmp_path / "mixed-cash.db"))
        await repo.init()
        anchor = NOW - 600
        await policy.apply_policy(repo, HANDOFF, opening({("fleet", "week"): 200}, now=anchor), clock=lambda: NOW)
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd) VALUES ('deepseek',?,'ok',25)",
                (anchor,),
            )
            assert await budget.cash_reading(tx, NOW) is None
            # The previous collector recorded a known refusal as an ok row with a marker.
            await tx.execute(
                "INSERT INTO hive_spend_snapshots (provider,sampled_at,state,balance_usd,daily_report) "
                "VALUES ('deepseek',?,'ok',22,?)", (anchor + 100, '{"is_available":false}'),
            )
            reported = (await spend.provider_totals(tx, NOW))["deepseek"]
            assert reported["state"] == "unavailable" and reported["last_success_at"] == anchor
            assert await budget.cash_reading(tx, NOW) is None
            await tx.commit()
        await spend_collect.collect(
            repo, stamp=NOW, env={"DEEPSEEK_API_KEY": "fixture"},
            fetch=lambda *_: {"is_available": True, "balance_infos": [{"currency": "USD", "total_balance": "20"}]},
        )
        async with repo.connection() as tx:
            # The pre-upgrade bus selects successful balances this way.
            rows = await spend.rows(
                tx, "SELECT sampled_at,balance_usd FROM hive_spend_snapshots WHERE provider=? "
                "AND state='ok' ORDER BY sampled_at", ("deepseek",),
            )
            assert [tuple(row) for row in rows] == [(anchor, 25), (NOW, 20)]
            repaired = await spend.rows(
                tx, "SELECT state,balance_usd FROM hive_spend_snapshots WHERE provider='deepseek' AND sampled_at=?",
                (anchor + 100,),
            )
            assert tuple(repaired[0]) == ("unavailable", 22)
            fresh, pending, stamp = await budget.cash_reading(tx, NOW)
            assert (fresh, pending, stamp) == (20 * budget.MICRO, 0, NOW)
            assert (await budget.fleet_week(tx, NOW))["observed_external_micro"] == 5 * budget.MICRO
            reported = (await spend.provider_totals(tx, NOW))["deepseek"]
            assert reported["state"] == "ok" and reported["last_success_at"] == NOW
            assert reported["windows"]["24h"]["usd"] == 5
        await repo.close()

    asyncio.run(check())


def test_cli_applies_existing_db_only_and_reports_active_revision(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(policy.time, "time", lambda: NOW)
    db = tmp_path / "fixture.db"
    plan = tmp_path / "opening.json"
    plan.write_text(json.dumps(opening({("fleet", "week"): 7})))
    argv = ["--apply", "--backend", "sqlite", "--database", str(db), str(plan)]
    with pytest.raises(SystemExit) as refused:
        policy.main(argv)
    assert refused.value.code == 1 and not db.exists()
    asyncio.run(SqliteHiveRepository(str(db)).init())
    assert policy.main(argv) == 0
    inserted = json.loads(capsys.readouterr().out)[0]
    assert inserted["action"] == "inserted" and inserted["external_micro"] == 0
    assert inserted["external_as_of"] == "2026-11-27T12:00:00Z"
    assert policy.main(argv) == 0
    assert json.loads(capsys.readouterr().out)[0]["action"] == "unchanged"
    assert policy.main(["--inspect", "--backend", "sqlite", "--database", str(db)]) == 0
    row = json.loads(capsys.readouterr().out)[0]
    assert row["revision"] == 1 and row["active"] and row["cap_micro"] == 7 * budget.MICRO


def test_policy_refuses_unclassified_providers_and_retired_monthly_limit():
    for account, value in (("deepseek-direct", None), ("anthropic-credit", True), ("mimo-direct", "true")):
        changed = copy.deepcopy(HANDOFF)
        changed["providers"][account]["counts_toward_fleet_ceiling"] = value
        with pytest.raises(policy.PolicyError):
            policy.buckets(changed, NOW)
    changed = copy.deepcopy(HANDOFF)
    changed["providers"]["deepseek-direct"]["ceiling_usd"] = 100
    with pytest.raises(policy.PolicyError):
        policy.buckets(changed, NOW)
    for field, value in (("ceiling_usd", 180), ("warn_at_pct", 80)):
        changed = copy.deepcopy(HANDOFF)
        changed["fleet"][field] = value
        with pytest.raises(policy.PolicyError):
            policy.buckets(changed, NOW)


def test_unavailable_zero_balance_contributes_last_drop_but_cannot_fund(tmp_path):
    async def check():
        repo = SqliteHiveRepository(str(tmp_path / "cash.db"))
        await repo.init()
        plan = opening({("fleet", "week"): 200}, now=NOW - 600)
        await policy.apply_policy(repo, HANDOFF, plan, clock=lambda: NOW)
        for stamp, available, balances in (
            (NOW - 600, True, [{"currency": "USD", "total_balance": "17"}]),
            (NOW - 20, False, [{"currency": "USD", "total_balance": "0"}]),
            (NOW, False, []),
        ):
            response = {"is_available": available, "balance_infos": balances}
            states = await spend_collect.collect(
                repo, stamp=stamp, env={"DEEPSEEK_API_KEY": "fixture"}, fetch=lambda *_, data=response: data
            )
            assert states["deepseek"] == ("ok" if available else "unavailable")
            if not available:
                async with repo.connection() as tx:
                    assert await budget.cash_reading(tx, stamp) is None
        async with repo.connection() as tx:
            balances = await spend.rows(
                tx, "SELECT sampled_at,balance_usd FROM hive_spend_snapshots WHERE provider='deepseek' "
                "AND state='ok' ORDER BY sampled_at",
            )
            assert [tuple(row) for row in balances] == [(NOW - 600, 17)]
            assert await budget.available(tx, "deepseek-direct", NOW, 1) is None
            assert (await budget.fleet_week(tx, NOW))["observed_external_micro"] == 17 * budget.MICRO
            for stamp in (NOW - 20, NOW):
                report = (await spend.provider_totals(tx, stamp))["deepseek"]
                assert report["state"] == "unavailable" and report["windows"]["24h"]["usd"] == 17
                assert report["last_success_at"] == NOW - 600
        await repo.close()

    asyncio.run(check())


def test_external_opening_requires_exact_weekly_total_and_measurement_time():
    key = ("fleet", "week")
    valid = opening({key: 0}, external="220.000001")
    assert policy.proposals(HANDOFF, valid, NOW)[key][4:] == (220000001, NOW)
    for field, bad_value in (
        ("external_counted_usd", -1),
        ("external_counted_usd", "0.0000001"),
        ("external_counted_usd", "9223372036854.775808"),
        ("external_counted_usd", None),
        ("external_counted_usd", False),
        ("external_as_of", "2026-11-22T23:59:59Z"),
        ("external_as_of", "2026-11-27T12:00:01Z"),
        ("external_as_of", None),
        ("net_cap_usd", "0.000001"),
    ):
        bad = copy.deepcopy(valid)
        bad["buckets"][0][field] = bad_value
        with pytest.raises(ValueError):
            policy.proposals(HANDOFF, bad, NOW)
    credit = opening({("anthropic-credit", "credit"): 175})
    credit["buckets"][0]["external_counted_usd"] = 1
    with pytest.raises(policy.PolicyError):
        policy.proposals(HANDOFF, credit, NOW)


def test_external_correction_alone_is_versioned_and_never_backdated(tmp_path):
    async def check():
        repo = SqliteHiveRepository(str(tmp_path / "correction.db"))
        await repo.init()
        key = ("fleet", "week")
        first = opening({key: 0}, external=220)
        update = opening({key: 0}, revision=1, external=221)

        async def apply(proposal):
            return await policy.apply_policy(repo, HANDOFF, proposal, clock=lambda: NOW)

        assert (await apply(first))[0]["revision"] == 1
        assert (await apply(update))[0]["revision"] == 2
        assert (await apply(update))[0]["action"] == "unchanged"
        with pytest.raises(policy.PolicyError, match="revision conflict"):
            await apply(first)
        older = opening({key: 0}, revision=2, now=NOW - 1, external=215)
        with pytest.raises(policy.PolicyError, match="precedes"):
            await apply(older)
        inspect = await policy.inspect_policy(repo, HANDOFF, clock=lambda: NOW)
        fleet = next(row for row in inspect if row["account"] == "fleet")
        assert fleet["external_micro"] == 221 * budget.MICRO
        assert fleet["external_as_of"] == "2026-11-27T12:00:00Z"
        assert fleet["revision"] == 2
        assert not fleet["recorded_micro_by_state"]
        await repo.close()

    asyncio.run(check())
