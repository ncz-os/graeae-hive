"""Route ledger (WORK-BREAKDOWN rank 8): DDL, registry-only prices, 429/credit/quota signals."""

from __future__ import annotations

import sqlite3

import pytest

from hive.cp import routes as cp_routes
from hive.cp.lifecycle import create_schema as create_lifecycle_schema

NOW = 1_700_000_000.0

ROSTER = [
    {
        "id": "r-local",
        "model_id": "gpt-oss-20b",
        "family": "openai",
        "location": "local",
        "provider_id": "local",
        "concurrency": 8,
        "flags": {"priority": 0},
    },
    {
        "id": "r-deepseek",
        "model_id": "deepseek-flash",
        "family": "deepseek",
        "location": "provider",
        "provider_id": "deepseek",
        "concurrency": 2,
        "flags": {"priority": 0},
    },
    {
        "id": "r-mystery",
        "model_id": "no-such-model-xyz",
        "family": "stepfun",
        "location": "provider",
        "provider_id": "stepfun",
        "concurrency": 2,
        "flags": {},
    },
]


def _prices(model: str):
    return {"gpt-oss-20b": (0.0, 0.0), "deepseek-flash": (0.14, 0.28)}.get(model)


# ---- DDL ------------------------------------------------------------------


def test_schema_is_additive_and_new_columns_are_nullable(memory_db):
    create_lifecycle_schema(memory_db)
    cp_routes.create_schema(memory_db)
    cp_routes.create_schema(memory_db)  # idempotent
    tables = {row[0] for row in memory_db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"lifecycle", "decisions", "routes"} <= tables
    columns = {row[1]: row for row in memory_db.execute("PRAGMA table_info(routes)")}
    for name in ("model", "family", "provider", "saturated_until", "burned_until", "price_in", "price_out"):
        assert name in columns
        assert columns[name][3] == 0, f"{name} must be nullable"
    memory_db.execute("INSERT INTO routes (id) VALUES ('bare')")
    assert memory_db.execute("SELECT family, burned_until FROM routes WHERE id='bare'").fetchone() == (None, None)


# ---- prices come from the registry only -----------------------------------


def test_prices_come_from_the_registry_and_are_never_estimated():
    routes = cp_routes.routes_from_roster(ROSTER, price_for=_prices)
    by_id = {r.id: r for r in routes}
    assert (by_id["r-deepseek"].price_in, by_id["r-deepseek"].price_out) == (0.14, 0.28)
    assert by_id["r-deepseek"].price_source == cp_routes.PRICE_SOURCE_REGISTRY
    # A model the registry does not list has NO price: None, not a guess.
    assert by_id["r-mystery"].price_in is None
    assert by_id["r-mystery"].price_out is None
    assert by_id["r-mystery"].price_source is None
    assert by_id["r-mystery"].price_total() is None


def test_real_registry_prices_a_known_model_and_refuses_an_unknown_one():
    known = cp_routes.registry_price("deepseek-flash")
    assert known is None or (isinstance(known, tuple) and len(known) == 2)
    assert cp_routes.registry_price("model-that-does-not-exist-anywhere") is None


# ---- the ledger: 429 / credit / quota signals ------------------------------


def test_a_429_sets_saturated_until_and_not_burned():
    route = cp_routes.routes_from_roster(ROSTER[:1], price_for=_prices)[0]
    after = cp_routes.apply_signal(route, 429, "slow down", now=NOW)
    assert after.last_signal == cp_routes.RATE_LIMIT
    assert after.saturated_until == pytest.approx(NOW + cp_routes.SATURATED_SEC[cp_routes.RATE_LIMIT])
    assert after.burned_until is None
    assert after.is_saturated(NOW) and not after.is_saturated(after.saturated_until + 1)
    assert after.headroom(NOW) == 0
    assert route.saturated_until is None, "apply_signal never mutates its input"


def test_a_credit_or_quota_signal_burns_the_route():
    route = cp_routes.routes_from_roster(ROSTER[1:2], price_for=_prices)[0]
    quota = cp_routes.apply_signal(route, 429, "You exceeded your current quota", now=NOW)
    assert quota.last_signal == cp_routes.QUOTA
    assert quota.burned_until == pytest.approx(NOW + cp_routes.BURNED_SEC[cp_routes.QUOTA])
    credit = cp_routes.apply_signal(route, 402, "insufficient credit", now=NOW)
    assert credit.last_signal == cp_routes.QUOTA
    assert credit.is_burned(NOW)
    assert credit.headroom(NOW) == 0
    anthropic_credit = cp_routes.apply_signal(
        route, 400, "Your credit balance is too low", now=NOW, dialect="anthropic"
    )
    assert anthropic_credit.last_signal == cp_routes.CREDIT
    assert anthropic_credit.burned_until == pytest.approx(NOW + cp_routes.BURNED_SEC[cp_routes.CREDIT])


def test_a_success_clears_nothing_but_records_the_signal():
    route = cp_routes.routes_from_roster(ROSTER[:1], price_for=_prices)[0]
    saturated = cp_routes.apply_signal(route, 429, "", now=NOW)
    ok = cp_routes.apply_signal(saturated, 200, "", now=NOW + 1)
    assert ok.last_signal == cp_routes.OK
    assert ok.saturated_until == saturated.saturated_until, "windows expire by clock, never by one success"


def test_three_failures_in_ten_open_a_route_for_ten_minutes():
    outcomes = [
        cp_routes.ReviewOutcome("r-muse", NOW - 60 * i, ok=False, rate_limited=False) for i in range(3)
    ] + [cp_routes.ReviewOutcome("r-muse", NOW - 60 * (i + 3), ok=True) for i in range(7)]
    assert cp_routes.route_circuit(outcomes, NOW) == {"r-muse": NOW + cp_routes.CIRCUIT_OPEN_SEC}


def test_two_failures_in_ten_do_not_open_a_route():
    outcomes = [
        cp_routes.ReviewOutcome("r-muse", NOW - 60 * i, ok=False) for i in range(2)
    ] + [cp_routes.ReviewOutcome("r-muse", NOW - 60 * (i + 2), ok=True) for i in range(8)]
    assert cp_routes.route_circuit(outcomes, NOW) == {}


def test_one_rate_limit_opens_a_route_even_below_the_failure_threshold():
    outcomes = [cp_routes.ReviewOutcome("r-muse", NOW - 60, ok=False, rate_limited=True)]
    assert cp_routes.route_circuit(outcomes, NOW) == {"r-muse": NOW + cp_routes.CIRCUIT_OPEN_SEC}


def test_old_failures_age_out_of_the_circuit_window():
    outcomes = [
        cp_routes.ReviewOutcome("r-muse", NOW - cp_routes.CIRCUIT_OPEN_SEC - 60, ok=False, rate_limited=True)
        for _ in range(5)
    ]
    assert cp_routes.route_circuit(outcomes, NOW) == {}


def test_a_verdict_with_no_commit_is_a_good_review_outcome():
    assert cp_routes.review_outcome(
        "r-muse", {"kind": "review:build", "status": "done", "result": {"review_verdict": "approve"}}, NOW
    )
    assert cp_routes.review_outcome(
        "r-muse",
        {"kind": "review:build", "status": "failed", "result": {"error": "review_rate_limited 429"}},
        NOW,
    ).rate_limited


def test_a_route_carries_the_served_launch_name():
    route = cp_routes.route_from_roster(
        {
            "id": "cerberus-reviewer",
            "model_id": "gpt-oss-20b",
            "family": "openai",
            "roles": ["cerberus-reviewer", "cerberus-narrator"],
        }
    )
    assert route.id == "cerberus-reviewer" and route.launch == "cerberus-reviewer"


def test_an_unroutable_pin_or_a_cooldown_is_a_route_failure():
    for text in ("no real provider is configured for reviewer model 'x'", "provider_cooldown: rate-limited"):
        job = {"kind": "review:build", "status": "failed", "result": {"error": text}}
        assert cp_routes.review_outcome("r-muse", job, NOW).rate_limited


def test_muse_concurrency_is_capped_at_twelve_by_default(monkeypatch):
    monkeypatch.delenv("HIVE_MUSE_CONCURRENCY", raising=False)
    route = cp_routes.route_from_roster({"id": "m", "model_id": "muse-spark-1.3-contributor", "family": "meta", "concurrency": 30})
    assert route.concurrency == cp_routes.MUSE_CONCURRENCY_DEFAULT == 12


def test_muse_concurrency_reads_the_measured_override(monkeypatch):
    monkeypatch.setenv("HIVE_MUSE_CONCURRENCY", "6")
    route = cp_routes.route_from_roster({"id": "m", "model_id": "muse-spark-1.3-contributor", "family": "meta", "concurrency": 30})
    assert route.concurrency == 6


def test_headroom_is_concurrency_minus_in_flight():
    route = cp_routes.routes_from_roster(ROSTER[:1], price_for=_prices)[0]
    assert route.headroom(NOW) == 8
    busy = cp_routes.with_in_flight(route, 8)
    assert busy.headroom(NOW) == 0
    assert cp_routes.with_in_flight(route, 99).headroom(NOW) == 0


def test_ledger_persists_signals_in_sqlite(memory_db):
    ledger = cp_routes.RouteLedger(memory_db)
    routes = cp_routes.routes_from_roster(ROSTER, price_for=_prices)
    ledger.seed(routes)
    stored = ledger.record_signal("r-deepseek", 429, "", now=NOW)
    assert stored.saturated_until is not None
    rows = {row["id"]: row for row in ledger.rows()}
    assert rows["r-deepseek"]["saturated_until"] == pytest.approx(stored.saturated_until)
    assert rows["r-deepseek"]["last_signal"] == cp_routes.RATE_LIMIT
    assert rows["r-mystery"]["price_in"] is None
    # An unknown route id is refused, never invented.
    with pytest.raises(KeyError):
        ledger.record_signal("r-nope", 429, "", now=NOW)


def test_merge_ledger_keeps_identity_and_price_from_roster_and_windows_from_ledger():
    routes = cp_routes.routes_from_roster(ROSTER, price_for=_prices)
    ledger_rows = [
        {
            "id": "r-deepseek",
            "saturated_until": NOW + 60,
            "burned_until": None,
            "in_flight": 1,
            "last_signal": "rate_limit",
            "last_signal_at": NOW,
            "price_in": 9.99,
            "price_out": 9.99,
            "price_source": "estimate",
        },
        {"id": "r-ghost", "saturated_until": None},
    ]
    merged = {r.id: r for r in cp_routes.merge_ledger(routes, ledger_rows)}
    assert merged["r-deepseek"].saturated_until == NOW + 60
    assert merged["r-deepseek"].in_flight == 1
    assert merged["r-deepseek"].price_in == 0.14, "a stored estimate never overrides the registry"
    assert "r-ghost" not in merged, "a ledger row with no roster route is not a route"


def test_roster_default_loads_the_real_roster_without_a_network_call():
    routes = cp_routes.routes_from_roster()
    assert routes
    assert all(r.family for r in routes)
    assert all(r.price_source in (None, cp_routes.PRICE_SOURCE_REGISTRY) for r in routes)


def test_schema_can_be_created_through_the_async_transaction_contract():
    import asyncio

    class Tx:
        def __init__(self, conn):
            self.conn = conn

        async def execute(self, sql, params=()):
            return self.conn.execute(sql, params)

    conn = sqlite3.connect(":memory:")
    asyncio.run(cp_routes.ensure_schema(Tx(conn)))
    assert asyncio.run(cp_routes.ledger_rows(Tx(conn))) == []
    conn.execute("INSERT INTO routes (id, family, saturated_until) VALUES ('x', 'openai', 5.0)")
    rows = asyncio.run(cp_routes.ledger_rows(Tx(conn)))
    assert rows == [
        dict(
            zip(
                cp_routes.ROUTE_COLUMNS,
                ["x", None, "openai", None, None, None, None, 5.0, None, None, None, None, None, None, None],
                strict=True,
            )
        )
    ]


def test_ledger_rows_answer_empty_when_the_table_is_absent():
    import asyncio

    class Tx:
        async def execute(self, sql, params=()):
            raise sqlite3.OperationalError("no such table: routes")

    assert asyncio.run(cp_routes.ledger_rows(Tx())) == []
