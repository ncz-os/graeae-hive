"""Progress regressions for retry clocks; no bus or forge writes."""

import asyncio
import copy
from dataclasses import replace

import pytest

import hive.cp.runner  # noqa: F401 - initialize the runner/handler import cycle
from hive.cp import approvals, class_remedy, live_verifier, remedy_tick, verify_ledger


def test_old_transient_clock_has_bounded_work(monkeypatch):
    original = class_remedy.backoff_delay
    calls = 0

    def bounded(attempt, schedule):
        nonlocal calls
        calls += 1
        assert calls <= 10, "one old wait row must not monopolize the tick"
        return original(attempt, schedule)

    monkeypatch.setattr(class_remedy, "backoff_delay", bounded)
    assert remedy_tick.next_retry_at(0, now=1_800_000_000, schedule=(1, 2, 3)) == 1_800_000_003


@pytest.mark.parametrize("entered", [float("nan"), float("-inf")])
def test_nonfinite_retry_start_cannot_spin(entered, monkeypatch):
    calls = 0

    def bounded(attempt, schedule):
        nonlocal calls
        calls += 1
        assert calls <= 10, "malformed clock must not stop the runner"
        return 1

    monkeypatch.setattr(class_remedy, "backoff_delay", bounded)
    assert remedy_tick.next_retry_at(entered, now=100, schedule=(1,)) == 101


def test_retry_boundary_matches_finite_reference_schedule():
    for schedule in ((1,), (1, 2, 3), (300, 900, 3600, 14400)):
        for now in (0, 1, 2, 3, 6, 30, 100, 300, 1200, 19200, 19201):
            expected, attempt = 0, 1
            while expected <= now:
                expected += class_remedy.backoff_delay(attempt, schedule)
                attempt += 1
            assert remedy_tick.next_retry_at(0, now=now, schedule=schedule) == expected


@pytest.mark.parametrize("finished", [0.0, 100.0])
def test_verification_backoff_exits_with_missing_finish_clock(finished):
    entry = verify_ledger.Entry(
        "child",
        "repo",
        "a" * 40,
        "b" * 40,
        "1",
        "failed",
        True,
        "timeout",
        "host",
        100.0,
        finished,
    )
    rules = []
    for now in (100.0, 400.0, 700.0):
        ledger = verify_ledger.Ledger([entry], now)
        rule, _ = live_verifier._ledger_gate(
            ledger, {}, repo="repo", head=entry.head_sha, target=entry.target_sha, now=now
        )
        rules.append(rule)
    assert rules == ["verification_backoff", "", ""]


@pytest.mark.parametrize("rule", ["repo_not_configured", "target_mismatch", "no_exact_target"])
def test_permanent_ask_bare_rule_is_exempt_when_stale_asks_enabled(rule, monkeypatch):
    monkeypatch.setattr(remedy_tick, "_SURFACED", {})
    entry = {"job_id": "job", "rule": rule, "action": "ask_human", "outcome": {"human": "operator"}}
    row = {"job_id": "job", "final_verdict": "reviewer_unavailable"}
    out, count = remedy_tick.defer_transient_asks([entry], [row], now=100, environ={remedy_tick.STALE_LABEL_ENV: "on"})
    assert (out, count) == ([entry], 0)


@pytest.mark.parametrize("hard", [True, 1])
def test_malformed_hard_failure_does_not_poison_verification_listing(hard):
    row = {
        "id": "child",
        "repo": "repo",
        "status": "done",
        "kind": "verify:build:repo",
        "result": {
            "head_sha": "a" * 40,
            "tests_base": {"passed": 10, "failed": 0},
            "tests_head": {"passed": 10, "failed": 0, "hard_failed": hard},
        },
    }
    fields = verify_ledger._observe(row)
    assert fields["regression"] == 1
    assert fields["status"] == "measured"
    row["result"]["tests_head"]["hard_failed"] = []
    assert verify_ledger._observe(row)["regression"] == 0


def test_ledger_retains_red_poison_row_and_processes_next_child(tmp_path):
    async def check():
        bad = {
            "id": "bad",
            "repo": "repo",
            "status": "done",
            "kind": "verify:build:repo",
            "description": "[verify] read-only build",
            "started_at": 100,
            "ended_at": 200,
            "result": {
                "head_sha": "a" * 40,
                "tests_base": {"passed": 10, "failed": 0},
                "tests_head": {"passed": 10, "failed": 0, "hard_failed": True},
            },
        }
        good = copy.deepcopy(bad)
        good["id"] = "good"
        good["result"]["head_sha"] = "b" * 40
        good["result"]["tests_head"]["hard_failed"] = []
        async with hive.cp.runner.sqlite_connection(str(tmp_path / "ledger.db")) as conn:
            await verify_ledger.ensure_schema(conn)
            counts = await verify_ledger.record_children(conn, [bad, good], now=300)
            assert counts["recorded"] == 2
            cursor = await conn.execute("SELECT child_id, regression FROM verify_ledger ORDER BY child_id")
            assert [tuple(row) for row in await cursor.fetchall()] == [("bad", 1), ("good", 0)]
            ledger = await verify_ledger.load(conn, now=300)
            facts = verify_ledger.reuse_facts(ledger, repo="repo", head="a" * 40)
            assert not approvals.suite_not_worse(facts["tests_base"], facts["tests_head"])

    asyncio.run(check())


def test_hard_failure_survives_ledger_counts_round_trip():
    counts = {"passed": 10, "failed": 0, "hard_failed": ["compile"]}
    restored = verify_ledger._load_counts(verify_ledger._counts(counts))
    assert not approvals.suite_not_worse({"passed": 10, "failed": 0}, restored)


def test_hard_failure_wins_equal_time_measurement_tie():
    green = verify_ledger.Entry(
        "green",
        "repo",
        "a" * 40,
        "b" * 40,
        "1",
        "measured",
        False,
        "",
        "host",
        100,
        200,
        tests_base={"passed": 10, "failed": 0},
        tests_head={"passed": 10, "failed": 0},
    )
    red = replace(green, child_id="red", tests_head={"passed": 10, "failed": 0, "hard_failed": True})
    ledger = verify_ledger.Ledger([green, red], now=300)
    assert ledger.measured("repo", "a" * 40).child_id == "red"


def test_legacy_red_ledger_measurement_never_reused_as_green(tmp_path):
    async def check():
        async with hive.cp.runner.sqlite_connection(str(tmp_path / "legacy.db")) as conn:
            await verify_ledger.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO verify_ledger "
                "(child_id, repo, head_sha, policy, status, regression, submitted_at, finished_at, seen_at, "
                "tests_base, tests_head) VALUES (?, ?, ?, '1', 'measured', 1, 100, 200, 200, ?, ?)",
                ("legacy", "repo", "a" * 40, '{"passed":10,"failed":0}', '{"passed":10,"failed":0}'),
            )
            ledger = await verify_ledger.load(conn, now=300)
            facts = verify_ledger.reuse_facts(ledger, repo="repo", head="a" * 40)
            assert not approvals.suite_not_worse(facts["tests_base"], facts["tests_head"])
            assert hive.cp.runner.cache_verdict(facts["tests_base"], facts["tests_head"])

    asyncio.run(check())
