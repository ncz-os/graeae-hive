"""The verify-once / suite-cache deadlock (production 2026-11-13).

The verifier answers ``verified_once`` from the ledger (this head was measured against this target) and submits
nothing; the merge gate reads ``base_suite_cache``, which only a finished verify child still inside the tick's
listing window writes, and which expires after 24 h.  A head measured days ago had no cache row and could not be
measured again: ``suite_unknown`` for ever.  ``runner.refresh_suite_cache_from_ledger`` writes the row from the
ledger's measurement while the target tip it ran against is still the tip.
"""

from __future__ import annotations

import asyncio
import json
import logging

import pytest

from hive.cp import live_mergetrain, live_verifier, runner, verify_ledger
from hive.cp import merge_train as merge_train_mod

NOW = 1_800_000_000.0
HEAD = "b893d75571c1" + "0" * 28
TIP = "e3c946efa0" + "1" * 30
OLD_TIP = "9b4069e5e3" + "2" * 30
GREEN = {"passed": 10, "failed": 0}
BASE_RED = {"passed": 10, "failed": 1}


class FakeBus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra"}]


def _child(child_id, *, head=HEAD, repo="graeae-hive", base=TIP, tests_base=GREEN, tests_head=GREEN, at=NOW - 3_600):
    return {
        "id": child_id,
        "parent_job_id": "p1",
        "kind": "verify:build:zeroclaw",
        "status": "done",
        "repo": repo,
        "description": f"[verify] read-only verification of {head[:12]}. Run the repository suite on the base "
        f"(main) and again on the exact delivered commit {head} in a detached checkout",
        "started_at": at,
        "ended_at": at + 600,
        "claimed_by": "urn:agent:zeroclaw:hydra:x",
        "result": {
            "via": "hive_worker",
            "verify": True,
            "repo": repo,
            "head_sha": head,
            "base_sha": base,
            "tests_base": tests_base,
            "tests_head": tests_head,
            "verified_at": at + 600,
        },
    }


def _row(job_id="r1", *, repo="graeae-hive", head=HEAD, target=TIP, state="merge_ready", **extra):
    row = {
        "job_id": job_id,
        "state": state,
        "kind": "build:zeroclaw",
        "repo": repo,
        "head_branch": "hv/bl-ct-x-20261107",
        "target_branch": "main",
        "head_sha": head,
        "delivered_head": head,
        "target_sha": target,
        "entered_at": NOW - 100_000,
    }
    row.update(extra)
    return row


EVIDENCE_AT = NOW - 3_600 + 600  # a child's ``verified_at``: what the cache row is stamped with


def _port_tips(rows):
    """This tick's merge-port read: (repo, target branch) -> (read_at, tip), the rows' own target facts by default."""
    return {
        (str(r["repo"]), str(r["target_branch"])): (NOW, r["target_sha"])
        for r in rows
        if r.get("target_sha") and r.get("target_branch")
    }


def _run(tmp_path, children, rows, *, env=None, now=NOW, preset=None, twice=False, port_tips="rows"):
    """Record ``children`` in the ledger, optionally pre-seed cache rows, run the refresh; ``(report, cache)``."""
    runner._TARGET_TIPS.clear()
    runner._TARGET_TIPS.update(_port_tips(rows) if port_tips == "rows" else port_tips)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, children, now=now)
            for repo, head, failures, at in preset or ():
                await conn.execute(
                    "INSERT OR REPLACE INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) "
                    "VALUES (?, ?, ?, ?)",
                    (repo, head, json.dumps(failures), at),
                )
            await conn.commit()
            report = await runner.refresh_suite_cache_from_ledger(conn, rows, now=now, env=env)
            second = None
            if twice:
                second = await runner.refresh_suite_cache_from_ledger(conn, rows, now=now + 60, env=env)
            await conn.commit()
            cursor = await conn.execute("SELECT repo, tip_sha, failures_json, recorded_at FROM base_suite_cache")
            cache = {(r[0], r[1]): (json.loads(r[2]), r[3]) for r in await cursor.fetchall()}
            return (report, second, cache) if twice else (report, cache)

    return asyncio.run(work())


# (a) the exact deadlock shape -------------------------------------------------------------------------------


def test_a_green_measurement_at_the_current_target_gives_the_gate_a_row(tmp_path, monkeypatch):
    rows = [_row()]
    report, cache = _run(tmp_path, [_child("c1")], rows)
    assert report["refreshed"] == 1 and report["green"] == 1
    assert cache[("graeae-hive", HEAD)] == ([], EVIDENCE_AT), "stamped with the evidence, not the write"
    # and the merge gate's own reader (SshMergePort.suite_green) now answers green, not unknown
    monkeypatch.setenv("HIVE_CP_DB", str(tmp_path / "cp.db"))
    monkeypatch.setattr("time.time", lambda: NOW + 5)
    assert live_mergetrain.SshMergePort().suite_green("graeae-hive", HEAD) is True


def test_the_row_was_a_wait_for_the_verifier_before_the_refresh(tmp_path):
    """The other half of the deadlock: the verifier waits (verified_once) and never resubmits."""

    async def ledger():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [_child("c1")], now=NOW)
            return await verify_ledger.load(conn, now=NOW)

    decisions, _ = live_verifier.decide_verifier([_row()], now=NOW, bus=FakeBus(), ledger=asyncio.run(ledger()))
    assert decisions[0]["rule"] == live_verifier.RULE_VERIFIED_ONCE and decisions[0]["action"] == "wait"


# (b) a measurement at an old target ------------------------------------------------------------------------


def test_a_measurement_at_an_old_target_writes_nothing_and_the_verifier_reverifies(tmp_path):
    rows = [_row(target=TIP)]
    children = [_child("c1", base=OLD_TIP)]
    report, cache = _run(tmp_path, children, rows)
    assert cache == {} and report["refreshed"] == 0 and report["no_measurement_at_target"] == 1

    async def ledger():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            return await verify_ledger.load(conn, now=NOW)

    decisions, _ = live_verifier.decide_verifier(rows, now=NOW, bus=FakeBus(), ledger=asyncio.run(ledger()))
    assert decisions[0]["action"] == "submit_verification", "stale target: a fresh verification, not a wait"


def test_an_unknown_target_tip_is_never_refreshed(tmp_path):
    """``Ledger.measured`` answers ANY target when the tip is unknown: the refresh must not."""
    report, cache = _run(tmp_path, [_child("c1")], [_row(target="")])
    assert cache == {} and report["refreshed"] == 0


# (c) a red measurement -------------------------------------------------------------------------------------


def test_a_red_measurement_writes_the_regression_marker_never_green(tmp_path):
    children = [_child("c1", tests_base=GREEN, tests_head={"passed": 10, "failed": 3})]
    report, cache = _run(tmp_path, children, [_row()])
    assert cache[("graeae-hive", HEAD)][0] == ["regression:+3"]
    assert report["red"] == 1 and report["green"] == 0


def test_head_not_worse_than_a_red_base_is_green(tmp_path):
    """The operator's gate is 'tests not worse': a head failing as much as its base is the verdict suite_verdict gives."""
    children = [_child("c1", tests_base=BASE_RED, tests_head=BASE_RED)]
    _, cache = _run(tmp_path, children, [_row()])
    assert cache[("graeae-hive", HEAD)][0] == []


def test_no_counts_is_no_fact(tmp_path):
    children = [_child("c1", tests_head={"passed": 0, "failed": 0})]  # a suite that ran nothing proves nothing
    report, cache = _run(tmp_path, children, [_row()])
    assert cache == {} and report["refreshed"] == 0


# (d) the per-tick cap --------------------------------------------------------------------------------------


def test_the_per_tick_cap(tmp_path):
    heads = [f"{i:040x}" for i in range(1, 8)]
    children = [_child(f"c{i}", head=h) for i, h in enumerate(heads)]
    rows = [_row(f"r{i}", head=h) for i, h in enumerate(heads)]
    report, cache = _run(tmp_path, children, rows, env={"HIVE_CP_SUITE_LEDGER_REFRESH_PER_TICK": "3"})
    assert report["refreshed"] == 3 and report["capped"] == 4 and len(cache) == 3


def test_the_default_cap_is_fifty():
    assert runner.suite_ledger_refresh_cap({}) == 50
    assert runner.suite_ledger_refresh_cap({"HIVE_CP_SUITE_LEDGER_REFRESH_PER_TICK": "junk"}) == 50


def test_merge_ready_rows_are_refreshed_before_rows_still_in_review(tmp_path):
    h_ready, h_review = "a" * 40, "c" * 40
    children = [_child("c1", head=h_ready), _child("c2", head=h_review)]
    rows = [_row("r-review", head=h_review, state="awaiting_review", entered_at=1.0), _row("r-ready", head=h_ready)]
    _, cache = _run(tmp_path, children, rows, env={"HIVE_CP_SUITE_LEDGER_REFRESH_PER_TICK": "1"})
    assert list(cache) == [("graeae-hive", h_ready)]


# (e) the off switch ----------------------------------------------------------------------------------------


def test_the_off_switch_restores_todays_behaviour(tmp_path):
    for value in ("off", "0", "false", "no"):
        report, cache = _run(tmp_path, [_child("c1")], [_row()], env={"HIVE_CP_SUITE_LEDGER_REFRESH": value})
        assert report == {"skipped": "disabled"} and cache == {}
    assert runner.suite_ledger_refresh_enabled({}) is True
    assert runner.suite_ledger_refresh_enabled({"HIVE_CP_SUITE_LEDGER_REFRESH": "on"}) is True


def test_the_verify_once_kill_switch_also_means_no_refresh(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_VERIFY_ONCE", "0")
    report, cache = _run(tmp_path, [_child("c1")], [_row()])
    assert report == {"skipped": "no_ledger"} and cache == {}


# (f) lane B ------------------------------------------------------------------------------------------------


def test_lane_b_repos_are_untouched(tmp_path):
    names = ["riskyeats", "etlantis-core", "calliope", "ncz-os/riskyeats"]
    children = [_child(f"c{i}", repo=name) for i, name in enumerate(names)]
    rows = [_row(f"r{i}", repo=name) for i, name in enumerate(names)]
    report, cache = _run(tmp_path, children, rows)
    assert cache == {} and report["lane_b"] == 4 and report["refreshed"] == 0


def test_a_lane_b_branch_in_another_repo_is_untouched(tmp_path):
    report, cache = _run(tmp_path, [_child("c1")], [_row(head_branch="hv/riskyeats-fix-20261110")])
    assert cache == {} and report["lane_b"] == 1


def test_the_excluded_fact_is_honoured(tmp_path):
    _, cache = _run(tmp_path, [_child("c1")], [_row(lane_b_excluded=True)])
    assert cache == {}


# (g) idempotence -------------------------------------------------------------------------------------------


def test_a_fresh_row_is_not_rewritten(tmp_path):
    report, second, cache = _run(tmp_path, [_child("c1")], [_row()], twice=True)
    assert report["refreshed"] == 1
    assert second["refreshed"] == 0 and second["fresh"] == 1
    assert cache[("graeae-hive", HEAD)][1] == EVIDENCE_AT, "the second tick left recorded_at alone"


def test_a_row_older_than_the_evidence_is_refreshed(tmp_path):
    old = EVIDENCE_AT - 60
    report, cache = _run(tmp_path, [_child("c1")], [_row()], preset=[("graeae-hive", HEAD, [], old)])
    assert report["refreshed"] == 1 and cache[("graeae-hive", HEAD)][1] == EVIDENCE_AT


def test_a_row_at_least_as_new_as_the_evidence_is_kept(tmp_path):
    """Freshness is the EVIDENCE's age, not the age of the last write: a newer row is never overwritten."""
    newer = EVIDENCE_AT + 1
    report, cache = _run(tmp_path, [_child("c1")], [_row()], preset=[("graeae-hive", HEAD, ["regression:+9"], newer)])
    assert report["fresh"] == 1 and cache[("graeae-hive", HEAD)] == (["regression:+9"], newer)


def test_the_row_expires_with_the_evidence_not_with_the_write(tmp_path):
    """A measurement 23 h old gives a row the gate trusts for one more hour, never a fresh 24 h."""
    at = NOW - 23 * 3_600
    _, cache = _run(tmp_path, [_child("c1", at=at)], [_row()])
    assert NOW - cache[("graeae-hive", HEAD)][1] > 22 * 3_600


def test_each_head_is_considered_once_across_rows(tmp_path):
    report, cache = _run(tmp_path, [_child("c1")], [_row("r1"), _row("r2"), _row("r3")])
    assert report["considered"] == 1 and report["refreshed"] == 1 and len(cache) == 1


# the tick ---------------------------------------------------------------------------------------------------


class _Open:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class _Port:
    def current(self, repo, ref):
        return TIP if ref == "main" else HEAD

    def is_ancestor(self, repo, ancestor, descendant):
        return False


def _tick(tmp_path, jobs, *, env=None, monkeypatch=None):
    runner._UNMERGED_CACHE.clear()
    runner._TARGET_TIPS.clear()
    live_mergetrain.set_port(_Port())

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT OR IGNORE INTO merge_lanes (name, target, targets_json, apply) "
                "VALUES ('graeae-hive','main','[\"main\"]',1)"
            )
            await conn.commit()
            report = await runner.tick_async(
                connection=_Open(conn), bus_url="http://bus.invalid", fetcher=lambda: {"jobs": jobs}, now=NOW
            )
            cursor = await conn.execute("SELECT repo, tip_sha, failures_json FROM base_suite_cache")
            return report, await cursor.fetchall()

    try:
        return asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)


def _parent():
    return {
        "id": "01a1af13-38db-76e5-9898-a7778a364a7d",
        "status": "done",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": "hv/bl-ct-x-20261107",
        "base_branch": "main",
        "started_at": NOW - 90_000,
        "result": {"head_sha": HEAD, "remote_sha": HEAD, "commits": [HEAD]},
    }


def test_the_tick_refreshes_after_the_children_left_the_listing(tmp_path):
    """Tick 1 sees the verify child and records it in the ledger; tick 2 (the child out of the newest-N window,
    and the cache row expired) is the production shape: the ledger alone restores the row."""
    parent = _parent()
    child = _child("c1")
    child["parent_job_id"] = parent["id"]
    report1, cache1 = _tick(tmp_path, [parent, child])
    assert ("graeae-hive", HEAD) in {(r[0], r[1]) for r in cache1}

    async def expire():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await conn.execute("DELETE FROM base_suite_cache")
            await conn.commit()

    asyncio.run(expire())
    report2, cache2 = _tick(tmp_path, [parent])
    assert report2["suite_cache"]["written"] == 0
    assert report2["suite_ledger"]["refreshed"] == 1, report2["suite_ledger"]
    assert [(r[0], r[1], json.loads(r[2])) for r in cache2] == [("graeae-hive", HEAD, [])]


def test_the_tick_logs_the_refresh_once(tmp_path, caplog):
    parent = _parent()
    child = _child("c1")
    child["parent_job_id"] = parent["id"]
    _tick(tmp_path, [parent, child])
    asyncio.run(_wipe(tmp_path))
    with caplog.at_level(logging.INFO, logger=runner.LOGGER.name):
        _tick(tmp_path, [parent])
    lines = [r for r in caplog.records if "refreshed from the verify ledger" in r.getMessage()]
    assert len(lines) == 1


async def _wipe(tmp_path):
    async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
        await conn.execute("DELETE FROM base_suite_cache")
        await conn.commit()


# the review of 0cb44585 (lane B Opus, 2026-11-13) ----------------------------------------------------------


def test_the_tip_is_this_ticks_port_read_not_the_rows_persisted_fact(tmp_path):
    """MEDIUM: a stale target_sha fact matching an older-tip measurement wrote green over a red row measured at the
    current tip.  The tip must be the tick's port read AND equal the row's fact AND the measurement's target."""
    preset = [("graeae-hive", HEAD, ["regression:+2"], NOW - 13 * 3_600)]  # red, measured at the CURRENT tip
    children = [_child("c-old", base=OLD_TIP)]  # green, but at an older tip
    rows = [_row(target=OLD_TIP)]  # the persisted fact is stale
    report, cache = _run(tmp_path, children, rows, preset=preset, port_tips={("graeae-hive", "main"): (NOW, TIP)})
    assert cache[("graeae-hive", HEAD)] == (["regression:+2"], NOW - 13 * 3_600), "the red row is untouched"
    assert report["refreshed"] == 0 and report["stale_target"] == 1


def test_no_port_read_this_tick_writes_nothing(tmp_path):
    report, cache = _run(tmp_path, [_child("c1")], [_row()], port_tips={})
    assert cache == {} and report["refreshed"] == 0 and report["stale_target"] == 1


def test_an_expired_port_read_writes_nothing(tmp_path):
    expired = {("graeae-hive", "main"): (NOW - runner.UNMERGED_TTL_S - 1, TIP)}
    _, cache = _run(tmp_path, [_child("c1")], [_row()], port_tips=expired)
    assert cache == {}


def test_a_port_read_that_disagrees_with_the_measurement_writes_nothing(tmp_path):
    """The row's fact and the measurement agree (both TIP) but the port says the target moved on."""
    moved = {("graeae-hive", "main"): (NOW, OLD_TIP)}
    report, cache = _run(tmp_path, [_child("c1", base=TIP)], [_row(target=TIP)], port_tips=moved)
    assert cache == {} and report["stale_target"] == 1


def test_the_evidence_stamp_keeps_the_gates_ttl_honest(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_DB", str(tmp_path / "cp.db"))
    _run(tmp_path, [_child("c1", at=NOW - merge_train_mod.BASE_CACHE_TTL_S + 600)], [_row()])
    monkeypatch.setattr("time.time", lambda: NOW + 3_000)
    assert live_mergetrain.SshMergePort().suite_green("graeae-hive", HEAD) is None, "expired with its evidence"


def test_a_red_and_a_green_at_the_same_instant_write_red(tmp_path):
    """LOW2: ``Ledger.measured`` broke the tie by insertion order, so a green could stand over a red."""
    red = _child("c-red", tests_head={"passed": 10, "failed": 2})
    green = _child("c-green")
    for order in ([green, red], [red, green]):
        sub = tmp_path / f"o{order[0]['id']}"
        sub.mkdir()
        _, cache = _run(sub, order, [_row()])
        assert cache[("graeae-hive", HEAD)][0] == ["regression:+2"], [c["id"] for c in order]


def test_ledger_measured_prefers_red_on_a_tie():
    def entry(child_id, tests_head):
        return verify_ledger.Entry(
            child_id=child_id,
            repo="graeae-hive",
            head_sha=HEAD,
            target_sha=TIP,
            policy="1",
            status="measured",
            infra=False,
            failure_reason="",
            host="hydra",
            submitted_at=NOW - 900,
            finished_at=NOW - 300,
            tests_base=GREEN,
            tests_head=tests_head,
        )

    for entries in (
        [entry("g", GREEN), entry("r", {"passed": 10, "failed": 1})],
        [entry("r", {"passed": 10, "failed": 1}), entry("g", GREEN)],
    ):
        ledger = verify_ledger.Ledger(entries=entries, now=NOW)
        assert ledger.measured("graeae-hive", HEAD, TIP).child_id == "r"


def test_a_row_without_a_usable_tip_does_not_hide_a_sibling_with_a_valid_measurement(tmp_path):
    """LOW3: ``seen`` was keyed (repo, head), so the unmeasured-target row hid the one measured at the tip."""
    rows = [_row("r-unknown", target=""), _row("r-stale", target=OLD_TIP), _row("r-good")]
    report, cache = _run(tmp_path, [_child("c1")], rows, port_tips={("graeae-hive", "main"): (NOW, TIP)})
    assert cache[("graeae-hive", HEAD)][0] == [] and report["refreshed"] == 1


def test_a_lock_error_is_an_error_not_a_missing_table(tmp_path):
    """LOW4: any SELECT failure used to read as ``no_cache_table`` and the tick went on as if nothing happened."""
    import sqlite3

    class Locked:
        def __init__(self, conn):
            self.conn = conn

        async def execute(self, sql, params=()):
            if "FROM base_suite_cache" in sql:
                raise sqlite3.OperationalError("database is locked")
            return await self.conn.execute(sql, params)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [_child("c1")], now=NOW)
            await conn.commit()
            return await runner.refresh_suite_cache_from_ledger(Locked(conn), [_row()], now=NOW)

    runner._TARGET_TIPS.clear()
    runner._TARGET_TIPS.update(_port_tips([_row()]))
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(work())


def test_a_missing_cache_table_is_skipped(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [_child("c1")], now=NOW)
            await conn.execute("DROP TABLE base_suite_cache")
            await conn.commit()
            return await runner.refresh_suite_cache_from_ledger(conn, [_row()], now=NOW)

    runner._TARGET_TIPS.clear()
    runner._TARGET_TIPS.update(_port_tips([_row()]))
    assert asyncio.run(work()) == {"skipped": "no_cache_table"}


def test_the_tick_reports_a_refresh_error_and_rolls_back(tmp_path, monkeypatch):
    async def boom(*_a, **_k):
        raise RuntimeError("database is locked")

    monkeypatch.setattr(runner, "refresh_suite_cache_from_ledger", boom)
    parent = _parent()
    report, _ = _tick(tmp_path, [parent])
    assert "database is locked" in str(report["suite_ledger"]["error"])


def test_only_delivered_states_are_refreshed(tmp_path):
    """LOW6 (mutant: DELIVERED_STATES filter removed): a merged or closed row is not a candidate."""
    rows = [_row(state=state) for state in ("merged", "closed", "authoring", "failed")]
    report, cache = _run(tmp_path, [_child("c1")], rows)
    assert cache == {} and report["considered"] == 0


def test_the_measurements_target_is_rechecked_against_the_tip(tmp_path, monkeypatch):
    """LOW6 (mutant: the redundant same_sha re-check removed): a lookup that ignored its target must not write."""
    real = verify_ledger.Ledger.measured

    def sloppy(self, repo, head, target=""):
        return real(self, repo, head, "")  # any target, as the ledger itself answers an unknown one

    monkeypatch.setattr(verify_ledger.Ledger, "measured", sloppy)
    report, cache = _run(tmp_path, [_child("c1", base=OLD_TIP)], [_row(target=TIP)])
    assert cache == {} and report["refreshed"] == 0


def test_the_ticks_ledger_is_shared_not_loaded_again(tmp_path, monkeypatch):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [_child("c1")], now=NOW)
            await conn.commit()
            ledger = await verify_ledger.load(conn, now=NOW)

            async def never(*_a, **_k):
                raise AssertionError("the ledger was loaded a second time")

            monkeypatch.setattr(verify_ledger, "load", never)
            return await runner.refresh_suite_cache_from_ledger(conn, [_row()], now=NOW, ledger=ledger)

    runner._TARGET_TIPS.clear()
    runner._TARGET_TIPS.update(_port_tips([_row()]))
    assert asyncio.run(work())["refreshed"] == 1


def test_backfill_takes_the_ticks_ledger(tmp_path, monkeypatch):
    """Mutant: ``backfill_lifecycle`` ignoring ``ledger=`` and loading its own.  ``_reuse_ledger`` swallows the load
    errors a patched ``load`` would raise, so the assertion has to sit on ``_reuse_ledger`` itself."""

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)

            async def never(*_a, **_k):
                raise AssertionError("the ledger was loaded a second time")

            monkeypatch.setattr(runner, "_reuse_ledger", never)
            return await runner.backfill_lifecycle(conn, [_parent()], now=NOW, ledger=None)

    asyncio.run(work())


def test_a_tick_reads_the_ledger_once(tmp_path, monkeypatch):
    """Mutants: the tick not handing its ledger to the backfill, the backfill or the refresh loading again."""
    loads = []
    real_load = verify_ledger.load

    async def counting(conn, **kw):
        loads.append(1)
        return await real_load(conn, **kw)

    monkeypatch.setattr(verify_ledger, "load", counting)
    parent = _parent()
    child = _child("c1")
    child["parent_job_id"] = parent["id"]
    report, _ = _tick(tmp_path, [parent, child])
    assert "suite_ledger" in report
    assert len(loads) == 1, "backfill and refresh share the tick's ledger"


def test_a_head_is_judged_once_per_target_not_once_per_repo(tmp_path):
    """LOW3 (mutant: ``seen`` keyed (repo, head)): the same head on two target branches has two tips."""
    children = [_child("c-main", base=TIP), _child("c-rel", base=OLD_TIP, at=NOW - 7_200)]
    rows = [_row("r-main", target=TIP), _row("r-rel", target=OLD_TIP, target_branch="release")]
    report, cache = _run(tmp_path, children, rows)
    assert report["considered"] == 2, "each (head, target) is its own key"
    assert cache[("graeae-hive", HEAD)][1] == EVIDENCE_AT, "the newer evidence stands in the one cache slot"


# ---- the second review (2026-11-13) --------------------------------------------------------------------------


def _verdict(failed_head, *, at=NOW - 3_600):
    return {"tests_head": {"passed": 10, "failed": failed_head}, "at": at}


def test_a_red_at_any_current_tip_wins_the_one_cache_slot(tmp_path):
    """LOW3: the cache is keyed (repo, head); red@main (older) then green@release (newer) left it GREEN."""
    children = [
        _child("c-main", base=TIP, tests_head={"passed": 10, "failed": 3}, at=NOW - 7_200),
        _child("c-rel", base=OLD_TIP, at=NOW - 1_800),
    ]
    rows = [_row("r-rel", target=OLD_TIP, target_branch="release"), _row("r-main", target=TIP)]
    for order in (rows, rows[::-1]):
        sub = tmp_path / f"o{order[0]['job_id']}"
        sub.mkdir()
        report, cache = _run(sub, children, order)
        assert cache[("graeae-hive", HEAD)][0] == ["regression:+3"], [r["job_id"] for r in order]
        assert report["refreshed"] == 1 and report["red"] == 1


def test_a_red_candidate_replaces_a_newer_green_row_and_a_green_never_replaces_a_red_one(tmp_path):
    red = [_child("c1", tests_head={"passed": 10, "failed": 2}, at=NOW - 7_200)]
    newer_green = [("graeae-hive", HEAD, [], NOW - 60)]
    _, cache = _run(tmp_path, red, [_row()], preset=newer_green)
    assert cache[("graeae-hive", HEAD)][0] == ["regression:+2"], "a red at a current tip beats a green row"
    sub = tmp_path / "green"
    sub.mkdir()
    newer_red = [("graeae-hive", HEAD, ["regression:+5"], NOW - 60)]
    report, cache = _run(sub, [_child("c1")], [_row()], preset=newer_red)
    assert cache[("graeae-hive", HEAD)] == (["regression:+5"], NOW - 60) and report["fresh"] == 1


def test_a_future_finished_at_never_stamps_the_row_in_the_future(tmp_path):
    """LOW4: a clock-skewed host's ``verified_at`` would give a row that outlives its evidence."""
    _, cache = _run(tmp_path, [_child("c1", at=NOW + 50_000)], [_row()])
    assert cache[("graeae-hive", HEAD)][1] == NOW


def test_a_locked_ledger_is_an_error_not_a_missing_ledger(tmp_path, monkeypatch):
    """LOW5: ``_reuse_ledger`` swallowed the lock and the tick reported ``skipped: no_ledger``."""
    import sqlite3

    async def locked(*_a, **_k):
        raise sqlite3.OperationalError("database is locked")

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            monkeypatch.setattr(verify_ledger, "load", locked)
            return await runner.refresh_suite_cache_from_ledger(conn, [_row()], now=NOW)

    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(work())


def test_a_missing_ledger_table_is_a_quiet_skip(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute("DROP TABLE verify_ledger")
            await conn.commit()
            return await runner.refresh_suite_cache_from_ledger(conn, [_row()], now=NOW)

    assert asyncio.run(work()) == {"skipped": "no_ledger"}
