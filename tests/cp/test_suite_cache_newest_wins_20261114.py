"""The merge gate's suite cache takes the newest CURRENT-TIP measurement of a head, stamped with its evidence time.

Production 2026-11-14 (mnemos lane): three merge_ready rows were refused ``suite_red`` although the newest
verification at the current target tip was green.  ``record_suite_cache`` wrote one row per finished verify child in
the listing, so the LAST child in the listing won -- the OLDEST measurement (against an older target tip) -- and it
stamped the row ``now`` on every tick, which kept a stale red "fresh" and made ``refresh_suite_cache_from_ledger``
(which never lets an older stamp replace a newer one) skip the green it had read from the ledger.

Rules under test (``runner.record_suite_cache``):

* one row per (repo, head); the chosen child ranks (measured at a CURRENT target tip, has a time, time, red);
* the row is stamped with the child's own time (never after ``now``); an untimed child is stamped ``now`` and loses
  to any timed one;
* a row already stamped LATER than the evidence stays, except that a red never lets a green row stand;
* ``HIVE_CP_SUITE_PASSED_DROP_GUARD=on`` writes ``regression:passed_drop`` for a head whose passed count fell
  more than ``max(10, ceil(2 % of base passed))`` below the base's although its failed count did not grow.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import runner

NOW = 1_800_000_000.0
HEAD = "d" * 40
TIP = "e" * 40
OLD_TIP = "c" * 40
BASE = {"passed": 10, "failed": 1}
HEAD_GREEN = {"passed": 10, "failed": 1}
HEAD_RED = {"passed": 10, "failed": 4}


@pytest.fixture(autouse=True)
def _tips():
    runner._TARGET_TIPS.clear()
    yield
    runner._TARGET_TIPS.clear()


def _known_tip(tip=TIP, repo="mnemos", target="master", at=NOW):
    runner._TARGET_TIPS[(repo, target)] = (at, tip)


def _child(child_id, *, at, tests_head, head=HEAD, repo="mnemos", via="ended_at", base_sha=None, tests_base=BASE):
    row = {
        "id": child_id,
        "kind": "verify:build:zeroclaw",
        "status": "done",
        "repo": repo,
        "result": {"head_sha": head, "tests_base": tests_base, "tests_head": tests_head},
    }
    if base_sha:
        row["result"]["base_sha"] = base_sha
    if via == "ended_at":
        row["ended_at"] = at
    elif via == "verified_at":
        row["result"]["verified_at"] = at
    return row


def _record(tmp_path, rows, *, preset=(), now=NOW, env=None):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            for repo, head, failures, at in preset:
                await conn.execute(
                    "INSERT OR REPLACE INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) "
                    "VALUES (?, ?, ?, ?)",
                    (repo, head, json.dumps(failures), at),
                )
            report = await runner.record_suite_cache(conn, rows, now=now, env=env)
            await conn.commit()
            cursor = await conn.execute("SELECT repo, tip_sha, failures_json, recorded_at FROM base_suite_cache")
            return report, {(r[0], r[1]): (json.loads(r[2]), r[3]) for r in await cursor.fetchall()}

    return asyncio.run(work())


# --- newest wins ------------------------------------------------------------------------------------------------


def test_the_newest_measurement_wins_whatever_the_listing_order(tmp_path):
    old_red = _child("c-old", at=NOW - 7_200, tests_head=HEAD_RED)
    new_green = _child("c-new", at=NOW - 600, tests_head=HEAD_GREEN)
    for name, order in (("newest_first", [new_green, old_red]), ("oldest_first", [old_red, new_green])):
        sub = tmp_path / name
        sub.mkdir()
        report, cache = _record(sub, order)
        assert cache[("mnemos", HEAD)][0] == [], "the newer, green measurement decides"
        assert report["written"] == 1


def test_a_newer_red_still_beats_an_older_green(tmp_path):
    old_green = _child("c-old", at=NOW - 7_200, tests_head=HEAD_GREEN)
    new_red = _child("c-new", at=NOW - 600, tests_head=HEAD_RED)
    _, cache = _record(tmp_path, [old_green, new_red])
    assert cache[("mnemos", HEAD)][0] == ["regression:+3"]


def test_the_row_is_stamped_with_the_evidence_time_not_the_tick(tmp_path):
    _, cache = _record(tmp_path, [_child("c1", at=NOW - 3_600, tests_head=HEAD_GREEN)])
    assert cache[("mnemos", HEAD)][1] == NOW - 3_600, "a measurement expires with its own age"


def test_verified_at_is_the_evidence_time_when_the_result_carries_it(tmp_path):
    _, cache = _record(tmp_path, [_child("c1", at=NOW - 1_800, tests_head=HEAD_GREEN, via="verified_at")])
    assert cache[("mnemos", HEAD)][1] == NOW - 1_800


def test_a_tie_is_red(tmp_path):
    rows = [_child("c-a", at=NOW - 600, tests_head=HEAD_GREEN), _child("c-b", at=NOW - 600, tests_head=HEAD_RED)]
    _, cache = _record(tmp_path, rows)
    assert cache[("mnemos", HEAD)][0] == ["regression:+3"], "equal evidence never lets a green hide a red"


def test_evidence_is_never_in_the_future(tmp_path):
    _, cache = _record(tmp_path, [_child("c1", at=NOW + 99_999, tests_head=HEAD_GREEN)])
    assert cache[("mnemos", HEAD)][1] == NOW


def test_other_heads_and_repos_are_independent(tmp_path):
    rows = [
        _child("a", at=NOW - 60, tests_head=HEAD_GREEN, head="a" * 40),
        _child("b", at=NOW - 60, tests_head=HEAD_RED, head="b" * 40),
        _child("c", at=NOW - 60, tests_head=HEAD_RED, head="a" * 40, repo="zoder"),
    ]
    report, cache = _record(tmp_path, rows)
    assert cache[("mnemos", "a" * 40)][0] == []
    assert cache[("mnemos", "b" * 40)][0] == ["regression:+3"]
    assert cache[("zoder", "a" * 40)][0] == ["regression:+3"]
    assert report["written"] == 3


def test_a_second_tick_over_the_same_children_changes_nothing(tmp_path):
    rows = [_child("c-old", at=NOW - 7_200, tests_head=HEAD_RED), _child("c-new", at=NOW - 600, tests_head=HEAD_GREEN)]
    _, first = _record(tmp_path, rows)
    _, again = _record(tmp_path, rows, now=NOW + 60)
    assert first == again


# --- the target tip ---------------------------------------------------------------------------------------------


def test_an_older_red_at_the_current_tip_beats_a_newer_green_at_an_old_tip(tmp_path):
    _known_tip()
    rows = [
        _child("at-tip-red", at=NOW - 7_200, tests_head=HEAD_RED, base_sha=TIP),
        _child("old-tip-green", at=NOW - 600, tests_head=HEAD_GREEN, base_sha=OLD_TIP),
    ]
    for name, order in (("a", rows), ("b", rows[::-1])):
        sub = tmp_path / name
        sub.mkdir()
        _, cache = _record(sub, order)
        assert cache[("mnemos", HEAD)] == (["regression:+3"], NOW - 7_200)


def test_an_older_green_at_the_current_tip_beats_a_newer_red_at_an_old_tip(tmp_path):
    """The live shape: the newest measurement is the one against the tip the train merges onto."""
    _known_tip()
    rows = [
        _child("at-tip-green", at=NOW - 7_200, tests_head=HEAD_GREEN, base_sha=TIP),
        _child("old-tip-red", at=NOW - 600, tests_head=HEAD_RED, base_sha=OLD_TIP),
    ]
    _, cache = _record(tmp_path, rows)
    assert cache[("mnemos", HEAD)] == ([], NOW - 7_200)


def test_among_current_tip_measurements_the_newest_wins_and_a_tie_is_red(tmp_path):
    _known_tip()
    rows = [
        _child("a", at=NOW - 7_200, tests_head=HEAD_RED, base_sha=TIP),
        _child("b", at=NOW - 600, tests_head=HEAD_GREEN, base_sha=TIP),
    ]
    _, cache = _record(tmp_path, rows)
    assert cache[("mnemos", HEAD)][0] == []
    tie = [
        _child("a", at=NOW - 600, tests_head=HEAD_GREEN, base_sha=TIP),
        _child("b", at=NOW - 600, tests_head=HEAD_RED, base_sha=TIP),
    ]
    sub = tmp_path / "tie"
    sub.mkdir()
    _, cache = _record(sub, tie)
    assert cache[("mnemos", HEAD)][0] == ["regression:+3"]


def test_without_a_measurement_at_the_tip_the_newest_overall_decides(tmp_path):
    _known_tip()
    rows = [
        _child("old", at=NOW - 7_200, tests_head=HEAD_RED, base_sha=OLD_TIP),
        _child("newer", at=NOW - 600, tests_head=HEAD_GREEN, base_sha="b" * 40),
    ]
    _, cache = _record(tmp_path, rows)
    assert cache[("mnemos", HEAD)][0] == []


def test_a_tip_read_for_another_repo_or_too_long_ago_does_not_count(tmp_path):
    runner._TARGET_TIPS[("zoder", "master")] = (NOW, TIP)
    runner._TARGET_TIPS[("mnemos", "master")] = (NOW - runner.UNMERGED_TTL_S - 1, TIP)
    rows = [
        _child("red", at=NOW - 7_200, tests_head=HEAD_RED, base_sha=TIP),
        _child("green", at=NOW - 600, tests_head=HEAD_GREEN, base_sha=OLD_TIP),
    ]
    _, cache = _record(tmp_path, rows)
    assert cache[("mnemos", HEAD)][0] == [], "no current tip is known for mnemos: the newest decides"


def test_any_target_branch_tip_of_the_repo_counts(tmp_path):
    _known_tip(target="main")
    _known_tip(tip=OLD_TIP, target="deploy/x")
    rows = [
        _child("on-main", at=NOW - 7_200, tests_head=HEAD_RED, base_sha=TIP),
        _child("on-deploy", at=NOW - 7_100, tests_head=HEAD_GREEN, base_sha=OLD_TIP),
    ]
    _, cache = _record(tmp_path, rows)
    assert cache[("mnemos", HEAD)][0] == [], "both are current tips of the repo: the newer decides"


def test_a_tip_is_compared_by_prefix_like_the_ledger(tmp_path):
    _known_tip(tip=TIP)
    rows = [
        _child("short", at=NOW - 7_200, tests_head=HEAD_RED, base_sha=TIP[:12]),
        _child("other", at=NOW - 600, tests_head=HEAD_GREEN, base_sha=OLD_TIP),
    ]
    _, cache = _record(tmp_path, rows)
    assert cache[("mnemos", HEAD)][0] == ["regression:+3"]


# --- untimed children -------------------------------------------------------------------------------------------


def test_an_untimed_child_alone_is_stamped_now(tmp_path):
    _, cache = _record(tmp_path, [_child("c1", at=0, tests_head=HEAD_GREEN, via="none")])
    assert cache[("mnemos", HEAD)] == ([], NOW)


def test_an_untimed_child_never_beats_a_timed_one(tmp_path):
    timed = _child("timed", at=NOW - 3_600, tests_head=HEAD_RED)
    untimed = _child("untimed", at=0, tests_head=HEAD_GREEN, via="none")
    for name, order in (("a", [timed, untimed]), ("b", [untimed, timed])):
        sub = tmp_path / name
        sub.mkdir()
        _, cache = _record(sub, order)
        assert cache[("mnemos", HEAD)] == (["regression:+3"], NOW - 3_600)


def test_an_untimed_child_loses_a_tie_with_a_timed_one_at_now(tmp_path):
    timed = _child("timed", at=NOW, tests_head=HEAD_RED)
    untimed = _child("untimed", at=0, tests_head=HEAD_GREEN, via="none")
    _, cache = _record(tmp_path, [untimed, timed])
    assert cache[("mnemos", HEAD)][0] == ["regression:+3"]


# --- an existing row --------------------------------------------------------------------------------------------


def test_older_evidence_never_replaces_a_newer_row(tmp_path):
    child = _child("c", at=NOW - 7_200, tests_head=HEAD_GREEN)
    _, cache = _record(tmp_path, [child], preset=[("mnemos", HEAD, [], NOW - 600)])
    assert cache[("mnemos", HEAD)] == ([], NOW - 600)
    sub = tmp_path / "red"
    sub.mkdir()
    _, cache = _record(sub, [child], preset=[("mnemos", HEAD, ["regression:+9"], NOW - 600)])
    assert cache[("mnemos", HEAD)] == (["regression:+9"], NOW - 600), "a newer red is not argued with by an older green"


def test_a_red_never_lets_a_newer_green_row_stand(tmp_path):
    child = _child("c", at=NOW - 7_200, tests_head=HEAD_RED)
    _, cache = _record(tmp_path, [child], preset=[("mnemos", HEAD, [], NOW - 600)])
    assert cache[("mnemos", HEAD)] == (["regression:+3"], NOW - 7_200)


def test_newer_evidence_replaces_an_older_row(tmp_path):
    child = _child("c", at=NOW - 600, tests_head=HEAD_GREEN)
    _, cache = _record(tmp_path, [child], preset=[("mnemos", HEAD, ["regression:+7"], NOW - 7_200)])
    assert cache[("mnemos", HEAD)] == ([], NOW - 600)


def test_an_equal_stamp_keeps_a_red_over_a_green(tmp_path):
    child = _child("c", at=NOW - 600, tests_head=HEAD_GREEN)
    _, cache = _record(tmp_path, [child], preset=[("mnemos", HEAD, ["regression:+7"], NOW - 600)])
    assert cache[("mnemos", HEAD)][0] == ["regression:+7"]
    sub = tmp_path / "g"
    sub.mkdir()
    red = _child("c", at=NOW - 600, tests_head=HEAD_RED)
    _, cache = _record(sub, [red], preset=[("mnemos", HEAD, [], NOW - 600)])
    assert cache[("mnemos", HEAD)][0] == ["regression:+3"]


# --- the passed-count guard -------------------------------------------------------------------------------------

BIG_BASE = {"passed": 7552, "failed": 101}


def _guard_child(passed, failed=98, **kw):
    return _child("g", at=NOW - 600, tests_head={"passed": passed, "failed": failed}, tests_base=BIG_BASE, **kw)


def test_the_guard_is_off_by_default(tmp_path):
    _, cache = _record(tmp_path, [_guard_child(6837)])
    assert cache[("mnemos", HEAD)][0] == [], "the 01a1c63a-e3d1 shape (715 fewer passed, fewer failed) is green"


@pytest.mark.parametrize("value", ["on", "ON", "1", "true", "yes"])
def test_the_guard_writes_passed_drop_when_on(tmp_path, value):
    _, cache = _record(tmp_path, [_guard_child(6837)], env={"HIVE_CP_SUITE_PASSED_DROP_GUARD": value})
    assert cache[("mnemos", HEAD)][0] == ["regression:passed_drop"]


@pytest.mark.parametrize("value", ["off", "", "0", "no", "banana"])
def test_any_other_value_is_off(tmp_path, value):
    _, cache = _record(tmp_path, [_guard_child(6837)], env={"HIVE_CP_SUITE_PASSED_DROP_GUARD": value})
    assert cache[("mnemos", HEAD)][0] == []


ON = {"HIVE_CP_SUITE_PASSED_DROP_GUARD": "on"}


def test_the_threshold_is_the_larger_of_ten_and_two_percent_of_base_passed():
    base = {"passed": 7552, "failed": 1}  # 2 % = 151.04 -> 152
    head = lambda passed: {"passed": passed, "failed": 1}  # noqa: E731
    assert runner.cache_verdict(base, head(7552 - 152), env=ON) == []
    assert runner.cache_verdict(base, head(7552 - 153), env=ON) == ["regression:passed_drop"]
    small = {"passed": 100, "failed": 1}  # 2 % = 2 -> the floor of 10 applies
    assert runner.cache_verdict(small, head(90), env=ON) == []
    assert runner.cache_verdict(small, head(89), env=ON) == ["regression:passed_drop"]
    assert runner.cache_verdict(small, head(150), env=ON) == [], "more tests are never a drop"


def test_a_failed_count_regression_keeps_its_own_verdict_and_the_guard_never_makes_red_green():
    base = {"passed": 100, "failed": 1}
    assert runner.cache_verdict(base, {"passed": 10, "failed": 5}, env=ON) == ["regression:+4"]
    assert runner.cache_verdict(base, {"passed": 99, "failed": 1}, env=ON) == []
    assert runner.cache_verdict(None, {"passed": 1, "failed": 0}, env=ON) is None
    assert runner.cache_verdict(base, {"passed": 0, "failed": 0}, env=ON) is None
    assert runner.cache_verdict({"failed": 1}, {"passed": 5, "failed": 1}, env=ON) == [], "no base passed: no rule"


def test_suite_verdict_itself_is_unchanged():
    assert runner.suite_verdict({"passed": 7552, "failed": 101}, {"passed": 6837, "failed": 98}) == []


def test_the_ledger_refresh_applies_the_same_guard(tmp_path):
    from hive.cp import verify_ledger

    child = {
        "id": "c1",
        "parent_job_id": "p1",
        "kind": "verify:build:zeroclaw",
        "status": "done",
        "repo": "graeae-hive",
        "description": f"[verify] read-only verification of {HEAD[:12]}. Run the suite on the exact delivered commit {HEAD}",
        "started_at": NOW - 4_000,
        "ended_at": NOW - 3_000,
        "claimed_by": "urn:agent:zeroclaw:hydra:x",
        "result": {
            "via": "hive_worker",
            "verify": True,
            "repo": "graeae-hive",
            "head_sha": HEAD,
            "base_sha": TIP,
            "tests_base": BIG_BASE,
            "tests_head": {"passed": 6837, "failed": 98},
            "verified_at": NOW - 3_000,
        },
    }
    row = {
        "job_id": "r1",
        "state": "merge_ready",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": "hv/x-20261114",
        "target_branch": "main",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "target_sha": TIP,
        "entered_at": NOW - 100_000,
    }

    def run(env):
        runner._TARGET_TIPS[("graeae-hive", "main")] = (NOW, TIP)

        async def work():
            async with runner.sqlite_connection(str(tmp_path / f"{len(env)}.db")) as conn:
                await runner.ensure_schema(conn)
                await verify_ledger.record_children(conn, [child], now=NOW)
                await conn.commit()
                await runner.refresh_suite_cache_from_ledger(conn, [row], now=NOW, env=env)
                await conn.commit()
                cursor = await conn.execute("SELECT failures_json FROM base_suite_cache")
                return [json.loads(r[0]) for r in await cursor.fetchall()]

        return asyncio.run(work())

    assert run({}) == [[]]
    assert run(ON) == [["regression:passed_drop"]]
