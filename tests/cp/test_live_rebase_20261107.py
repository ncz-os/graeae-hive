"""HCP-05: a self-based merge_ready row whose merge onto the lane target is clean is rebased, not asked.

Live case behind it: amd64-kernel-t2 job 01a1a534-0fa6, a doctor fix-in-place
round whose base IS its own head branch, asked one question per head and
waited for a person. When merging the lane target into its head is textually
clean the row is moved onto the lane target (compare-and-set on the old base)
and the ordinary merge path takes it from there. A stacked branch never takes
this path: it carries its base's commits.
"""

from __future__ import annotations

import asyncio
import sqlite3
import sys
from pathlib import Path

import aiosqlite
import pytest

from hive.cp import bus_client, live_mergetrain, live_rebase, live_registry, merge_lanes, runner, target_mismatch
from hive.cp.loops import _insert_decision

sys.path.insert(0, str(Path(__file__).parent))
from test_target_mismatch_20261107 import BASE_TIP, HEAD, NOW, TARGET, TIP, Port, _row  # noqa: E402

LANE_ON = merge_lanes.Lane("amd64-kernel-t2", TARGET, (TARGET,), repo_class="kernel", apply=True)


class CleanPort(Port):
    def __init__(self, *args, clean=True, **kwargs):
        super().__init__(*args, **kwargs)
        self.clean = clean

    def merge_clean(self, repo, target_sha, head_sha):
        return self.clean


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.delenv(target_mismatch.REBASE_CLEAN_ENV, raising=False)
    target_mismatch.clear_cache()
    live_mergetrain._CLEAN_CACHE.clear()
    yield
    live_mergetrain.set_port(None)
    live_mergetrain._CLEAN_CACHE.clear()


def _classify(row, port, lane=LANE_ON, *, now=NOW, escalate_at=NOW + 3000):
    return target_mismatch.classify(row, lane, port, now=now, escalate_at=escalate_at)


def test_a_self_based_row_that_merges_cleanly_is_rebased_not_asked():
    port = CleanPort({TARGET: TIP, _row()["head_branch"]: HEAD})
    entry = _classify(_row(), port, escalate_at=NOW - 1)  # past escalate_at: before this, the one question
    assert entry["rule"] == target_mismatch.RULE_REBASE_CLEAN
    assert entry["action"] == target_mismatch.ACT_REBASE and entry["tier"] == "automatic"
    assert entry["outcome"]["rebase_onto"] == TARGET and entry["outcome"]["target_tip"] == TIP


def test_a_conflicting_merge_refreshes_and_an_unknown_one_waits():
    port = CleanPort({TARGET: TIP, _row()["head_branch"]: HEAD}, clean=False)
    entry = _classify(_row(), port, escalate_at=NOW - 1)
    assert (entry["rule"], entry["action"]) == (target_mismatch.RULE_SELF_REFRESH, target_mismatch.ACT_RETARGET)
    port = CleanPort({TARGET: TIP, _row()["head_branch"]: HEAD}, clean=None)
    entry = _classify(_row(), port, escalate_at=NOW - 1)
    assert (entry["rule"], entry["action"]) == (target_mismatch.RULE_UNREADABLE, "wait")


def test_a_stacked_branch_is_never_rebased_even_when_clean():
    base = "feature/base-20261101"
    row = _row(target_branch=base, entered_at=NOW - 2 * target_mismatch.HOLD_MAX_S)
    port = CleanPort({TARGET: TIP, base: BASE_TIP, row["head_branch"]: HEAD})  # base NOT merged, hold expired
    entry = _classify(row, port, escalate_at=NOW - 1)
    # a clean merge never moves a stacked row: only its own commits are rebased, into a new head
    assert entry["action"] == target_mismatch.ACT_REBASE_ONTO
    assert entry["action"] != target_mismatch.ACT_REBASE
    gone = _row(target_branch="feature/vanished")
    entry = _classify(gone, CleanPort({TARGET: TIP, gone["head_branch"]: HEAD}), escalate_at=NOW - 1)
    assert entry["action"] == "ask_human"


def test_the_kill_switch_keeps_the_question(monkeypatch):
    monkeypatch.setenv(target_mismatch.REBASE_CLEAN_ENV, "off")
    port = CleanPort({TARGET: TIP, _row()["head_branch"]: HEAD})
    assert _classify(_row(), port, escalate_at=NOW - 1)["action"] == "ask_human"


def test_a_dry_run_lane_records_the_intent():
    lane = merge_lanes.Lane("amd64-kernel-t2", TARGET, (TARGET,), repo_class="kernel", apply=False)
    entry = _classify(_row(), CleanPort({TARGET: TIP, _row()["head_branch"]: HEAD}), lane)
    assert entry["action"] == target_mismatch.ACT_REBASE and entry["outcome"]["dry_run_lane"] is True


# ---- the handler ----------------------------------------------------------------------------------------


def _entry(**outcome):
    return {
        "job_id": "j1",
        "rule": target_mismatch.RULE_REBASE_CLEAN,
        "action": target_mismatch.ACT_REBASE,
        "tier": "automatic",
        "inputs": {"repo": "amd64-kernel-t2", "apply": True, "head_sha": HEAD},
        "outcome": {"rebase_onto": TARGET, **outcome},
    }


def _handle(entry, row, port):
    live_mergetrain.set_port(port)
    return asyncio.run(live_rebase.rebase_onto_target(object(), entry, row))


def test_the_handler_is_registered_for_the_merge_train():
    assert live_registry.handler_for("merge_train", target_mismatch.ACT_REBASE) is live_rebase.rebase_onto_target


def test_the_handler_reproves_the_clean_merge_and_answers_the_new_base():
    row = _row()
    out = _handle(_entry(), row, CleanPort({TARGET: TIP}))
    assert out["rebased_onto"] == TARGET and out["previous_base"] == row["target_branch"] and out["target_tip"] == TIP


@pytest.mark.parametrize(
    ("entry", "row", "port", "reason"),
    [
        (_entry(), {**_row(), "repo": "riskyeats"}, CleanPort({TARGET: TIP}), bus_client.LANE_B_REASON),
        (
            {**_entry(), "inputs": {"repo": "amd64-kernel-t2", "apply": False}},
            _row(),
            CleanPort({TARGET: TIP}),
            "lane_not_applied",
        ),
        (_entry(merge_policy="never"), _row(), CleanPort({TARGET: TIP}), "lane_policy_never"),
        (_entry(), _row(), CleanPort({TARGET: TIP}, clean=False), "rebase_not_clean"),
        (_entry(), _row(), CleanPort({TARGET: TIP}, clean=None), "rebase_unknown"),
        (_entry(), _row(), CleanPort({TARGET: TIP}, ancestors={(HEAD, TIP)}), "already_merged"),
        (_entry(), _row(), CleanPort({}, down=True), "target_unreadable"),
    ],
)
def test_the_handler_refuses_without_writing(entry, row, port, reason):
    with pytest.raises(live_registry.Refused) as refused:
        _handle(entry, row, port)
    assert str(refused.value) == reason


def test_the_handler_honours_the_kill_switch(monkeypatch):
    monkeypatch.setenv(target_mismatch.REBASE_CLEAN_ENV, "0")
    with pytest.raises(live_registry.Refused, match="rebase_clean_off"):
        _handle(_entry(), _row(), CleanPort({TARGET: TIP}))


# ---- the store step -------------------------------------------------------------------------------------


def test_apply_rebased_moves_the_row_once_with_compare_and_set():
    row = _row()

    async def go():
        async with aiosqlite.connect(":memory:") as conn:
            await runner.ensure_schema(conn)
            for job, base in (("j1", row["target_branch"]), ("j2", "someone/else-moved-it")):
                await conn.execute(
                    "INSERT INTO lifecycle (job_id, state, target_branch, updated_at) VALUES (?, 'merge_ready', ?, 0)",
                    (job, base),
                )
            for job in ("j1", "j2"):
                await _insert_decision(
                    conn,
                    job_id=job,
                    loop="merge_train",
                    rule=target_mismatch.RULE_REBASE_CLEAN,
                    action=target_mismatch.ACT_REBASE,
                    tier="automatic",
                    mode="live",
                    inputs={},
                    outcome={
                        "executed": True,
                        "response": {"rebased_onto": TARGET, "previous_base": row["target_branch"]},
                    },
                    timestamp=NOW,
                )
            first = await live_rebase.apply_rebased(conn, now=NOW)
            second = await live_rebase.apply_rebased(conn, now=NOW + 60)
            cursor = await conn.execute("SELECT job_id, target_branch FROM lifecycle ORDER BY job_id")
            return first, second, await cursor.fetchall()

    first, second, rows = asyncio.run(go())
    assert first == {"moved": ["j1"], "unchanged": 1}
    assert second == {"moved": [], "unchanged": 2}  # idempotent: the CAS no longer matches
    assert rows == [("j1", TARGET), ("j2", "someone/else-moved-it")]


def test_decide_execute_apply_then_the_row_is_an_ordinary_lane_row(tmp_path, monkeypatch):
    """Decide (merge train) -> execute live (the shared executor) -> apply_rebased -> decide again."""
    from hive.cp.lifecycle import DDL

    row = _row()
    path = tmp_path / "cp.db"
    conn = sqlite3.connect(path)
    conn.executescript(DDL)
    merge_lanes.sync_lanes(conn, {"amd64-kernel-t2": LANE_ON}, mode="live")
    conn.close()
    monkeypatch.setenv(bus_client.loop_actions_env("merge_train"), target_mismatch.ACT_REBASE)
    live_mergetrain.set_port(CleanPort({TARGET: TIP, row["head_branch"]: HEAD}))

    async def go():
        async with aiosqlite.connect(path) as db:
            await runner.ensure_schema(db)
            await db.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, updated_at) VALUES (?, ?, ?, ?, ?)",
                (row["job_id"], "merge_ready", NOW - 7 * 3600, row["target_branch"], NOW),
            )
            await db.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES ('merge_train', 'live', 5, 0, 0)"
            )
            await db.commit()
            rows = [{**row, "entered_at": NOW - 7 * 3600}]
            decisions, _reason = await runner.decide_merge_lanes(db, rows, now=NOW)
            first = [d for d in decisions if d["job_id"] == row["job_id"]]
            await db.commit()
            out = await runner.execute_live(db, "merge_train", first, rows, client=object(), now=NOW)
            applied = await live_rebase.apply_rebased(db, now=NOW)
            await db.commit()
            moved = (await (await db.execute("SELECT target_branch FROM lifecycle")).fetchall())[0][0]
            again, _ = await runner.decide_merge_lanes(db, [{**rows[0], "target_branch": moved}], now=NOW + 60)
            return first, out, applied, moved, again

    first, out, applied, moved, again = asyncio.run(go())
    assert [d["action"] for d in first] == [target_mismatch.ACT_REBASE]
    assert out["live_executed"] == 1, out
    assert applied["moved"] == [row["job_id"]] and moved == TARGET
    # on its lane target the row is no longer a mismatch: the merge path decides it
    assert [d["action"] for d in again if d["job_id"] == row["job_id"]] != [target_mismatch.ACT_REBASE]
