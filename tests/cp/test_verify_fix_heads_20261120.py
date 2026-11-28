import asyncio
import json

import pytest

from hive.cp import closure_sweep, live_verify_fix, runner
from tests.cp.test_verify_fix_round_20261111 import HEAD, NOW, OTHER, _decide, _executed, _row
from tests.test_closure_sweep_loop_20261110 import _pick_muse
from tests.test_closure_sweep_loop_20261110 import _row as closure_row


@pytest.mark.parametrize("hard,counts", [(True, True), (["compile"], True), (True, False)])
def test_hard_failure_requests_bounded_fix(hard, counts):
    row = _row(tests_head={**({"passed": 0, "failed": 0} if counts else {}), "hard_failed": hard})
    entry = _decide([row])[0]
    assert entry["action"] == "submit_verify_fix"
    assert entry["inputs"]["head_counts"]["hard_failed"] == hard
    assert "hard" in live_verify_fix.fix_spec(entry)["description"].lower()
    history = live_verify_fix.history_from_records([_executed(fix_id="one"), _executed(fix_id="two")])
    capped = live_verify_fix.decide([row], now=NOW, history=history, approved=lambda _: True, terminal_children={"two"})
    assert capped[0]["rule"] == "verify_fix_cap"


@pytest.mark.parametrize("child_head", [HEAD, None])
def test_done_fix_without_new_head_retries_with_reason(child_head):
    history = live_verify_fix.history_from_records([_executed()])
    child = {"job_id": "fix-1", "status": "done", "head_sha": child_head}
    released = live_verify_fix.terminal_children(history, [child])
    entry = live_verify_fix.decide(
        [_row()], now=NOW, history=history, approved=lambda _: True, terminal_children=released
    )[0]
    assert entry["action"] == "submit_verify_fix"
    assert entry["inputs"]["retry_reason"] == "done_unchanged_head"


@pytest.mark.parametrize("old_head", [OTHER, OTHER[:12]])
def test_closure_reconsiders_moved_head(tmp_path, old_head):
    async def run():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) VALUES (?, ?, 'closure_sweep', 'closure', 'record_closure_state', 'automatic', 'live', ?, ?, ?)",
                ("d1", "w1", json.dumps({"expected": {"head_sha": old_head}}), json.dumps({"executed": True}), NOW - 1),
            )
            entries, _ = await closure_sweep.decide(conn, [closure_row()], now=NOW, pick=_pick_muse)
            entry = next(e for e in entries if e.get("job_id") == "w1")
            assert entry["rule"] != closure_sweep.RULE_ALREADY_DECIDED

    asyncio.run(run())


@pytest.mark.parametrize("status,head", [("done", OTHER), ("running", HEAD), ("failed", HEAD)])
def test_fix_child_release_requires_terminal_or_unchanged(status, head):
    history = live_verify_fix.history_from_records([_executed()])
    released = live_verify_fix.terminal_children(history, [{"job_id": "fix-1", "status": status, "head_sha": head}])
    assert ("fix-1" in released) == (status == "failed")


@pytest.mark.parametrize("old_head", ["a" * 40, None])
def test_closure_keeps_hold_for_same_or_unknown_recorded_head(tmp_path, old_head):
    async def run():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) VALUES (?, ?, 'closure_sweep', 'closure', 'record_closure_state', 'automatic', 'live', ?, ?, ?)",
                ("d1", "w1", json.dumps({"expected": {"head_sha": old_head}}), json.dumps({"executed": True}), NOW - 1),
            )
            entries, _ = await closure_sweep.decide(conn, [closure_row()], now=NOW, pick=_pick_muse)
            assert next(e for e in entries if e.get("job_id") == "w1")["rule"] == closure_sweep.RULE_ALREADY_DECIDED

    asyncio.run(run())
