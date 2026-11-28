"""The verifier and deployer are wired to real inputs (operator 2026-11-05: implement)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from hive.cp import deploy_facts, runner

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0


def _write(tmp_path, **over):
    data = {"integrate_tip": "aaa111", "deployed_head": "bbb222", "at": NOW - 60}
    data.update(over)
    path = tmp_path / "facts.json"
    path.write_text(json.dumps(data))
    return str(path)


def test_fresh_facts_are_read(tmp_path):
    assert deploy_facts.read_facts(_write(tmp_path), now=NOW) == {"integrate_tip": "aaa111", "deployed_head": "bbb222"}


def test_the_ancestry_flag_is_passed_through_when_the_timer_sends_it(tmp_path):
    """The timer may answer "the tip holds commits the deployed head lacks" itself (INBOX 24)."""
    assert deploy_facts.read_facts(_write(tmp_path, tip_has_new_commits=False), now=NOW)["tip_has_new_commits"] is False
    assert deploy_facts.read_facts(_write(tmp_path, tip_has_new_commits=True), now=NOW)["tip_has_new_commits"] is True


def test_a_non_boolean_ancestry_flag_is_dropped(tmp_path):
    facts = deploy_facts.read_facts(_write(tmp_path, tip_has_new_commits="yes"), now=NOW)
    assert "tip_has_new_commits" not in facts


def test_stale_missing_or_malformed_facts_are_empty(tmp_path):
    assert deploy_facts.read_facts(_write(tmp_path, at=NOW - 7200), now=NOW) == {}
    assert deploy_facts.read_facts(str(tmp_path / "nope.json"), now=NOW) == {}
    bad = tmp_path / "bad.json"
    bad.write_text("{not json")
    assert deploy_facts.read_facts(str(bad), now=NOW) == {}


def test_the_tick_runs_the_deployer_decider_when_given_facts(tmp_path):
    db_path = _runner_db.__wrapped__(tmp_path)
    _set_mode(db_path, "deployer", "dry_run")
    # 12:00 America/New_York on 2027-01-15 is outside both frozen windows
    noon = 1_800_000_000.0 - (1_800_000_000.0 % 86400) + 17 * 3600
    with FakeBus(bus_rows()) as bus:
        runner.tick(
            connection=runner.sqlite_connection(str(db_path)),
            bus_url=bus.url,
            now=noon,
            deploy_facts=lambda: {"integrate_tip": "aaa111", "deployed_head": "bbb222"},
        )
    rows = _query(db_path, "select action, tier from decisions where loop='deployer' and action='deploy'")
    assert rows and rows[0][1] == "needs_approval"


def test_incomplete_facts_still_heartbeat_the_deployer(tmp_path):
    db_path = _runner_db.__wrapped__(tmp_path)
    _set_mode(db_path, "deployer", "dry_run")
    with FakeBus(bus_rows()) as bus:
        runner.tick(
            connection=runner.sqlite_connection(str(db_path)), bus_url=bus.url, now=NOW, deploy_facts=lambda: {}
        )
    beat = _query(db_path, "select heartbeat_at from loop_control where loop='deployer'")[0][0]
    assert beat is not None and float(beat) >= NOW - 1
