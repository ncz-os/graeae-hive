"""Lane B is excluded from every live control-plane action (operator 2026-11-05).

Item 7 of the 2026-11-05 brief: the control plane is about to act live (first the
``requeue_elsewhere`` action, cap 3/hour). RiskyEats is the owner's lane, and the
dry-run soak already produced ``requeue_elsewhere`` decisions for two riskyeats
rows (``01a1a882-9863``, ``01a1a882-9ace``) -- inside a dry run that was
harmless, live it would have moved the owner's work.

``HIVE_CP_LIVE_EXCLUDE_REPOS`` (default ``riskyeats``) is the policy, read in
``hive/cp/bus_client.py`` where every other live-mode switch lives:

* the row's ``repo`` selects it;
* a row whose repo cannot be determined is still excluded when its
  ``head_branch``, ``project`` or ``description`` prefix names the repository
  (the reconciler's rows carry ``REPO: riskyeats ssh://...`` in the description
  and the lane's own branch names carry no repo at all);
* an excluded row's decision stays ``dry_run`` with the reason
  ``lane_b_excluded``, whatever the loop's mode is.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from hive.cp import bus_client, runner

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0
RISKYEATS_DESCRIPTION = (
    "RULES: work only in your job workspace; never /tmp or any tmpfs.\n\n"
    "REPO: riskyeats ssh://jasonperlow@192.168.207.101/mnt/datapool/git/riskyeats.git\n"
    "BASE: main\nHEAD BRANCH: hv/re-s10-dates-migration-20261031\n"
)

LANE_B_ROW = {
    "id": "lb1",
    "repo": "riskyeats",
    "base_branch": "main",
    "status": "failed",
    "head_branch": "hv/re-s10-dates-migration-20261031",
    "description": RISKYEATS_DESCRIPTION,
    "result": {"error": "finalizer=committed_local_stopped, push rejected"},
}
#: the repo cannot be determined (no ``repo`` column, no lane target) but the
#: description names it -- the shape the orchestrator called out.
LANE_B_UNKNOWN_REPO_ROW = {
    "id": "lb2",
    "base_branch": "main",
    "status": "failed",
    "head_branch": "hv/re-s7-card-js-modules-20261031",
    "description": RISKYEATS_DESCRIPTION,
    "result": {"error": "finalizer=committed_local_stopped, push rejected"},
}
#: the same shape, a branch that names the repository directly.
LANE_B_BRANCH_ROW = {
    "id": "lb3",
    "base_branch": "main",
    "status": "failed",
    "head_branch": "riskyeats/hv-re-s6-metro-split",
    "description": "no repo line at all",
    "result": {"error": "boom"},
}
WORKER_ROW = {
    "id": "w7",
    "repo": "worker",
    "base_branch": "deploy/integrate-20261017",
    "status": "failed",
    "head_branch": "hv/w7",
    "description": "REPO: worker ssh://jasonperlow@192.168.207.101/mnt/datapool/git/worker.git",
    "result": {"error": "boom"},
}


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


# ── the policy, pure ────────────────────────────────────────────────────────


def test_the_default_exclusion_is_the_whole_owner_lane(monkeypatch):
    """Item 15 (2026-11-05) names all three repositories, and this is the source
    of the ``lane_b_excluded`` fact the disposition engine reads."""
    monkeypatch.delenv(bus_client.EXCLUDE_REPOS_ENV, raising=False)
    assert bus_client.excluded_repos() == frozenset({"riskyeats", "etlantis", "calliope"})


def test_the_exclusion_list_is_configurable(monkeypatch):
    monkeypatch.setenv(bus_client.EXCLUDE_REPOS_ENV, " Riskyeats , other-repo ")
    assert bus_client.excluded_repos() == frozenset(
        {"riskyeats", "etlantis", "calliope", "other-repo"}
    )
    monkeypatch.setenv(bus_client.EXCLUDE_REPOS_ENV, "   ")
    assert bus_client.excluded_repos() == frozenset(
        {"riskyeats", "etlantis", "calliope"}
    )  # blank keeps the default


def test_an_excluded_repo_row_is_lane_b():
    assert bus_client.exclusion_reason(LANE_B_ROW) == bus_client.LANE_B_REASON


def test_an_undetermined_repo_is_read_from_the_description_prefix():
    assert bus_client.exclusion_reason(LANE_B_UNKNOWN_REPO_ROW) == bus_client.LANE_B_REASON


def test_an_undetermined_repo_is_read_from_the_head_branch():
    assert bus_client.exclusion_reason(LANE_B_BRANCH_ROW) == bus_client.LANE_B_REASON


def test_a_normal_row_is_not_excluded():
    assert bus_client.exclusion_reason(WORKER_ROW) == ""


def test_an_empty_or_unreadable_row_is_not_excluded():
    for row in ({}, None, {"id": "x"}, {"repo": "", "head_branch": "", "description": ""}):
        assert bus_client.exclusion_reason(row) == ""


def test_the_configured_list_adds_to_the_lane_b_default(monkeypatch):
    """A partial configuration can never remove the owner's lane."""
    monkeypatch.setenv(bus_client.EXCLUDE_REPOS_ENV, "some-other-repo")
    assert bus_client.excluded_repos() == frozenset(
        {"riskyeats", "etlantis", "calliope", "some-other-repo"}
    )
    assert bus_client.exclusion_reason(LANE_B_ROW) == bus_client.LANE_B_REASON
    assert bus_client.exclusion_reason({**WORKER_ROW, "repo": "some-other-repo"}) == bus_client.LANE_B_REASON


# ── the runner honours it ──────────────────────────────────────────────────


def _facts(db, job_id: str) -> dict:
    rows = _query(db, "SELECT inputs_json FROM lifecycle WHERE job_id = ?", (job_id,))
    return json.loads(rows[0][0] or "{}") if rows else {}


def _decisions(db) -> dict[str, dict]:
    out = {}
    for job_id, rule, action, mode, inputs, outcome in _query(
        db,
        "SELECT job_id, rule, action, mode, inputs_json, outcome_json FROM decisions WHERE loop = 'disposition'",
    ):
        out[job_id] = {
            "rule": rule,
            "action": action,
            "mode": mode,
            "inputs": json.loads(inputs or "{}"),
            "outcome": json.loads(outcome or "{}"),
        }
    return out


def test_the_lane_b_fact_lands_on_the_lifecycle_row(db):
    _set_mode(db, "disposition", "dry_run")
    rows = [LANE_B_ROW, LANE_B_UNKNOWN_REPO_ROW, WORKER_ROW]
    with FakeBus(bus_rows() + rows) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    assert _facts(db, "lb1").get("lane_b_excluded") is True
    assert _facts(db, "lb2").get("lane_b_excluded") is True
    assert "lane_b_excluded" not in _facts(db, "w7")


def test_an_excluded_rows_decision_carries_the_reason_and_stays_dry_run(db, monkeypatch):
    monkeypatch.delenv(bus_client.EXCLUDE_REPOS_ENV, raising=False)
    _set_mode(db, "disposition", "dry_run")
    rows = [LANE_B_ROW, WORKER_ROW]
    with FakeBus(bus_rows() + rows) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    recorded = _decisions(db)
    assert recorded["lb1"]["outcome"]["lane_b_excluded"] is True
    assert recorded["lb1"]["outcome"]["blocked_reason"] == bus_client.LANE_B_REASON
    assert recorded["lb1"]["mode"] == "dry_run"
    assert "lane_b_excluded" not in recorded["w7"]["outcome"]


def test_the_exclusion_survives_a_live_loop_mode(db, monkeypatch):
    """Even with the loop live, the owner's lane is only observed (dry_run)."""
    monkeypatch.delenv(bus_client.EXCLUDE_REPOS_ENV, raising=False)
    _set_mode(db, "disposition", "live")
    rows = [LANE_B_ROW, WORKER_ROW]
    with FakeBus(bus_rows() + rows) as bus:
        report = runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    recorded = _decisions(db)
    assert recorded["lb1"]["mode"] == "dry_run"
    assert recorded["lb1"]["outcome"]["lane_b_excluded"] is True
    assert report["loops"]["disposition"]["live_not_enabled"] is True
