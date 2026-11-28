"""Lane B never touches the Hive (operator 2026-11-03): only RiskyEats rows and the two held
owner-wait chains are lane B; a fix/ or test/ head branch on a Hive row is OUR row (the doctor
used to skip our own fixer branches as 'lane_b_owned')."""

import pytest

from hive.workers import doctor_decline_paths as dp
from hive.workers import doctor_remediation as dr


@pytest.fixture(autouse=True)
def _production_default(monkeypatch):
    monkeypatch.setattr(dp, "LANE_B_BRANCH_FAMILIES", False)


@pytest.mark.parametrize(
    "branch", ["fix/studio-reaper-fetch-probe-r1", "test/x", "refactor/x", "docs/x", "perf/x", "ops/x", "feat/x"]
)
def test_our_own_prefixed_branches_are_not_lane_b(branch):
    row = {"id": "01a1a277-4730", "project": "fleetops", "repo": "fleet-ops", "head_branch": branch}
    assert dp.lane_b_row(row) is False
    assert dr.is_lane_b_owned(row) is False


def test_riskyeats_and_the_held_chains_still_are():
    assert dp.lane_b_row({"project": "riskyeats", "head_branch": "hv/anything"}) is True
    assert dp.lane_b_row({"repo": "riskyeats", "head_branch": "main"}) is True
    assert dp.lane_b_row({"id": "01a18ab8-0a4f-7000-0000-000000000000"}) is True
    assert dp.lane_b_row({"id": "01a18a8d-9ffa-7000-0000-000000000000"}) is True


def test_the_prefix_rule_comes_back_with_the_switch(monkeypatch):
    monkeypatch.setattr(dp, "LANE_B_BRANCH_FAMILIES", True)
    assert dp.lane_b_row({"project": "graeae-hive", "head_branch": "fix/x"}) is True
