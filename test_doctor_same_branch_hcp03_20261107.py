"""HCP-03 (2026-11-07): doctor fix rounds and refreshes stay on the SAME branch.

The legacy doctor opened a ``<branch>-rN`` sibling for every lost-work and
stale-base continuation, so one task grew rows on ``x``, ``x-r1``, ``x-r2``
and the reviewer, merge train and dashboard each had to stitch them back
together. The control plane's reviewer already runs fix rounds on the
delivered branch (:func:`hive.cp.reviewer.same_branch`). The doctor now does
the same: a continuation is a new head on the row's own branch.

``HIVE_DOCTOR_SIBLING_BRANCHES=1`` restores the legacy ``-rN`` naming (rollback
only); unset, the default, means same branch. An existing sibling row (a
legacy ``x-r2``) is continued on its OWN branch, never on a new ``x-r3``.
"""

from __future__ import annotations

import sys

import pytest

import test_doctor_autonomy2_rows_20261102 as base
from hive import review_queue as rq
from hive.cp import reviewer
from hive.workers import doctor_autonomy as da
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend
from test_doctor_autonomy2_rows_20261102 import (
    TARGET,
    Bus,
    branch_with,
    conflicting,
    decide,
    not_pushed_row,
    work_row,
)

ENV = "HIVE_DOCTOR_SIBLING_BRANCHES"


@pytest.fixture(autouse=True)
def same_branch_default(monkeypatch):
    """The fixtures of the round-2 autonomy suite, with the switch unset (the default)."""
    monkeypatch.delenv(ENV, raising=False)
    monkeypatch.setitem(sys.modules, "provenance", None)
    monkeypatch.setitem(sys.modules, "hive.llm_roles", None)
    rq._family_of_cached.cache_clear()
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    yield
    rq._family_of_cached.cache_clear()


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


@pytest.fixture
def repo(tmp_path):
    r = tmp_path / "graeae-hive"
    r.mkdir()
    base.git(r, "init", "-q", "-b", TARGET)
    base.commit(r, "agent_bus.py", "v1\n", "root")
    return r


# ── the switch ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize("value", [None, "", "0", "off", "false", "no", "garbage"])
def test_siblings_are_off_by_default_and_for_anything_but_an_explicit_yes(value):
    env = {} if value is None else {ENV: value}
    assert dr.sibling_branches_enabled(env) is False


@pytest.mark.parametrize("value", ["1", "true", "yes", "on", " ON "])
def test_an_explicit_yes_restores_the_legacy_sibling_naming(value):
    assert dr.sibling_branches_enabled({ENV: value}) is True


# ── continuation_branch ─────────────────────────────────────────────────────


def test_continuation_branch_is_the_delivered_branch_itself():
    row = {"id": "a", "head_branch": "hv/x-20261107"}
    assert dr.continuation_branch(row, 1) == "hv/x-20261107"
    assert dr.continuation_branch(row, 2) == "hv/x-20261107"
    assert dr.continuation_branch(row, 1) == reviewer.same_branch("hv/x-20261107")


def test_continuation_branch_with_the_legacy_switch_cuts_a_sibling(monkeypatch):
    monkeypatch.setenv(ENV, "1")
    assert dr.continuation_branch({"id": "a", "head_branch": "hv/x-20261107"}, 1) == "hv/x-20261107-r1"


def test_an_existing_sibling_row_continues_on_its_own_branch_never_a_new_one():
    """A legacy ``-r2`` row (a recorded continuation) is not renamed to ``-r3``."""
    row = {"id": "b", "head_branch": "hv/x-r2", "idempotency_key": "doctor-continuation:a:r2:abc"}
    assert dr.continuation_branch(row, 3) == "hv/x-r2"


def test_a_followup_row_continues_on_the_branch_its_worker_recorded():
    row = {"id": "c", "kind": "followup:x", "result": {"remote_ref": "refs/heads/fix/y-20261107"}}
    assert dr.continuation_branch(row, 1) == "fix/y-20261107"


def test_no_delivered_branch_is_still_no_branch():
    assert dr.continuation_branch({"id": "d"}, 1) == ""


def test_remediation_continuation_spec_runs_on_the_row_branch():
    row = {"id": "e", "kind": "build:zeroclaw", "repo": "graeae-hive", "head_branch": "hv/x-20261107"}
    spec = dr.continuation_spec(row, {}, 1, "deepseek-flash")
    assert spec["head_branch"] == "hv/x-20261107"
    assert spec["base_branch"] == "hv/x-20261107"


# ── doctor_autonomy: stale base (refresh in place) ──────────────────────────


def test_a_stale_head_is_refreshed_in_place_not_on_a_sibling(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    assert out["closure"] == "opened_stale_base", out
    (spec,) = bus.submitted
    assert spec["head_branch"] == row["head_branch"]  # the same branch, a new head
    assert not spec["head_branch"].endswith("-r1")
    assert spec["base_branch"] == TARGET
    assert spec["parent_job_id"] == row["id"]
    text = spec["description"]
    assert f"git merge origin/{TARGET}" in text and "cherry-pick" not in text
    assert "never force-push" in text.lower()
    assert "TASK: add per-job codex model selection." in text
    # the record names the branch the continuation runs on
    again = decide(row, state, bus, repo, now=base.NOW + 60)
    assert again["closure"] == "continuation_open" and len(bus.submitted) == 1
    assert row["head_branch"] in again["next"]["action"]


def test_foreign_history_cannot_be_refreshed_in_place_and_goes_to_the_operator(repo, state, monkeypatch):
    """A merge cannot drop another line's commits; without a force-push only a person can."""
    monkeypatch.setattr(da, "STALE_MAX_FOREIGN", 2)
    foreign = branch_with(repo, "sonnet/opghw3-20261101", [(f"f{i}.py", f"{i}\n") for i in range(3)])
    base.git(repo, "checkout", "-q", "-b", "hv/gh-codex-per-job-model-20261031", foreign[-1])
    own = base.commit(repo, "mine.py", "m\n", "the task's own commit")
    base.git(repo, "checkout", "-q", TARGET)
    row = work_row(own, [own], base_branch="sonnet/opghw3-20261101")
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    assert bus.submitted == []
    assert out["closure"] == "stale_base_foreign_history", out
    assert out["next"]["owner"] == "operator"
    assert ENV in out["next"]["action"]


def test_foreign_history_with_the_legacy_switch_still_opens_a_sibling(repo, state, monkeypatch):
    monkeypatch.setenv(ENV, "1")
    monkeypatch.setattr(da, "STALE_MAX_FOREIGN", 2)
    foreign = branch_with(repo, "sonnet/opghw3-20261101", [(f"f{i}.py", f"{i}\n") for i in range(3)])
    base.git(repo, "checkout", "-q", "-b", "hv/gh-codex-per-job-model-20261031", foreign[-1])
    own = base.commit(repo, "mine.py", "m\n", "the task's own commit")
    base.git(repo, "checkout", "-q", TARGET)
    row = work_row(own, [own], base_branch="sonnet/opghw3-20261101")
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    assert out["closure"] == "opened_stale_base"
    assert bus.submitted[0]["head_branch"] == "hv/gh-codex-per-job-model-20261031-r1"


# ── doctor_autonomy: not pushed (lost work, redone in place) ────────────────


def test_a_never_pushed_head_is_redone_on_the_same_branch(repo, state):
    row = not_pushed_row(repo)
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    assert out["closure"] == "opened_not_pushed", out
    (spec,) = bus.submitted
    assert spec["head_branch"] == "hv/gh-doctor-workdir-exec-r2-20261031"  # the row's own (legacy sibling) branch
    assert spec["base_branch"] == "hv/gh-doctor-workdir-exec-r2-20261031"  # continue from what the host holds
    assert "lost to the fleet" in spec["description"]


def test_a_never_pushed_branch_missing_on_the_host_is_created_from_the_base(repo, state):
    row = not_pushed_row(repo, head_branch="hv/never-pushed-20261107")
    bus = Bus([row])
    decide(row, state, bus, repo)
    (spec,) = bus.submitted
    assert spec["head_branch"] == "hv/never-pushed-20261107"
    assert spec["base_branch"] == TARGET


def test_a_delivered_same_branch_continuation_supersedes_its_row(repo, state):
    """The row and its continuation share a branch; the continuation's delivery still settles the row."""
    row = not_pushed_row(repo)
    bus = Bus([row])
    decide(row, state, bus, repo)
    (cid,) = [jid for jid in bus.rows if jid != row["id"]]
    redone = branch_with(repo, "hv/redo-20261107", [("w2.py", "redone\n")])
    bus.rows[cid] = {
        **bus.rows[cid],
        "status": "needs-review",
        "result": {"head_sha": redone[-1], "commits": redone, "files_changed": ["w2.py"], "remote_verified": True},
    }
    out = decide(row, state, bus, repo, now=base.NOW + 600)
    assert out["settled"] is True, out
    assert bus.cancelled and bus.cancelled[0][0] == row["id"]
