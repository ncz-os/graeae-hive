"""The doctor's stale-base verdict in the merge train (DOCTOR-RETIREMENT row 22, 2026-11-11).

Characterisation first: ``doctor_autonomy.stale_base`` with its git reads
stubbed names the three reasons a head cannot merge (a conflict, too far
behind, foreign history) and the thresholds that decide them. Then the port:
``merge_train.stale_base_decision`` over that check reaches the doctor's
verdicts -- a same-branch refresh (the live train's ``_submit_refresh``), or
the operator question when a refresh cannot drop another line's history -- and
the merge handler refuses the refresh on that verdict.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_mergetrain, live_registry, merge_train
from hive.workers import doctor_autonomy as da
from hive.workers import doctor_remediation as dr


HEAD = "a" * 40
TIP = "b" * 40
TREE = "c" * 40


def _stub_git(monkeypatch, *, behind: int, foreign: int, conflicts: list[str]):
    """``stale_base``'s git reads, answered from numbers (the merge-tree answer shaped as git prints it)."""
    monkeypatch.setattr(da, "merge_target", lambda row: "deploy/integrate-20261017")
    monkeypatch.setattr(dr, "delivered_head", lambda row: HEAD)
    monkeypatch.setattr(da.hm, "is_full_sha", lambda sha: len(str(sha)) == 40)
    monkeypatch.setattr(da.hm, "has_commit", lambda repo, sha: True)
    monkeypatch.setattr(dr, "_branch_sha", lambda repo, target: TIP)
    monkeypatch.setattr(dr, "_git_ok", lambda repo, *args: (True, str(behind)))
    marks = {f"{i:040x}": "+" for i in range(foreign)}
    marks["d" * 40] = "-"
    monkeypatch.setattr(dr, "_cherry_marks", lambda repo, target, head: marks)
    monkeypatch.setattr(dr, "delivered_commits", lambda row: ["d" * 40])
    code = 1 if conflicts else 0
    monkeypatch.setattr(da.hm, "_git", lambda repo, *args: (code, "\n".join([TREE, *conflicts])))
    monkeypatch.setattr(da, "conflict_hunks", lambda repo, tree, files: {f: "<<<" for f in files})


ROW = {"id": "j1", "head_branch": "hv/x-20261111", "base_branch": "deploy/integrate-20261017", "result": {}}


def test_doctor_stale_base_names_conflict_behind_and_foreign_history(monkeypatch):
    _stub_git(monkeypatch, behind=3, foreign=0, conflicts=["hive/cp/runner.py"])
    check = da.stale_base("/mirror", dict(ROW))
    assert check["stale"] and check["conflicts"] == ["hive/cp/runner.py"] and "merge conflict" in check["why"]
    _stub_git(monkeypatch, behind=da.STALE_MAX_BEHIND + 1, foreign=0, conflicts=[])
    check = da.stale_base("/mirror", dict(ROW))
    assert check["stale"] and f"{da.STALE_MAX_BEHIND + 1} commits behind" in check["why"]
    _stub_git(monkeypatch, behind=1, foreign=da.STALE_MAX_FOREIGN + 1, conflicts=[])
    check = da.stale_base("/mirror", dict(ROW))
    assert check["stale"] and check["foreign"] == da.STALE_MAX_FOREIGN + 1 and "neither this task's" in check["why"]
    _stub_git(monkeypatch, behind=1, foreign=da.STALE_MAX_FOREIGN, conflicts=[])
    assert da.stale_base("/mirror", dict(ROW))["stale"] is False


def test_the_port_reaches_the_doctors_verdicts_from_the_same_check(monkeypatch):
    monkeypatch.delenv(dr.SIBLING_BRANCHES_ENV, raising=False)
    _stub_git(monkeypatch, behind=3, foreign=0, conflicts=["hive/cp/runner.py"])
    out = merge_train.stale_base_decision(da.stale_base("/mirror", dict(ROW)))
    assert out["decision"] == merge_train.STALE_REFRESH and out["conflicts"] == ["hive/cp/runner.py"]
    _stub_git(monkeypatch, behind=1, foreign=da.STALE_MAX_FOREIGN + 1, conflicts=[])
    out = merge_train.stale_base_decision(da.stale_base("/mirror", dict(ROW)))
    assert out["decision"] == merge_train.STALE_FOREIGN_HISTORY and "no force-push" in out["why"]
    # the doctor's rollback knob: legacy -rN siblings may carry foreign history, so the refresh stands
    monkeypatch.setenv(dr.SIBLING_BRANCHES_ENV, "1")
    out = merge_train.stale_base_decision(da.stale_base("/mirror", dict(ROW)))
    assert out["decision"] == merge_train.STALE_REFRESH
    monkeypatch.delenv(dr.SIBLING_BRANCHES_ENV, raising=False)
    _stub_git(monkeypatch, behind=1, foreign=0, conflicts=[])
    assert (
        merge_train.stale_base_decision(da.stale_base("/mirror", dict(ROW)))["decision"] == merge_train.STALE_NOT_STALE
    )
    assert merge_train.stale_base_decision(None)["decision"] == merge_train.STALE_UNKNOWN


class _Port:
    """A merge port that can answer the stale-base check (the production port cannot yet)."""

    def __init__(self, check):
        self.check = check
        self.calls: list = []

    def current(self, repo, target):
        return TIP

    def is_ancestor(self, repo, ancestor, descendant):
        return False

    def suite_green(self, repo, tip):
        return True

    def secrets_clean(self, repo, base, head):
        return True

    def fast_forward(self, repo, target, head, expected_old):
        raise AssertionError("never a write")

    def stale_base(self, repo, target_sha, head, delivered):
        self.calls.append((repo, target_sha, head, list(delivered)))
        return self.check


def test_stale_base_check_is_optional_on_the_port():
    assert merge_train.stale_base_check(object(), "graeae-hive", TIP, HEAD, [HEAD]) is None
    port = _Port({"stale": True, "foreign": 30, "behind": 1, "conflicts": [], "why": "30 commits ahead"})
    check = merge_train.stale_base_check(port, "graeae-hive", TIP, HEAD, [HEAD])
    assert check["foreign"] == 30 and port.calls == [("graeae-hive", TIP, HEAD, [HEAD])]


def test_the_merge_handler_refuses_a_refresh_on_foreign_history(monkeypatch):
    monkeypatch.delenv(dr.SIBLING_BRANCHES_ENV, raising=False)
    check = {"stale": True, "foreign": da.STALE_MAX_FOREIGN + 5, "behind": 2, "conflicts": [], "why": "foreign"}
    stale = merge_train.stale_base_decision(check)
    entry = {
        "job_id": "j1",
        "rule": "merge_train:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": "graeae-hive",
            "apply": True,
            "approved_by": "operator:test",
            "review_approved": True,
            "merge_policy": "approval",
            "stale_base": stale,
        },
        "outcome": {"target": "deploy/integrate-20261017"},
    }
    row = {"job_id": "j1", "repo": "graeae-hive", "head_sha": HEAD, "head_branch": "hv/x-20261111"}
    port = _Port(check)
    previous = live_mergetrain.get_port()
    live_mergetrain.set_port(port)
    try:
        with pytest.raises(live_registry.Refused, match="stale_base_foreign_history"):
            asyncio.run(live_mergetrain.merge(object(), entry, row))
        # without the verdict the same row takes the refresh path (and is refused there for the missing client)
        del entry["inputs"]["stale_base"]
        with pytest.raises(live_registry.Refused, match="not_fast_forward"):
            asyncio.run(live_mergetrain.merge(object(), entry, row))
    finally:
        live_mergetrain.set_port(previous)


def test_the_question_names_the_branch_and_the_doctors_remedy():
    text = merge_train.foreign_history_question(
        "graeae-hive", "hv/x-20261111", {"why": "25 commits ahead", "foreign": 25}
    )
    assert "graeae-hive hv/x-20261111" in text and "25 commits ahead" in text and "force-push" in text
