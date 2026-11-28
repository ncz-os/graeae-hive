"""Older kernel/image rows are closed when a newer row of the same series lands (operator 2026-11-07).

"When we have kernels and images that supersede old rows, we should delete them." A row of a kernel- or
image-class lane is superseded when a NEWER row on the same repo, branch family (``branch_root``) and target
has landed (its branch proven merged into the target). It is closed as ``cancelled`` with the superseding job
and sha as evidence, through the existing ``close_with_evidence`` action, so it leaves the queues, lanes and
awaiting_review. Nothing is hard-deleted. Normal lanes keep the old rule (only their own merge proof closes them).
"""

from __future__ import annotations

import asyncio
from unittest import mock

import pytest

from hive.cp import disposition as engine
from hive.cp import live_registry, runner
from hive.cp.merge_lanes import Lane

OLD, NEW = "a" * 40, "b" * 40
LANES = {
    "linux": Lane("linux", "main", ("main",), repo_class="kernel", apply=True),
    "imgs": Lane("imgs", "main", ("main",), repo_class="image", apply=True),
    "tools": Lane("tools", "main", ("main",), repo_class="normal", apply=True),
}


def _rows(repo="linux", old_branch="k/7.3.1-r1", new_branch="k/7.3.1-r2", new_target="main", new_at=200.0):
    old = {
        "job_id": "old",
        "state": "awaiting_review",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": repo,
        "head_branch": old_branch,
        "target_branch": "main",
        "head_sha": OLD,
        "entered_at": 100.0,
    }
    new = {
        "job_id": "new",
        "state": "merged",
        "status": "done",
        "kind": "build:zeroclaw",
        "repo": repo,
        "head_branch": new_branch,
        "target_branch": new_target,
        "head_sha": NEW,
        "entered_at": new_at,
    }
    return [old, new]


def _merged(rows, landed=True):
    return {
        (r["repo"], r["head_branch"], r["target_branch"]): (landed if r["job_id"] == "new" else False) for r in rows
    }


def _prepare(rows, landed=True, lanes=LANES):
    return asyncio.run(runner.with_superseded(rows, branch_merged=_merged(rows, landed), lanes=lanes))


@pytest.mark.parametrize("repo", ["linux", "imgs"])
def test_newer_landed_row_supersedes_the_older_kernel_or_image_row(repo):
    old = _prepare(_rows(repo=repo))[0]
    assert old["repo_class"] in ("kernel", "image")
    assert old["newer_row_landed"] is True
    assert old["superseded_by_landed_job"] == "new" and old["superseded_by_sha"] == NEW
    assert runner.triage_class(old) == "superseded_by_merged"
    old["triage_class"] = runner.triage_class(old)
    d = engine.decide(runner.facts_for(old, now=300.0))
    assert d.action is engine.Action.CLOSE_WITH_EVIDENCE and d.tier is engine.Tier.AUTO
    assert d.evidence["superseded_by_landed_job"] == "new" and d.evidence["superseded_by_sha"] == NEW
    assert "superseded by new@" in d.reason


@pytest.mark.parametrize(
    "case",
    [
        {"repo": "tools"},  # normal lane: a newer sibling is never proof
        {"new_branch": "k/7.4-r1"},  # another series
        {"new_target": "release/7.3"},  # another target
        {"new_at": 50.0},  # the landed row is OLDER
    ],
)
def test_no_supersede_outside_the_same_kernel_image_series(case):
    old = _prepare(_rows(**case))[0]
    assert not old.get("newer_row_landed")
    assert runner.triage_class(old) != "superseded_by_merged"


def test_an_unproven_landing_never_supersedes():
    rows = _rows()
    old = asyncio.run(runner.with_superseded(rows, branch_merged={}, lanes=LANES))[0]
    assert not old.get("newer_row_landed")
    assert _prepare(_rows(), landed=False)[0].get("newer_row_landed") is not True


def test_without_lanes_nothing_is_superseded_by_a_sibling():
    old = asyncio.run(runner.with_superseded(_rows(), branch_merged=_merged(_rows())))[0]
    assert not old.get("newer_row_landed")


def test_candidates_include_landed_rows_of_kernel_and_image_lanes_at_any_status():
    rows = _rows() + [dict(_rows(repo="tools")[1], job_id="t")]
    keys = runner.branch_merge_candidates(rows, any_status_repos={"linux"})
    assert ("linux", "k/7.3.1-r2", "main") in keys and ("linux", "k/7.3.1-r1", "main") in keys
    assert ("tools", "k/7.3.1-r2", "main") not in keys
    assert ("linux", "k/7.3.1-r2", "main") not in runner.branch_merge_candidates(rows)


def test_owner_lane_is_never_superseded():
    facts = engine.RowFacts(
        "old",
        engine.State.AWAITING_REVIEW,
        engine.Triage.SUPERSEDED_BY_MERGED,
        age_min=1,
        repo="riskyeats",
        repo_class="kernel",
        newer_row_landed=True,
        superseded_by_landed_job="new",
        superseded_by_sha=NEW,
    )
    d = engine.decide(facts)
    assert d.action is not engine.Action.CLOSE_WITH_EVIDENCE


def test_normal_class_facts_never_close_on_a_landed_sibling():
    facts = engine.RowFacts(
        "old",
        engine.State.AWAITING_REVIEW,
        engine.Triage.SUPERSEDED_BY_MERGED,
        age_min=1,
        repo_class="normal",
        newer_row_landed=True,
        superseded_by_landed_job="new",
        superseded_by_sha=NEW,
    )
    assert engine.superseded_evidence(facts) == {}
    assert engine.decide(facts).action is not engine.Action.CLOSE_WITH_EVIDENCE


def _handler(client, entry, row):
    handler = live_registry.HANDLERS["disposition"]["close_with_evidence"]
    out = handler(client, entry, row)
    return asyncio.run(out) if asyncio.iscoroutine(out) else out


def test_handler_cancels_the_superseded_row_with_the_superseding_job_and_sha():
    client = mock.Mock()
    client.reclassify.return_value = {"ok": ["old"]}
    evidence = {"superseded_by_landed_job": "new", "superseded_by_sha": NEW, "repo_class": "kernel"}
    entry = {"job_id": "old", "rule": "superseded", "outcome": {"evidence": evidence}}
    assert _handler(client, entry, _rows()[0]) == {"ok": ["old"]}
    args, kwargs = client.reclassify.call_args
    assert args[0] == ["old"] and args[1] == "cancelled"
    assert args[2].startswith(f"superseded by new@{NEW[:12]}")
    proof = kwargs["fields"]["closure_evidence"]
    assert proof["superseded_by"] == "new" and proof["superseded_by_sha"] == NEW
    assert proof["evidence"] == "/v1/jobs/new" and proof["head_sha"] == OLD


@pytest.mark.parametrize(
    "evidence",
    [
        {"superseded_by_landed_job": "new"},  # no sha
        {"superseded_by_sha": NEW},  # no job
        {"superseded_by_landed_job": "new", "superseded_by_sha": NEW, "repo_class": "normal"},
    ],
)
def test_handler_refuses_an_incomplete_supersede_proof(evidence):
    client = mock.Mock()
    with pytest.raises(live_registry.Refused):
        _handler(client, {"job_id": "old", "outcome": {"evidence": evidence}}, _rows()[0])
    client.reclassify.assert_not_called()
