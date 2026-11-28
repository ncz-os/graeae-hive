"""Kernel and image lanes merge like normal lanes (operator 2026-11-07: "lift the kernel/image never apply").

The lane's own ``apply`` flag is the only merge gate: a kernel- or image-class lane with ``apply = true``
keeps it after load and merges automatically; ``apply = false`` lanes of any class still need approval.
"""

from __future__ import annotations

import sqlite3

import pytest

from hive.cp import disposition as engine
from hive.cp import merge_lanes as ml

TEXT = (
    '[repos.k]\ntarget = "main"\naliases = ["old/*"]\nkind = "kernel"\napply = true\n'
    '[repos.img]\ntarget = "main"\nkind = "image"\napply = true\n'
    '[repos.custom]\ntarget = "main"\nkind = "make"\nclass = "image"\napply = true\n'
    '[repos.koff]\ntarget = "main"\naliases = ["old/*"]\nkind = "kernel"\napply = false\n'
    '[repos.plain]\ntarget = "main"\nkind = "pytest"\n'
)


@pytest.fixture
def lanes():
    return ml.load_lanes_toml_text(TEXT)


def _row(repo, base, job_id="j1"):
    return {"id": job_id, "repo": repo, "base_branch": base, "submitter": "s", "age_min": 5}


def test_kernel_and_image_lanes_keep_apply_true_after_load(lanes):
    assert lanes["k"].apply is True and lanes["k"].repo_class == "kernel"
    assert lanes["img"].apply is True and lanes["img"].repo_class == "image"
    assert lanes["custom"].apply is True and lanes["custom"].repo_class == "image"
    assert lanes["koff"].apply is False and lanes["koff"].repo_class == "kernel"
    assert lanes["plain"].apply is False and lanes["plain"].repo_class == "normal"
    assert ml.forced_apply_false(lanes) == []


@pytest.mark.parametrize("lane", ["k", "img", "custom"])
def test_apply_true_kernel_or_image_lane_merges_automatically(lanes, lane):
    d = ml.decide_retarget(_row(lane, "main"), lanes, engine=engine)
    assert d.outcome == "merge" and d.tier == engine.Tier.AUTO.value and d.apply is True


def test_apply_true_kernel_retarget_merges_automatically_after_retarget(lanes):
    d = ml.decide_retarget(_row("k", "old/7.3"), lanes, engine=engine)
    assert d.outcome == "retarget" and d.target == "main"
    assert "merge after retarget: automatic" in d.reason


def test_apply_false_lanes_still_need_approval(lanes):
    on_target = ml.decide_retarget(_row("koff", "main"), lanes, engine=engine)
    assert on_target.outcome == "merge" and on_target.tier == engine.Tier.APPROVAL.value
    retarget = ml.decide_retarget(_row("koff", "old/7.3"), lanes, engine=engine)
    assert retarget.outcome == "retarget" and "merge after retarget: needs_approval" in retarget.reason
    plain = ml.decide_retarget(_row("plain", "main"), lanes, engine=engine)
    assert plain.tier == engine.Tier.APPROVAL.value


@pytest.mark.parametrize("repo_class", ["kernel", "image", "normal"])
def test_engine_merges_approved_rows_of_every_class_automatically(repo_class):
    d = engine.decide(
        engine.RowFacts(
            "r", engine.State.MERGE_READY, engine.Triage.APPROVED_UNMERGED, age_min=1, repo_class=repo_class
        )
    )
    assert d.action is engine.Action.MERGE and d.tier is engine.Tier.AUTO


def test_sync_raises_apply_only_for_lanes_named_explicitly(lanes):
    db = sqlite3.connect(":memory:")
    off = {name: ml.replace_lane(lane, apply=False) for name, lane in lanes.items()}
    ml.sync_lanes(db, off, mode="live")
    plan = ml.sync_lanes(db, lanes, mode="live")
    assert sorted(plan["apply_flip_refused"]) == ["custom", "img", "k"]
    assert ml.load_lanes(db)["k"].apply is False
    plan = ml.sync_lanes(db, lanes, mode="live", allow_apply_flip=["k", "img"])
    assert plan["apply_flip_refused"] == ["custom"]
    assert sorted(plan["apply_flipped"]) == ["img", "k"]
    stored = ml.load_lanes(db)
    assert stored["k"].apply is True and stored["img"].apply is True and stored["custom"].apply is False
    dry = ml.sync_lanes(db, lanes, mode="dry_run", allow_apply_flip=["custom"])
    assert dry["apply_flipped"] == ["custom"] and dry["written"] is False
    assert ml.load_lanes(db)["custom"].apply is False


def test_allow_apply_flip_rejects_unknown_lane_names(lanes):
    db = sqlite3.connect(":memory:")
    with pytest.raises(ValueError, match="nope"):
        ml.sync_lanes(db, lanes, mode="dry_run", allow_apply_flip=["nope"])
