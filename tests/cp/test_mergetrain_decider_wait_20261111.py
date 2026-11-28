"""The merge_train decider's standing refusals and the verification cap, 2026-11-11.

Live (400 newest merge_train decisions): ``tier:needs_approval`` was the largest real refusal (51 rows of 21
jobs, every one on an ``auto`` lane whose standing approval was refused ``not_verified_at_head`` (9),
``verification_not_passed`` (11) or ``not_review_approved`` (1)).  Nobody is asked for such a row -- the
questions endpoint lists ``ask_human`` decisions only -- and for the 20 verifier-owned rows no click was ever
the answer: a read-only verification at the head, or verify_fix for a measured regression, is.  Such a row now
WAITS for the verifier (an observation, tier automatic) instead of being decided ``merge`` and refused on every
tick.  A review-wording refusal keeps the click: the reviewer already spoke (the state is the approve).

The merged-tree verification cap asked the operator ONE question per capped row ("Merge it by hand, or close
it?"; 13 graeae-hive rows at once).  Each count is a distinct target tip under a clean candidate, so a lane at
the cap is a lane whose target moved under its waiting rows; one question per lane names them all.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

from hive.cp import approvals, live_mergetrain, runner

sys.path.insert(0, str(Path(__file__).parent))
from test_lane_merge_policy_20261107 import NOW, TARGET, _decide, _prepare  # noqa: E402


@pytest.fixture(autouse=True)
def _suite(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    path = tmp_path / "verification.json"
    path.write_text(json.dumps({"repos": {"graeae-hive": {"kind": "python", "justification": "test repo"}}}))
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))
    for name in (approvals.LANE_AUTO_ENV, approvals.AUTO_APPROVE_ENV, approvals.LANE_MERGE_CAP_ENV):
        monkeypatch.delenv(name, raising=False)
    runner._UNMERGED_CACHE.clear()
    yield
    runner._UNMERGED_CACHE.clear()


@pytest.mark.parametrize(
    ("facts", "reason"),
    [
        ({"verified_head": "1" * 40}, "not_verified_at_head"),
        ({"verified_head": None}, "not_verified_at_head"),
        ({"tests_head": {"passed": 11, "failed": 2}}, "verification_not_passed"),
        ({"tests_base": None}, "verification_not_passed"),
    ],
)
def test_an_auto_lanes_owned_standing_refusal_waits_for_its_owner(tmp_path, facts, reason):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts=facts)
    d = _decide(path)["j1"]
    assert (d["action"], d["tier"]) == ("wait", "automatic"), d
    assert d["rule"] == f"merge_train:standing_{reason}"
    assert d["inputs"]["standing_refused"] == reason and d["inputs"]["approved_by"] is None
    assert d["outcome"]["waiting_for"] == runner.OWNED_STANDING_REFUSALS[reason]
    assert reason in d["outcome"]["reason"]


@pytest.mark.parametrize(
    ("facts", "reason"),
    [
        ({"review_verdict": "request_changes"}, "not_review_approved"),
        ({"review_verdict": "reviewer_unavailable"}, "not_review_approved"),
        ({"verdict_head": "1" * 40}, "review_not_at_head"),
    ],
)
def test_a_review_wording_refusal_keeps_the_click(tmp_path, facts, reason):
    """The row's state says approved (``merge_ready`` derives from an exact-head approve) while the verdict word
    does not: the reviewer loop has nothing left to do, so a person's approval is the only way out -- the click
    path stays (``merge`` at ``needs_approval``, a recorded approval lowers the tier)."""
    path = str(tmp_path / "cp.db")
    _prepare(path, facts=facts)
    d = _decide(path)["j1"]
    assert (d["action"], d["tier"]) == ("merge", "needs_approval") and d["inputs"]["standing_refused"] == reason


def test_a_recorded_human_approval_still_merges_such_a_row(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"verified_head": None}, approved_by="jason")
    d = _decide(path)["j1"]
    assert d["action"] == "merge" and d["tier"] == "automatic" and d["inputs"]["approved_by"] == "jason"


@pytest.mark.parametrize("policy", ["approval"])
def test_an_approval_lane_keeps_the_click(tmp_path, policy):
    path = str(tmp_path / "cp.db")
    _prepare(path, policy=policy, facts={"verified_head": None})
    d = _decide(path)["j1"]
    assert d["action"] == "merge" and d["tier"] == "needs_approval"


def test_a_standing_refusal_nobody_else_owns_keeps_the_click(tmp_path):
    """An auto lane that is not applied waits for a person (or the lane's apply flag): unchanged."""
    path = str(tmp_path / "cp.db")
    _prepare(path, apply=False)
    d = _decide(path)["j1"]
    assert d["action"] == "merge" and d["tier"] == "needs_approval"
    assert d["inputs"]["standing_refused"] == "lane_not_applied"


# ---- the verification cap: one question per lane ---------------------------------------------------------


def _seed_cap(path, job_ids):
    async def seed():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for job_id in job_ids:
                for i in range(live_mergetrain.MERGED_VERIFY_CAP_PER_DAY):
                    await conn.execute(
                        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                        "created_at) VALUES (?, ?, 'merge_train', 'r', 'merge', 'automatic', 'live', '{}', ?, ?)",
                        (
                            f"v-{job_id}-{i}",
                            job_id,
                            json.dumps({"executed": True, "response": {"merged_tree_verification_submitted": True}}),
                            NOW - 600 * (i + 1),
                        ),
                    )
            await conn.commit()

    asyncio.run(seed())


def test_the_cap_asks_one_question_per_lane_and_the_other_capped_rows_wait(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path)
    _seed_cap(path, ["j1", "j2"])
    got = _decide(path)
    asked, waiting, free = got["j1"], got["j2"], got["j3"]
    assert (asked["rule"], asked["action"]) == (runner.RULE_VERIFICATION_CAP, "ask_human")
    assert asked["outcome"]["capped_rows"] == ["hv/j1", "hv/j2"]
    assert "2 merge-ready row(s)" in asked["outcome"]["question"] and TARGET in asked["outcome"]["question"]
    assert "merge them by hand" in asked["outcome"]["question"]
    assert (waiting["rule"], waiting["action"], waiting["tier"]) == (runner.RULE_VERIFICATION_CAP, "wait", "automatic")
    assert waiting["outcome"]["asked_on"] == "j1" and "j1" in waiting["outcome"]["reason"]
    assert waiting["inputs"]["merged_verifications_24h"] == live_mergetrain.MERGED_VERIFY_CAP_PER_DAY
    assert free["action"] == "merge" and free["inputs"]["merged_verifications_24h"] == 0


def test_a_lone_capped_row_still_asks(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path)
    _seed_cap(path, ["j2"])
    got = _decide(path)
    assert got["j2"]["action"] == "ask_human" and got["j2"]["outcome"]["capped_rows"] == ["hv/j2"]
    assert got["j1"]["action"] == "merge" and got["j3"]["action"] == "merge"
