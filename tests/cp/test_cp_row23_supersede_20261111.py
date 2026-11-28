"""Row-23 supersede port (2026-11-11): the fixture IS the contract.

``tests/fixtures/cp_row23_supersede_facts_20261111.json`` carries the eight
superseded-by-merged fact shapes the loop engine closes with; this test wires
them into the two readers that must agree on them:

* ``hive.cp.disposition.superseded_evidence`` / ``decide`` (the engine side),
* ``hive.cp.disposition.unpushed_head_decision`` (the doctor's ``_not_pushed``
  parity: a head already in the target, or a newer landed row of the same
  series, is superseded work and is never redone).
"""

from __future__ import annotations

import json
from pathlib import Path

from hive.cp.disposition import (
    ACT_REDO_SAME_BRANCH,
    Action,
    RowFacts,
    State,
    Triage,
    decide,
    superseded_evidence,
    unpushed_head_decision,
)

FIXTURE = json.loads(
    (Path(__file__).resolve().parents[1] / "fixtures" / "cp_row23_supersede_facts_20261111.json").read_text()
)


def _facts(i: int, **overrides):
    kw = dict(FIXTURE["facts"][i])
    kw.update(overrides)
    if isinstance(kw.get("newer_row_state"), str):
        kw["newer_row_state"] = State(kw["newer_row_state"])
    return RowFacts("j9", State.AWAITING_REVIEW, Triage.SUPERSEDED_BY_MERGED, age_min=1.0, **kw)


def test_fixture_has_eight_fact_shapes():
    assert len(FIXTURE["facts"]) == 8


def test_head_merged_rows_close_with_merged_proof():
    # facts[0..2]: head proven in the target + a terminal newer row on the same root.
    for i, newer in ((0, "merged"), (1, "deployed"), (2, "closed")):
        ev = superseded_evidence(_facts(i))
        assert ev == {"head_merged_into_target": True, "newer_row_state": newer, "superseded_by_job": "j9"}, i
        d = decide(_facts(i))
        assert d.action is Action.CLOSE_WITH_EVIDENCE, i
        assert d.reason.startswith("superseded: head is already merged into the lane target"), i
        assert d.evidence == ev, i


def test_kernel_and_image_rows_close_by_landed_series():
    # facts[3..4]: kernel/image lanes supersede on a newer landed row of the same series.
    for i, cls in ((3, "kernel"), (4, "image")):
        ev = superseded_evidence(_facts(i))
        assert ev == {
            "superseded_by_landed_job": "j9",
            "superseded_by_sha": "deadbeef",
            "repo_class": cls,
        }, i
        d = decide(_facts(i))
        assert d.action is Action.CLOSE_WITH_EVIDENCE, i
        assert f"a newer {cls} row of the same series landed" in d.reason, i
        assert d.evidence == ev, i


def test_unproven_heads_are_not_superseded():
    # facts[5..7]: head_merged_into_target False, a normal-lane landed row, a landed
    # row with no sha -- none of these is proof, so no close carries evidence.
    for i in (5, 6, 7):
        assert superseded_evidence(_facts(i)) == {}, i
        d = decide(_facts(i))
        assert d.action is not Action.CLOSE_WITH_EVIDENCE, i
        assert "superseded_by" not in json.dumps(d.evidence), i


def test_not_pushed_parity_superseded_work_is_never_redone():
    # doctor_autonomy._not_pushed parity: facts[0] (head in target) and facts[3]
    # (newer kernel row landed, the series rule's fact) suppress the same-branch
    # redo; with the delivered proof (``lost_work_landed``, row 23 p2) facts[3]
    # is the doctor's supersede, closed with the evidence; fact[5] (head
    # explicitly NOT merged) is still redoable.
    base = {"pushed": False, "has_commits": True, "kind": "build:cuda", "status": "failed", "head_branch": "hv/x"}
    assert unpushed_head_decision({**base, **FIXTURE["facts"][0]}) is None
    assert unpushed_head_decision({**base, **FIXTURE["facts"][3]}) is None
    landed = unpushed_head_decision({**base, **FIXTURE["facts"][3], "lost_work_landed": True})
    assert landed is not None and landed["action"] == Action.CLOSE_WITH_EVIDENCE.value
    assert landed["evidence"]["lost_work"] is True and landed["evidence"]["superseded_by_landed_job"] == "j9"
    redo = unpushed_head_decision({**base, **FIXTURE["facts"][5]})
    assert redo is not None and redo["action"] == ACT_REDO_SAME_BRANCH
