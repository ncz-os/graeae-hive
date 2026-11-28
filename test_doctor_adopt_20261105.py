"""Adopting a reviewed head: every gate, and a refusal for every gap (brief 2).

The brief allows the doctor to adopt the head a review child advanced when all
four facts hold, and to ask a person otherwise. These tests pin each gate and
the "ask, never silence" shape.
"""

from __future__ import annotations

from hive.workers import doctor_adopt as adopt

D = "d" * 40
R = "r" * 40
OTHER = "0" * 40


def _call(**overrides):
    args = dict(
        reviewed=R,
        delivered=D,
        approved_head=R,
        branch_tip=R,
        files=["tests/test_thing.py"],
        findings=[],
        ancestor=lambda repo, a, d: True,
        changed=lambda repo, a, d: None,
    )
    args.update(overrides)
    return adopt.adopt_reviewed_head(**args)


def test_a_test_only_advance_is_adopted():
    out = _call()
    assert out.decision == adopt.ADOPT and out.as_dict()["decision"] == "adopt"


def test_a_finding_named_fix_is_adopted():
    out = _call(files=["hive/cp/runner.py"], findings=[{"file": "hive/cp/runner.py", "line": 10}])
    assert out.decision == adopt.ADOPT


def test_an_unnamed_source_change_asks():
    out = _call(files=["hive/cp/runner.py"], findings=[{"file": "hive/cp/pool.py"}])
    assert out.decision == adopt.ASK
    assert out.reason.startswith(adopt.NEW_WORK)


def test_an_approval_for_another_head_asks():
    out = _call(approved_head=OTHER)
    assert out.decision == adopt.ASK and out.reason == adopt.NO_APPROVAL


def test_a_divergent_head_asks():
    out = _call(ancestor=lambda repo, a, d: False)
    assert out.reason == adopt.NOT_DESCENDANT


def test_a_moved_branch_asks():
    out = _call(branch_tip=OTHER)
    assert out.reason == adopt.BRANCH_MOVED


def test_an_unreadable_diff_asks():
    out = _call(files=None, changed=lambda repo, a, d: None)
    assert out.reason == adopt.UNPROVEN


def test_an_empty_diff_is_not_benign():
    ok, offending = adopt.only_benign_changes([], [])
    assert ok is False and offending == []


def test_exact_head_is_not_this_path():
    out = _call(reviewed=D, approved_head=D)
    assert out.decision == adopt.ASK


def test_test_files_are_recognised_by_name_and_directory():
    for name in ("tests/cp/test_x.py", "hive/cp/test_pool.py", "ui/thing.test.ts", "__tests__/a.js", "x_test.go"):
        assert adopt.is_test_file(name), name
    for name in ("hive/cp/pool.py", "README.md", "hive/cp/testing.py"):
        assert not adopt.is_test_file(name), name


def test_findings_files_reads_every_spelling():
    named = adopt.findings_files([{"file": "a.py"}, {"path": "b.py"}, {"file_path": "c.py"}, {"filename": "d.py"}, {}])
    assert named == ["a.py", "b.py", "c.py", "d.py"]
