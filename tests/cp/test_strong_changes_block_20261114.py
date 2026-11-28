"""A weak approve does not outvote a stronger reviewer's request for changes at the same head (2026-11-14).

Live 2026-11-14, row 01a1c542-ea55: ONE head collected 15 request_changes (deepseek x7, Gemini x4, Claude, qwen38,
cerberus x4 earlier) and two approves, both from the local cerberus-reviewer (strength 0.64).  The lifecycle read only
the child that speaks for the row -- the newest recorded one, a cerberus approve -- so the row read approved/merge_ready
while the merge gate (``needs_strong_review``) refused it and the reviewer loop asked for yet another review.  With
HIVE_CP_STRONG_CHANGES_BLOCK on, the speaking child's approve is withdrawn (``changes_requested``) when a reviewer at
least as strong as the approver has, as its NEWEST verdict at the head, asked for changes.  Default off.
"""

from __future__ import annotations

import json

import pytest

from hive import review_policy
from hive.cp import runner

HEAD = "a" * 40
OLD = "b" * 40
STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {
        "cerberus-reviewer": {"score": 0.64},
        "tydeus-reviewer": {"score": 0.431},
        "deepseek-flash": {"score": 0.864},
        "gemini-4-argon": {"score": 0.861},
    },
}
PARENT = {"id": "p1", "result": {"head_sha": HEAD}}


@pytest.fixture(autouse=True)
def _strength(tmp_path, monkeypatch):
    path = tmp_path / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(path))
    monkeypatch.delenv("HIVE_CP_STRONG_CHANGES_BLOCK", raising=False)
    review_policy._CACHE["key"] = None
    yield
    review_policy._CACHE["key"] = None


def _child(model, word, *, head=HEAD, at=1000.0, status="done", job="c"):
    return {
        "id": f"{job}-{model}-{at}",
        "status": status,
        "ended_at": at,
        "result": {
            "reviewer": {"model": model, "models": [model], "verdict": word},
            "head_sha": head,
            "remote_sha": head,
            "remote_verified": True,
        },
    }


def _on(monkeypatch):
    monkeypatch.setenv("HIVE_CP_STRONG_CHANGES_BLOCK", "on")


def test_default_off_keeps_the_speaking_childs_approve(monkeypatch):
    kids = [_child("cerberus-reviewer", "approve", at=2000.0), _child("deepseek-flash", "request_changes", at=1500.0)]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is False


def test_a_stronger_request_for_changes_at_the_head_withdraws_a_weak_approve(monkeypatch):
    _on(monkeypatch)
    kids = [_child("cerberus-reviewer", "approve", at=2000.0), _child("deepseek-flash", "request_changes", at=1500.0)]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is True


def test_a_weaker_or_equal_unscored_request_does_not_withdraw(monkeypatch):
    _on(monkeypatch)
    kids = [_child("deepseek-flash", "approve", at=2000.0), _child("cerberus-reviewer", "request_changes", at=1500.0)]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is False
    kids = [_child("cerberus-reviewer", "approve"), _child("mystery-model", "request_changes", at=1500.0)]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is False


def test_a_request_for_changes_the_same_model_later_withdrew_does_not_count(monkeypatch):
    _on(monkeypatch)
    kids = [
        _child("cerberus-reviewer", "approve", at=2000.0),
        _child("deepseek-flash", "request_changes", at=1500.0),
        _child("deepseek-flash", "approve", at=1800.0),
    ]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is False


def test_a_request_for_another_head_does_not_count(monkeypatch):
    _on(monkeypatch)
    kids = [_child("cerberus-reviewer", "approve"), _child("deepseek-flash", "request_changes", head=OLD)]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is False


def test_only_an_approving_speaking_child_is_ever_withdrawn(monkeypatch):
    _on(monkeypatch)
    kids = [_child("cerberus-reviewer", "request_changes"), _child("deepseek-flash", "request_changes", at=1500.0)]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is False


def test_unfinished_children_never_count(monkeypatch):
    _on(monkeypatch)
    kids = [_child("cerberus-reviewer", "approve"), _child("deepseek-flash", "request_changes", status="cancelled")]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is False


def test_the_objector_is_the_strongest_newest_request_for_changes(monkeypatch):
    _on(monkeypatch)
    kids = [
        _child("cerberus-reviewer", "approve", at=2000.0),
        _child("gemini-4-argon", "request_changes", at=1600.0),
        _child("deepseek-flash", "request_changes", at=1500.0),
    ]
    assert runner.strong_changes_objector(PARENT, kids[0], kids, head=HEAD) is kids[2]


def test_a_request_from_a_child_that_recorded_a_failure_never_counts(monkeypatch):
    _on(monkeypatch)
    objector = _child("deepseek-flash", "request_changes", at=1500.0)
    objector["result"]["failure"] = "reviewer_unavailable"
    kids = [_child("cerberus-reviewer", "approve", at=2000.0), objector]
    assert runner.strong_changes_objector(PARENT, kids[0], kids, head=HEAD) is None


def test_the_block_fires_for_any_scored_objector_when_the_approver_is_unscored(monkeypatch):
    # the rule is strength >= the approver's, not a fixed 0.80: an unscored approver has floor 0
    _on(monkeypatch)
    kids = [_child("mystery-model", "approve", at=2000.0), _child("tydeus-reviewer", "request_changes", at=1500.0)]
    assert runner.strong_changes_block(PARENT, kids[0], kids, head=HEAD) is True
