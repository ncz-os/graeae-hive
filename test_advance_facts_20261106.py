"""`doctor._advance_facts`: the mirror reads that prove an advanced head."""

from __future__ import annotations

from hive.workers import doctor, doctor_head_match

DELIVERED = "a" * 40
REVIEWED = "b" * 40


def _row(**extra):
    row = {
        "id": "j1",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "mnemos",
        "head_branch": "hv/x",
        "result": {
            "head_sha": DELIVERED,
            "review_evidence": {
                "verdict": "approve",
                "delivered_head": DELIVERED,
                "reviewed_head": REVIEWED,
                "approved_unmerged_tip": REVIEWED,
                "child_advanced_branch": True,
            },
        },
    }
    row["result"].update(extra)
    return row


def _mirror(monkeypatch, *, changed=("tests/test_x.py",), tip=REVIEWED, ancestor=True):
    monkeypatch.setattr(doctor, "GIT_BASE", "ssh://host/git")
    monkeypatch.setattr(doctor, "GIT_CACHE_ROOT", "/tmp/mirror")
    monkeypatch.setattr(doctor_head_match, "mirror_checkout", lambda *a, **k: "/tmp/mirror/mnemos.git")
    monkeypatch.setattr(doctor_head_match, "is_ancestor_or_same", lambda *a, **k: ancestor)
    monkeypatch.setattr(doctor_head_match, "changed_files", lambda *a, **k: list(changed) if changed is not None else None)
    monkeypatch.setattr(doctor_head_match, "git", lambda *a, **k: tip)


def test_the_mirror_proves_the_descendant_the_delta_and_the_branch_tip(monkeypatch):
    _mirror(monkeypatch)
    facts = doctor._advance_facts(_row())
    assert facts["advance_descendant"] is True
    assert facts["advance_changed_files"] == ("tests/test_x.py",)
    assert facts["advance_branch_tip"] == REVIEWED


def test_the_descendant_is_asked_of_git_even_when_the_base_is_recorded(monkeypatch):
    """``advanced_from`` is evidence, not proof: a child can rewrite history."""
    _mirror(monkeypatch)
    row = _row()
    row["result"]["review_evidence"]["advanced_from"] = DELIVERED
    facts = doctor._advance_facts(row)
    assert facts["advance_descendant"] is True, "git answers the ancestry, not the recorded base"


def test_an_unreadable_mirror_proves_nothing(monkeypatch):
    monkeypatch.setattr(doctor, "GIT_BASE", "ssh://host/git")
    monkeypatch.setattr(doctor, "GIT_CACHE_ROOT", "/tmp/mirror")
    monkeypatch.setattr(doctor_head_match, "mirror_checkout", lambda *a, **k: None)
    assert doctor._advance_facts(_row()) == {}


def test_a_plain_row_has_no_advance_facts(monkeypatch):
    _mirror(monkeypatch)
    row = _row()
    row["result"]["review_evidence"]["child_advanced_branch"] = False
    assert doctor._advance_facts(row) == {}
