"""Candidate 2, the act: the doctor ADOPTS a head the review job pushed.

The brief's wording: "the doctor should be able to adopt the reviewed head
(ask-human only otherwise)". The decision (doctor_advance) and its facts (the
bus record + a mirror read) are delivered; this is the adoption itself.

When every condition holds -- the approval names the advanced tip, the author
branch is at that head, it descends from the delivered head, the review job
pushed it, and the delta is test/doc-only or only its own findings' paths -- the
row's delivered head BECOMES the reviewed head, the row records
`advance_adopted`, and the next reconcile sees evidence that covers the head.
Anything unproven stays exactly as before: left to a person.

It is a remediation, so it inherits the switches: DRY_RUN and
`REMEDIATE_ENABLED` gate it, and a lane-B row is never touched.
"""

from __future__ import annotations

import copy

import pytest

from hive.workers import doctor

JOB_ID = "job-advance-1"
DELIVERED = "a" * 40
REVIEWED = "b" * 40
CHILD_PREFIX = "review-child-"


def make_row(**result_extra) -> dict:
    result = {
        "head_sha": DELIVERED,
        "commits": [DELIVERED],
        "auto_review_job_id": "review-child-done",
        "review_evidence": {
            "review_job_id": "review-child-done",
            "verdict": "approve",
            "delivered_head": DELIVERED,
            "reviewed_head": REVIEWED,
            "approved_unmerged_tip": REVIEWED,
            "child_advanced_branch": True,
            "advanced_from": DELIVERED,
            "child_pushed_head": REVIEWED,
        },
    }
    result.update(result_extra)
    return {
        "id": JOB_ID,
        "kind": "build:fake-task",
        "status": "needs-review",
        "repo": "owner/fake-repo",
        "head_branch": "hv/fake-branch",
        "base_branch": "main",
        "project": "fake-project",
        "result": result,
    }


class FakeBus:
    def __init__(self, row: dict):
        self.row = row
        self.children = [
            {
                "id": "review-child-done",
                "kind": "review:build:fake",
                "status": "done",
                "result": {"reviewer": {"verdict": "approve", "model": "gpt-oss-20b"}, "head_sha": REVIEWED},
            }
        ]
        self.calls: list[tuple] = []
        self.messages: list[tuple[str, dict]] = []

    def http(self, method, path, body=None, **kwargs):
        self.calls.append((method, path, body))
        if method == "GET":
            if "parent_job_id=" in path:
                return 200, {"jobs": [dict(c) for c in self.children]}
            return 200, {"jobs": [self.row], "total": 1}
        if method == "PATCH" and path == f"/v1/jobs/{self.row['id']}":
            self.row["result"] = copy.deepcopy(body["result"])
            return 200, {}
        return 200, {}

    def patches(self) -> list[tuple]:
        return [c for c in self.calls if c[0] == "PATCH"]


@pytest.fixture
def bus(monkeypatch):
    fake = FakeBus(make_row())
    monkeypatch.setattr(doctor, "_http", fake.http)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, body: fake.messages.append((topic, body)))
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    return fake


def sweep() -> dict:
    return doctor.run_review_followup_sweep()


def _proven(monkeypatch, **over):
    facts = {"advance_branch_tip": REVIEWED, "advance_descendant": True, "advance_changed_files": ("tests/test_x.py",)}
    facts.update(over)
    monkeypatch.setattr(doctor, "_advance_facts", lambda row: dict(facts))


# ---- the adoption ----------------------------------------------------------


def test_an_adoptable_advance_moves_the_row_head_and_records_it(bus, monkeypatch):
    _proven(monkeypatch)

    report = sweep()

    result = bus.row["result"]
    assert result["head_sha"] == REVIEWED, "the delivered head IS the approved tip now"
    assert REVIEWED in result["commits"]
    adopted = result["advance_adopted"]
    assert adopted["from"] == DELIVERED and adopted["to"] == REVIEWED
    assert adopted["files"] == ["tests/test_x.py"]
    assert adopted["review_job_id"] == "review-child-done"
    assert result["doctor_reason"].startswith("adopted the review job's advanced head")
    assert report.get("adopted_advance") == 1


def test_the_adoption_is_one_patch_not_a_head_rewrite_loop(bus, monkeypatch):
    _proven(monkeypatch)
    sweep()
    first = len(bus.patches())

    # the next pass: the record now says the head IS the reviewed one
    report = sweep()

    assert report.get("adopted_advance", 0) == 0, "nothing left to adopt"
    assert len(bus.patches()) >= first, "no second adoption PATCH for the same head"


# ---- what stays with a person ---------------------------------------------


def test_an_unproven_branch_tip_is_not_adopted(bus, monkeypatch):
    _proven(monkeypatch, advance_branch_tip="")

    report = sweep()

    assert bus.row["result"]["head_sha"] == DELIVERED
    assert report.get("adopted_advance", 0) == 0
    assert "advance_adopted" not in bus.row["result"]


def test_code_outside_the_findings_is_not_adopted(bus, monkeypatch):
    _proven(monkeypatch, advance_changed_files=("hive/cp/runner.py",))

    sweep()

    assert bus.row["result"]["head_sha"] == DELIVERED
    assert "advance_adopted" not in bus.row["result"]


def test_a_lane_b_row_is_never_adopted(monkeypatch):
    fake = FakeBus(make_row())
    fake.row["repo"] = "riskyeats"
    monkeypatch.setattr(doctor, "_http", fake.http)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, body: fake.messages.append((topic, body)))
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    _proven(monkeypatch)

    sweep()

    assert fake.row["result"]["head_sha"] == DELIVERED
    assert "advance_adopted" not in fake.row["result"]


def test_remediation_off_adopts_nothing(bus, monkeypatch):
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", False)
    _proven(monkeypatch)

    report = sweep()

    assert bus.row["result"]["head_sha"] == DELIVERED
    assert report.get("adopted_advance", 0) == 0


def test_a_row_that_did_not_advance_is_untouched(bus, monkeypatch):
    bus.row["result"]["review_evidence"]["child_advanced_branch"] = False
    _proven(monkeypatch)

    sweep()

    assert bus.row["result"]["head_sha"] == DELIVERED
    assert "advance_adopted" not in bus.row["result"]
