"""A review child that finished with NO verdict is not a review (INBOX candidate 3).

Live 2026-11-06 (``GET /v1/hive/triage``): four rows read ``re_review /
review_in_flight`` for hours. Their children tell three different stories, and
each one parks the row for ever because the doctor read "a child exists" as
"a verdict is coming":

* ``01a1adf1-fa46`` -- child ``17b1b76e`` is **done** and carries no verdict;
* ``01a1adf1-f0af`` -- child ``de85d320`` itself landed **needs-review** (a
  review row is never reviewed), so it settles with no verdict;
* the bus records that shape as ``review_evidence = {verdict: null, reason:
  "review result has no usable verdict"}`` when the child completes empty.

The doctor's rule was ``gap is None -> skipped_verdict``, and ``review_evidence_gap``
says nothing when the evidence carries no verdict at all. So the row waits on a
review that already failed. A settled child without a verdict is a RE-REVIEW --
once per (row, head), exactly like the evidence-gap path.
"""

from __future__ import annotations

import copy

import pytest

from hive.workers import doctor
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

JOB_ID = "job-fake-empty"
HEAD = "fe" * 20
NEWER = "99" * 20
CHILD_PREFIX = "review-child-"


def make_row(result: dict | None = None, **extra) -> dict:
    row = {
        "id": JOB_ID,
        "kind": "build:fake-task",
        "status": "needs-review",
        "repo": "owner/fake-repo",
        "head_branch": "hv/fake-branch",
        "base_branch": "main",
        "project": "fake-project",
        "result": {"head_sha": HEAD, "commits": [HEAD]} if result is None else result,
    }
    row.update(extra)
    return row


class FakeBus:
    def __init__(self, row: dict):
        self.row = row
        self.children: list[dict] = []
        self.calls: list[tuple] = []
        self.posted: list[dict] = []
        self.messages: list[tuple[str, dict]] = []

    def http(self, method, path, body=None, **kwargs):
        self.calls.append((method, path, body))
        if method == "GET":
            if "parent_job_id=" in path:
                return 200, {"jobs": [dict(c) for c in self.children]}
            return 200, {"jobs": [self.row], "total": 1}
        if method == "POST" and path == "/v1/jobs":
            self.posted.append(body)
            child = {"id": f"{CHILD_PREFIX}{len(self.posted)}", "kind": body["kind"], "status": "queued"}
            self.children.append(child)
            return 201, {"id": child["id"]}
        if method == "PATCH" and path == f"/v1/jobs/{self.row['id']}":
            self.row["result"] = copy.deepcopy(body["result"])
            return 200, {}
        return 200, {}

    def writes(self) -> list[tuple]:
        return [c for c in self.calls if c[0] in {"POST", "PATCH", "PUT", "DELETE"}]

    def child(self, *, status="done", result=None) -> dict:
        row = {"id": f"child-{len(self.children) + 1}", "kind": "review:build:fake", "status": status}
        if result is not None:
            row["result"] = result
        self.children.append(row)
        return row


@pytest.fixture
def bus(monkeypatch):
    fake = FakeBus(make_row())
    monkeypatch.setattr(doctor, "_http", fake.http)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, body: fake.messages.append((topic, body)))
    return fake


def sweep() -> dict:
    return doctor.run_review_followup_sweep()


def restart_doctor(monkeypatch) -> None:
    monkeypatch.setattr(doctor, "STATE", DurableStateStore(MemoryBackend(), refresh_secs=0))


def _recorded_child(bus, *, status="done", result=None):
    child = bus.child(status=status, result=result)
    bus.row["result"]["auto_review_job_id"] = child["id"]
    return child


# ---- the live shapes -------------------------------------------------------


def test_a_child_that_finished_without_a_verdict_earns_a_re_review(bus):
    _recorded_child(bus)

    report = sweep()

    assert report["submitted"] == 1, report
    assert len(bus.posted) == 1
    spec = bus.posted[0]
    assert spec["parent_job_id"] == JOB_ID
    assert HEAD in spec["description"]
    assert spec["idempotency_key"] == f"needs-review-followup:{JOB_ID}:{HEAD[:12]}"
    result = bus.row["result"]
    assert result["auto_review_job_id"] == f"{CHILD_PREFIX}1"
    assert result["re_review_head"] == HEAD
    assert "without a usable verdict" in result["doctor_reason"]


def test_the_bus_record_of_a_verdictless_child_also_earns_one(bus):
    bus.row["result"]["review_evidence"] = {
        "review_job_id": "gone-child",
        "verdict": None,
        "reason": "review result has no usable verdict",
    }

    report = sweep()

    assert report["submitted"] == 1, report
    assert bus.posted and HEAD in bus.posted[0]["description"]


def test_a_review_child_that_itself_needs_review_is_settled_empty(bus):
    _recorded_child(bus, status="needs-review")

    assert sweep()["submitted"] == 1


# ---- what must not move ----------------------------------------------------


def test_a_live_child_is_still_a_review_in_flight(bus):
    _recorded_child(bus, status="running")

    report = sweep()

    assert report["submitted"] == 0
    assert report["skipped_verdict"] == 1
    assert bus.posted == []


def test_a_child_with_a_verdict_at_the_delivered_head_is_not_re_reviewed(bus):
    _recorded_child(
        bus,
        result={"reviewer": {"verdict": "approve", "model": "gpt-oss-20b"}, "head_sha": HEAD},
    )
    bus.row["result"]["review_evidence"] = {
        "review_job_id": bus.children[0]["id"],
        "verdict": "approve",
        "head_sha": HEAD,
        "head_matches": True,
        "artifact_valid": True,
    }

    report = sweep()

    assert report["submitted"] == 0, report
    assert bus.posted == []


def test_one_re_review_per_head_after_a_child_finished_empty(bus, monkeypatch):
    _recorded_child(bus)
    assert sweep()["submitted"] == 1

    restart_doctor(monkeypatch)
    assert sweep()["submitted"] == 0, "one per (row, head)"

    # the re-review child settles without a verdict too, and the author pushed on
    for child in bus.children:
        child["status"] = "failed"
    bus.row["result"]["head_sha"] = NEWER
    bus.row["result"]["commits"].append(NEWER)
    restart_doctor(monkeypatch)
    assert sweep()["submitted"] == 1, "a new head is a new question"
    assert bus.posted[1]["idempotency_key"].endswith(NEWER[:12])
