"""A review child that did not finish cleanly never approves (2026-11-03).

Live rows 01a1a05c and 01a1a0fb (review:build:zeroclaw-20261103): the
reviewer's verdict was ``approve`` (remote_verified true, teardown resolved
``approved``), but the worker failed the job ``delivery_integrity_check_failed``
because the review's own commits were refused (invalid commit subjects). The
review artifact was never verifiably delivered, yet ``_review_child_outcome``
parsed the verdict of the FAILED child as an approval, so the review queue
could record ``approved`` on the subject and unlock its merge.

Rule: a verdict counts only from a child whose status is ``done`` or
``needs-review``. A ``failed``, ``cancelled`` or ``dead-letter`` child is a
reviewer failure (retried with backoff), whatever verdict it also carries.
``remote_verified`` and a resolved teardown are not delivery proof: both live
rows carry them and still failed delivery.
"""

from __future__ import annotations

import copy
import json
import os
from pathlib import Path

import pytest

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

from hive import review_queue  # noqa: E402
from hive.workers import doctor  # noqa: E402

FIXTURES = Path(__file__).resolve().parent / "tests" / "fixtures" / "failed_child_verdict_20261103"
LIVE = ("01a1a05c-165b-20261103.json", "01a1a0fb-9474-20261103.json")


def live_child(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


@pytest.mark.parametrize("name", LIVE)
def test_live_failed_child_with_approve_is_not_an_approval(name):
    child = live_child(name)
    assert child["status"] == "failed"
    result = child["result"]
    assert result["failure_reason"] == "delivery_integrity_check_failed"
    assert result["remote_verified"] is True
    assert result["reviewer"]["verdict"] == "approve"
    outcome = doctor._review_child_outcome(child, head_sha=result["head_sha"])
    assert outcome is not None
    assert outcome["kind"] == "reviewer_failure", outcome
    assert outcome["reviewers"] == []


@pytest.mark.parametrize("name", LIVE)
def test_the_same_verdict_on_a_clean_child_still_approves(name):
    # Control: the verdict itself is valid; only the child's status refuses it.
    child = live_child(name)
    for status in ("done", "needs-review"):
        child["status"] = status
        outcome = doctor._review_child_outcome(child, head_sha=child["result"]["head_sha"])
        assert outcome["kind"] == "approve", (status, outcome)


@pytest.mark.parametrize(
    "failure", ["delivery_integrity_check_failed", "reviewer_unavailable", "loop_unresolved", "", None]
)
@pytest.mark.parametrize("status", ["failed", "cancelled", "dead-letter"])
def test_no_unclean_terminal_child_counts_its_verdict(failure, status):
    # Even with every "it looked fine" signal: remote_verified, a resolved
    # approved teardown, a structured reviewers[].model verdict at the head.
    child = live_child(LIVE[0])
    child["status"] = status
    result = child["result"]
    result.pop("delivery_integrity_errors", None)
    if failure is None:
        result.pop("failure_reason", None)
    else:
        result["failure_reason"] = failure
    result["verdict"] = {"verdict": "approve"}
    result["reviewers"] = [{"model": "cerberus-reviewer", "verdict": "approve"}]
    outcome = doctor._review_child_outcome(child, head_sha=result["head_sha"])
    assert outcome["kind"] == "reviewer_failure", outcome


def test_a_failed_request_changes_is_also_a_reviewer_failure():
    child = live_child(LIVE[0])
    result = child["result"]
    result["review_evidence"]["reviewers"][0]["verdict"] = "request_changes"
    result["reviewer"]["verdict"] = "request_changes"
    result["hive_reviews"] = []
    outcome = doctor._review_child_outcome(child, head_sha=result["head_sha"])
    assert outcome["kind"] == "reviewer_failure", outcome


def test_named_failures_keep_their_name():
    # review_unprovable / review_overreach are still reported as themselves.
    child = live_child(LIVE[0])
    child["result"]["failure_reason"] = "review_unprovable"
    assert doctor._review_child_outcome(child, head_sha="x")["failure"] == "review_unprovable"
    child["result"]["failure_reason"] = "review_overreach"
    assert doctor._review_child_outcome(child, head_sha="x")["failure"] == "review_overreach"


# ── the queue: a failed approve is retried, never recorded as approved ──────


@pytest.fixture
def bus(monkeypatch):
    monkeypatch.setattr(doctor, "HIVE_DOCTOR_ADOPT_DRY_RUN", False)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, body: None)

    class Bus:
        def __init__(self):
            self.children = {}
            self.rows = {}

        def http(self, method, path, body=None, **kwargs):
            if method == "GET" and "parent_job_id=" in path:
                parent = path.split("parent_job_id=", 1)[1].split("&", 1)[0]
                return 200, {"jobs": [c for c in self.children.values() if c.get("parent_job_id") == parent]}
            if method == "PATCH":
                self.rows.setdefault(path.rsplit("/", 1)[-1], {}).update(copy.deepcopy(body or {}))
                return 200, {}
            return 200, {}

    fake = Bus()
    monkeypatch.setattr(doctor, "_http", fake.http)
    return fake


def _subject(child: dict) -> dict:
    head = child["result"]["head_sha"]
    return {
        "id": child["parent_job_id"],
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/ty-system-20261102",
        "base_branch": "main",
        "head_sha": head,
        "claimed_model": "qwen38",
        "result": {
            "head_sha": head,
            "commits": [head],
            "head_branch": "hv/ty-system-20261102",
            "review_state": {
                "state": "awaiting_review",
                "author": "qwen38",
                "author_family": "alibaba",
                "attempt": 1,
                "max_attempts": 3,
                "review_job_id": child["id"],
                "tried": [],
            },
        },
    }


@pytest.mark.parametrize("name", LIVE)
def test_the_queue_retries_a_failed_approve_instead_of_approving(bus, name):
    child = live_child(name)
    bus.children[child["id"]] = child
    row = _subject(child)

    outcome, state, _ = doctor.process_awaiting_review_row(row, now=1793697400.0, roster=[])

    assert outcome not in ("approved", "approved_mergeable"), (outcome, state)
    assert outcome in ("review_failed", "exhausted"), (outcome, state)
    assert not state.get("approved")
    assert state.get("review_job_id") is None
    recorded = bus.rows.get(row["id"], {}).get("result", {}).get("review_state", {})
    assert not recorded.get("approved")
    assert not review_queue.is_resolved(state)


def test_the_queue_still_approves_a_done_child(bus):
    child = live_child(LIVE[0])
    child["status"] = "done"
    bus.children[child["id"]] = child
    row = _subject(child)

    outcome, state, _ = doctor.process_awaiting_review_row(row, now=1793697400.0, roster=[])

    assert outcome == "approved", (outcome, state)
    assert state["approved"]["head_sha"] == child["result"]["head_sha"]
