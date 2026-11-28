"""The rework continuation is built from the bus job, not the upstream_prs row (NG-GH-24).

The old ``rework_spec`` passed the upstream_prs row (which has no kind,
project, models or eligible kinds, and whose ``repo`` is the upstream
owner/name) to the doctor's ``continuation_spec``, and every upstream event
shared one ``doctor-continuation:...:upstream_rework`` key, so the bus
coalesced the second event onto the first job. Now the spec comes from the bus
job row (``GET /v1/jobs/<job_id>``, injected as ``get_job``) and the key names
the job and the upstream event (``Decision.activity_id``).
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from test_upstream_monitor_20261105 import FakeClient, _comment, _pr  # noqa: E402

from hive.workers import upstream_monitor as mon  # noqa: E402

JOB = {
    "id": "01abc-job",
    "kind": "build:zeroclaw",
    "repo": "zeroclaw",
    "project": "zeroclaw",
    "eligible_kinds": ["zeroclaw"],
    "preferred_models": ["deepseek-flash"],
    "max_cost_tier": 2,
    "priority": 30,
    "head_branch": "hv/thing",
    "base_branch": "main",
}


def _row():
    return {"job_id": "01abc-job", "url": "https://github.com/o/r/pull/7", "repo": "o/r", "number": 7}


def _client(*, body="please split this", cid=11):
    return FakeClient(
        {
            "/pulls/7": _pr(),
            "/comments": [_comment(cid, login="maintainer", body=body)],
            "/reviews": [],
            "/check-runs": {"check_runs": []},
        }
    )


def _poll(client, *, job=JOB):
    submitted = []
    out = mon.poll_one(
        _row(),
        client=client,
        now=1.0,
        submit=lambda spec: submitted.append(spec) or {"id": "new"},
        get_job=lambda job_id: dict(job) if job is not None else None,
    )
    return out, submitted


def test_the_rework_spec_comes_from_the_bus_job():
    spec = mon.rework_spec(_row(), job=JOB, brief="split it", reason="upstream_comment:maintainer", activity_id="11")
    assert spec["kind"] == JOB["kind"]
    assert spec["repo"] == JOB["repo"]
    assert spec["project"] == JOB["project"]
    assert spec["eligible_kinds"] == JOB["eligible_kinds"]
    assert spec["preferred_models"] == JOB["preferred_models"]
    assert spec["max_cost_tier"] == JOB["max_cost_tier"]
    assert spec["priority"] == JOB["priority"]
    assert spec["idempotency_key"] == "upstream:01abc-job:11"
    assert "upstream_rework" not in spec["idempotency_key"]
    # the upstream owner/name never leaks in as the repo
    assert spec["repo"] != "o/r"


def test_ci_and_conflict_events_key_on_their_token():
    ci = mon.rework_spec(_row(), job=JOB, brief="red", reason="upstream_ci_failing", activity_id="ci:abc123")
    assert ci["idempotency_key"] == "upstream:01abc-job:ci:abc123"
    conflict = mon.rework_spec(
        _row(), job=JOB, brief="diverged", reason="upstream_merge_conflict", activity_id="conflict:def456"
    )
    assert conflict["idempotency_key"] == "upstream:01abc-job:conflict:def456"


def test_two_distinct_events_on_one_job_give_two_keys():
    _first, submitted_first = _poll(_client(body="please split this", cid=11))
    _second, submitted_second = _poll(_client(body="and add a test", cid=12))
    assert len(submitted_first) == 1 and len(submitted_second) == 1
    assert submitted_first[0]["idempotency_key"] != submitted_second[0]["idempotency_key"]


def test_the_same_event_twice_gives_one_key():
    _first, submitted_first = _poll(_client(body="please split this", cid=11))
    _second, submitted_second = _poll(_client(body="please split this", cid=11))
    assert len(submitted_first) == 1 and len(submitted_second) == 1
    assert submitted_first[0]["idempotency_key"] == submitted_second[0]["idempotency_key"]


def test_an_unreadable_job_files_nothing():
    out, submitted = _poll(_client(), job=None)
    assert submitted == []
    assert out["not_filed"] == "job_unreadable"


def test_a_job_without_kind_or_repo_files_nothing():
    out, submitted = _poll(_client(), job={"id": "01abc-job"})
    assert submitted == []
    assert out["not_filed"] == "job_unreadable"


def test_the_default_reader_returns_nothing_for_an_unreachable_bus(monkeypatch):
    monkeypatch.setenv("HIVE_BUS_URL", "http://127.0.0.1:1")
    assert mon.default_get_job("01abc-job") is None
    assert mon.default_get_job("") is None


def test_response_spec_and_its_key_are_untouched():
    spec = mon.response_spec(_row(), reason="upstream_comment:m", action="respond", brief="b", activity_id="42")
    assert spec is None or spec["idempotency_key"].startswith("upstream-response:")
