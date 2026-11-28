"""The upstream monitor files jobs a worker can take (2026-11-11).

* H6: its submitter URN is its own kind on this host
  (``urn:agent:upstream-monitor:<host>:upstream-monitor``), never the retired
  doctor's kind with a fleet host baked in.
* ``triage:upstream-response`` jobs carried ``repo: None``: every worker declined
  them (``no_repo_mapping``) and the thrash guard dead-lettered them (ten rows,
  2026-11-11 22:23Z). The job now names the registered repo of the PR's
  project, and a PR whose upstream repo is not in the catalog gets no job.
"""

from __future__ import annotations

import json
import logging
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from test_upstream_monitor_20261105 import FakeClient, _comment, _pr  # noqa: E402

from hive import repos  # noqa: E402
from hive.workers import upstream_monitor as mon  # noqa: E402

CATALOG = {
    "repos": [
        {"id": "zeroclaw", "owner": "zeroclaw-labs", "github": {"full_name": "perlowja/zeroclaw"}},
        {"id": "graeae-hive", "gitlab": {"path_with_namespace": "ncz-os/graeae-hive"}},
    ]
}


@pytest.fixture
def catalog(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "repos.json"
        path.write_text(json.dumps(CATALOG))
        monkeypatch.setenv("HIVE_REPO_CATALOG", str(path))
        repos.load_catalog(path, force=True)
        yield path


def test_default_urn_is_the_monitors_own_kind_on_this_host(monkeypatch):
    monkeypatch.delenv(mon.MONITOR_URN_ENV, raising=False)
    monkeypatch.setenv(mon.MONITOR_HOST_ENV, "Builder-7")
    assert mon.default_monitor_urn() == "urn:agent:upstream-monitor:builder-7:upstream-monitor"
    assert mon.monitor_urn() == mon.default_monitor_urn()
    monkeypatch.setenv(mon.MONITOR_URN_ENV, "urn:agent:claude-code:x:1")
    assert mon.monitor_urn() == "urn:agent:claude-code:x:1"
    src = (Path(__file__).resolve().parents[2] / "hive" / "workers" / "upstream_monitor.py").read_text()
    assert "urn:agent:doctor:" not in src
    env = (Path(__file__).resolve().parents[2] / "deploy" / "upstream-monitor.env.example").read_text()
    assert "urn:agent:doctor:" not in env


def test_upstream_repo_maps_to_the_registered_repo(catalog):
    assert mon.repo_id_for_upstream("zeroclaw-labs/zeroclaw") == "zeroclaw"
    assert mon.repo_id_for_upstream("perlowja/zeroclaw") == "zeroclaw"  # the fork is the same repo
    assert mon.repo_id_for_upstream("ncz-os/graeae-hive") == "graeae-hive"
    assert mon.repo_id_for_upstream("someone/else") is None
    assert mon.repo_id_for_upstream("") is None


def test_response_job_names_the_repo_and_is_read_only(catalog):
    row = {
        "job_id": "external:1",
        "repo": "zeroclaw-labs/zeroclaw",
        "number": 12220,
        "url": "https://example.invalid/p/12220",
    }
    spec = mon.response_spec(row, reason="maintainer asked", action="respond", brief="please rebase")
    assert spec is not None
    assert spec["repo"] == "zeroclaw"
    assert spec["kind"] == "triage:upstream-response" and spec["eligible_kinds"] == ["zeroclaw"]
    assert "READ-ONLY" in spec["description"] and "Do not author" in spec["description"]
    assert "parent_job_id" not in spec


def test_an_unmapped_repo_gets_no_job(catalog, caplog):
    row = {"job_id": "external:2", "repo": "someone/else", "number": 3}
    with caplog.at_level(logging.WARNING, logger="hive.upstream_monitor"):
        spec = mon.response_spec(row, reason="r", action="respond", brief="b")
    assert spec is None
    assert any("no registered repo" in rec.getMessage() for rec in caplog.records)


def test_poll_one_records_the_unmapped_repo_instead_of_submitting(catalog):
    submitted = []
    client = FakeClient(
        {
            "/pulls/3": _pr(),
            "/comments": [_comment(11, login="maintainer", body="needs a test")],
            "/reviews": [],
            "/check-runs": {"check_runs": []},
        }
    )
    out = mon.poll_one(
        {"job_id": "external:3", "repo": "someone/else", "number": 3},
        client=client,
        now=1.0,
        submit=lambda spec: submitted.append(spec) or {"id": "new"},
    )
    assert out["action"] == "respond", out
    assert submitted == []
    assert out["not_filed"] == "no registered repo for someone/else"


def test_poll_one_submits_a_mapped_external_pr(catalog):
    submitted = []
    client = FakeClient(
        {
            "/pulls/4": _pr(),
            "/comments": [_comment(11, login="maintainer", body="needs a test")],
            "/reviews": [],
            "/check-runs": {"check_runs": []},
        }
    )
    out = mon.poll_one(
        {"job_id": "external:4", "repo": "zeroclaw-labs/zeroclaw", "number": 4},
        client=client,
        now=1.0,
        submit=lambda spec: submitted.append(spec) or {"id": "new"},
    )
    assert out.get("submitted") == {"id": "new"}, out
    assert submitted[0]["repo"] == "zeroclaw"
