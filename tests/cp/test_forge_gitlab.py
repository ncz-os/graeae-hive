"""GitLab merge adapter and ARGONAS mirror flows (logjam 8).

Every test runs against the fakes in ``forge_fakes``: no network, no real git.
"""

from __future__ import annotations

import sqlite3

import pytest
from forge_fakes import (
    ARGONAS_SHA,
    CLEAN_LOG,
    GITLAB_SHA,
    MERGE_SHA,
    MR_7,
    FakeHttp,
    adapter,
    clean_gate,
    failing_gate,
    git_with_log,
    merge_http,
    mirror_git,
    project,
)

from hive.cp.forge_gitlab import ForgeAdapter, ForgeConfig, sqlite_decision_sink
from hive.cp.lifecycle import create_schema

# ------------------------------------------------------------------- mirror


def test_mirror_fast_forwards_argonas_when_it_is_behind():
    forge, git, _, decisions = adapter(mirror_git(argonas_only=0, gitlab_only=3))
    outcome = forge.mirror_to_backup(project(), job_id="job-3")
    assert outcome.status == "mirrored"
    assert outcome.details["classification"] == "argonas_behind"
    assert git.pushes() == [("push", "argonas", f"{GITLAB_SHA}:refs/heads/main")]
    fetches = [call for call in git.calls if call[0] == "fetch"]
    assert ("fetch", "--no-tags", "gitlab", "+refs/heads/main:refs/remotes/gitlab/main") in fetches
    assert ("fetch", "--no-tags", "argonas", "+refs/heads/main:refs/remotes/argonas/main") in fetches
    assert [d.rule for d in decisions] == ["mirror_backup"]
    assert decisions[0].inputs["gitlab_only"] == 3


def test_mirror_creates_the_branch_on_argonas_when_it_is_missing():
    forge, git, _, _ = adapter(mirror_git(argonas=None, gitlab_only=4))
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "mirrored"
    assert git.pushes() == [("push", "argonas", f"{GITLAB_SHA}:refs/heads/main")]


def test_mirror_does_nothing_when_in_sync():
    forge, git, _, decisions = adapter(mirror_git(argonas=GITLAB_SHA))
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "in_sync"
    assert git.pushes() == []
    assert decisions == []


@pytest.mark.parametrize(
    ("argonas_only", "gitlab_only", "related", "expected"),
    [(2, 3, True, "diverged"), (2, 0, True, "gitlab_behind"), (5, 7, False, "unrelated")],
)
def test_mirror_skips_the_push_and_records_drift_when_argonas_is_ahead_or_diverged(
    argonas_only, gitlab_only, related, expected
):
    git = mirror_git(argonas_only=argonas_only, gitlab_only=gitlab_only, related=related)
    forge, git, _, decisions = adapter(git, mode="live")
    outcome = forge.mirror_to_backup(project(), job_id="job-4")
    assert outcome.status == "drift"
    assert outcome.details["classification"] == expected
    assert git.pushes() == []
    assert len(decisions) == 1
    drift = decisions[0]
    assert drift.rule == "forge_drift"
    assert drift.action == "ask_human"
    assert drift.tier == "approval"
    assert drift.inputs == {
        "project": "graeae-hive",
        "branch": "main",
        "classification": expected,
        "gitlab_sha": GITLAB_SHA,
        "argonas_sha": ARGONAS_SHA,
        "argonas_only": argonas_only,
        "gitlab_only": gitlab_only,
    }


def test_mirror_in_dry_run_classifies_but_never_pushes():
    forge, git, _, decisions = adapter(mirror_git(gitlab_only=2), mode="dry_run")
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "dry_run"
    assert outcome.details["classification"] == "argonas_behind"
    assert git.pushes() == []
    assert decisions[0].mode == "dry_run"


def test_mirror_refuses_when_gitlab_has_no_such_branch():
    forge, git, _, _ = adapter(mirror_git(gitlab=None, argonas=ARGONAS_SHA, argonas_only=1))
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "refused"
    assert git.pushes() == []


# ---------------------------------------------------------------- exempt repo


def test_exempt_repo_never_goes_to_gitlab():
    forge, git, http, decisions = adapter(git_with_log())
    assert forge.push_candidate(project("fleet-ops"), "hv/x").status == "exempt"
    assert forge.merge_candidate(project("fleet-ops"), "hv/x", "main").status == "exempt"
    assert forge.mirror_to_backup(project("fleet-ops")).status == "exempt"
    assert forge.land(project("fleet-ops"), "hv/x", "main").status == "exempt"
    assert git.pushes() == []
    assert http.calls == []
    assert {d.rule for d in decisions} == {"exempt_repo"}


def test_exempt_list_is_configurable():
    forge, _, http, _ = adapter(git_with_log(), exempt=frozenset({"other-private"}))
    assert forge.merge_candidate(project("other-private"), "hv/x", "main").status == "exempt"
    assert http.calls == []


# ------------------------------------------------------------------- merging


def test_merge_with_a_failing_pipeline_is_refused_and_nothing_is_merged():
    forge, _, http, decisions = adapter(http=merge_http(pipeline_status="failed"))
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-5")
    assert outcome.status == "refused"
    assert outcome.reason == "pipeline_failed"
    assert http.writes() == []
    assert decisions[-1].rule == "merge_refused"
    assert decisions[-1].inputs["pipeline_status"] == "failed"


@pytest.mark.parametrize("status", ["running", "pending", "created", "canceled", "skipped", None])
def test_merge_waits_for_or_refuses_any_pipeline_that_is_not_a_success(status):
    forge, _, http, _ = adapter(http=merge_http(pipeline_status=status))
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "refused"
    assert http.writes() == []


def test_merge_with_a_green_pipeline_merges_without_squash_and_returns_the_merge_sha():
    forge, _, http, decisions = adapter(http=merge_http())
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-6")
    assert outcome.status == "merged"
    assert outcome.details["merge_sha"] == MERGE_SHA
    assert outcome.details["mr_iid"] == 7
    merges = [call for call in http.calls if call[0] == "PUT"]
    assert len(merges) == 1
    body = merges[0][2]
    assert body["squash"] is False
    assert body["should_remove_source_branch"] is False
    assert body["sha"] == GITLAB_SHA
    assert not any(call[0] == "POST" for call in http.calls), "an open MR is reused, not duplicated"
    assert decisions[-1].rule == "merge_candidate"
    assert decisions[-1].outcome["merge_sha"] == MERGE_SHA


def test_merge_opens_a_merge_request_when_none_exists():
    forge, _, http, _ = adapter(http=merge_http(existing=False))
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "merged"
    posts = [call for call in http.calls if call[0] == "POST"]
    assert len(posts) == 1
    assert posts[0][2]["source_branch"] == "hv/x"
    assert posts[0][2]["target_branch"] == "main"
    assert posts[0][2]["squash"] is False


def test_project_without_ci_merges_without_a_pipeline():
    forge, _, http, _ = adapter(http=merge_http(pipeline_status=None, jobs_enabled=False))
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "merged"
    assert outcome.details["merge_sha"] == MERGE_SHA


def test_merge_in_dry_run_reads_but_never_writes():
    forge, _, http, decisions = adapter(http=merge_http(existing=False), mode="dry_run")
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "dry_run"
    assert http.writes() == []
    assert decisions[-1].mode == "dry_run"


def test_merge_api_rejection_is_a_failure_not_a_retry():
    http = merge_http()
    http.on("PUT", MR_7 + "/merge", 405, {"message": "405 Method Not Allowed"})
    forge, _, http, decisions = adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "failed"
    assert outcome.details["http_status"] == 405
    assert len([call for call in http.calls if call[0] == "PUT"]) == 1
    assert decisions[-1].rule == "merge_failed"


def test_merge_sha_falls_back_to_the_head_sha_for_a_fast_forward_merge():
    http = merge_http()
    http.on("PUT", MR_7 + "/merge", 200, {"iid": 7, "state": "merged", "merge_commit_sha": None, "sha": GITLAB_SHA})
    forge, _, _, _ = adapter(http=http)
    assert forge.merge_candidate(project(), "hv/x", "main").details["merge_sha"] == GITLAB_SHA


# ---------------------------------------------------------------------- land


def test_land_pushes_merges_then_mirrors_in_that_order():
    git = mirror_git(gitlab_only=1).on("log", out=CLEAN_LOG)
    forge, git, http, decisions = adapter(git, http=merge_http())
    outcome = forge.land(project(), "hv/x", "main", job_id="job-7")
    assert outcome.status == "landed"
    assert outcome.details["merge_sha"] == MERGE_SHA
    assert git.pushes() == [
        ("push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x"),
        ("push", "argonas", f"{GITLAB_SHA}:refs/heads/main"),
    ]
    assert [d.rule for d in decisions] == ["push_candidate", "merge_candidate", "mirror_backup"]


def test_land_stops_at_a_failed_gate_before_any_merge_request_write():
    forge, git, http, decisions = adapter(git_with_log(), http=merge_http(), secret_gate=failing_gate("secret"))
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "blocked"
    assert git.pushes() == []
    assert http.writes() == []
    assert [d.rule for d in decisions] == ["gate_failed"]


def test_land_reports_drift_after_a_merge_instead_of_forcing_the_mirror():
    git = mirror_git(argonas_only=2, gitlab_only=1).on("log", out=CLEAN_LOG)
    forge, git, _, decisions = adapter(git, http=merge_http())
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "drift"
    assert outcome.details["merge_sha"] == MERGE_SHA
    assert git.pushes() == [("push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x")]
    assert decisions[-1].rule == "forge_drift"


# ----------------------------------------------------------------- decisions


def test_sqlite_decision_sink_writes_rows_into_the_lifecycle_decisions_table():
    connection = sqlite3.connect(":memory:")
    create_schema(connection)
    forge = ForgeAdapter(
        ForgeConfig(mode="live", allowed_author_emails=frozenset({"jo@example.invalid"})),
        http=FakeHttp(),
        git=git_with_log(),
        clock=lambda: 1_700_000_000.0,
        decisions=sqlite_decision_sink(connection),
        secret_gate=failing_gate("secret"),
        scrub_rules=clean_gate,
    )
    forge.push_candidate(project(), "hv/x", job_id="job-8")
    rows = connection.execute("SELECT job_id, loop, rule, action, tier, mode, created_at FROM decisions").fetchall()
    assert rows == [("job-8", "merge_train", "gate_failed", "block_push", "auto", "live", 1_700_000_000.0)]


def test_config_defaults_are_off_and_exempt_fleet_ops():
    config = ForgeConfig()
    assert config.mode == "off"
    assert "fleet-ops" in config.exempt
    assert config.gitlab_remote == "gitlab"
    assert config.backup_remote == "argonas"
    with pytest.raises(ValueError):
        ForgeConfig(mode="yolo")
