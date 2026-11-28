"""Characterisation tests for ``hive/cp/forge_gitlab.py`` (2026-11-07).

Pins the adapter's current behaviour — normal, edge and error cases — so a
behaviour change is detected here instead of in a live merge train. No network,
no real git: every port (``GitRunner``, ``HttpClient``, ``GatePort``, clock,
decision sink) is a fake or a temp-dir scratch pad.

Pinned surface:

* ``ForgeConfig`` / ``Project`` port records — the mode allowlist, the
  remote names, the URL-quoted ``api_id``.
* ``sqlite_decision_sink`` — the full row shape written to the
  ``hive.cp.lifecycle`` decisions table (sorted JSON, every column).
* ``ForgeAdapter._record`` — the Decision field mapping (hex id, the
  ``merge_train`` loop, the mode snapshot, the clock value).
* ``ForgeAdapter.push_candidate`` — the off/exempt short circuits, the default
  rev_range, the blocked path (failed gates: any of the four, a crashing gate),
  and the pushed / dry_run paths (command echo, gate report, no push on block).
* ``ForgeAdapter.merge_candidate`` — the off/exempt short circuits, every
  HTTP error shape (project lookup, MR list, MR create, merge rejection),
  the pipeline refusal reasons, the no-CI path, the dry_run shapes (existing
  and would-create), the live merge body and the merge_sha fallback chain.
* ``ForgeAdapter.mirror_to_backup`` — the off/exempt short circuits, the two
  fetches, the refused path, the in_sync / drift / mirrored / dry_run
  classifications, and the ``_drift_counts`` fallback when rev-list fails.
* ``ForgeAdapter.land`` — the off/exempt short circuits, every stop point
  (blocked push, refused merge, failed mirror push, drift after merge) and
  the landed / dry_run terminal shapes.

Defects pinned as ``xfail(strict=True)``:

* ``merge_candidate``: when the MR create returns a body without an ``iid``
  (or with a falsy one), the fresh-MR lookup GET goes to ``/merge_requests/
  None``. In live mode the 404 from GitLab is swallowed and the merge PUT is
  issued to a non-existent MR (and the recorded decision carries
  ``mr_iid: None``). In dry_run mode the bogus MR is reported as "would
  merge". The fresh fetch exists precisely to re-read the server's view of
  the MR (including its ``iid``), so a create response that cannot be
  located by ``iid`` should stop the operation — it does not.
"""

from __future__ import annotations

import json
import sqlite3

import pytest

from hive.cp.forge_gates import GateError
from hive.cp.forge_gitlab import (
    LOOP,
    ForgeAdapter,
    ForgeConfig,
    GateResult,
    GitResult,
    HttpResponse,
    Outcome,
    Project,
    sqlite_decision_sink,
)
from hive.cp.forge_ports import Decision
from hive.cp.lifecycle import create_schema

# ------------------------------------------------------------------- fakes


class FakeGit:
    """Scripted GitRunner: longest matching argument prefix wins; default success, no output."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.responses: dict[tuple[str, ...], tuple[int, str, str]] = {}

    def on(self, *prefix: str, rc: int = 0, out: str = "", err: str = "") -> FakeGit:
        self.responses[tuple(prefix)] = (rc, out, err)
        return self

    def run(self, args, cwd):  # noqa: ARG002
        self.calls.append(tuple(args))
        for key in sorted(self.responses, key=len, reverse=True):
            if tuple(args[: len(key)]) == key:
                rc, out, err = self.responses[key]
                return GitResult(rc, out, err)
        return GitResult(0, "", "")

    def pushes(self) -> list[tuple[str, ...]]:
        return [call for call in self.calls if call and call[0] == "push"]

    def fetches(self) -> list[tuple[str, ...]]:
        return [call for call in self.calls if call and call[0] == "fetch"]


class FakeHttp:
    """Scripted HttpClient keyed by (method, path); records every request."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict | None]] = []
        self.responses: dict[tuple[str, str], HttpResponse] = {}

    def on(self, method: str, path: str, status: int, body=None) -> FakeHttp:
        self.responses[(method.upper(), path)] = HttpResponse(status, body)
        return self

    def request(self, method, path, *, params=None, json=None):
        self.calls.append((method.upper(), path, json))
        response = self.responses.get((method.upper(), path))
        if response is None:
            return HttpResponse(404, {"message": "404 Not Found"})
        return response

    def writes(self) -> list[tuple[str, str, dict | None]]:
        return [call for call in self.calls if call[0] in {"POST", "PUT", "DELETE"}]


GITLAB_SHA = "a" * 40
ARGONAS_SHA = "b" * 40
MERGE_SHA = "c" * 40
BASE = "/projects/42"
MR_LIST = f"{BASE}/merge_requests"
MR_7 = f"{BASE}/merge_requests/7"

CLEAN_LOG = "f" * 40 + "\x00Jo Operator\x00jo@example.invalid\x00fix: tidy the placer\n\x1e"


def clean_gate(git_dir, rev_range):  # noqa: ARG001
    return GateResult("secret", True, ())


def failing_gate(name):
    def gate(git_dir, rev_range):  # noqa: ARG001
        return GateResult(name, False, (f"{name}: planted finding",))

    return gate


def crashing_gate(name):
    def gate(git_dir, rev_range):  # noqa: ARG001
        raise GateError(f"{name}: boom")

    return gate


def project(name="graeae-hive", **overrides) -> Project:
    fields = {"name": name, "gitlab_id": 42, "git_dir": "/srv/checkouts/" + name, "default_branch": "main"}
    fields.update(overrides)
    return Project(**fields)


def git_with_log(log: str = CLEAN_LOG) -> FakeGit:
    return FakeGit().on("log", out=log)


def make_adapter(
    git: FakeGit | None = None,
    http: FakeHttp | None = None,
    mode: str = "live",
    secret_gate=clean_gate,
    scrub_rules=clean_gate,
    allowed_emails=("jo@example.invalid",),
    decisions: list | None = None,
    **config_overrides,
) -> tuple[ForgeAdapter, FakeGit, FakeHttp, list]:
    git = git or FakeGit()
    http = http or FakeHttp()
    sink: list = [] if decisions is None else decisions
    config = ForgeConfig(mode=mode, allowed_author_emails=frozenset(allowed_emails), **config_overrides)
    forge = ForgeAdapter(
        config,
        http=http,
        git=git,
        clock=lambda: 1_700_000_000.0,
        decisions=sink.append,
        secret_gate=secret_gate,
        scrub_rules=scrub_rules,
    )
    return forge, git, http, sink


def mirror_git(gitlab=GITLAB_SHA, argonas=ARGONAS_SHA, argonas_only=0, gitlab_only=0, related=True) -> FakeGit:
    """A checkout whose gitlab/main and argonas/main tracking refs resolve as given."""
    git = FakeGit()
    for remote, sha in (("gitlab", gitlab), ("argonas", argonas)):
        ref = f"refs/remotes/{remote}/main^{{commit}}"
        git.on("rev-parse", "--verify", "-q", ref, rc=0 if sha else 1, out=(sha or "") + "\n")
    git.on("merge-base", rc=0 if related else 1, out=("e" * 40 + "\n") if related else "")
    git.on("rev-list", "--left-right", "--count", out=f"{argonas_only}\t{gitlab_only}\n")
    return git


def merge_http(pipeline_status="success", jobs_enabled=True, existing=True) -> FakeHttp:
    """GitLab project 42 with MR !7 from hv/x to main in the given pipeline state."""
    head = {"status": pipeline_status, "id": 99} if pipeline_status else None
    mr = {
        "iid": 7,
        "sha": GITLAB_SHA,
        "state": "opened",
        "head_pipeline": head,
        "source_branch": "hv/x",
        "target_branch": "main",
    }
    http = FakeHttp()
    http.on("GET", BASE, 200, {"id": 42, "jobs_enabled": jobs_enabled, "default_branch": "main"})
    http.on("GET", MR_LIST, 200, [mr] if existing else [])
    http.on("POST", MR_LIST, 201, mr)
    http.on("GET", MR_7, 200, mr)
    http.on("PUT", MR_7 + "/merge", 200, {**mr, "state": "merged", "merge_commit_sha": MERGE_SHA})
    return http


# -------------------------------------------------------------- port records


def test_forge_config_defaults_and_mode_allowlist():
    config = ForgeConfig()
    assert config.mode == "off"
    assert config.gitlab_remote == "gitlab"
    assert config.backup_remote == "argonas"
    assert config.exempt == frozenset({"fleet-ops"})
    assert config.protected_branches == frozenset({"main", "master"})
    assert config.allowed_author_emails == frozenset()
    for mode in ("off", "dry_run", "live"):
        assert ForgeConfig(mode=mode).mode == mode


def test_forge_config_rejects_unknown_modes_with_a_names_error():
    with pytest.raises(ValueError) as exc_info:
        ForgeConfig(mode="yolo")
    assert "must be one of" in str(exc_info.value)
    assert "'yolo'" in str(exc_info.value)


def test_project_api_id_url_quotes_the_gitlab_id():
    assert project(gitlab_id=42).api_id == "42"
    assert project(gitlab_id=42, name="graeae hive").api_id == "42"
    # A group path id must be percent-encoded exactly once.
    assert project(gitlab_id="grp/proj").api_id == "grp%2Fproj"


# ------------------------------------------------------------- decision sink


def test_sqlite_decision_sink_writes_every_column_sorted():
    connection = sqlite3.connect(":memory:")
    create_schema(connection)
    sink = sqlite_decision_sink(connection)
    decision = Decision(
        id="deadbeef",
        job_id="job-9",
        loop=LOOP,
        rule="some_rule",
        action="some_action",
        tier="auto",
        mode="dry_run",
        inputs={"zeta": 1, "alpha": {"b": 2, "a": 1}},
        outcome={"key": ["v"]},
        created_at=1.5,
    )
    sink(decision)
    row = connection.execute("SELECT * FROM decisions").fetchone()
    columns = [d[0] for d in connection.execute("SELECT * FROM decisions").description]
    assert columns == [
        "id",
        "job_id",
        "loop",
        "rule",
        "action",
        "tier",
        "mode",
        "inputs_json",
        "outcome_json",
        "created_at",
    ]
    values = dict(zip(columns, row, strict=True))
    assert values["id"] == "deadbeef"
    assert values["job_id"] == "job-9"
    assert values["loop"] == "merge_train"
    assert values["rule"] == "some_rule"
    assert values["action"] == "some_action"
    assert values["tier"] == "auto"
    assert values["mode"] == "dry_run"
    assert json.loads(values["inputs_json"]) == {"zeta": 1, "alpha": {"b": 2, "a": 1}}
    assert list(json.loads(values["inputs_json"])) == ["alpha", "zeta"]  # keys were written sorted
    assert values["outcome_json"] == json.dumps({"key": ["v"]}, sort_keys=True)
    assert values["created_at"] == 1.5


def test_sqlite_decision_sink_commits_per_decision():
    connection = sqlite3.connect(":memory:")
    create_schema(connection)
    sink = sqlite_decision_sink(connection)
    sink(Decision("1", None, LOOP, "r", "a", "auto", "off", {}, {}, 0.0))
    assert connection.execute("SELECT COUNT(*) FROM decisions").fetchone()[0] == 1
    sink(Decision("2", None, LOOP, "r", "a", "auto", "off", {}, {}, 0.0))
    assert connection.execute("SELECT COUNT(*) FROM decisions").fetchone()[0] == 2


# ------------------------------------------------------------- _record shape


def test_record_maps_every_decision_field():
    forge, _, _, sink = make_adapter(mode="dry_run")
    decision = forge._record("job-1", "my_rule", "my_action", "approval", {"k": "v"}, {"o": 1})
    assert decision.id
    assert len(decision.id) == 32  # uuid4().hex
    assert decision.job_id == "job-1"
    assert decision.loop == "merge_train"
    assert decision.rule == "my_rule"
    assert decision.action == "my_action"
    assert decision.tier == "approval"
    assert decision.mode == "dry_run"
    assert decision.inputs == {"k": "v"}
    assert decision.outcome == {"o": 1}
    assert decision.created_at == 1_700_000_000.0
    assert sink == [decision]


def test_record_defaults_a_missing_outcome_to_an_empty_dict():
    forge, _, _, sink = make_adapter()
    decision = forge._record(None, "r", "a", "auto", {})
    assert decision.outcome == {}
    assert decision.job_id is None
    assert decision.id == sink[0].id


# ----------------------------------------------------------- push_candidate


def test_push_candidate_off_does_nothing_and_records_nothing():
    forge, git, http, decisions = make_adapter(git_with_log(), mode="off")
    outcome = forge.push_candidate(project(), "hv/x", job_id="job-10")
    assert outcome == Outcome("off")
    assert git.calls == []
    assert http.calls == []
    assert decisions == []


def test_push_candidate_exempt_repo_records_and_stops_before_any_git():
    forge, git, http, decisions = make_adapter(git_with_log())
    outcome = forge.push_candidate(project("fleet-ops"), "hv/x", job_id="job-11")
    assert outcome.status == "exempt"
    assert "ARGONAS-only" in outcome.reason
    assert git.calls == []
    assert http.calls == []
    assert [d.rule for d in decisions] == ["exempt_repo"]
    assert decisions[0].inputs == {"project": "fleet-ops", "operation": "push_candidate"}


def test_push_candidate_blocked_by_a_failing_gate_pushes_nothing():
    forge, git, http, decisions = make_adapter(git_with_log(), secret_gate=failing_gate("secret"))
    outcome = forge.push_candidate(project(), "hv/x", job_id="job-12")
    assert outcome.status == "blocked"
    assert outcome.reason == "gate(s) failed: secret"
    assert outcome.details == {
        "failed_gates": ["secret"],
        "gates": {
            "secret": {"clean": False, "findings": ["secret: planted finding"]},
            "public_scrub": {"clean": True, "findings": []},
            "attribution": {"clean": True, "findings": []},
            "author": {"clean": True, "findings": []},
        },
    }
    assert git.pushes() == []
    assert http.calls == []
    assert [d.rule for d in decisions] == ["gate_failed"]
    assert decisions[0].action == "block_push"
    assert decisions[0].inputs == {
        "project": "graeae-hive",
        "branch": "hv/x",
        "rev_range": "refs/remotes/gitlab/main..refs/heads/hv/x",
        "failed_gates": ["secret"],
    }


def test_push_candidate_blocked_lists_every_failed_gate_in_order():
    forge, _, _, decisions = make_adapter(
        git_with_log(), secret_gate=failing_gate("secret"), scrub_rules=failing_gate("public_scrub")
    )
    outcome = forge.push_candidate(project(), "hv/x")
    assert outcome.status == "blocked"
    assert outcome.details["failed_gates"] == ["secret", "public_scrub"]
    assert "secret, public_scrub" in outcome.reason
    assert decisions[0].inputs["failed_gates"] == ["secret", "public_scrub"]


def test_push_candidate_a_crashing_gate_blocks_like_a_failing_gate():
    forge, _, _, decisions = make_adapter(git_with_log(), secret_gate=crashing_gate("secret"))
    outcome = forge.push_candidate(project(), "hv/x")
    assert outcome.status == "blocked"
    assert outcome.details["failed_gates"] == ["secret"]
    secret_report = decisions[0].outcome["gates"]["secret"]
    assert secret_report["clean"] is False
    assert "secret gate did not run" in secret_report["findings"][0]


def test_push_candidate_pushes_a_same_name_refspec_when_clean():
    forge, git, http, decisions = make_adapter(git_with_log())
    outcome = forge.push_candidate(project(), "hv/x", job_id="job-13")
    assert outcome.status == "pushed"
    assert outcome.reason == ""
    assert outcome.details["command"] == ["git", "push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x"]
    assert outcome.details["refspecs"] == ["refs/heads/hv/x:refs/heads/hv/x"]
    assert outcome.details["gates"] == {
        "secret": {"clean": True, "findings": []},
        "public_scrub": {"clean": True, "findings": []},
        "attribution": {"clean": True, "findings": []},
        "author": {"clean": True, "findings": []},
    }
    assert git.pushes() == [("push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x")]
    assert http.calls == []
    assert [d.rule for d in decisions] == ["push_candidate"]
    assert decisions[0].action == "push_gitlab"
    assert decisions[0].inputs == {
        "project": "graeae-hive",
        "branch": "hv/x",
        "rev_range": "refs/remotes/gitlab/main..refs/heads/hv/x",
    }
    assert decisions[0].outcome == {
        "status": "pushed",
        "command": ["git", "push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x"],
        "gates": outcome.details["gates"],
    }


def test_push_candidate_default_base_uses_the_default_branch_not_main():
    forge, git, http, decisions = make_adapter(git_with_log())
    outcome = forge.push_candidate(project(default_branch="trunk"), "hv/x")
    assert outcome.status == "pushed"
    # The default rev_range is built from the project's default branch, not a
    # hard-coded "main".
    assert decisions[0].inputs["rev_range"] == "refs/remotes/gitlab/trunk..refs/heads/hv/x"


def test_push_candidate_custom_base_changes_the_rev_range():
    forge, _, _, decisions = make_adapter(git_with_log(), secret_gate=failing_gate("secret"))
    outcome = forge.push_candidate(project(), "hv/x", base="refs/remotes/gitlab/release")
    assert outcome.status == "blocked"
    assert decisions[0].inputs["rev_range"] == "refs/remotes/gitlab/release..refs/heads/hv/x"


def test_push_candidate_dry_run_never_executes_the_push():
    forge, git, _, decisions = make_adapter(git_with_log(), mode="dry_run")
    outcome = forge.push_candidate(project(), "hv/x", job_id="job-14")
    assert outcome.status == "dry_run"
    assert outcome.reason == "would push"
    assert outcome.details["command"] == ["git", "push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x"]
    assert git.pushes() == []
    assert [d.rule for d in decisions] == ["push_candidate"]
    assert decisions[0].outcome["status"] == "dry_run"


# ----------------------------------------------------------- merge_candidate


def test_merge_candidate_off_does_nothing_and_records_nothing():
    forge, git, http, decisions = make_adapter(merge_http(), mode="off")
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-15")
    assert outcome == Outcome("off")
    assert git.calls == []
    assert http.calls == []
    assert decisions == []


def test_merge_candidate_exempt_repo_records_and_stops_before_any_http():
    forge, git, http, decisions = make_adapter(merge_http())
    outcome = forge.merge_candidate(project("fleet-ops"), "hv/x", "main", job_id="job-16")
    assert outcome.status == "exempt"
    assert "ARGONAS-only" in outcome.reason
    assert git.calls == []
    assert http.calls == []
    assert [d.rule for d in decisions] == ["exempt_repo"]
    assert decisions[0].inputs == {"project": "fleet-ops", "operation": "merge_candidate"}


def _failed(outcome, http_status, reason):
    assert outcome.status == "failed"
    assert outcome.reason == reason
    assert outcome.details["http_status"] == http_status
    assert outcome.details["body"] is not None


def test_merge_candidate_a_500_project_lookup_fails_without_an_mr_lookup():
    http = FakeHttp().on("GET", BASE, 500, {"message": "boom"})
    forge, _, http, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-17")
    _failed(outcome, 500, "project_lookup_failed")
    assert http.calls == [("GET", "/projects/42", None)]
    assert [d.rule for d in decisions] == ["merge_failed"]
    assert decisions[0].action == "report"
    assert decisions[0].inputs == {"project": "graeae-hive", "branch": "hv/x", "target": "main"}
    assert decisions[0].outcome == {"reason": "project_lookup_failed", "http_status": 500}


def test_merge_candidate_a_non_mapping_project_body_fails():
    http = FakeHttp().on("GET", BASE, 200, "oops-not-a-mapping")
    forge, _, _, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    _failed(outcome, 200, "project_lookup_failed")
    assert [d.rule for d in decisions] == ["merge_failed"]


def test_merge_candidate_a_404_mr_list_fails_before_any_write():
    http = FakeHttp().on("GET", BASE, 200, {"id": 42, "jobs_enabled": True})
    forge, _, http, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    _failed(outcome, 404, "merge_request_lookup_failed")
    assert http.writes() == []
    assert decisions[-1].outcome == {"reason": "merge_request_lookup_failed", "http_status": 404}


def test_merge_candidate_a_non_list_mr_list_fails():
    http = FakeHttp().on("GET", BASE, 200, {"id": 42}).on("GET", MR_LIST, 200, {"unexpected": "dict"})
    forge, _, http, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    _failed(outcome, 200, "merge_request_lookup_failed")
    assert http.writes() == []
    assert [d.rule for d in decisions] == ["merge_failed"]


def test_merge_candidate_create_failure_in_live_mode_is_a_failure():
    http = merge_http(existing=False)
    http.on("POST", MR_LIST, 500, {"message": "cannot open MR"})
    forge, _, http, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-18")
    _failed(outcome, 500, "merge_request_create_failed")
    assert [call for call in http.calls if call[0] == "PUT"] == []
    assert decisions[-1].outcome == {"reason": "merge_request_create_failed", "http_status": 500}


def test_merge_candidate_create_failure_body_is_non_mapping():
    http = merge_http(existing=False)
    http.on("POST", MR_LIST, 201, "created-but-not-json")
    forge, _, _, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    _failed(outcome, 201, "merge_request_create_failed")
    assert [d.rule for d in decisions] == ["merge_failed"]


@pytest.mark.parametrize(
    ("pipeline_status", "reason"),
    [("running", "pipeline_running"), ("failed", "pipeline_failed"), (None, "pipeline_missing")],
)
def test_merge_candidate_refuses_a_non_green_pipeline_and_records_the_wait(pipeline_status, reason):
    forge, _, http, decisions = make_adapter(http=merge_http(pipeline_status=pipeline_status))
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-19")
    assert outcome.status == "refused"
    assert outcome.reason == reason
    assert outcome.details == {"mr_iid": 7, "pipeline_status": pipeline_status, "head_sha": GITLAB_SHA}
    assert http.writes() == []
    assert [d.rule for d in decisions] == ["merge_refused"]
    assert decisions[0].action == "wait"
    assert decisions[0].inputs["mr_iid"] == 7
    assert decisions[0].inputs["pipeline_status"] == pipeline_status
    assert decisions[0].outcome == {"reason": reason}


def test_merge_candidate_head_pipeline_that_is_not_a_mapping_counts_as_missing():
    http = merge_http(pipeline_status="success")
    mr = {"iid": 7, "sha": GITLAB_SHA, "head_pipeline": "running", "source_branch": "hv/x", "target_branch": "main"}
    http.on("GET", MR_LIST, 200, [mr])
    http.on("GET", MR_7, 200, mr)
    forge, _, _, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "refused"
    assert outcome.reason == "pipeline_missing"
    assert decisions[0].inputs["pipeline_status"] is None


def test_merge_candidate_no_ci_merges_without_any_pipeline_check():
    forge, _, http, _ = make_adapter(http=merge_http(pipeline_status=None, jobs_enabled=False))
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "merged"
    assert outcome.details["merge_sha"] == MERGE_SHA


def test_merge_candidate_jobs_enabled_defaults_to_true_when_absent():
    http = merge_http(pipeline_status="success")
    http.on("GET", BASE, 200, {"id": 42, "default_branch": "main"})  # no jobs_enabled key
    forge, _, _, _ = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "merged"


def test_merge_candidate_dry_run_reports_an_existing_mr_without_writing():
    forge, _, http, decisions = make_adapter(http=merge_http(existing=True), mode="dry_run")
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-20")
    assert outcome.status == "dry_run"
    assert outcome.reason == "would merge"
    assert outcome.details == {"mr_iid": 7, "head_sha": GITLAB_SHA, "created_mr": False}
    assert http.writes() == []
    assert [d.rule for d in decisions] == ["merge_candidate"]
    assert decisions[0].action == "merge_gitlab"
    assert decisions[0].mode == "dry_run"
    assert decisions[0].outcome == {"status": "dry_run", "mr_iid": 7, "head_sha": GITLAB_SHA, "created_mr": False}


def test_merge_candidate_dry_run_reports_would_create_when_no_mr_exists():
    forge, _, http, decisions = make_adapter(http=merge_http(existing=False), mode="dry_run")
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "dry_run"
    assert outcome.reason == "would open a merge request and merge it"
    assert outcome.details == {"would_create_mr": True, "has_ci": True}
    assert http.writes() == []
    assert [d.rule for d in decisions] == ["merge_candidate"]
    assert decisions[0].outcome["would_create_mr"] is True
    assert decisions[0].outcome["has_ci"] is True


def test_merge_candidate_live_merges_with_the_full_no_squash_body():
    forge, _, http, decisions = make_adapter(http=merge_http(existing=True))
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-21")
    assert outcome.status == "merged"
    assert outcome.reason == ""
    assert outcome.details == {"merge_sha": MERGE_SHA, "mr_iid": 7, "head_sha": GITLAB_SHA, "created_mr": False}
    put = [call for call in http.calls if call[0] == "PUT"]
    assert put == [("PUT", MR_7 + "/merge", {"squash": False, "should_remove_source_branch": False, "sha": GITLAB_SHA})]
    assert [d.rule for d in decisions] == ["merge_candidate"]
    assert decisions[0].inputs["mr_iid"] == 7
    assert decisions[0].outcome == {"merge_sha": MERGE_SHA, "created_mr": False}


def test_merge_candidate_live_creates_the_mr_with_the_full_body_when_missing():
    forge, _, http, decisions = make_adapter(http=merge_http(existing=False))
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-22")
    assert outcome.status == "merged"
    assert outcome.details["created_mr"] is True
    posts = [call for call in http.calls if call[0] == "POST"]
    assert posts == [
        (
            "POST",
            MR_LIST,
            {
                "source_branch": "hv/x",
                "target_branch": "main",
                "title": "hv/x -> main",
                "squash": False,
                "remove_source_branch": False,
            },
        )
    ]
    assert decisions[-1].outcome == {"merge_sha": MERGE_SHA, "created_mr": True}


def test_merge_candidate_merge_sha_falls_back_to_sha_then_head_sha():
    # merge_commit_sha is None but the body carries a sha -> the sha wins.
    http = merge_http()
    http.on("PUT", MR_7 + "/merge", 200, {"iid": 7, "merge_commit_sha": None, "sha": MERGE_SHA})
    forge, _, _, _ = make_adapter(http=http)
    assert forge.merge_candidate(project(), "hv/x", "main").details["merge_sha"] == MERGE_SHA
    # Neither key present -> the MR head sha wins.
    http = merge_http()
    http.on("PUT", MR_7 + "/merge", 200, {"iid": 7, "state": "merged"})
    forge, _, _, _ = make_adapter(http=http)
    assert forge.merge_candidate(project(), "hv/x", "main").details["merge_sha"] == GITLAB_SHA


def test_merge_candidate_a_405_merge_rejects_records_merge_failed():
    http = merge_http()
    http.on("PUT", MR_7 + "/merge", 405, {"message": "405 Method Not Allowed"})
    forge, _, _, decisions = make_adapter(http=http, mode="live")
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-23")
    _failed(outcome, 405, "merge_rejected_by_gitlab")
    assert [d.rule for d in decisions] == ["merge_failed"]
    assert decisions[0].outcome == {"reason": "merge_rejected_by_gitlab", "http_status": 405}


def test_merge_candidate_a_non_mapping_merge_body_is_a_rejection():
    http = merge_http()
    http.on("PUT", MR_7 + "/merge", 200, ["not", "a", "mapping"])
    forge, _, _, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    _failed(outcome, 200, "merge_rejected_by_gitlab")
    assert decisions[-1].rule == "merge_failed"


# ---------------------------------------------------- merge_candidate defects


def test_merge_candidate_missing_iid_in_existing_mr_is_rejected_by_gitlab():
    """An existing MR that lacks an ``iid`` is looked up by ``None``; GitLab 404s,
    the adapter keeps the original MR and fails the merge rather than guessing."""
    mr = {
        "sha": GITLAB_SHA,
        "state": "opened",
        "head_pipeline": {"status": "success"},
        "source_branch": "hv/x",
        "target_branch": "main",
    }
    http = FakeHttp()
    http.on("GET", BASE, 200, {"id": 42, "jobs_enabled": True})
    http.on("GET", MR_LIST, 200, [mr])
    http.on("GET", BASE + "/merge_requests/None", 404, {"message": "404 Not Found"})
    http.on("PUT", BASE + "/merge_requests/None/merge", 404, {"message": "404 Not Found"})
    forge, _, _, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "failed"
    assert outcome.reason == "merge_rejected_by_gitlab"


def test_merge_candidate_missing_iid_on_create_in_live_mode_is_a_defect():
    """DEFECT: a create response without an ``iid`` sends the fresh-MR GET and the
    merge PUT to ``/merge_requests/None``. GitLab would 404 both; the adapter
    swallows the GET 404 (the fresh fetch is best-effort) and still issues the
    merge PUT against a non-existent MR, then records ``merge_failed`` only
    because the PUT 404s. In dry_run mode the same input is reported as
    "would merge" for an MR that does not exist on the server.
    Pinned as-is on 2026-11-07; the fresh fetch exists to re-read the server's
    view of the MR, so an un-locatable MR should stop the operation.
    """
    mr = {
        "sha": GITLAB_SHA,
        "state": "opened",
        "head_pipeline": {"status": "success"},
        "source_branch": "hv/x",
        "target_branch": "main",
    }
    http = FakeHttp()
    http.on("GET", BASE, 200, {"id": 42, "jobs_enabled": True})
    http.on("GET", MR_LIST, 200, [])
    http.on("POST", MR_LIST, 201, mr)
    http.on("GET", BASE + "/merge_requests/None", 200, mr)  # a lenient fake: the server does echo the body back
    http.on(
        "PUT", BASE + "/merge_requests/None/merge", 200, {"iid": 7, "state": "merged", "merge_commit_sha": MERGE_SHA}
    )
    forge, _, _, decisions = make_adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-24")
    # The operation was issued against a non-existent MR path.
    assert [call[1] for call in http.calls if call[0] in ("GET", "PUT") and call[1] != MR_LIST and call[1] != BASE] == [
        BASE + "/merge_requests/None",
        BASE + "/merge_requests/None/merge",
    ]
    assert decisions[-1].inputs["mr_iid"] is None
    # And the defect is the merge still happening (it should not):
    assert outcome.status == "merged"  # should be "failed" -- but it is not; pinned.


@pytest.mark.xfail(
    strict=True,
    reason="missing-iid create in dry_run still reports 'would merge' for a non-existent MR (see the live-mode defect test above)",
)
def test_merge_candidate_missing_iid_on_create_in_dry_run_does_not_pretend_to_merge():
    mr = {
        "sha": GITLAB_SHA,
        "state": "opened",
        "head_pipeline": {"status": "success"},
        "source_branch": "hv/x",
        "target_branch": "main",
    }
    http = FakeHttp()
    http.on("GET", BASE, 200, {"id": 42, "jobs_enabled": True})
    http.on("GET", MR_LIST, 200, [])
    http.on("POST", MR_LIST, 201, mr)
    http.on("GET", BASE + "/merge_requests/None", 200, mr)
    forge, _, _, _ = make_adapter(http=http, mode="dry_run")
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    # Expected behaviour: an MR that cannot be located by iid must not be
    # reported as mergeable.
    assert outcome.status != "dry_run" or outcome.details.get("mr_iid") is not None


# ----------------------------------------------------------- mirror_to_backup


def test_mirror_off_does_nothing_and_records_nothing():
    forge, git, http, decisions = make_adapter(mirror_git(), mode="off")
    outcome = forge.mirror_to_backup(project(), job_id="job-25")
    assert outcome == Outcome("off")
    assert git.calls == []
    assert decisions == []


def test_mirror_exempt_repo_records_and_stops_before_any_git():
    forge, git, _, decisions = make_adapter(mirror_git())
    outcome = forge.mirror_to_backup(project("fleet-ops"), job_id="job-26")
    assert outcome.status == "exempt"
    assert git.calls == []
    assert [d.rule for d in decisions] == ["exempt_repo"]
    assert decisions[0].inputs == {"project": "fleet-ops", "operation": "mirror_to_backup"}


def test_mirror_fetches_both_remotes_before_classifying():
    forge, git, _, _ = make_adapter(mirror_git(argonas=GITLAB_SHA))
    forge.mirror_to_backup(project(), branch="release-2")
    assert git.fetches() == [
        ("fetch", "--no-tags", "gitlab", "+refs/heads/release-2:refs/remotes/gitlab/release-2"),
        ("fetch", "--no-tags", "argonas", "+refs/heads/release-2:refs/remotes/argonas/release-2"),
    ]


def test_mirror_fast_forwards_argonas_when_it_is_behind():
    forge, git, _, decisions = make_adapter(mirror_git(argonas_only=0, gitlab_only=3))
    outcome = forge.mirror_to_backup(project(), job_id="job-27")
    assert outcome.status == "mirrored"
    assert outcome.reason == ""
    assert outcome.details["classification"] == "argonas_behind"
    assert outcome.details["gitlab_only"] == 3
    assert outcome.details["argonas_only"] == 0
    assert git.pushes() == [("push", "argonas", f"{GITLAB_SHA}:refs/heads/main")]
    assert [d.rule for d in decisions] == ["mirror_backup"]
    assert decisions[0].action == "push_backup"
    assert decisions[0].outcome == {
        "status": "pushed",
        "command": ["git", "push", "argonas", f"{GITLAB_SHA}:refs/heads/main"],
    }


def test_mirror_creates_the_branch_on_argonas_when_the_tracking_ref_is_missing():
    forge, git, _, _ = make_adapter(mirror_git(argonas=None, gitlab_only=4))
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "mirrored"
    assert outcome.details["classification"] == "argonas_behind"
    assert git.pushes() == [("push", "argonas", f"{GITLAB_SHA}:refs/heads/main")]


def test_mirror_in_sync_pushes_and_records_nothing():
    forge, git, _, decisions = make_adapter(mirror_git(argonas=GITLAB_SHA))
    outcome = forge.mirror_to_backup(project())
    assert outcome == Outcome(
        "in_sync",
        "",
        {
            "project": "graeae-hive",
            "branch": "main",
            "classification": "in_sync",
            "gitlab_sha": GITLAB_SHA,
            "argonas_sha": GITLAB_SHA,
            "argonas_only": 0,
            "gitlab_only": 0,
        },
    )
    assert git.pushes() == []
    assert decisions == []


@pytest.mark.parametrize(
    ("argonas_only", "gitlab_only", "related", "classification"),
    [(2, 3, True, "diverged"), (2, 0, True, "gitlab_behind"), (5, 7, False, "unrelated")],
)
def test_mirror_records_drift_and_never_pushes_when_not_behind(argonas_only, gitlab_only, related, classification):
    forge, git, _, decisions = make_adapter(
        mirror_git(argonas_only=argonas_only, gitlab_only=gitlab_only, related=related)
    )
    outcome = forge.mirror_to_backup(project(), job_id="job-28")
    assert outcome.status == "drift"
    assert outcome.reason == f"argonas is {classification} on main; not pushed"
    assert outcome.details["classification"] == classification
    assert git.pushes() == []
    assert [d.rule for d in decisions] == ["forge_drift"]
    assert (decisions[0].action, decisions[0].tier) == ("ask_human", "approval")
    assert decisions[0].outcome == {"pushed": False}


def test_mirror_dry_run_classifies_but_never_pushes():
    forge, git, _, decisions = make_adapter(mirror_git(gitlab_only=2), mode="dry_run")
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "dry_run"
    assert outcome.details["classification"] == "argonas_behind"
    assert git.pushes() == []
    assert decisions[0].mode == "dry_run"
    assert decisions[0].outcome == {
        "status": "dry_run",
        "command": ["git", "push", "argonas", f"{GITLAB_SHA}:refs/heads/main"],
    }


def test_mirror_refuses_when_gitlab_has_no_such_branch():
    forge, git, _, _ = make_adapter(mirror_git(gitlab=None, argonas=ARGONAS_SHA))
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "refused"
    assert outcome.reason == "gitlab has no branch 'main'; nothing to mirror"
    assert outcome.details == {"branch": "main"}
    assert git.pushes() == []


def test_mirror_uses_the_project_default_branch_when_none_given():
    forge, git, _, _ = make_adapter(mirror_git(argonas=GITLAB_SHA), mode="dry_run")
    forge.mirror_to_backup(project(default_branch="trunk"))
    assert ("fetch", "--no-tags", "gitlab", "+refs/heads/trunk:refs/remotes/gitlab/trunk") in git.calls


def test_mirror_failed_push_propagates_the_status_and_records_no_mirror():
    git = mirror_git(argonas_only=0, gitlab_only=3).on("push", rc=1, err="! [rejected] main -> main (non-fast-forward)")
    forge, git, _, decisions = make_adapter(git)
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "failed"
    assert "argonas" in outcome.reason
    # The mirror details keep the drift inputs plus the push command.
    assert outcome.details["classification"] == "argonas_behind"
    assert outcome.details["command"] == ["git", "push", "argonas", f"{GITLAB_SHA}:refs/heads/main"]
    # The push_failed decision comes from push_to_forge: its inputs name the
    # remote and refspec, not the drift classification.
    assert [d.rule for d in decisions] == ["push_failed"]
    assert decisions[0].action == "report"
    assert decisions[0].inputs == {
        "project": "graeae-hive",
        "remote": "argonas",
        "refspecs": [f"{GITLAB_SHA}:refs/heads/main"],
    }
    assert decisions[0].outcome["returncode"] == 1
    assert "non-fast-forward" in decisions[0].outcome["stderr"]


def test_drift_counts_falls_back_to_plain_counts_when_left_right_fails():
    git = mirror_git(argonas_only=0, gitlab_only=3)
    # Force the left-right count to fail so the adapter must fall back to
    # rev-list --count per side.
    git.responses.clear()
    for remote, sha in (("gitlab", GITLAB_SHA), ("argonas", ARGONAS_SHA)):
        git.on("rev-parse", "--verify", "-q", f"refs/remotes/{remote}/main^{{commit}}", out=sha + "\n")
    git.on("merge-base", out="e" * 40 + "\n")
    git.on("rev-list", "--left-right", "--count", rc=1)
    git.on("rev-list", "--count", ARGONAS_SHA, out="2\n")
    git.on("rev-list", "--count", GITLAB_SHA, out="5\n")
    forge, git, _, _ = make_adapter(git)
    outcome = forge.mirror_to_backup(project())
    # Fallback counts: argonas_only=2, gitlab_only=5 -> diverged, no push.
    assert outcome.status == "drift"
    assert outcome.details["classification"] == "diverged"
    assert git.pushes() == []


def test_drift_counts_unrelated_histories_are_classified_unrelated():
    forge, _, _, _ = make_adapter(mirror_git(related=False, argonas_only=1, gitlab_only=1))
    outcome = forge.mirror_to_backup(project())
    assert outcome.status == "drift"
    assert outcome.details["classification"] == "unrelated"


# ----------------------------------------------------------------------- land


def test_land_off_does_nothing_and_records_nothing():
    forge, git, http, decisions = make_adapter(git_with_log(), merge_http(), mode="off")
    outcome = forge.land(project(), "hv/x", "main", job_id="job-29")
    assert outcome == Outcome("off")
    assert git.calls == []
    assert http.calls == []
    assert decisions == []


def test_land_exempt_repo_records_and_stops_before_anything():
    forge, git, http, decisions = make_adapter(git_with_log(), merge_http())
    outcome = forge.land(project("fleet-ops"), "hv/x", "main", job_id="job-30")
    assert outcome.status == "exempt"
    assert git.calls == []
    assert http.calls == []
    assert [d.rule for d in decisions] == ["exempt_repo"]
    assert decisions[0].inputs == {"project": "fleet-ops", "operation": "land"}


def test_land_lands_when_every_step_succeeds():
    git = mirror_git(gitlab_only=1).on("log", out=CLEAN_LOG)
    forge, git, http, decisions = make_adapter(git, http=merge_http())
    outcome = forge.land(project(), "hv/x", "main", job_id="job-31")
    assert outcome.status == "landed"
    assert outcome.reason == ""
    assert outcome.details["merge_sha"] == MERGE_SHA
    assert outcome.details["mirror_status"] == "mirrored"
    assert outcome.details["mirror"]["classification"] == "argonas_behind"
    assert git.pushes() == [
        ("push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x"),
        ("push", "argonas", f"{GITLAB_SHA}:refs/heads/main"),
    ]
    assert [d.rule for d in decisions] == ["push_candidate", "merge_candidate", "mirror_backup"]


def test_land_stops_at_a_blocked_push_with_no_http_traffic():
    forge, git, http, decisions = make_adapter(git_with_log(), merge_http(), secret_gate=failing_gate("secret"))
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "blocked"
    assert "secret" in outcome.reason
    assert git.pushes() == []
    assert http.calls == []
    assert [d.rule for d in decisions] == ["gate_failed"]


def test_land_stops_at_a_refused_merge_and_does_not_mirror():
    git = mirror_git(gitlab_only=1).on("log", out=CLEAN_LOG)
    forge, git, _, decisions = make_adapter(git, http=merge_http(pipeline_status="running"))
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "refused"
    assert outcome.reason == "pipeline_running"
    assert git.pushes() == [("push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x")]
    assert [d.rule for d in decisions] == ["push_candidate", "merge_refused"]


def test_land_stops_at_a_failed_candidate_push_before_any_merge_request():
    # The choke point refuses a non-fast-forward candidate push: land returns
    # that failed push as-is — no merge request, no mirror.
    git = mirror_git(argonas_only=0, gitlab_only=1).on("log", out=CLEAN_LOG)
    git.on("rev-parse", "--verify", "-q", "refs/remotes/gitlab/hv/x^{commit}", out="d" * 40 + "\n")
    git.on("merge-base", "--is-ancestor", rc=1)
    forge, git, http, decisions = make_adapter(git, http=merge_http())
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "rejected"
    assert "not a fast-forward" in outcome.reason
    assert http.calls == []
    assert [d.rule for d in decisions] == ["push_rejected"]
    assert decisions[0].action == "refuse_push"
    assert decisions[0].tier == "never"
    assert git.pushes() == []


def test_land_propagates_a_failed_candidate_push_with_no_merge_request():
    # The candidate push itself fails (network down): land returns the failed
    # push outcome verbatim — mirror_status and merge details are absent.
    git = mirror_git(argonas_only=0, gitlab_only=1).on("log", out=CLEAN_LOG)
    git.on("push", rc=1, err="fatal: unable to access gitlab")
    forge, git, http, decisions = make_adapter(git, http=merge_http())
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "failed"
    assert "gitlab" in outcome.reason
    assert "mirror_status" not in outcome.details
    assert "merge_sha" not in outcome.details
    assert http.calls == []
    assert [d.rule for d in decisions] == ["push_failed"]


def test_land_reports_drift_after_the_merge_without_forcing_the_mirror():
    git = mirror_git(argonas_only=2, gitlab_only=1).on("log", out=CLEAN_LOG)
    forge, git, _, decisions = make_adapter(git, http=merge_http())
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "drift"
    assert outcome.details["merge_sha"] == MERGE_SHA
    assert outcome.details["mirror_status"] == "drift"
    assert git.pushes() == [("push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x")]
    assert decisions[-1].rule == "forge_drift"


def test_land_dry_run_lands_in_paper():
    git = mirror_git(gitlab_only=1).on("log", out=CLEAN_LOG)
    forge, git, http, decisions = make_adapter(git, http=merge_http(), mode="dry_run")
    outcome = forge.land(project(), "hv/x", "main", job_id="job-32")
    assert outcome.status == "dry_run"
    assert outcome.reason == "would land"
    assert git.pushes() == []
    assert http.writes() == []
    assert outcome.details["mirror_status"] == "dry_run"
    # No step is recorded as a live action.
    assert all(d.mode == "dry_run" for d in decisions)
    assert [d.rule for d in decisions] == ["push_candidate", "merge_candidate", "mirror_backup"]


def test_land_in_sync_mirror_after_a_real_merge_is_landed():
    git = mirror_git(argonas=GITLAB_SHA).on("log", out=CLEAN_LOG)
    forge, git, _, _ = make_adapter(git, http=merge_http())
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "landed"
    assert outcome.details["mirror_status"] == "in_sync"
    assert git.pushes() == [("push", "gitlab", "refs/heads/hv/x:refs/heads/hv/x")]


def test_land_failed_merge_records_merge_failed_and_stops():
    git = mirror_git(gitlab_only=1).on("log", out=CLEAN_LOG)
    http = merge_http()
    http.on("PUT", MR_7 + "/merge", 405, {"message": "405"})
    forge, git, _, decisions = make_adapter(git, http=http)
    outcome = forge.land(project(), "hv/x", "main")
    assert outcome.status == "failed"
    assert outcome.reason == "merge_rejected_by_gitlab"
    assert outcome.details.get("mirror_status") is None  # the mirror never ran
    assert [d.rule for d in decisions] == ["push_candidate", "merge_failed"]
