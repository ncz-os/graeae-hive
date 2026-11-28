"""Triage blockers 2026-11-03: verify that can never pass, empty deliveries, stale classes.

Every case models a record shape read off the live board on 2026-11-03:

* 01a19873 (ncz-screensavers): the verifier answered "no suite known" three
  times (the repo was missing from its suite table), the doctor escalated once
  and then logged "escalated already" for 45 h; and the strong approve it then
  got (approved_mergeable at b714ad439663) was wiped 80 s later because the
  legacy adoption read the resolved block as "no block".
* 01a1a207 / 01a1a232 / 01a1a23c (followup rows, no head_branch): delivered
  nothing and sat failed as ``missing_branch``/"no provable fix".
* 01a1a219: an empty run (head == base) filed needs-review was auto-reviewed
  and recorded approved_mergeable on the base commit.
* ACHILLES: the shared zeroclaw daemon refused every session ("Session limit
  reached (code -32001)"); each job "ran" in <1 s and was misreported as
  reviewer_unavailable.
* 01a19f7b (fleet-ops followup, no head_branch): the stale-base continuation
  was named ``-r1`` and the bus refused it with 422 on every sweep.
* 01a1a12a (zeroclaw): reported "merged on ARGONAS only" for 10 commits that
  exist only on the work branch.
* a delivery squashed into its target never settled (reachability only).
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive import review_queue as rq
from hive.core import verification
from hive.workers import doctor_author_gap as ag
from hive.workers import doctor_autonomy as da
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers import hive_verifier
from hive.workers.doctor_state import DurableStateStore, MemoryBackend
from test_doctor_continuation_rounds_20261101 import (  # noqa: F401 -- table_only is an autouse fixture
    NOW,
    TIP,
    table_only,
    work_row,
)
from test_doctor_gates_provider_20261101 import Gated, strong

H = "b714ad439663bcb8852e1251363346583fba8bbb"
OLD = "4dd0ce59b987690b07fac08adc83cc3e6e8e7b1c"
BASE_SHA = "8a4e3bd4520f4fd0e3406c023fc87763a297435e"


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


# ── 1. verify for a repo with no suite ──────────────────────────────────────


def test_the_verifier_runs_the_same_suite_the_merge_pass_uses_for_ncz_screensavers():
    # fleet-ops merge-pass.toml: [repos.ncz-screensavers] kind = "pytest".
    assert hive_verifier.SUITES.get("ncz-screensavers") == "python"
    assert verification.kind_for("ncz-screensavers") == ("python", "")


def test_a_repo_with_no_verification_kind_spends_no_verify_job_and_escalates_once(state):
    row = work_row(repo="no-suite-repo", project="no-suite-repo")
    assert verification.kind_for("no-suite-repo") == ("", "")
    g = Gated(state, strong(row))
    summary = g.sweep([row])
    assert g.verifies == [], "a verify job for a repo with no suite can only answer 'no suite known'"
    assert summary.get(dr.ESCALATED) == 1, summary
    assert len(g.escalated) == 1 and "no verification kind" in g.escalated[0][1]
    for _ in range(3):
        summary = g.sweep([row])
        assert summary.get(dr.VERIFY_NO_SUITE) == 1, summary
    assert g.verifies == [] and len(g.escalated) == 1 and g.mergeable == []


def _verify_row(**result) -> dict:
    # The live 01a1a235 shape (needs-review, completion_evidence_missing).
    return {
        "id": "01a1a235-7817-7c2a-a64d-f4f6c36b4297",
        "kind": "verify:build:zeroclaw",
        "status": "needs-review",
        "repo": "ncz-screensavers",
        "head_branch": None,
        "base_branch": "hv/bh-verify-harness-20261031",
        "parent_job_id": "01a19873-2191-778d-ba50-c4bd85a009f6",
        "eligible_kinds": ["verifier"],
        "result": {
            "summary": "no suite known",
            "commits": [],
            "returncode": -1,
            "host": "hydra",
            "failure_reason": "completion_evidence_missing",
            "tip": H,
            "detail": "no suite known for repo 'ncz-screensavers'",
            "repo": "ncz-screensavers",
            "import_preflight": {"clean": False, "detail": "not run: no suite known for repo 'ncz-screensavers'"},
            "base": "release/0.8.19-20261029",
            "runner": "hive-verifier",
            "files_changed": [],
            **result,
        },
    }


def test_a_no_suite_answer_is_settled_and_asked_again_once_the_repo_has_a_suite():
    parent = {"id": "01a19873-2191-778d-ba50-c4bd85a009f6", "status": "needs-review"}
    out = ag._plan_verify(_verify_row(), {"verify_parent": parent})
    assert out["action"] == ag.SETTLE_VERIFY and out["reason"] == "verify_suite_added", out
    assert out["reset_tip"] == H and out["parent"] == parent["id"]


def test_a_no_suite_answer_for_a_repo_still_without_a_suite_is_not_reset():
    parent = {"id": "01a19873-2191-778d-ba50-c4bd85a009f6", "status": "needs-review"}
    row = _verify_row(repo="no-suite-repo")
    row["repo"] = "no-suite-repo"
    out = ag._plan_verify(row, {"verify_parent": parent})
    assert out["action"] != ag.SETTLE_VERIFY, out


# ── 1b. a resolved approval is never re-adopted ─────────────────────────────


def _approved_row() -> dict:
    """01a19873 at 16:18:30Z: approved_mergeable at the delivered head, legacy evidence older."""
    approved = {
        "reviewers": ["muse-spark-1.3-contributor"],
        "head_sha": H,
        "approved_sha": H,
        "basis": "strong_closure:exact",
        "review_job_id": "doctor-review:f7a19b1f6ba44742b6af885c4972ce3e",
        "at": NOW,
    }
    return {
        "id": "01a19873-2191-778d-ba50-c4bd85a009f6",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "ncz-screensavers",
        "head_branch": "hv/bh-verify-harness-20261031",
        "base_branch": "release/0.8.19-20261029",
        "claimed_model": "deepseek-flash",
        "result": {
            "head_sha": H,
            "commits": [OLD, H],
            "files_changed": ["scripts/bh-verify.sh"],
            "base_sha": "1fd28679c407b9bab21e128498beeb9a5a58193d",
            "reviewer": {"model": "cerberus-reviewer", "verdict": "approve", "source": "zoder_verdict"},
            "review_evidence": {
                "delivered_head": OLD,
                "reason": "approved, but the review job advanced the branch",
                "head_sha": "7a78f3640aaf" + "0" * 28,
            },
            "review_state": {
                "state": "approved_mergeable",
                "author": "deepseek-flash",
                "author_family": "deepseek",
                "attempt": 3,
                "max_attempts": 3,
                "tried": [],
                "approved": approved,
                "approved_mergeable": approved,
                "review_job_id": None,
            },
        },
    }


def test_an_approved_mergeable_row_is_not_re_adopted_for_another_review():
    row = _approved_row()
    assert rq.needs_adoption(row) == (False, "")
    assert rq.adoption_review_state(row) is None


def test_an_approval_of_an_older_head_still_lets_the_new_head_be_adopted():
    row = _approved_row()
    row["result"]["review_state"]["approved_mergeable"] = {
        **row["result"]["review_state"]["approved_mergeable"],
        "head_sha": OLD,
    }
    row["result"]["review_state"]["approved"] = row["result"]["review_state"]["approved_mergeable"]
    adopt, reason = rq.needs_adoption(row)
    assert adopt and reason, (adopt, reason)


# ── 2. empty deliveries ─────────────────────────────────────────────────────


def _empty_followup(**over) -> dict:
    """01a1a207: a followup that delivered nothing (the author never got a session)."""
    row = {
        "id": "01a1a207-89e9-749f-b40a-4760f3727da2",
        "kind": "followup:build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "head_branch": None,
        "base_branch": "deploy/hive-canonical-20261029",
        "parent_job_id": "01a1988f-4c65-720e-aa86-393f9b5a090f",
        "retry_count": 2,
        "max_retries": 2,
        "started_at": NOW - 600,
        "result": {
            "commits": [],
            "files_changed": [],
            "head_sha": "5988df8750905cb6fb27ddf4a4376e0229ca06be",
            "base_sha": "5988df8750905cb6fb27ddf4a4376e0229ca06be",
            "failure_reason": "loop_unresolved",
            "exit_code": 20,
            "attribution": {"status": "nothing_delivered"},
            "reviewer": {"model": "cerberus-reviewer", "verdict": None, "source": "launched_route"},
            "error": "no commits on top of base 5988df875090; exit code 20: review incomplete: no review chunks",
        },
    }
    row.update(over)
    return row


def test_an_empty_followup_with_no_head_branch_is_rerun_not_left_as_missing_branch():
    cause = dr.classify(_empty_followup())
    assert cause is not None and cause.name == dr.EMPTY_DELIVERY, cause


def test_an_empty_delivery_filed_needs_review_is_never_adopted_for_review():
    row = _empty_followup(
        id="01a1a219-6a8a-7882-958d-539ebe429691",
        kind="build:zeroclaw",
        status="needs-review",
        head_branch="hv/ty-schedules-20261102",
        base_branch="deploy/integrate-20261017",
    )
    row["result"].update(head_sha=BASE_SHA, base_sha=BASE_SHA)
    assert rq.is_empty_delivery(row) and dr.is_empty_delivery(row)
    assert rq.needs_adoption(row) == (False, "")


class EmptyDeliveryDispatch(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import agent_bus
        from hive.persistence.sqlite import SqliteHiveRepository

        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.tmp.name) / "review.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            await self.repo.submit_job(
                tx,
                id="empty",
                submitter_urn="urn:submitter",
                kind="build:zeroclaw",
                status="running",
                repo="graeae-hive",
                head_branch="hv/ty-schedules-20261102",
                base_branch="deploy/integrate-20261017",
                started_at=time.time(),
            )
            await tx.commit()

    async def test_the_bus_never_auto_reviews_an_empty_delivery(self):
        from unittest.mock import patch

        from hive.bus.routers import jobs
        from hive.bus.schemas import JobUpdate

        result = {"commits": [], "files_changed": [], "head_sha": BASE_SHA, "base_sha": BASE_SHA}
        with patch.object(jobs, "hive_repo", return_value=self.repo):
            await jobs.update_job("empty", JobUpdate(status="needs-review", result=result))
        async with self.repo.connection() as tx:
            _, rows = await self.repo.list_jobs(tx, limit=100)
        assert [r["id"] for r in rows] == ["empty"], "no review child for a delivery of nothing"
        assert not (rows[0]["result"] or {}).get("auto_review_job_id")


# ── 2b. the worker's engine gate ────────────────────────────────────────────

WORKER_SRC = Path(__file__).resolve().parent / "deploy" / "hive_worker.py"


@pytest.fixture
def worker(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.delenv("HIVE_WORKER_STATE_DIR", raising=False)
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    monkeypatch.setitem(sys.modules, "hive_budget", budget)
    monkeypatch.setitem(sys.modules, "provenance", provenance)
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda *a, **kw: {}
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, "hive." + name, module)
    spec = importlib.util.spec_from_file_location("engine_gate_worker", WORKER_SRC)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ACHILLES_STDERR = (
    "[loop] iter 1/1: author…\n"
    "[zoder] qwen38 failed before any output: session/new resume failed: Session limit reached (code -32001)\n"
    "[loop] iter 1: author turn did not finish: session/new resume failed: Session limit reached (code -32001)\n"
    "zoder: error: loop ended unresolved after 1 iteration(s); last recorded reason: review incomplete: "
    "no review chunks were generated\n"
)


def test_a_refused_engine_session_holds_the_whole_host_and_names_the_real_fault(worker):
    line = worker.detect_engine_unavailable(ACHILLES_STDERR)
    assert "Session limit reached" in line
    assert worker.engine_hold() == ""
    fields = worker.report_engine_unavailable("01a1a219", line, {"commits": [], "error": "no commits"})
    assert fields["failure_reason"] == "engine_unavailable"
    assert "zeroclaw daemon refused a session" in fields["error"] and "no commits" in fields["error"]
    assert "Session limit reached" in worker.engine_hold(), "every slot on the host reads the same marker"
    assert worker.engine_hold(now=time.time() + worker.ENGINE_COOLDOWN_SECS + 1) == ""


def test_a_task_that_merely_mentions_a_session_limit_does_not_hold_the_host(worker):
    assert worker.detect_engine_unavailable("task: make the Session limit reached error clearer") == ""
    assert worker.detect_engine_unavailable("") == ""


# ── 3. stale base, upstream queue, content landed under other shas ─────────


def test_a_followup_row_continues_from_the_branch_it_delivered_to(monkeypatch):
    row = {
        "id": "01a19f7b-8894-7405-916b-d288118a359c",
        "kind": "followup:build:zeroclaw",
        "head_branch": None,
        "base_branch": "main",
        "result": {
            "remote_ref": "refs/heads/fix/studio-reaper-fetch-probe-20261102",
            "branch": "fix/studio-reaper-fetch-probe-20261102",
        },
    }
    assert dr.delivered_branch(row) == "fix/studio-reaper-fetch-probe-20261102"
    # HCP-03 default: the continuation runs on the delivered branch itself.
    assert dr.continuation_branch(row, 1) == "fix/studio-reaper-fetch-probe-20261102"
    monkeypatch.setenv("HIVE_DOCTOR_SIBLING_BRANCHES", "1")  # legacy -rN naming (rollback)
    assert dr.continuation_branch(row, 1) == "fix/studio-reaper-fetch-probe-20261102-r1"


@pytest.mark.parametrize(
    "result",
    [
        {},
        {"remote_ref": "refs/heads/review/fix/x-01a1"},
        {"branch": "main"},
        {"remote_ref": "refs/tags/v1"},
    ],
)
def test_a_row_with_no_delivered_branch_gets_no_bare_round_suffix(result, state):
    row = {"id": "01a19f7b-0000-7000-8000-000000000001", "head_branch": None, "base_branch": "main", "result": result}
    assert dr.continuation_branch(row, 1) == ""
    submitted = []
    out = da._open(
        row,
        {"jobs": []},
        da.STALE_BASE,
        "merge conflict with main in a.sh",
        base="main",
        brief=lambda head: f"rebase onto {head}",
        evidence={},
        state=state,
        submit=lambda spec: submitted.append(spec) or (201, {"id": "x"}),
        budget=da.Budget(5),
        now=NOW,
        dry_run=False,
    )
    assert submitted == [], "a '-r1' head can only be refused (422) on every sweep"
    assert out["closure"] == f"no_branch_{da.STALE_BASE}"
    assert out["next"]["owner"] == dc.OWNER_OPERATOR


def test_the_upstream_queue_never_claims_work_is_merged_when_it_is_not():
    row = {
        "id": "01a1a12a-91b8-7427-bd81-8a738d98466f",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "zeroclaw",
        "head_branch": "hv/cf-zc-cancel-reply-20261031-r1",
        "base_branch": "master",
        "result": {"head_sha": "c3cdec73770988425f28c8cda86ec3245046f84e", "commits": ["c" * 40]},
    }
    nxt = dc.doctor_next_for(row, {"closure": "upstream_pr_queue"})
    assert nxt["reason"] == "upstream_pr_queue" and nxt["owner"] == dc.OWNER_ORCHESTRATOR
    assert "merged on ARGONAS" not in nxt["action"]
    assert "hv/cf-zc-cancel-reply-20261031-r1" in nxt["action"]


def _git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    return subprocess.run(["git", *args], cwd=repo, env=env, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def squashed(tmp_path):
    """main <- squash of (a, b) from work; main also moved on with an unrelated commit."""
    repo = tmp_path / "r"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    (repo / "base.txt").write_text("base\n")
    _git(repo, "add", "base.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "checkout", "-q", "-b", "hv/work")
    (repo / "a.txt").write_text("a\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-q", "-m", "a")
    (repo / "a.txt").write_text("a\nb\n")
    _git(repo, "commit", "-q", "-am", "b")
    head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "checkout", "-q", "main")
    _git(repo, "merge", "-q", "--squash", "hv/work")
    _git(repo, "commit", "-q", "-m", "squash: a + b")
    (repo / "other.txt").write_text("other\n")
    _git(repo, "add", "other.txt")
    _git(repo, "commit", "-q", "-m", "unrelated")
    return repo, head


def _landed_row(head: str, commits: list[str]) -> dict:
    return {
        "id": "01a1a1c0-0000-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/work",
        "base_branch": "main",
        "result": {"head_sha": head, "commits": commits},
    }


def test_content_squashed_into_the_target_settles_as_superseded(squashed):
    repo, head = squashed
    commits = _git(repo, "rev-list", "--reverse", f"main~2..{head}").split()
    # Reachability and patch-ids both say "not merged": the squash is one new commit.
    assert _git(repo, "cherry", "main", head).startswith("+")
    verdict = dr.classify_obsolete(str(repo), _landed_row(head, commits), "main")
    assert verdict is not None and verdict.outcome == dr.OBSOLETE_SUPERSEDED, verdict
    assert "under other shas" in verdict.reason


def test_content_the_target_lacks_still_stays(squashed):
    repo, head = squashed
    _git(repo, "checkout", "-q", "hv/work")
    (repo / "c.txt").write_text("c\n")
    _git(repo, "add", "c.txt")
    _git(repo, "commit", "-q", "-m", "c")
    tip = _git(repo, "rev-parse", "HEAD")
    verdict = dr.classify_obsolete(str(repo), _landed_row(tip, [head, tip]), "main")
    assert verdict is not None and verdict.outcome == dr.OBSOLETE_STAYS, verdict


def test_a_reverted_change_is_not_mistaken_for_landed_content(tmp_path):
    repo = tmp_path / "r"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    (repo / "f.txt").write_text("one\n")
    _git(repo, "add", "f.txt")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "checkout", "-q", "-b", "hv/work")
    (repo / "f.txt").write_text("two\n")
    _git(repo, "commit", "-q", "-am", "two")
    head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "checkout", "-q", "main")
    _git(repo, "merge", "-q", "--squash", "hv/work")
    _git(repo, "commit", "-q", "-m", "squash two")
    _git(repo, "revert", "--no-edit", "HEAD")
    verdict = dr.classify_obsolete(str(repo), _landed_row(head, [head]), "main")
    assert verdict is not None and verdict.outcome == dr.OBSOLETE_STAYS, verdict


def test_live_record_shapes_are_json_round_trippable():
    # Guard against a fixture drifting into a shape the bus could never return.
    for row in (_approved_row(), _empty_followup(), _verify_row()):
        assert json.loads(json.dumps(row)) == row
