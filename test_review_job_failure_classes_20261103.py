"""Three review-job failure classes seen live on 2026-11-03.

1. 01a1a05c (review:build:zeroclaw-*): the review approved, but the worker
   failed the job ``delivery_integrity_check_failed`` because the reviewer
   wrote its own commit subjects (``review(<branch>): ... (job <id>)``) and
   every one ran past the 120-character subject limit. The ``review(`` prefix
   was never the problem; the review brief simply never stated the rule. The
   brief now names the subject to use, and the check is unchanged.
2. 01a1a09d (review:followup:build:zeroclaw-*): the review job carried
   ``head_branch`` None because its work row was a ``followup:`` row whose
   branch lives only in ``result.remote_ref``. The worker then refused the
   review as ``review_unprovable`` and the doctor read that as overreach. The
   doctor now records the delivered branch on the review job and treats an
   unprovable review as a reviewer failure to retry (bounded backoff).
3. 01a1a037 (build:zeroclaw, qwen38): ``loop_unresolved`` with the teardown
   ``reviewer_unavailable``. The doctor already classifies and requeues it
   (bounded), but with no backoff, and once its park to needs-review was
   overtaken by a rerun the row sat ``failed`` for good (the park marker said
   "done"). A reviewer_unavailable requeue now waits a backoff, and a row whose
   failure is newer than its park marker is parked again.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

from hive import review_queue as rq  # noqa: E402
from hive.workers import loop_outcome  # noqa: E402
from hive.workers.doctor_state import DurableStateStore, MemoryBackend  # noqa: E402

ROOT = Path(__file__).resolve().parent
EVIDENCE_SUBJECT = (
    "review(hv/ty-system-20261102): verdict at claimed head 818fd107 / actual tip ed979c6 "
    "(job 01a1a05c): request-changes — review-overreach artifact recorded"
)
REVIEW_KIND = "review:build:zeroclaw-20261103"
NOW = 1793697400.0


# ── worker loader (same stubs as test_worker_review_queue_20261031) ─────────


@pytest.fixture
def worker(monkeypatch):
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
        if name == "llm_roles":
            module.is_role_id = lambda value: False
            module.family = lambda value: None
            module.backing_model = lambda value: None
        if name == "push_policy":
            module.argonas_url_for_secret = lambda *a, **kw: None
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, "hive." + name, module)
    spec = importlib.util.spec_from_file_location("review_job_classes_worker", ROOT / "deploy" / "hive_worker.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "T",
        "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "T",
        "GIT_COMMITTER_EMAIL": "t@example.invalid",
    }
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True, env=env).strip()


def _commit(repo: Path, subject: str) -> str:
    (repo / "REVIEW_VERDICT_x.json").write_text(json.dumps({"subject": subject}))
    _git(repo, "add", "REVIEW_VERDICT_x.json")
    _git(repo, "commit", "-q", "-m", subject)
    return _git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path):
    path = tmp_path / "ws"
    path.mkdir()
    _git(path, "init", "-q", "-b", "work")
    return path


def _integrity(worker, repo: Path, sha: str, kind: str = REVIEW_KIND) -> list[str]:
    return worker.delivery_integrity_errors(
        {"status": "clean"},
        {"commits": [sha], "kind": kind},
        {"commits": [sha], "workdir": str(repo)},
        None,
    )


# ── class 1: commit subject ─────────────────────────────────────────────────


def test_the_live_subject_is_refused_for_its_length_not_its_review_prefix(worker, repo):
    """Characterisation: the 01a1a05c subjects failed on length (>120)."""
    assert len(EVIDENCE_SUBJECT) > 120
    long_sha = _commit(repo, EVIDENCE_SUBJECT)
    assert any("invalid commit subject" in e for e in _integrity(worker, repo, long_sha))
    short_sha = _commit(repo, "review(hv/ty-system-20261102): verdict")
    assert _integrity(worker, repo, short_sha) == []


def test_the_subject_check_is_unchanged_for_author_jobs(worker, repo):
    sha = _commit(repo, "x" * 121)
    assert any("invalid commit subject" in e for e in _integrity(worker, repo, sha, kind="build:zeroclaw"))
    sha = _commit(repo, "build:zeroclaw: leaked kind prefix")
    assert any("invalid commit subject" in e for e in _integrity(worker, repo, sha, kind="build:zeroclaw"))


@pytest.mark.parametrize(
    "branch",
    ["hv/ty-system-20261102", None, "hv/" + "a-very-long-branch-name-" * 8],
)
def test_the_review_brief_names_a_subject_the_check_accepts(worker, repo, branch):
    job = {"id": "01a1a05c-165b-7585-bcb0-0d600ffb3c50", "kind": REVIEW_KIND, "head_branch": branch}
    subject = worker.review_commit_subject(branch)
    assert len(subject) <= worker.MAX_COMMIT_SUBJECT_CHARS
    brief = worker.job_delivery_brief(job)
    assert subject in brief
    assert str(worker.MAX_COMMIT_SUBJECT_CHARS) in brief
    sha = _commit(repo, subject)
    assert _integrity(worker, repo, sha) == []


def test_the_work_job_brief_is_unchanged(worker):
    brief = worker.job_delivery_brief({"id": "j", "kind": "build:zeroclaw", "head_branch": "hv/x"})
    assert "commit subject" not in brief.lower()


# ── class 2: the review job's author branch ─────────────────────────────────

FOLLOWUP_ROW = {
    "id": "01a19f8f-791b-70d7-8ae8-ac000c7526e8",
    "kind": "followup:build:zeroclaw",
    "status": "needs-review",
    "head_branch": None,
    "base_branch": "deploy/integrate-20261017",
    "repo": "graeae-hive",
    "project": "graeae-hive",
    "parent_job_id": None,
    "claimed_model": "qwen38",
    "result": {
        "branch": "fix/doctor-scenarios-double-count-20261102",
        "remote_ref": "refs/heads/fix/doctor-scenarios-double-count-20261102",
        "head_sha": "4428a23d3bfe57d170d2427c0889198a6531d682",
        "remote_verified": True,
        "commits": ["4428a23d3bfe57d170d2427c0889198a6531d682"],
    },
}
ROSTER = [
    {"id": "cerberus-reviewer", "model_id": "gpt-oss-20b", "family": "openai", "cost_class": "A", "concurrency": 8},
]


@pytest.fixture
def bus(monkeypatch):
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "STATE", DurableStateStore(MemoryBackend(), refresh_secs=0))
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    messages: list = []
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, body: messages.append((topic, body)))

    class Bus:
        def __init__(self):
            self.calls: list = []
            self.jobs: dict[str, dict] = {}
            self.posted = 0

        def http(self, method, path, body=None, **kwargs):
            self.calls.append((method, path, body))
            if method == "GET" and "parent_job_id=" in path:
                parent = path.split("parent_job_id=", 1)[1].split("&", 1)[0]
                return 200, {"jobs": [j for j in self.jobs.values() if j.get("parent_job_id") == parent]}
            if method == "GET" and path.startswith("/v1/jobs?status="):
                status = path.split("status=", 1)[1].split("&", 1)[0]
                return 200, {"jobs": [j for j in self.jobs.values() if j.get("status") == status]}
            if method == "GET" and path.startswith("/v1/jobs/"):
                jid = path.rsplit("/", 1)[-1]
                return (200, self.jobs[jid]) if jid in self.jobs else (404, {"detail": "not found"})
            if method == "GET" and path.startswith("/v1/agents"):
                return 200, {"agents": [{"kind": "zeroclaw", "host": "h"}]}
            if method == "POST" and path == "/v1/jobs":
                self.posted += 1
                new_id = f"review-{self.posted}"
                self.jobs[new_id] = {"id": new_id, "status": "queued", **(body or {})}
                return 201, {"id": new_id}
            return 200, {}

        def posts(self):
            return [c[2] for c in self.calls if c[:2] == ("POST", "/v1/jobs")]

        def reclassified(self):
            return [c[2] for c in self.calls if c[:2] == ("POST", "/v1/admin/jobs/reclassify")]

    fake = Bus()
    monkeypatch.setattr(doctor, "_http", fake.http)
    fake.jobs[FOLLOWUP_ROW["id"]] = json.loads(json.dumps(FOLLOWUP_ROW))
    return fake


def test_the_review_queue_submit_records_the_delivered_branch(bus):
    from hive.workers import doctor

    job = json.loads(json.dumps(FOLLOWUP_ROW))
    state = rq.make_review_state("qwen38", [], now=NOW)
    doctor._review_queue_submit(job, state, ROSTER, now=NOW)
    (spec,) = bus.posts()
    assert spec["head_branch"] == "fix/doctor-scenarios-double-count-20261102"
    assert "(see job)" not in spec["description"]
    assert "review/fix/doctor-scenarios-double-count-20261102-" in spec["description"]


def test_the_generic_review_followup_records_the_delivered_branch(bus):
    from hive.workers import doctor

    review_id, spec, _note = doctor._submit_review_followup(json.loads(json.dumps(FOLLOWUP_ROW)))
    assert review_id
    assert spec["head_branch"] == "fix/doctor-scenarios-double-count-20261102"


@pytest.mark.parametrize(
    "result",
    [
        {},
        # A read-only run reports the branch its checkout was on: the base.
        {"branch": "deploy/integrate-20261017", "remote_ref": "refs/heads/deploy/integrate-20261017"},
        {"branch": "master"},
        # Another review's verdict ref is never an author branch.
        {"remote_ref": "refs/heads/review/no-branch-01a1a09d"},
        # A delivered ref that is not a branch: a stale ``branch`` must not stand in.
        {"remote_ref": "refs/tags/v1", "branch": "hv/stale-20261101"},
    ],
)
def test_no_author_branch_is_invented(result):
    from hive.workers import doctor

    job = {**FOLLOWUP_ROW, "result": result}
    assert doctor._review_author_branch(job, result) == ""


def test_branch_is_used_when_no_remote_ref_was_recorded():
    from hive.workers import doctor

    result = {"branch": "fix/doctor-scenarios-double-count-20261102"}
    job = {**FOLLOWUP_ROW, "result": result}
    assert doctor._review_author_branch(job, result) == "fix/doctor-scenarios-double-count-20261102"


def test_a_recorded_head_branch_always_wins():
    from hive.workers import doctor

    job = {**FOLLOWUP_ROW, "head_branch": "hv/own-20261103"}
    assert doctor._review_author_branch(job, job["result"]) == "hv/own-20261103"


def test_an_unprovable_review_is_a_retryable_reviewer_failure_not_overreach():
    from hive.workers import doctor

    unprovable = (
        "review_unprovable: the author branch (none recorded) could not be resolved in the review "
        "workspace (no origin tracking ref, no explicit fetch, no recorded delivered head); whether the "
        "review changed it is not proven"
    )
    child = {
        "id": "01a1a09d-1fe1-75c3-a0ab-e39a772658e6",
        "status": "failed",
        "result": {
            "review_overreach": unprovable,
            "failure_reason": "review_unprovable",
            "failure_reasons": ["review_unprovable"],
            "error": unprovable,
            "reviewer": {"model": "cerberus-reviewer", "verdict": "approve", "source": "zoder_verdict"},
        },
    }
    outcome = doctor._review_child_outcome(child, head_sha="4428a23d3bfe57d170d2427c0889198a6531d682")
    assert outcome == {"kind": "reviewer_failure", "failure": "review_unprovable", "reviewers": []}
    # Real overreach is still refused as overreach.
    child["result"]["review_overreach"] = "review_overreach: the review job changed x.py on the author branch"
    child["result"]["failure_reason"] = "review_overreach"
    outcome = doctor._review_child_outcome(child, head_sha="4428a23d3bfe57d170d2427c0889198a6531d682")
    assert outcome["failure"] == "review_overreach"


# ── class 3: reviewer_unavailable requeue ───────────────────────────────────


def _evidence_row() -> dict:
    """The fields of live row 01a1a037 the doctor reads (from its triage evidence)."""
    return {
        "id": "01a1a037-ffc9-7297-839f-7b29eb25d633",
        "kind": "build:zeroclaw",
        "status": "failed",
        "parent_job_id": None,
        "max_retries": 2,
        "retry_count": 0,
        "eligible_kinds": ["zeroclaw"],
        "ended_at": 1793697165.7855346,
        "result": {
            "failure_reason": "loop_unresolved",
            "error": "no commits on top of base 3eb8d38ea744; exit code 20: [zoder] session cancel not confirmed",
            "loop_result": {
                "teardown": {"final_verdict": "reviewer_unavailable", "reason": "reviewer_unavailable"},
                "verdicts": ["comment", "reviewer_unavailable"],
            },
        },
    }


def test_the_live_row_classifies_as_reviewer_unavailable():
    """Characterisation, updated 2026-11-10 by 3db85f1f: the row's error says "no commits on top of base", so the
    author left nothing to review. That is EMPTY_DIFF (parked with the reason, never retried as a reviewer outage);
    classifying it reviewer_unavailable was the endless retry loop the fix closed."""
    assert loop_outcome.classify(_evidence_row(), events_fetcher=lambda _jid: None) == loop_outcome.EMPTY_DIFF


def test_a_reviewer_unavailable_requeue_waits_its_backoff():
    cls = loop_outcome.REVIEWER_UNAVAILABLE
    first = loop_outcome.requeue_backoff_sec(0)
    assert first > 0 and loop_outcome.requeue_backoff_sec(1) > first
    assert loop_outcome.decide(cls, 0, lambda: True, since_failure=first - 1) == "hold"
    assert loop_outcome.decide(cls, 0, lambda: True, since_failure=first + 1) == "requeue"
    assert loop_outcome.decide(cls, 1, lambda: True, since_failure=first + 1) == "hold"
    # Bounded: the cap still parks it, backoff or not.
    assert loop_outcome.decide(cls, loop_outcome.MAX_AUTO_REQUEUES, lambda: True, since_failure=0) == "needs_review"
    # Unknown failure time: the old behaviour.
    assert loop_outcome.decide(cls, 0, lambda: True) == "requeue"


def test_the_orphan_sweep_holds_a_fresh_reviewer_unavailable_failure(bus, monkeypatch):
    from hive.workers import doctor

    row = {**_evidence_row(), "status": "failed", "ended_at": NOW - 30}
    bus.jobs = {row["id"]: row}
    monkeypatch.setattr(doctor.time, "time", lambda: NOW)
    monkeypatch.setattr(doctor.loop_outcome, "reviewer_healthy", lambda *a, **k: True)
    monkeypatch.setattr(doctor.loop_outcome, "fetch_loop_events", lambda *a, **k: None)
    summary = doctor.sweep_orphan_failures()
    # 3db85f1f (2026-11-10): an empty delivery parks for review instead of holding for a reviewer retry
    assert summary["outcomes"] == {row["id"][:12]: "empty_diff->needs_review"}, summary
    assert not [c for c in bus.calls if c[:2] == ("POST", "/v1/admin/jobs/requeue")]


def test_a_failure_newer_than_its_park_marker_is_parked_again(bus):
    """Live 2026-11-03: parked at 08:17:39, rerun at 08:17:40, failed again at
    09:12:45 -- and then left failed, because ``loop_park:<id>`` said done."""
    from hive.workers import doctor

    row = _evidence_row()
    jid = row["id"]
    doctor.STATE.mark(f"loop_park:{jid}", ttl=doctor.LOOP_PARK_TTL_SEC, at=float(row["ended_at"]) - 3300)
    doctor._park_for_review(row, loop_outcome.REVIEWER_UNAVAILABLE)
    assert [b["job_ids"] for b in bus.reclassified()] == [[jid]]
    # The re-park refreshed the marker past this failure ...
    assert doctor.STATE.last_mark(f"loop_park:{jid}") > float(row["ended_at"])
    # ... so the same failure is parked once, not every pass.
    doctor._park_for_review(row, loop_outcome.REVIEWER_UNAVAILABLE)
    assert len(bus.reclassified()) == 1


def test_a_park_marker_newer_than_the_failure_still_suppresses(bus):
    from hive.workers import doctor

    row = _evidence_row()
    doctor.STATE.mark(f"loop_park:{row['id']}", ttl=doctor.LOOP_PARK_TTL_SEC, at=float(row["ended_at"]) + 5)
    doctor._park_for_review(row, loop_outcome.REVIEWER_UNAVAILABLE)
    assert bus.reclassified() == []
