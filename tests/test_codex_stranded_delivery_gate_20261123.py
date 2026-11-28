"""Codex delivery gate: the control plane's severity rule, push-before-strand,
'<branch>-rescued' preservation and a bus-visible stranded record (J12).

Ported from main (b04639e0c; commits a1f1a7daa5, 31ef16f96e, a85583712) onto
the worker line, where the worker is deploy/hive_worker.py at the repo root
and the inline review is hive.codex_delivery.run_structured_review.

Incident 2026-11-23: a Codex job whose inline review returned request_changes
('codex_delivery_failed') delivered NOTHING -- the gate refused the push for
ANY finding, low and info included, and the work existed only in the worker
tree (.hive-stranded marker, no alert). Three jobs lost 8-12 files each.

The gate now mirrors the control plane's BLOCKING_SEVERITIES (only high,
blocker and critical block), pushes the task branch before non-blocking work
can be stranded, preserves blocking work on '<branch>-rescued' before any
discard, and records a stranded delivery on the bus (result.stranded_delivery
+ a fleet.alert message the bus emits as an event). Protected branches stay
refused. Push and inline review are faked here; three tests exercise the real
push refspecs against a local bare remote, including the forced per-job rescue
ref. A failed, errored or empty inline review is treated as blocking (never
pushed, rescued instead), and a pushed task branch is never misrecorded as
stranded.

Line-specific adaptations (stated so no test is silently weakened):
  * main pins the worker set against hive.cp.reviewer.BLOCKING_SEVERITIES; the
    worker line has no hive/cp package, so the mirror test pins the literal
    control-plane rule and cross-checks hive.engine.verdict's normalization.
  * main pushes a request_changes verdict with ZERO findings; on this line the
    inline review stores findings as prose text, so a request_changes with NO
    structured findings cannot be severity-classified and is treated as
    blocking + rescued (fail closed), per the port task. The structured-findings
    push behaviour is unchanged.
"""

import importlib.util
import json
import os
import subprocess
import sys
import types
from pathlib import Path
from unittest import mock

import pytest

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def worker(monkeypatch):
    # Deployed sidecars absent from this checkout are stubbed for the import
    # only (same contract as test_terra_worker_delivery.py). Delivery under
    # test is the repository's own gate code in deploy/hive_worker.py.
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
            module.fleet_git_env = lambda _url, env=None: dict(env or {})
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
            module.push_refusal_reason = lambda _url: ""
            module.redact_remote_url = lambda url: url
            module.is_url_equivalent = lambda _a, _b: True
            module.ARGONAS_USER = "test"
            module.ARGONAS_HOST = "test"
            module.ARGONAS_GIT_ROOT = "/"
        monkeypatch.setitem(sys.modules, "hive." + name, module)
    spec = importlib.util.spec_from_file_location("j12_worker", Path("deploy/hive_worker.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _delivery(findings, verdict="request_changes"):
    """A sidecar delivery record: worker commit landed, inline review refused."""
    return {
        "delivered": False,
        "error": "codex delivery not approved: review request_changes",
        "failure_reason": "review_not_approved",
        "branch": "hv/task",
        "head": "a" * 40,
        "commit": {"status": "committed", "committed": True, "commit": "a" * 40},
        "review": {"status": "ok", "verdict": verdict, "findings": findings},
        "push": {"status": "push_failed", "pushed": False},
    }


@pytest.fixture
def gate_fakes(worker, monkeypatch):
    """Fake push helpers + a task branch; record every call."""
    calls = {"task": [], "rescue": []}
    monkeypatch.setattr(worker, "_on_task_branch", lambda workdir, env: (True, "hv/task"))

    def fake_task_push(workdir, branch, repo_url, env):
        calls["task"].append(branch)
        return {"status": "pushed", "pushed": True}

    def fake_rescue_push(workdir, branch, repo_url, env, job_id=""):
        calls["rescue"].append((branch, job_id))
        suffix = f"-{job_id}" if job_id else ""
        return {
            "status": "pushed",
            "pushed": True,
            "rescued_ref": f"refs/heads/{branch}-rescued{suffix}",
        }

    monkeypatch.setattr(worker, "codex_push_task_branch", fake_task_push)
    monkeypatch.setattr(worker, "codex_push_rescued_ref", fake_rescue_push)
    return calls


class TestSeverityRule:
    def test_blocking_set_is_the_control_plane_rule(self, worker):
        # The worker line has no hive/cp package (main pins against
        # hive.cp.reviewer.BLOCKING_SEVERITIES). Pin the literal control-plane
        # rule here so the worker gate cannot drift from it, and cross-check
        # the verdict normalization against hive.engine.verdict._word.
        from hive.engine import verdict

        assert worker.CODEX_BLOCKING_SEVERITIES == frozenset({"high", "blocker", "critical"})
        assert worker.CODEX_NON_BLOCKING_SEVERITIES == frozenset({"low", "medium", "info"})
        assert "info" in worker.CODEX_NON_BLOCKING_SEVERITIES
        for word in ("approve", " request-changes ", "REQUEST_CHANGES", "Comment"):
            assert worker._codex_verdict_word({"verdict": word}) == verdict._word(word)
        # Where the control plane's reviewer package is present, pin the worker
        # gate's rule directly against it so the two cannot drift.
        try:
            from hive.cp import reviewer
        except ImportError:
            reviewer = None
        if reviewer is not None:
            assert worker.CODEX_BLOCKING_SEVERITIES == reviewer.BLOCKING_SEVERITIES
            assert reviewer.NON_BLOCKING_SEVERITIES <= worker.CODEX_NON_BLOCKING_SEVERITIES

    def test_low_medium_info_never_block(self, worker):
        for severity in ("low", "medium", "info", "LOW", " Info "):
            review = {"findings": [{"severity": severity, "body": "advisory"}]}
            assert worker.codex_blocking_findings(review) == []

    def test_high_blocker_critical_and_unknown_block(self, worker):
        for severity in ("high", "blocker", "critical", "", "weird"):
            review = {"findings": [{"severity": severity}]}
            assert len(worker.codex_blocking_findings(review)) == 1

    def test_reviewer_findings_are_included(self, worker):
        review = {"findings": [{"severity": "low"}], "reviewers": [{"findings": [{"severity": "high"}]}]}
        assert [worker.codex_finding_severity(f) for f in worker.codex_blocking_findings(review)] == ["high"]

    def test_string_findings_use_the_prefix(self, worker):
        assert worker.codex_blocking_findings({"findings": ["low: nit", "info: note"]}) == []
        assert len(worker.codex_blocking_findings({"findings": ["high: real defect"]})) == 1

    def test_json_encoded_findings_text_is_decoded(self, worker):
        # The line's run_structured_review stores a structured findings list as
        # JSON text; the gate decodes it back to items so the severity rule
        # still applies.
        review = {"findings": json.dumps([{"severity": "low"}, {"severity": "high"}])}
        assert [worker.codex_finding_severity(f) for f in worker.codex_blocking_findings(review)] == ["high"]

    def test_prose_findings_text_is_not_structured(self, worker):
        # Prose findings (the line's usual shape) carry no classifiable severity.
        assert worker.codex_review_findings({"findings": "looks fine, minor nit"}) == []


class TestGate:
    def test_low_only_findings_push_the_task_branch(self, worker, gate_fakes):
        delivery = _delivery([{"severity": "low", "body": "nit"}, {"severity": "info", "body": "note"}])
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is True
        assert out["push"]["pushed"] is True
        assert out["gate"]["decision"] == "pushed_non_blocking"
        assert out["gate"]["follow_up_findings"] == 2
        assert gate_fakes["task"] == ["hv/task"]
        assert gate_fakes["rescue"] == []
        assert out["error"] == "" and out["failure_reason"] == ""

    def test_medium_only_findings_push_too(self, worker, gate_fakes):
        out = worker.apply_codex_delivery_gate("/ws", {}, "base", {}, "repo", _delivery([{"severity": "medium"}]))
        assert out["delivered"] is True
        assert gate_fakes["task"] == ["hv/task"]

    def test_request_changes_without_structured_findings_is_blocking(self, worker, gate_fakes):
        # Port task (fail closed): on this line a request_changes with NO
        # structured findings is not a fail-open -- it blocks and rescues.
        # (main pushes a zero-finding request_changes; the line's findings are
        # prose, so an unstructured refusal cannot be severity-classified.)
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", _delivery([]))
        assert out["delivered"] is False
        assert gate_fakes["task"] == []
        assert gate_fakes["rescue"] == [("hv/task", "j")]
        assert out["gate"]["decision"] == "blocking_findings"
        assert out["rescued_ref"] == "refs/heads/hv/task-rescued-j"

    def test_request_changes_with_prose_findings_is_blocking(self, worker, gate_fakes):
        # The line's inline review stores findings as prose text: a
        # request_changes carrying only prose is unstructured -> blocking.
        delivery = _delivery([])
        delivery["review"]["findings"] = "please tighten the error handling"
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []
        assert gate_fakes["rescue"] == [("hv/task", "j")]

    def test_request_changes_with_structured_low_findings_pushes(self, worker, gate_fakes):
        # Structured low-only findings still push (the severity rule holds).
        delivery = _delivery([{"severity": "low", "body": "nit"}])
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is True
        assert gate_fakes["task"] == ["hv/task"]

    def test_high_finding_keeps_branch_task_only_and_rescues(self, worker, gate_fakes):
        delivery = _delivery([{"severity": "low"}, {"severity": "high", "body": "defect"}])
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []  # the task branch is never pushed
        assert gate_fakes["rescue"] == [("hv/task", "j")]
        assert out["rescued_ref"] == "refs/heads/hv/task-rescued-j"
        assert out["gate"]["decision"] == "blocking_findings"
        assert out["gate"]["blocking"] == ["high"]

    def test_blocker_and_critical_findings_block(self, worker, gate_fakes):
        for severity in ("blocker", "critical"):
            out = worker.apply_codex_delivery_gate("/ws", {}, "base", {}, "repo", _delivery([{"severity": severity}]))
            assert out["delivered"] is False
            assert out["gate"]["decision"] == "blocking_findings"
        assert gate_fakes["task"] == []

    def test_failed_review_is_never_pushed_or_delivered(self, worker, gate_fakes):
        delivery = _delivery([{"severity": "low"}])
        delivery["review"] = {"status": "error", "error": "timeout"}
        out = worker.apply_codex_delivery_gate("/ws", {"id": "job-9"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []
        assert gate_fakes["rescue"] == [("hv/task", "job-9")]
        assert out["gate"]["decision"] == "review_failed"
        assert out["rescued_ref"] == "refs/heads/hv/task-rescued-job-9"
        # The refusal strings are kept, never cleared by a false push.
        assert out["failure_reason"] == "review_not_approved"
        assert "request_changes" in out["error"]

    def test_empty_review_is_treated_as_blocking(self, worker, gate_fakes):
        delivery = _delivery([{"severity": "low"}])
        delivery["review"] = {}
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []
        assert gate_fakes["rescue"] == [("hv/task", "j")]
        assert out["gate"]["decision"] == "review_failed"

    def test_missing_review_is_treated_as_blocking(self, worker, gate_fakes):
        delivery = _delivery([])
        delivery.pop("review", None)
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []
        assert out["gate"]["decision"] == "review_failed"

    def test_review_with_empty_findings_is_still_completed(self, worker, gate_fakes):
        # status ok + approve verdict with zero findings is a finished review:
        # it pushes like any other non-blocking delivery.
        delivery = _delivery([])
        delivery["review"] = {"status": "ok", "verdict": "approve", "findings": []}
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is True
        assert gate_fakes["task"] == ["hv/task"]
        assert gate_fakes["rescue"] == []

    def test_ok_review_without_verdict_is_not_completed(self, worker, gate_fakes):
        delivery = _delivery([{"severity": "low"}])
        delivery["review"] = {"status": "ok"}
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []
        assert out["gate"]["decision"] == "review_failed"

    def test_sentinel_verdict_with_ok_status_is_not_completed(self, worker, gate_fakes):
        # Regression (fail-open gate): status ok + a NON-completed verdict
        # (reviewer_unavailable, error, an arbitrary word) and zero findings used
        # to satisfy bool(verdict), leave blocking empty and PUSH the unreviewed
        # commit as delivered. Only approve/comment/request_changes are completed;
        # everything else fails closed (rescued, never pushed). FAILS on BASE.
        for verdict in ("reviewer_unavailable", "error", "failed", "timeout", "whatever", "APPROVE-ish"):
            delivery = _delivery([])
            delivery["review"] = {"status": "ok", "verdict": verdict, "findings": []}
            out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
            assert out["delivered"] is False, verdict
            assert gate_fakes["task"] == [], verdict
            assert out["gate"]["decision"] == "review_failed", verdict
        assert gate_fakes["rescue"]  # the unreviewed commit is rescued, not lost

    def test_completed_verdict_set_is_explicit_and_normalized(self, worker):
        expected = frozenset({"approve", "comment", "request_changes"})
        assert expected == worker.CODEX_COMPLETED_VERDICTS
        for verdict in ("approve", "comment", "request_changes", "Approve", " request-changes ", "REQUEST_CHANGES"):
            assert worker.codex_review_completed({"status": "ok", "verdict": verdict}) is True, verdict
        for verdict in ("", "reviewer_unavailable", "error", None, "approved", "ok"):
            assert worker.codex_review_completed({"status": "ok", "verdict": verdict}) is False, verdict
        assert worker.codex_review_completed({"status": "error", "verdict": "approve"}) is False
        assert worker.codex_review_completed({}) is False
        assert worker.codex_review_completed(None) is False

    def test_line_review_statuses_completed_and_not(self, worker):
        # The line's run_structured_review marks a finished review "approved"
        # or "request_changes"; every other status is not completed.
        for status in ("approved", "request_changes", "ok"):
            assert worker.codex_review_completed({"status": status, "verdict": "approve"}) is True, status
        for status in ("review_failed", "review_unverified", "review_unavailable", "nothing_to_review", "not_run", "error"):
            assert worker.codex_review_completed({"status": status, "verdict": "approve"}) is False, status

    def test_line_request_changes_with_prose_rescues_not_pushes(self, worker, gate_fakes):
        # End-to-end shape of the line's own review record: status
        # "request_changes", verdict "request_changes", prose findings.
        delivery = _delivery([])
        delivery["review"] = {
            "status": "request_changes",
            "approved": False,
            "verdict": "request_changes",
            "findings": "the commit message could be clearer",
        }
        out = worker.apply_codex_delivery_gate("/ws", {"id": "j"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []
        assert gate_fakes["rescue"] == [("hv/task", "j")]
        assert out["gate"]["decision"] == "blocking_findings"

    def test_failed_task_push_records_push_error_and_rescues(self, worker, monkeypatch):
        monkeypatch.setattr(worker, "_on_task_branch", lambda workdir, env: (True, "hv/task"))
        monkeypatch.setattr(
            worker, "codex_push_task_branch", lambda *a: {"status": "push_failed", "pushed": False, "error": "denied"}
        )
        rescue_calls = []

        def fake_rescue(workdir, branch, repo_url, env, job_id=""):
            rescue_calls.append((branch, job_id))
            return {"status": "pushed", "pushed": True, "rescued_ref": f"refs/heads/{branch}-rescued-{job_id}"}

        monkeypatch.setattr(worker, "codex_push_rescued_ref", fake_rescue)
        out = worker.apply_codex_delivery_gate("/ws", {"id": "job-42"}, "base", {}, "repo", _delivery([{"severity": "info"}]))
        assert out["delivered"] is False
        assert out["failure_reason"] == "push_failed"
        assert "denied" in out["error"]
        assert out["push"]["error"] == "denied"
        assert out["gate"]["decision"] == "push_failed"
        assert rescue_calls == [("hv/task", "job-42")]
        assert out["rescued_ref"] == "refs/heads/hv/task-rescued-job-42"

    def test_protected_branch_refusal_is_unchanged(self, worker, gate_fakes, monkeypatch):
        monkeypatch.setattr(worker, "_on_task_branch", lambda workdir, env: (False, "main"))
        out = worker.apply_codex_delivery_gate("/ws", {}, "base", {}, "repo", _delivery([{"severity": "low"}]))
        assert out["delivered"] is False
        assert out["gate"]["decision"] == "protected_branch_refused"
        assert gate_fakes["task"] == [] and gate_fakes["rescue"] == []

    def test_no_worker_commit_is_never_pushed(self, worker, gate_fakes):
        delivery = _delivery([{"severity": "low"}])
        delivery["commit"] = {"status": "nothing_to_commit"}
        out = worker.apply_codex_delivery_gate("/ws", {}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == [] and gate_fakes["rescue"] == []

    def test_already_delivered_and_read_only_records_pass_through(self, worker, gate_fakes):
        delivered = _delivery([])
        delivered["delivered"] = True
        assert worker.apply_codex_delivery_gate("/ws", {}, "b", {}, "r", delivered) is delivered
        readonly = _delivery([])
        readonly["read_only"] = True
        assert worker.apply_codex_delivery_gate("/ws", {}, "b", {}, "r", readonly) is readonly
        assert gate_fakes["task"] == [] and gate_fakes["rescue"] == []

    def test_non_dict_delivery_yields_a_dict_not_none(self, worker, gate_fakes):
        # The gate always returns a dict and must never raise: a None or other
        # non-dict delivery returns an empty dict (the caller's "no delivery"
        # value), never the input echoed back, because the caller reads
        # .get("delivered") on the result right away.
        for bad in (None, "nope", 7, ["x"]):
            out = worker.apply_codex_delivery_gate("/ws", {}, "b", {}, "r", bad)
            assert isinstance(out, dict)
            assert out == {}
        assert gate_fakes["task"] == [] and gate_fakes["rescue"] == []

    def test_review_unavailable_keeps_the_sidecar_push(self, worker, gate_fakes):
        delivery = _delivery([])
        delivery["review"] = {"status": "review_unavailable"}
        delivery["push"] = {"status": "pushed", "pushed": True}
        out = worker.apply_codex_delivery_gate("/ws", {}, "base", {}, "repo", delivery)
        assert out["delivered"] is False  # awaiting review is not approval
        assert gate_fakes["task"] == [] and gate_fakes["rescue"] == []

    def test_review_unavailable_with_failed_push_rescues_the_commit(self, worker, gate_fakes):
        # Regression (stranded local work): review_unavailable used to return
        # early WITHOUT checking push.pushed, so a sidecar push that FAILED left
        # the committed work local-only and skipped the rescue. Now the early
        # return requires pushed=True; a failed push falls through and the commit
        # is rescued to the holding ref. FAILS on BASE (rescue was skipped).
        delivery = _delivery([])
        delivery["review"] = {"status": "review_unavailable"}
        delivery["push"] = {"status": "push_failed", "pushed": False, "error": "denied"}
        out = worker.apply_codex_delivery_gate("/ws", {"id": "job-9"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["task"] == []  # never pushed to the task branch
        assert gate_fakes["rescue"] == [("hv/task", "job-9")]
        assert out["rescued_ref"] == "refs/heads/hv/task-rescued-job-9"
        assert out["gate"]["decision"] == "review_failed"

    def test_review_unavailable_without_push_record_rescues_the_commit(self, worker, gate_fakes):
        delivery = _delivery([])
        delivery["review"] = {"status": "review_unavailable"}
        delivery.pop("push", None)
        out = worker.apply_codex_delivery_gate("/ws", {"id": "job-10"}, "base", {}, "repo", delivery)
        assert out["delivered"] is False
        assert gate_fakes["rescue"] == [("hv/task", "job-10")]
        assert out["rescued_ref"] == "refs/heads/hv/task-rescued-job-10"


class TestPushHelpers:
    def test_task_push_refuses_protected_branches(self, worker):
        for branch in ("main", "master", "MAIN", "rollout/x", "deploy/x", "deployment/x", ""):
            report = worker.codex_push_task_branch("/nonexistent", branch, "repo", {})
            assert report["status"] == "push_refused"
            assert report["pushed"] is False

    def test_rescue_ref_rejects_an_invalid_branch_name(self, worker):
        report = worker.codex_push_rescued_ref("/nonexistent", "../evil", "repo", {})
        assert report["pushed"] is False
        assert "invalid branch" in report["error"]

    def test_task_push_swallows_a_subprocess_timeout(self, worker, monkeypatch):
        # Regression (never-raises contract): _job_check_output can raise
        # subprocess.TimeoutExpired, which is NOT a CalledProcessError. Catching
        # only CalledProcessError let it escape the helper. The helper must catch
        # SubprocessError and return a push_failed report. FAILS on BASE (escapes).
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)

        def boom(*a, **k):
            raise subprocess.TimeoutExpired(cmd=["git", "push"], timeout=30)

        monkeypatch.setattr(worker, "_job_check_output", boom)
        report = worker.codex_push_task_branch("/ws", "hv/task", "repo", {})
        assert report["pushed"] is False
        assert report["status"] == "push_failed"
        assert "push failed" in report["error"]

    def test_rescue_push_swallows_a_subprocess_timeout(self, worker, monkeypatch):
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)

        def boom(*a, **k):
            raise subprocess.TimeoutExpired(cmd=["git", "push"], timeout=30)

        monkeypatch.setattr(worker, "_job_check_output", boom)
        report = worker.codex_push_rescued_ref("/ws", "hv/task", "repo", {}, "job-1")
        assert report["pushed"] is False
        assert report["status"] == "push_failed"
        assert "rescue push failed" in report["error"]
        # The timeout reason itself is preserved in the error text, not lost.
        assert "timed out" in report["error"]

    def test_timeout_reason_is_kept_in_the_error_text(self, worker, monkeypatch):
        # The port task: keep the timeout reason in the error text.
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)

        def boom(*a, **k):
            raise subprocess.TimeoutExpired(cmd=["git", "push"], timeout=300)

        monkeypatch.setattr(worker, "_job_check_output", boom)
        report = worker.codex_push_task_branch("/ws", "hv/task", "repo", {})
        assert "TimeoutExpired" in report["error"]

    def test_gate_rescues_when_task_push_times_out(self, worker, monkeypatch):
        # Regression (gate integration): a TimeoutExpired escaping the task-push
        # helper used to be swallowed by the gate's `except Exception: return
        # delivery`, skipping the rescue and leaving the stale review-rejection
        # error. With the helper catching SubprocessError, the gate sees a failed
        # push and rescues the commit. FAILS on BASE (rescue skipped).
        monkeypatch.setattr(worker, "_on_task_branch", lambda workdir, env: (True, "hv/task"))
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)

        def boom(*a, **k):
            raise subprocess.TimeoutExpired(cmd=["git", "push"], timeout=30)

        monkeypatch.setattr(worker, "_job_check_output", boom)
        rescue_calls = []

        def fake_rescue(workdir, branch, repo_url, env, job_id=""):
            rescue_calls.append((branch, job_id))
            return {"status": "pushed", "pushed": True, "rescued_ref": f"refs/heads/{branch}-rescued-{job_id}"}

        monkeypatch.setattr(worker, "codex_push_rescued_ref", fake_rescue)
        out = worker.apply_codex_delivery_gate("/ws", {"id": "job-t"}, "base", {}, "repo", _delivery([{"severity": "info"}]))
        assert out["delivered"] is False
        assert out["failure_reason"] == "push_failed"
        assert rescue_calls == [("hv/task", "job-t")]
        assert out["rescued_ref"] == "refs/heads/hv/task-rescued-job-t"

    def _repo(self, tmp_path):
        repo = tmp_path / "work"
        remote = tmp_path / "remote.git"
        repo.mkdir()

        def git(*args):
            return subprocess.check_output(
                ["git", "-C", str(repo), *args], stderr=subprocess.STDOUT, text=True
            ).strip()

        subprocess.check_call(
            ["git", "init", "--bare", str(remote)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        git("init", "-b", "hv/task")
        git("config", "user.name", "Test")
        git("config", "user.email", "test@example.invalid")
        # A base (root) commit PLUS a separate work commit: the rescue-push
        # diverged-retry test resets to the root and commits again, so the retry
        # genuinely diverges from the pushed work commit.
        (repo / "base.txt").write_text("base")
        git("add", "base.txt")
        git("commit", "-m", "base")
        (repo / "tracked").write_text("work")
        git("add", "tracked")
        git("commit", "-m", "work")
        git("remote", "add", "origin", str(remote))
        return repo, remote, git

    def test_task_push_lands_with_upstream_tracking(self, worker, tmp_path, monkeypatch):
        # The ARGONAS push guard is stood down for the local bare remote (the
        # policy itself is pinned in test_hive_worker_argonas_only_push.py).
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)
        repo, remote, git = self._repo(tmp_path)
        report = worker.codex_push_task_branch(str(repo), "hv/task", str(remote), os.environ.copy())
        assert report["pushed"] is True, report
        head = git("rev-parse", "HEAD")
        advertised = subprocess.check_output(
            ["git", "ls-remote", str(remote), "refs/heads/hv/task"], text=True
        ).split()
        assert advertised[0] == head
        assert git("rev-parse", "--symbolic-full-name", "@{upstream}") == "refs/remotes/origin/hv/task"

    def test_rescue_push_lands_on_branch_rescued_ref(self, worker, tmp_path, monkeypatch):
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)
        repo, remote, git = self._repo(tmp_path)
        report = worker.codex_push_rescued_ref(str(repo), "hv/task", str(remote), os.environ.copy())
        assert report["pushed"] is True, report
        assert report["rescued_ref"] == "refs/heads/hv/task-rescued"
        head = git("rev-parse", "HEAD")
        advertised = subprocess.check_output(
            ["git", "ls-remote", str(remote), "refs/heads/hv/task-rescued"], text=True
        ).split()
        assert advertised[0] == head
        # The task branch itself was NOT pushed: the refusal stays in force.
        assert subprocess.check_output(["git", "ls-remote", str(remote), "refs/heads/hv/task"], text=True) == ""

    def test_rescue_push_with_job_id_uses_forced_per_job_ref(self, worker, tmp_path, monkeypatch):
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)
        repo, remote, git = self._repo(tmp_path)
        report = worker.codex_push_rescued_ref(
            str(repo), "hv/task", str(remote), os.environ.copy(), "job-42"
        )
        assert report["pushed"] is True, report
        assert report["rescued_ref"] == "refs/heads/hv/task-rescued-job-42"
        head = git("rev-parse", "HEAD")
        advertised = subprocess.check_output(
            ["git", "ls-remote", str(remote), "refs/heads/hv/task-rescued-job-42"], text=True
        ).split()
        assert advertised[0] == head
        # Diverge the local head and push again with the same job id: a plain
        # push would be rejected as non-fast-forward, but the forced rescue ref
        # updates to the newer commit.
        git("reset", "--hard", git("rev-list", "--max-parents=0", "HEAD"))
        (repo / "diverged").write_text("new work")
        git("add", "diverged")
        git("commit", "-m", "diverged retry")
        retry_head = git("rev-parse", "HEAD")
        assert retry_head != head
        assert (
            subprocess.run(
                ["git", "-C", str(repo), "merge-base", "--is-ancestor", head, retry_head],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ).returncode
            != 0
        )
        report2 = worker.codex_push_rescued_ref(
            str(repo), "hv/task", str(remote), os.environ.copy(), "job-42"
        )
        assert report2["pushed"] is True, report2
        advertised2 = subprocess.check_output(
            ["git", "ls-remote", str(remote), "refs/heads/hv/task-rescued-job-42"], text=True
        ).split()
        assert advertised2[0] == git("rev-parse", "HEAD")

    def test_rescue_push_invalid_job_id_falls_back_to_plain_ref(self, worker, tmp_path, monkeypatch):
        # A present-but-non-conforming job id (e.g. carrying a slash, which the
        # job-id charset rejects) must NOT be interpolated into the ref. The
        # fallback to the plain <branch>-rescued holding ref is intentional: an
        # unsafe id can never forge a nested/ambiguous ref name, and the forced
        # push still preserves the work. Pins the design choice, not a bug.
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)
        repo, remote, git = self._repo(tmp_path)
        report = worker.codex_push_rescued_ref(
            str(repo), "hv/task", str(remote), os.environ.copy(), "bad/id"
        )
        assert report["pushed"] is True, report
        assert report["rescued_ref"] == "refs/heads/hv/task-rescued"
        head = git("rev-parse", "HEAD")
        advertised = subprocess.check_output(
            ["git", "ls-remote", str(remote), "refs/heads/hv/task-rescued"], text=True
        ).split()
        assert advertised[0] == head
        # No nested ref was created from the unsafe id.
        assert (
            subprocess.check_output(
                ["git", "ls-remote", str(remote), "refs/heads/hv/task-rescued-bad/id"],
                text=True,
            )
            == ""
        )

    def test_rescue_push_non_string_job_id_is_normalized(self, worker, tmp_path, monkeypatch):
        # The id is normalized to str ONCE and that same string is both validated
        # and interpolated, so a non-string id (e.g. an int) yields exactly the
        # suffix the charset check approved -- never a mismatched ref.
        monkeypatch.setattr(worker, "guard_workspace_push", lambda *a, **k: None)
        repo, remote, git = self._repo(tmp_path)
        report = worker.codex_push_rescued_ref(
            str(repo), "hv/task", str(remote), os.environ.copy(), 42
        )
        assert report["pushed"] is True, report
        assert report["rescued_ref"] == "refs/heads/hv/task-rescued-42"
        head = git("rev-parse", "HEAD")
        advertised = subprocess.check_output(
            ["git", "ls-remote", str(remote), "refs/heads/hv/task-rescued-42"], text=True
        ).split()
        assert advertised[0] == head


class TestStrandedRecord:
    def test_stranded_delivery_is_bus_visible(self, worker, monkeypatch, tmp_path):
        posted = []
        monkeypatch.setattr(worker, "_urn", "urn:hive:worker:test")
        monkeypatch.setattr(worker, "_http", lambda method, path, body=None, timeout=15: posted.append((method, path, body)) or (200, {}))
        marked = []
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: marked.append(a))
        delivery = _delivery([{"severity": "high"}])
        delivery["rescued_ref"] = "refs/heads/hv/task-rescued"
        result = {"failure_reason": "codex_delivery_failed"}
        record = worker.record_stranded_delivery(result, {"id": "job-1"}, str(tmp_path), delivery)
        assert record is not None
        assert result["stranded_delivery"] is record
        assert record["host"] == worker.AGENT_HOST
        assert record["branch"] == "hv/task"
        assert record["workspace"] == str(tmp_path)
        assert record["rescued_ref"] == "refs/heads/hv/task-rescued"
        assert record["alert_posted"] is True
        assert result["rescued_ref"] == "refs/heads/hv/task-rescued"
        assert marked  # the local marker is kept, not replaced
        method, path, body = posted[0]
        assert (method, path) == ("POST", "/v1/messages")
        assert body["topic"] == worker.STRANDED_ALERT_TOPIC == "fleet.alert"
        assert body["from_urn"] == "urn:hive:worker:test"
        assert body["payload"]["kind"] == "stranded_delivery"
        assert body["payload"]["job_id"] == "job-1"
        assert body["payload"]["branch"] == "hv/task"
        assert body["payload"]["rescued_ref"] == "refs/heads/hv/task-rescued"

    def test_protected_refusal_with_uncommitted_work_is_recorded(self, worker, monkeypatch, tmp_path):
        monkeypatch.setattr(worker, "_urn", "")
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: None)
        delivery = {
            "delivered": False,
            "branch": "main",
            "commit": {},
            "gate": {"decision": "protected_branch_refused", "branch": "main"},
        }
        result = {"commits": [], "untracked_files": [], "tracked_worktree_clean": False}
        record = worker.record_stranded_delivery(result, {"id": "job-2"}, str(tmp_path), delivery)
        assert record is not None
        assert record["branch"] == "main"
        assert record["alert_posted"] is False  # no registered urn: record only

    def test_protected_refusal_without_work_emits_no_false_alert(self, worker, monkeypatch, tmp_path):
        posted = []
        marked = []
        monkeypatch.setattr(worker, "_urn", "urn:hive:worker:test")
        monkeypatch.setattr(worker, "_http", lambda *a, **k: posted.append(a) or (200, {}))
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: marked.append(a))
        delivery = {
            "delivered": False,
            "branch": "main",
            "commit": {},
            "gate": {"decision": "protected_branch_refused", "branch": "main"},
        }
        result = {"commits": [], "untracked_files": [], "tracked_worktree_clean": True}
        record = worker.record_stranded_delivery(result, {"id": "job-ro"}, str(tmp_path), delivery)
        assert record is None
        assert "stranded_delivery" not in result
        assert posted == []
        assert marked == []

    def test_protected_refusal_with_new_untracked_work_is_recorded(self, worker, monkeypatch, tmp_path):
        monkeypatch.setattr(worker, "_urn", "")
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: None)
        delivery = {
            "delivered": False,
            "branch": "main",
            "commit": {},
            "gate": {"decision": "protected_branch_refused", "branch": "main"},
        }
        result = {"commits": [], "untracked_files": ["new_module.py"], "tracked_worktree_clean": True}
        record = worker.record_stranded_delivery(result, {"id": "job-new"}, str(tmp_path), delivery)
        assert record is not None
        assert record["branch"] == "main"

    def test_delivered_or_empty_delivery_records_nothing(self, worker, tmp_path):
        delivered = _delivery([])
        delivered["delivered"] = True
        assert worker.record_stranded_delivery({}, {"id": "j"}, str(tmp_path), delivered) is None
        empty = _delivery([])
        empty["commit"] = {"status": "nothing_to_commit"}
        assert worker.record_stranded_delivery({}, {"id": "j"}, str(tmp_path), empty) is None
        assert worker.record_stranded_delivery({}, {"id": "j"}, str(tmp_path), None) is None

    def test_a_dead_bus_keeps_the_record(self, worker, monkeypatch, tmp_path):
        monkeypatch.setattr(worker, "_urn", "urn:hive:worker:test")

        def dead_bus(*a, **k):
            raise OSError("bus unreachable")

        monkeypatch.setattr(worker, "_http", dead_bus)
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: None)
        result = {}
        record = worker.record_stranded_delivery(result, {"id": "j"}, str(tmp_path), _delivery([{"severity": "high"}]))
        assert record["alert_posted"] is False
        assert result["stranded_delivery"]["branch"] == "hv/task"

    def test_review_unavailable_with_pushed_branch_emits_no_false_alert(self, worker, monkeypatch, tmp_path):
        posted = []
        marked = []
        monkeypatch.setattr(worker, "_urn", "urn:hive:worker:test")
        monkeypatch.setattr(worker, "_http", lambda *a, **k: posted.append(a) or (200, {}))
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: marked.append(a))
        delivery = _delivery([])
        delivery["review"] = {"status": "review_unavailable"}
        delivery["push"] = {"status": "pushed", "pushed": True}
        result = {}
        record = worker.record_stranded_delivery(result, {"id": "job-3"}, str(tmp_path), delivery)
        assert record is None
        assert "stranded_delivery" not in result
        assert posted == []
        assert marked == []

    def test_stranded_record_uses_computed_failure_reason(self, worker, monkeypatch, tmp_path):
        marked = []
        monkeypatch.setattr(worker, "_urn", "")
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: marked.append(a))
        delivery = _delivery([{"severity": "high"}])
        delivery.pop("failure_reason", None)
        result = {"failure_reason": "delivery_integrity_check_failed"}
        record = worker.record_stranded_delivery(result, {"id": "job-4"}, str(tmp_path), delivery)
        assert record["reason"] == "delivery_integrity_check_failed"
        assert marked and marked[0][2] == "delivery_integrity_check_failed"

    def test_stranded_record_prefers_result_reason_then_delivery(self, worker, monkeypatch, tmp_path):
        monkeypatch.setattr(worker, "_urn", "")
        monkeypatch.setattr(worker, "mark_stranded", lambda *a: None)
        delivery = _delivery([{"severity": "high"}])
        delivery["failure_reason"] = "review_not_approved"
        result = {"failure_reason": "attribution_check_failed"}
        record = worker.record_stranded_delivery(result, {"id": "j"}, str(tmp_path), delivery)
        assert record["reason"] == "attribution_check_failed"
        record = worker.record_stranded_delivery({}, {"id": "j"}, str(tmp_path), delivery)
        assert record["reason"] == "review_not_approved"
        delivery2 = _delivery([{"severity": "high"}])
        delivery2.pop("failure_reason", None)
        record = worker.record_stranded_delivery({}, {"id": "j"}, str(tmp_path), delivery2)
        assert record["reason"] == "codex_delivery_failed"
