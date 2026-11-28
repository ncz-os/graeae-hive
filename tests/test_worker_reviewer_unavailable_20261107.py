"""A row whose loop said `reviewer_unavailable` must say so, not "loop_unresolved".

Live 2026-11-07: six rows in the bus window carry `failure_reason:
loop_unresolved` while their loop record's `final_verdict` is
`reviewer_unavailable` — two review children and four build rows. The whole
fleet already has a better answer for that verdict: `hive/cp/class_remedy`
maps `reviewer_unavailable` to `switch_route_family` (try a different reviewer
family) and `hive/workers/doctor_remediation` classifies the same text. Parked
under the generic reason, the row tells nobody which of the two happened, and
the watch reports it as the repeating "zoder loop ended unresolved" class that
nobody can remedy.

`loop_unresolved` stays for a loop that ended without a usable verdict.
`needs-review` is still only for a DELIVERED authoring branch whose reviewer was
unavailable (the review queue takes it over), so the new reason joins
`_REVIEW_QUEUE_TAKES_OVER`; a read-only row is terminal either way.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKER_PATH = ROOT / "deploy" / "hive_worker.py"


@pytest.fixture(scope="module")
def worker():
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    originals = {n: sys.modules.get(n) for n in ("hive_budget", "provenance")}
    sys.modules["hive_budget"] = budget
    sys.modules["provenance"] = provenance
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda *a, **kw: {}
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
            module.resolve_private_clone_url = lambda *a, **kw: None
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_reviewer_unavailable", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _ready(worker, monkeypatch):
    monkeypatch.setattr(worker, "completion_ready", lambda evidence: bool(evidence.get("ready")))


def test_an_undelivered_row_names_the_reviewer_verdict(worker, monkeypatch):
    _ready(worker, monkeypatch)
    status, reason = worker.resolve_delivery_status(
        60, {"ready": False}, {}, verdict="reviewer_unavailable"
    )
    assert (status, reason) == ("failed", "reviewer_unavailable")


def test_a_loop_without_a_verdict_keeps_the_generic_reason(worker, monkeypatch):
    _ready(worker, monkeypatch)
    for verdict in ("", "request_changes", "unresolved"):
        assert worker.resolve_delivery_status(60, {"ready": False}, {}, verdict=verdict) == (
            "failed",
            "loop_unresolved",
        ), verdict


def test_a_delivered_row_still_goes_to_the_review_queue(worker, monkeypatch):
    _ready(worker, monkeypatch)
    assert worker.resolve_delivery_status(1, {"ready": True}, {}, verdict="reviewer_unavailable") == (
        "needs-review",
        "loop_unresolved_work_rescued",
    )


def test_a_readonly_row_is_failed_with_the_verdict(worker, monkeypatch):
    _ready(worker, monkeypatch)
    assert worker.resolve_delivery_status(
        60, {"ready": False}, {}, readonly=True, verdict="reviewer_unavailable"
    ) == ("failed", "reviewer_unavailable")


def test_the_review_queue_takes_over_the_named_reason(worker):
    assert "reviewer_unavailable" in worker._REVIEW_QUEUE_TAKES_OVER
    assert "loop_unresolved" in worker._REVIEW_QUEUE_TAKES_OVER


def test_the_review_queue_upgrades_a_delivered_row_with_that_reason(worker, monkeypatch):
    _ready(worker, monkeypatch)
    result = {"loop_result": {"teardown": {"final_verdict": "reviewer_unavailable"}}}
    status, _reason = worker.apply_awaiting_review(
        "failed",
        "reviewer_unavailable",
        result,
        evidence={"ready": True},
        cancelled=False,
        run_models={"author": "qwen38"},
        reviewer="muse-spark",
    )
    assert status == "needs-review", status
    assert result.get("review_state"), "the row names the reviewer it tried"


def test_empty_author_turn_is_classified_no_changes(worker):
    record = {"iterations": [{"substance": "empty", "diff_lines": 0}]}
    evidence = {"commits": [], "files_changed": [], "tracked_worktree_clean": True, "worktree_clean": True, "untracked_files": []}
    finalizer = {"status": "nothing_to_commit"}
    assert worker.author_produced_no_changes(record, evidence, finalizer)
    assert worker.resolve_delivery_status(1, evidence, {}, verdict="reviewer_unavailable", no_changes=True) == (
        "failed", "no_changes"
    )
    assert not worker.author_produced_no_changes({"iterations": [{"substance": "empty", "author_error": "429"}]}, evidence, finalizer)
    assert not worker.author_produced_no_changes(record, {**evidence, "verification_error": "git failed"}, finalizer)


def test_empty_author_with_only_untracked_files_is_not_no_changes(worker):
    record = {"iterations": [{"substance": "empty", "diff_lines": 0}]}
    evidence = {"commits": [], "files_changed": [], "tracked_worktree_clean": True,
                "worktree_clean": False, "untracked_files": ["new.txt"]}
    assert not worker.author_produced_no_changes(record, evidence, {"status": "nothing_to_commit"})
    assert not worker.author_produced_no_changes(record, {**evidence, "worktree_clean": True, "untracked_files": []},
                                                  {"status": "skipped_only"})
