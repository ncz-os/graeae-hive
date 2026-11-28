"""A ``comment`` review is read like the engine reads it, behind HIVE_CP_COMMENT_AS_APPROVE (2026-11-14).

Live 2026-11-14: of 239 done reviews by reviewers scoring >= 0.80, 87 answered ``comment``.  The control plane's
word sets (``APPROVE_WORDS`` / ``CHANGES_WORDS``) knew neither, so a ``comment`` review earned no state at all and the
row was asked again; the engine (``hive/engine/verdict.py``) already reads ``comment`` as approve unless a finding is
critical or high, and the finished child's result carries that reading as ``review_verdict``.

The rule (switch ``HIVE_CP_COMMENT_AS_APPROVE``, default off):
  1. the reviewer's word is ``comment``;
  2. the child's own engine reading ``result.review_verdict`` (approve | request_changes) wins;
  3. else the findings in ``result.review_evidence.confirm[*].findings``: any critical/high finding (or an
     ``effective_blocking`` confirmation) -> request_changes, otherwise approve;
  4. no engine reading and no findings list at all -> unresolved (stays ``comment``: no state). The findings the
     engine reads are ``review_evidence.findings`` and ``review_evidence.reviewers[].findings``, besides the
     confirmation pass's ``confirm[*].findings``; a ``confirm`` entry with no ``findings`` key proves nothing;
  5. the reviewer must be a NAMED model (no model, ``(failed)``, ``unknown`` ... resolve to nothing, as
     ``hive.engine.verdict.normalize`` refuses a model-less verdict) and the child must record no ``failure``.
Shapes below are the real ones measured on the live child results (34 comment children on the bus).
"""

from __future__ import annotations

import pytest

from hive import review_verdict
from hive.cp import runner

HEAD = "a" * 40


def _child(findings=None, *, engine=None, effective_blocking=False, head=HEAD, status="done", model="deepseek-flash"):
    result = {
        "reviewer": {"model": model, "models": [model], "verdict": "comment"},
        "verdict": None,
        "head_sha": head,
        "remote_sha": head,
        "remote_verified": True,
    }
    if engine is not None:
        result["review_verdict"] = engine
    if findings is not None:
        result["review_evidence"] = {
            "confirm": [
                {
                    "verdict": "comment",
                    "effective_blocking": effective_blocking,
                    "findings": [{"severity": s, "blocking": False} for s in findings],
                }
            ]
        }
    return {"id": "c1", "status": status, "result": result}


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    monkeypatch.delenv("HIVE_CP_COMMENT_AS_APPROVE", raising=False)


def _on(monkeypatch):
    monkeypatch.setenv("HIVE_CP_COMMENT_AS_APPROVE", "on")


PARENT = {"id": "p1", "result": {"head_sha": HEAD}}

# (findings severities, engine reading, expected resolution) -- the live shapes
LIVE_SHAPES = [
    (["low", "medium"], "approve", "approve"),
    ([], "approve", "approve"),
    (["medium"], "approve", "approve"),
    (["info", "low", "medium"], "approve", "approve"),
    (["high"], "request_changes", "request_changes"),
    (["high", "low", "medium"], "request_changes", "request_changes"),
    (["low"], "approve", "approve"),
    (["high", "low"], "request_changes", "request_changes"),
    # no engine reading: the findings decide
    (["high", "low", "medium"], None, "request_changes"),
    (["critical"], None, "request_changes"),
    (["low", "medium"], None, "approve"),
    ([], None, "approve"),
]


@pytest.mark.parametrize("findings,engine,expected", LIVE_SHAPES)
def test_live_comment_shapes_resolve_like_the_engine(findings, engine, expected):
    got = review_verdict.resolve_comment(_child(findings, engine=engine)["result"])
    assert got == expected


def test_no_engine_reading_and_no_findings_block_stays_unresolved():
    assert review_verdict.resolve_comment(_child(None)["result"]) is None


def test_an_effective_blocking_confirmation_blocks():
    assert review_verdict.resolve_comment(_child(["low"], effective_blocking=True)["result"]) == "request_changes"


def test_only_a_comment_word_is_resolved():
    result = _child(["high"], engine="approve")["result"]
    result["reviewer"]["verdict"] = "approve"
    assert review_verdict.resolve_comment(result) is None


def test_switch_defaults_off_and_reads_on_values(monkeypatch):
    assert review_verdict.comment_as_approve_enabled() is False
    for value in ("on", "1", "true", "yes"):
        monkeypatch.setenv("HIVE_CP_COMMENT_AS_APPROVE", value)
        assert review_verdict.comment_as_approve_enabled() is True
    monkeypatch.setenv("HIVE_CP_COMMENT_AS_APPROVE", "off")
    assert review_verdict.comment_as_approve_enabled() is False


def test_cp_child_verdict_is_child_verdict_while_the_switch_is_off():
    result = _child(["low"], engine="approve")["result"]
    assert review_verdict.cp_child_verdict(result)["verdict"] == "comment"


def test_cp_child_verdict_rewrites_comment_when_on(monkeypatch):
    _on(monkeypatch)
    out = review_verdict.cp_child_verdict(_child(["low"], engine="approve")["result"])
    assert out["verdict"] == "approve" and out["raw_verdict"] == "comment"
    out = review_verdict.cp_child_verdict(_child(["high"], engine="request_changes")["result"])
    assert out["verdict"] == "request_changes"


def test_marker_off_a_comment_earns_nothing():
    assert runner.child_review_marker(PARENT, _child(["low"], engine="approve"), delivered=HEAD) is None


def test_marker_on_a_comment_at_the_head_is_approved_mergeable(monkeypatch):
    _on(monkeypatch)
    assert runner.child_review_marker(PARENT, _child(["low"], engine="approve"), delivered=HEAD) == "approved_mergeable"


def test_marker_on_a_blocking_comment_asks_for_changes(monkeypatch):
    _on(monkeypatch)
    assert (
        runner.child_review_marker(PARENT, _child(["high"], engine="request_changes"), delivered=HEAD)
        == "changes_requested"
    )


def test_marker_on_a_comment_for_an_older_head_still_earns_nothing(monkeypatch):
    _on(monkeypatch)
    assert runner.child_review_marker(PARENT, _child(["low"], engine="approve", head="b" * 40), delivered=HEAD) is None


def test_facts_and_quorum_models_follow_the_same_reading(monkeypatch):
    child = _child(["low"], engine="approve")
    assert runner.child_review_facts(PARENT, child)["review_verdict"] == "comment"
    assert runner.approve_models_at_head(PARENT, [child], head=HEAD) == []
    _on(monkeypatch)
    assert runner.child_review_facts(PARENT, child)["review_verdict"] == "approve"
    assert runner.child_review_facts(PARENT, child)["structured_approve"] is False
    assert runner.approve_models_at_head(PARENT, [child], head=HEAD) == ["deepseek-flash"]


def test_quorum_evidence_reads_a_comment_like_the_engine_when_on(monkeypatch):
    from hive.cp import reviewer

    evidence = {
        "head_sha": HEAD,
        "verdict": "comment",
        "review_verdict": "approve",
        "reviewers": [{"model": "deepseek-flash", "verdict": "comment"}],
        "confirm": [{"effective_blocking": False, "findings": [{"severity": "low"}]}],
    }
    assert [v.verdict for v in reviewer.verdicts_from_evidence(evidence)] == ["comment"]
    _on(monkeypatch)
    assert [v.verdict for v in reviewer.verdicts_from_evidence(evidence)] == ["approve"]
    evidence["review_verdict"] = None
    evidence["confirm"][0]["findings"] = [{"severity": "high"}]
    assert [v.verdict for v in reviewer.verdicts_from_evidence(evidence)] == ["request_changes"]


# ── review 2026-11-14 (Opus REVISE) ───────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("model", ["", None, "(failed)", "unknown", "none", "auto", "null", "   "])
def test_a_comment_from_no_named_model_resolves_to_nothing(monkeypatch, model):
    _on(monkeypatch)
    child = _child(["low"], engine="approve")
    child["result"]["reviewer"]["model"] = model
    assert review_verdict.resolve_comment(child["result"]) is None
    assert review_verdict.cp_child_verdict(child["result"])["verdict"] == "comment"
    assert runner.child_review_marker(PARENT, child, delivered=HEAD) is None
    assert runner.approve_models_at_head(PARENT, [child], head=HEAD) == []


def test_a_modelless_comment_never_reaches_the_lifecycle_state(monkeypatch):
    """A model-less comment must not become merge_ready (``_merge_approvals_meet`` accepts an approve no model named)."""
    _on(monkeypatch)
    child = _child([], engine="approve")
    del child["result"]["reviewer"]["model"]
    assert runner.child_review_marker(PARENT, child, delivered=HEAD) is None


def _evidence_child(evidence):
    child = _child(None)
    child["result"]["review_evidence"] = evidence
    return child["result"]


def test_a_critical_finding_in_a_reviewers_findings_blocks_next_to_an_empty_confirm():
    result = _evidence_child(
        {"reviewers": [{"model": "deepseek-flash", "findings": [{"severity": "critical"}]}], "confirm": [{}]}
    )
    assert review_verdict.resolve_comment(result) == "request_changes"


def test_a_high_finding_in_the_top_level_findings_blocks_next_to_an_empty_confirm():
    result = _evidence_child({"findings": [{"severity": "high"}], "confirm": [{}]})
    assert review_verdict.resolve_comment(result) == "request_changes"


def test_a_confirm_entry_with_no_findings_key_is_no_proof_of_approval():
    assert review_verdict.resolve_comment(_evidence_child({"confirm": [{}]})) is None
    assert (
        review_verdict.resolve_comment(_evidence_child({"confirm": [{"verdict": "comment"}], "reviewers": [{}]}))
        is None
    )


def test_a_findings_list_anywhere_the_engine_reads_proves_the_review_looked():
    low = [{"severity": "low"}]
    assert review_verdict.resolve_comment(_evidence_child({"findings": low})) == "approve"
    assert review_verdict.resolve_comment(_evidence_child({"reviewers": [{"findings": []}]})) == "approve"
    assert review_verdict.resolve_comment(_evidence_child({"confirm": [{"findings": low}]})) == "approve"


def test_a_blocking_finding_in_any_source_wins_over_a_clean_one():
    result = _evidence_child(
        {
            "findings": [{"severity": "low"}],
            "reviewers": [{"findings": [{"severity": "high"}]}],
            "confirm": [{"findings": []}],
        }
    )
    assert review_verdict.resolve_comment(result) == "request_changes"


@pytest.mark.parametrize("key", ["failure", "failure_reason"])
def test_a_comment_child_that_records_a_failure_resolves_to_nothing(monkeypatch, key):
    _on(monkeypatch)
    child = _child(["low"], engine="approve")
    child["result"][key] = "reviewer_unavailable"
    assert review_verdict.resolve_comment(child["result"]) is None
    assert runner.child_review_marker(PARENT, child, delivered=HEAD) is None
    assert runner.approve_models_at_head(PARENT, [child], head=HEAD) == []


def test_a_failure_in_the_evidence_block_resolves_to_nothing():
    result = _evidence_child({"failure": "reviewer_unavailable", "findings": []})
    assert review_verdict.resolve_comment(result) is None


def test_the_approve_list_ignores_a_comment_read_as_approve_from_an_unfinished_child(monkeypatch):
    _on(monkeypatch)
    for status in ("cancelled", "failed", "claimed", "queued"):
        child = _child(["low"], engine="approve", status=status)
        assert runner.approve_models_at_head(PARENT, [child], head=HEAD) == [], status
    assert runner.approve_models_at_head(PARENT, [_child(["low"], engine="approve")], head=HEAD) == ["deepseek-flash"]


def test_a_real_approve_from_a_cancelled_report_consumed_child_still_counts(monkeypatch):
    _on(monkeypatch)
    child = _child(["low"], engine="approve", status="cancelled")
    child["result"]["reviewer"]["verdict"] = "approve"
    assert runner.approve_models_at_head(PARENT, [child], head=HEAD) == ["deepseek-flash"]


def test_quorum_evidence_does_not_resolve_a_modelless_or_blocked_comment(monkeypatch):
    from hive.cp import reviewer

    _on(monkeypatch)
    base = {
        "head_sha": HEAD,
        "verdict": "comment",
        "review_verdict": "approve",
        "confirm": [{"effective_blocking": False, "findings": [{"severity": "low"}]}],
    }
    for model in ("", "(failed)"):
        evidence = {**base, "reviewers": [{"model": model, "verdict": "comment"}]}
        assert [v.verdict for v in reviewer.verdicts_from_evidence(evidence)] != ["approve"]
    evidence = {
        **base,
        "reviewers": [{"model": "deepseek-flash", "verdict": "comment"}],
        "failure": "reviewer_unavailable",
    }
    assert [v.verdict for v in reviewer.verdicts_from_evidence(evidence)] == ["comment"]
