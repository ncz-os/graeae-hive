"""INBOX 2026-11-11 05:35Z: calibrate ``hive.cp.review_quality`` before the
orchestrator takes it to the operator.

The first run counted 92-100% of outcomes as "overturned" -- it caught three
things that are not overturns at all:

1. fix rounds: a later review of a MOVED head (the author responded to
   something) fired the approve arm's blanket "a later row has a different
   head" check;
2. later request-changes after the head moved: a review of NEW commits is not
   a verdict on the old approve's head;
3. author-loop ``final_verdict`` values (``result.loop_result.teardown``) and
   bare ``review_evidence.verdict`` copies being read as review verdicts.

The verdict must come from ``hive.review_verdict.child_verdict``'s
``result.reviewer`` reader and nowhere else -- worker shape (``result.reviewer``
next to the shas), legacy shape (top-level ``result.verdict`` dict), the FB40
gate (an approve without a named reviewer model is not an approval). A row
whose verdict is unreadable KEEPS its record (it is the reviewer's
unstructured attempt -- the structured share's denominator) but carries
verdict "": it never settles, fixes or overturns anything. An approve is
overturned ONLY by a later STRONG request_changes of the SAME head; a moved
head says nothing about it.

Pinned here: the reader contract (worker/legacy/FB40/never-fallback), the
approve arm's same-head-only overturn, and the fix-round and author-loop
rows that must not move any outcome.
"""

from __future__ import annotations

from hive.cp import review_quality as rq

SHA = "a" * 40
SHA2 = "b" * 40


def _child(
    job_id: str,
    parent_id: str,
    model: str | None,
    verdict: str | None,
    head: str,
    *,
    at: float,
    evidence_verdict: str | None = None,
    final_verdict: str | None = None,
    reviewed_head: str | None = None,
    status: str = "done",
    project: str = "graeae-hive",
) -> dict:
    """A bus review child row: verdict at ``result.reviewer`` (worker shape)."""
    result: dict = {
        "reviewer": (
            {"model": model, "verdict": verdict, "source": "zoder_verdict"}
            if model is not None or verdict is not None
            else {"model": None, "verdict": None, "source": "launched_route"}
        ),
        "review_evidence": {
            "complete": True,
            "failed_models": 0,
            "verdict": evidence_verdict,
            "reviewers": [],
            "provenance": [],
        },
        "reviewed_head": reviewed_head,
        "head_sha": head,
        "base_sha": head,
    }
    if final_verdict is not None:
        result["loop_result"] = {"teardown": {"final_verdict": final_verdict}}
    return {
        "id": job_id,
        "kind": "review:build:zeroclaw",
        "status": status,
        "parent_job_id": parent_id,
        "claimed_model": model,
        "project": project,
        "result": result,
        "created_at": at,
        "last_update_at": at + 30,
    }


def _parent(job_id: str, *, merged: bool | None = None, at: float = 100.0) -> dict:
    row = {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": "done",
        "project": "graeae-hive",
        "result": {"files_changed": ["hive/cp/runner.py"], "head_sha": SHA},
        "created_at": at,
        "last_update_at": at + 60,
    }
    if merged is not None:
        row["base_merged_into_target"] = merged
    return row


def _records(rows) -> dict:
    return {r["job_id"]: r for r in rq.verdict_records(rows)}


# ------------------------------------------------------------- the reader


def test_a_worker_verdict_reads_result_reviewer_and_nothing_else():
    rows = [
        _parent("01p00000-parent", merged=True),
        _child("01rv0001-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=200.0),
    ]
    recs = _records(rows)
    assert recs["01rv0001-child"]["verdict"] == "approve"
    assert recs["01rv0001-child"]["head"] == SHA


def test_an_author_loop_final_verdict_is_not_a_review_verdict():
    """The 05:35Z over-count source: a launch-failed child whose only verdict
    word lives in ``loop_result.teardown.final_verdict`` keeps its record (it
    is the reviewer's unstructured attempt) but carries verdict "": it must
    never settle or overturn anything."""
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "muse-spark-1.3-contributor", "approve", SHA, at=200.0),
        _child(
            "01rv0002-child",
            "01p00000-parent",
            "muse-spark-1.3-contributor",
            None,
            SHA2,
            at=300.0,
            final_verdict="reviewer_unavailable",
        ),
    ]
    recs = _records(rows)
    assert recs["01rv0002-child"]["verdict"] == ""
    assert rq.classify_outcome(recs["01rv0001-child"], recs.values(), strong=_strong()) == "clean"


def test_review_evidence_verdict_is_not_a_verdict_when_the_reviewer_is_silent():
    rows = [
        _parent("01p00000-parent", merged=True),
        _child(
            "01rv0001-child",
            "01p00000-parent",
            "glimmer-30b",
            None,
            SHA,
            at=200.0,
            evidence_verdict="approve",
        ),
    ]
    recs = _records(rows)
    assert recs["01rv0001-child"]["verdict"] == ""


def test_an_approve_without_a_named_reviewer_model_is_not_an_approval():
    """FB40 as ``child_verdict`` reads it: a worker approve whose reviewer
    model is blank or a placeholder is unusable -- the record stays (an
    unstructured attempt) but the verdict is not "approve"."""
    rows = [
        _parent("01p00000-parent", merged=True),
        _child("01rv0001-child", "01p00000-parent", "auto", "approve", SHA, at=200.0),
    ]
    recs = _records(rows)
    assert recs["01rv0001-child"]["verdict"] == ""


def test_a_legacy_top_level_verdict_dict_still_reads():
    rows = [_parent("01p00000-parent", merged=True)]
    child = _child("01rv0001-child", "01p00000-parent", None, None, SHA, at=200.0)
    child["result"]["reviewer"] = {}
    child["result"]["verdict"] = {"verdict": "approve", "head": SHA}
    rows.append(child)
    recs = _records(rows)
    assert recs["01rv0001-child"]["verdict"] == "approve"


def test_structured_comes_from_the_reviewer_slot_not_the_evidence():
    """05:35Z (b): structured% was 0-4% for reviewers that return structured
    JSON because structured-ness was read from review_evidence. It is the
    same reader's business: a row whose verdict child_verdict can read IS a
    structured verdict; a row it cannot read never is, however complete the
    evidence claims to be."""
    rows = [
        _parent("01p00000-parent", merged=True),
        # a verdict the reader can read: the reviewer returned structured JSON
        _child("01rv0001-child", "01p00000-parent", "deepseek-direct", "approve", SHA, at=200.0),
        # no readable verdict but "complete" evidence parroting one
        _child(
            "01rv0002-child",
            "01p00000-parent",
            "glm-5.3",
            None,
            SHA,
            at=300.0,
            evidence_verdict="approve",
        ),
    ]
    recs = _records(rows)
    assert recs["01rv0001-child"]["structured"] is True
    assert recs["01rv0002-child"]["structured"] is False


def test_model_comes_from_the_reviewer_slot():
    """05:35Z (b): the reviewer's identity is ``result.reviewer.model`` (the
    slot the bus reads), not the claim's agent-side name."""
    child = _child("01rv0001-child", "01p00000-parent", "deepseek-direct", "approve", SHA, at=200.0)
    child["claimed_model"] = "claimed-name"
    recs = _records([_parent("01p00000-parent", merged=True), child])
    assert recs["01rv0001-child"]["model"] == "deepseek-direct"


# --------------------------------------------------------- the approve arm


def test_a_moved_head_fix_round_never_overturns_an_approve():
    """05:35Z over-count source 1: the old blanket "a later row has a
    different head" check. A fix round says nothing about the approve of the
    old head -- the approve stands (clean when the base merged)."""
    parent = _parent("01p00000-parent", merged=False)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "approve", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA2, at=300.0),
    ]
    recs = _records(rows)
    assert rq.classify_outcome(recs["01rv0001-child"], recs.values(), strong=_strong("glimmer")) == "unresolved"


def test_a_later_request_changes_on_a_moved_head_never_overturns_an_approve():
    """05:35Z over-count source 2: a review of NEW commits is not a verdict
    on the old approve's head."""
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "approve", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "request_changes", SHA2, at=300.0),
    ]
    recs = _records(rows)
    assert rq.classify_outcome(recs["01rv0001-child"], recs.values(), strong=_strong("glimmer")) == "clean"


def test_an_approve_still_overturns_on_a_later_strong_request_changes_of_the_same_head():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "approve", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "request_changes", SHA, at=300.0),
    ]
    recs = _records(rows)
    assert rq.classify_outcome(recs["01rv0001-child"], recs.values(), strong=_strong("glimmer")) == "overturned"


def test_a_weak_group_request_changes_of_the_same_head_does_not_overturn():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "approve", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "deepseek-direct", "request_changes", SHA, at=300.0),
    ]
    recs = _records(rows)
    assert rq.classify_outcome(recs["01rv0001-child"], recs.values(), strong=_strong("glimmer")) == "clean"


# --------------------------------------------- the request_changes arm stands


def test_request_changes_fixed_and_same_head_overturn_rules_are_unchanged():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "request_changes", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA2, at=300.0),
    ]
    recs = _records(rows)
    assert rq.classify_outcome(recs["01rv0001-child"], recs.values(), strong=_strong("glimmer")) == "fixed"

    parent2 = _parent("01p00001-parent", merged=True)
    rows2 = [
        parent2,
        _child("01rv0011-child", "01p00001-parent", "tydeus-reviewer", "request_changes", SHA, at=200.0),
        _child("01rv0012-child", "01p00001-parent", "cerberus-reviewer", "approve", SHA, at=300.0),
    ]
    recs2 = _records(rows2)
    assert rq.classify_outcome(recs2["01rv0011-child"], recs2.values(), strong=_strong("glimmer")) == "overturned"


def _strong(*groups: str) -> set[str]:
    return set(groups)
