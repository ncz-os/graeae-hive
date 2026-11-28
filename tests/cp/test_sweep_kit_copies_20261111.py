"""22:26Z item (5): the per-sweep entry copies are gone -- one schema.

``hive/cp/sweep_kit.py`` is the only place a decision entry's shape is
constructed (``Decision.as_entry``). The dead-letter / protection twins in
``hive/cp/disposition.py`` answer kit ``Decision``s now (the runner's
hand-rolled entry dicts deleted); the explained entries ``author_gap`` and
``closure_sweep`` each built for themselves park through the kit, their audit
extras in ``Park.evidence``.

What is byte-stable, and why: the entries' ``inputs`` (the live handlers read
them and the recorder dedupes on them), the top-level ``evidence`` the
protection handler reads (``live_registry._protection_guard`` and
``_re_dispatch_capped``), and the per-row effects ``(job_id, rule, action)``
the decision-log replay proves. The outcome payload is the typed effect
(``outcome.effect`` names the kind) -- the same contract the dead-letter
sweep's migration landed with. An empty ``evidence`` is omitted entirely, so
the entries that carry none stay byte-identical.
"""

from __future__ import annotations

from hive.cp import author_gap, closure_sweep, disposition, sweep_kit


def _dead_row(**extra):
    row = {
        "job_id": "j1",
        "state": "closed",
        "status": "dead-letter",
        "repo": "graeae-hive",
        "max_retries": 2,
        "retry_count": 0,
        "failure_text": "connection reset by peer",
    }
    row.update(extra)
    return row


def _prot_row(**extra):
    row = {
        "job_id": "j1",
        "status": "failed",
        "repo": "graeae-hive",
        "claimed_by": "urn:agent:codex:ncz-biham-1109:sess-7",
        "error": "driver modified another session's checkout: /home/ncz/hive-workspaces/other-job",
        "has_commits": False,
    }
    row.update(extra)
    return row


def test_park_records_evidence_and_omits_it_when_empty():
    """The observation's audit extras ride the typed outcome; nothing, nothing shown."""
    assert sweep_kit.Park(action="decided", reason="r").as_outcome() == {"effect": "park", "reason": "r"}
    assert sweep_kit.Park(action="decided", reason="r", evidence={"k": "v"}).as_outcome() == {
        "effect": "park",
        "reason": "r",
        "evidence": {"k": "v"},
    }


def test_a_decisions_evidence_rides_the_entry_top_level_only_when_set():
    """Top-level ``evidence`` is the protection handler's read; entries without it gain no key."""
    row = {"job_id": "j1"}
    plain = sweep_kit.Decision(
        loop="l", rule="r", action="wait", row=row, inputs={"reason": "x"}, effect=sweep_kit.Park(action="wait", reason="x")
    )
    entry = plain.as_entry()
    assert "evidence" not in entry
    assert entry == {
        "job_id": "j1",
        "rule": "r",
        "action": "wait",
        "tier": "automatic",
        "inputs": {"reason": "x"},
        "outcome": {"effect": "park", "reason": "x"},
    }
    carrying = sweep_kit.Decision(
        loop="l",
        rule="r",
        action="wait",
        row=row,
        inputs={"reason": "x"},
        effect=sweep_kit.Park(action="wait", reason="x"),
        evidence={"h": "1"},
    )
    assert carrying.as_entry()["evidence"] == {"h": "1"}


def test_the_dead_letter_twin_answers_a_kit_decision():
    """The twin's answer IS the entry (22:26Z item 5): typed effect, stable inputs."""
    decision = disposition.dead_letter_decision(_dead_row())
    assert isinstance(decision, sweep_kit.Decision)
    entry = decision.as_entry()
    # effects byte-stable: the decision-log replay's identity for this row
    assert (entry["job_id"], entry["rule"], entry["action"]) == (
        "j1",
        disposition.RULE_DEAD_LETTER,
        disposition.ACT_RESUBMIT_DEAD_LETTER,
    )
    assert entry["tier"] == "automatic"
    # inputs byte-stable: the runner's own shape before this change
    assert entry["inputs"] == {
        "repo": "graeae-hive",
        "status": "dead-letter",
        "reason": "transient-infra-failure",
        "evidence": {
            "status": "dead-letter",
            "repo": "graeae-hive",
            "kind": None,
            "project": None,
            # byte-stable: the pre-change runner entry carried the text join's
        # separators (DLQ_TEXT_KEYS pads its empty fields); inputs are never
        # rewritten -- "byte-stable" protects the recorder's identity and the
        # handlers' reads, so the pinned value is the join's exact output.
        "text": "connection reset by peer" + " " * 7,
            "transient": "connection reset",
            "retry_budget": {"max_retries": 2, "retry_count": 0},
        },
    }
    assert entry["outcome"] == {"effect": "resubmit", "reason": "transient-infra-failure"}


def test_the_dead_letter_retag_entry_is_the_typed_write():
    decision = disposition.dead_letter_decision(_dead_row(max_retries=0))
    entry = decision.as_entry()
    assert (entry["rule"], entry["action"]) == (disposition.RULE_DEAD_LETTER, disposition.ACT_DLQ_NEEDS_REVIEW)
    assert entry["outcome"]["effect"] == "write_fields"
    assert entry["outcome"]["updates"]["status"] == "failed"
    assert entry["outcome"]["updates"]["reason"].startswith("retry-budget-exhausted")
    assert entry["outcome"]["updates"]["dead_letter_reason"] == entry["inputs"]["reason"]


def test_the_protection_twin_keeps_the_top_level_evidence_the_handler_reads():
    """``live_registry._protection_guard`` reads entry-level evidence; it must survive."""
    decision = disposition.protection_violation_decision(_prot_row())
    assert isinstance(decision, sweep_kit.Decision)
    entry = decision.as_entry()
    assert (entry["job_id"], entry["rule"], entry["action"]) == (
        "j1",
        disposition.RULE_PROTECTION_VIOLATION,
        disposition.ACT_REMEDIATE_PROTECTION,
    )
    assert entry["evidence"]["original_job_id"] == "j1"
    assert entry["evidence"]["offending_host"] == "ncz-biham-1109"
    assert entry["inputs"]["evidence"] == entry["evidence"]
    assert entry["inputs"]["status"] == "failed"
    assert entry["outcome"] == {"effect": "requeue", "reason": entry["inputs"]["reason"]}


def test_an_explained_author_gap_entry_parks_with_its_audit_extras():
    entry = author_gap._explained_entry("j1", author_gap.RULE_WAIT, "no author-gap action: x", owner="operator")
    assert (entry["job_id"], entry["rule"], entry["action"], entry["tier"]) == (
        "j1",
        author_gap.RULE_WAIT,
        author_gap.ACTION_EXPLAINED,
        "automatic",
    )
    assert entry["inputs"] == {"reason": "no author-gap action: x"}
    assert entry["outcome"] == {
        "effect": "park",
        "reason": "no author-gap action: x",
        "evidence": {"owner": "operator"},
    }


def test_an_explained_closure_entry_parks_with_its_audit_extras():
    entry = closure_sweep._explained_entry(
        "j1",
        closure_sweep.RULE_EMPTY_DIFF,
        "review child found nothing to review; not closed: git proof unavailable",
        closure="empty_diff_recorded",
        empty_diff_child="c1",
    )
    assert (entry["job_id"], entry["rule"], entry["action"]) == (
        "j1",
        closure_sweep.RULE_EMPTY_DIFF,
        closure_sweep.ACTION_EXPLAINED,
    )
    assert entry["inputs"] == {
        "reason": "review child found nothing to review; not closed: git proof unavailable"
    }
    assert entry["outcome"]["reason"] == "review child found nothing to review; not closed: git proof unavailable"
    assert entry["outcome"]["evidence"]["empty_diff_child"] == "c1"
    assert entry["outcome"]["evidence"]["closure"] == "empty_diff_recorded"
