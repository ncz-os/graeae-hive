"""Doctor: superseded work and worker/daemon faults (2026-11-04).

Two classes recur every few hours in production and both used to be read as
"the author failed, ask it again", which is what turned them into rework chains
(``request_changes -> r1 -> r1-r1 -> ...``):

* **SUPERSEDED_BY_MERGED** — the branch the doctor is about to rework is
  already merged into its target (its head sha is an ancestor of the lane
  target) or a newer row on the same ``head_branch`` root is terminal. The
  answer is CLOSE_WITH_EVIDENCE (automatic), never another review round.
* **WORKER_DAEMON_FAULT** — the author never ran: the result says
  ``no review chunks were generated`` with ``total_cost`` 0, or the zoder
  cancel was never acknowledged (``cancel not confirmed ... daemon did not
  acknowledge session/cancel``). The answer is REQUEUE_ELSEWHERE, and a host
  with two such faults in an hour is reported as a ``quarantine_candidate``
  (a report, never a host change).

Both rules are inert on facts the runner cannot supply: no provenance fact
and no fault signal means the engine answers exactly as it did before.
"""

from __future__ import annotations

from hive.cp.disposition import (
    Action,
    Loop,
    RowFacts,
    State,
    Tier,
    Triage,
    daemon_fault_evidence,
    decide,
)


def test_triage_vocabulary_grew_by_the_two_new_rules():
    # 30 after 2026-11-04's two; 32 after 2026-11-05's two (below).
    assert len(Triage) == 32
    assert Triage.SUPERSEDED_BY_MERGED.value == "superseded_by_merged"
    assert Triage.WORKER_DAEMON_FAULT.value == "worker_daemon_fault"
    assert Triage.DELIVERED_WITH_CLEANUP_NOISE.value == "delivered_with_cleanup_noise"
    assert Triage.ROUTE_UNPRODUCTIVE.value == "route_unproductive"


# ── SUPERSEDED_BY_MERGED ───────────────────────────────────────────────────


def _superseded(**facts):
    base = dict(job_id="s1", state=State.AWAITING_REVIEW, triage=Triage.SUPERSEDED_BY_MERGED, age_min=5)
    return decide(RowFacts(**base, **facts))


def test_head_merged_into_target_closes_with_evidence():
    d = _superseded(head_merged_into_target=True)
    assert d.action is Action.CLOSE_WITH_EVIDENCE
    assert d.tier is Tier.AUTO
    assert d.owner is Loop.DISPOSITION
    assert d.question is None
    assert d.evidence["head_merged_into_target"] is True


def test_a_newer_row_alone_never_closes_a_branch_whatever_its_state():
    """2026-11-04 soak: a closed (cancelled/failed) or merely-done newer row proves nothing about THIS row's work."""
    for state in (State.MERGED, State.DEPLOYED, State.CLOSED):
        for merged in (None, False):
            d = _superseded(newer_row_state=state, superseded_by_job="s2", head_merged_into_target=merged)
            assert d.action is not Action.CLOSE_WITH_EVIDENCE, (state, merged)


def test_a_proven_merged_head_closes_and_records_the_newer_row_as_context():
    d = _superseded(head_merged_into_target=True, newer_row_state=State.MERGED, superseded_by_job="s2")
    assert d.action is Action.CLOSE_WITH_EVIDENCE
    assert d.evidence["head_merged_into_target"] is True and d.evidence["superseded_by_job"] == "s2"


def test_newer_non_terminal_row_on_the_branch_does_not_close():
    """A newer row that is still being worked on is not evidence: keep reworking."""
    d = _superseded(newer_row_state=State.AUTHORING, superseded_by_job="s2")
    assert d.action is not Action.CLOSE_WITH_EVIDENCE
    assert d.action is Action.WAIT  # within the review timeout: unchanged


def test_unmerged_branch_is_not_closed():
    """Negative: proven NOT merged, and nothing newer terminal -> never close."""
    d = _superseded(head_merged_into_target=False)
    assert d.action is not Action.CLOSE_WITH_EVIDENCE
    assert d.action is Action.WAIT  # within the review timeout: unchanged


def test_unknown_ancestry_keeps_the_old_answer():
    """Negative: no fact (ancestor_check unset) -> the superseded triage is inert."""
    d = _superseded()
    assert d.action is Action.WAIT  # within the review timeout: unchanged
    assert d.evidence == {}


def test_superseded_rule_wins_over_the_rework_ladder():
    """The chain that recurs: a REVIEW_CHANGES row whose branch is merged closes."""
    d = decide(
        RowFacts(
            "s3",
            State.REVIEW_CHANGES,
            Triage.SUPERSEDED_BY_MERGED,
            age_min=200,
            review_rounds=1,
            head_merged_into_target=True,
        )
    )
    assert d.action is Action.CLOSE_WITH_EVIDENCE and d.tier is Tier.AUTO


def test_merged_row_is_never_closed_again():
    """A row already merged keeps its own (deploy) answer."""
    d = decide(RowFacts("m1", State.MERGED, Triage.SUPERSEDED_BY_MERGED, age_min=1, head_merged_into_target=True))
    assert d.action is Action.DEPLOY


def test_superseded_rows_are_total_too():
    """No input in the fact space reaches the "unhandled combination" question."""
    for state in State:
        for age in (1.0, 10_000.0):
            for attempts in (0, 3):
                for merged, newer in (
                    (None, None),
                    (True, None),
                    (False, None),
                    (None, State.MERGED),
                    (None, State.AUTHORING),
                ):
                    f = RowFacts(
                        "g",
                        state,
                        Triage.SUPERSEDED_BY_MERGED,
                        age_min=age,
                        attempts=attempts,
                        head_merged_into_target=merged,
                        newer_row_state=newer,
                        superseded_by_job="g2" if newer else None,
                    )
                    d = decide(f)
                    assert d.action in Action and d.tier in Tier
                    assert "unhandled combination" not in (d.question or ""), (f, d)
                    if d.action is Action.ASK_HUMAN:
                        assert d.question and d.human


# ── WORKER_DAEMON_FAULT ────────────────────────────────────────────────────

NO_CHUNKS = "loop crashed: no review chunks were generated"
CANCEL = "zoder session cancel not confirmed after 30s; daemon did not acknowledge session/cancel"


def test_no_review_chunks_with_zero_cost_is_a_daemon_fault():
    evidence = daemon_fault_evidence(NO_CHUNKS, total_cost=0)
    assert evidence is not None and evidence["kind"] == "no_review_chunks"


def test_acknowledged_cancel_is_a_daemon_fault():
    # the wedge shape AND a proven zero spend (operator 2026-11-05): zoder prints
    # this cancel line as routine cleanup, so the line alone proves nothing.
    evidence = daemon_fault_evidence(CANCEL, total_cost=0)
    assert evidence is not None and evidence["kind"] == "cancel_not_acknowledged"
    assert daemon_fault_evidence(CANCEL, total_cost=None) is None


def test_failure_with_cost_is_not_a_daemon_fault():
    """Negative: the author ran and spent money; this is the author's failure."""
    assert daemon_fault_evidence(NO_CHUNKS, total_cost=0.42) is None


def test_daemon_fault_requeues_elsewhere():
    d = decide(
        RowFacts(
            "w1",
            State.AUTHORING,
            Triage.WORKER_DAEMON_FAULT,
            age_min=5,
            bus_status="needs-review",
            claimed_host="cerberus",
            daemon_fault_evidence={"kind": "no_review_chunks", "total_cost": 0},
        )
    )
    assert d.action is Action.REQUEUE_ELSEWHERE
    assert d.tier is Tier.AUTO
    assert d.owner is Loop.WORKER
    # the placer's ``failed_hosts`` semantics: the claiming host is excluded
    assert d.evidence["failed_hosts"] == ["cerberus"]


def test_daemon_fault_does_not_spend_the_author_attempt_budget():
    """The author never ran: a daemon fault is not an author attempt."""
    for attempts in (0, 1, 3):
        d = decide(
            RowFacts(
                "w2",
                State.AUTHORING,
                Triage.WORKER_DAEMON_FAULT,
                age_min=5,
                attempts=attempts,
                bus_status="needs-review",
                claimed_host="h1",
            )
        )
        assert d.action is Action.REQUEUE_ELSEWHERE


def test_two_faults_in_an_hour_report_the_host_as_a_quarantine_candidate():
    one = decide(
        RowFacts("w3", State.AUTHORING, Triage.WORKER_DAEMON_FAULT, age_min=5, bus_status="needs-review", claimed_host="h1", host_faults_1h=1)
    )
    assert "quarantine_candidate" not in one.evidence
    two = decide(
        RowFacts("w4", State.AUTHORING, Triage.WORKER_DAEMON_FAULT, age_min=5, bus_status="needs-review", claimed_host="h1", host_faults_1h=2)
    )
    assert two.evidence["quarantine_candidate"] is True
    assert two.evidence["claimed_host"] == "h1"
    assert two.evidence["host_faults_1h"] == 2
    # decision only: the rule never changes a host
    assert two.action is Action.REQUEUE_ELSEWHERE


def test_daemon_fault_with_another_host_available_still_requeues_elsewhere():
    d = decide(
        RowFacts(
            "w5",
            State.AUTHORING,
            Triage.WORKER_DAEMON_FAULT,
            age_min=5,
            bus_status="needs-review",
            claimed_host="h1",
            other_host_available=False,
        )
    )
    assert d.action is Action.REQUEUE_ELSEWHERE


def test_daemon_fault_without_a_claiming_host_still_requeues():
    d = decide(RowFacts("w6", State.AUTHORING, Triage.WORKER_DAEMON_FAULT, age_min=5, bus_status="needs-review"))
    assert d.action is Action.REQUEUE_ELSEWHERE
    assert d.evidence["failed_hosts"] == []


def test_the_quarantine_threshold_is_configurable_and_defaults_to_two(monkeypatch):
    from hive.cp.disposition import quarantine_threshold

    monkeypatch.delenv("HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD", raising=False)
    assert quarantine_threshold() == 2
    monkeypatch.setenv("HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD", "3")
    assert quarantine_threshold() == 3
    monkeypatch.setenv("HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD", "0")
    assert quarantine_threshold() == 2  # a nonsensical window keeps the default
    monkeypatch.setenv("HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD", "two")
    assert quarantine_threshold() == 2


def test_unproven_superseded_row_keeps_its_triage_and_its_limits():
    """Inert means inert: the row's provenance is not rewritten on the way out.

    The fall-through used to reassign the triage to an "actionable" one. That
    was a no-op where it mattered (a provenance value only feeds the hard-limit
    checks, which match neither), but it read as a state change and would start
    mattering the moment a limit keyed on ACTIONABLE. For every triage, an
    unproven superseded row must answer exactly as the same row would with the
    plain triage: same action, tier, and reason.
    """
    for triage in (Triage.SUPERSEDED_BY_MERGED, Triage.STALE_BASE, Triage.PROTECTED):
        for state in (State.AWAITING_REVIEW, State.REVIEW_CHANGES, State.NEEDS_HUMAN):
            superseded = decide(
                RowFacts("j", state, triage, age_min=200, review_rounds=1, head_merged_into_target=None)
            )
            plain = decide(RowFacts("j", state, triage, age_min=200, review_rounds=1))
            assert (superseded.action, superseded.tier, superseded.reason) == (
                plain.action,
                plain.tier,
                plain.reason,
            ), (triage, state)
            assert superseded.action is not Action.CLOSE_WITH_EVIDENCE, (triage, state)


def test_unproven_superseded_row_is_answered_as_an_ordinary_row():
    """No evidence -> the row is read as actionable, not as an exotic triage.

    The superseded triage says what the doctor *looked for*; with nothing found
    the row must be answered like any other. That is load-bearing: the generic
    tail answers ACTIONABLE with "wait (then ask with evidence)", while an
    unrecognised triage would instead ask "unhandled combination". A review
    asked for the reassignment to be deleted; doing so pages an operator for
    every young superseded row in the window, so this pins the wait.
    """
    young = _superseded(head_merged_into_target=None)  # helper default: 5 min
    assert young.action is Action.WAIT and young.reason == "within timeout"
    assert young.question is None

    # past the review timeout an unproven row still asks, with the evidence
    old = decide(
        RowFacts("s12", State.AWAITING_REVIEW, Triage.SUPERSEDED_BY_MERGED, age_min=200, head_merged_into_target=None)
    )
    assert old.action is Action.ASK_HUMAN and old.question
    assert "unhandled" not in old.question, old.question


def test_unproven_superseded_row_falls_through_to_its_own_states_rule():
    """No fact -> inert: the row's *state* answers, not the provenance name.

    ``SUPERSEDED_BY_MERGED`` says why the doctor is looking at the row; with no
    evidence the rule must not rewrite the row into an actionable one and must
    not close anything. A stale_base row keeps its stale_base answer.
    """
    d = _superseded(head_merged_into_target=None, newer_row_state=None)
    assert d.action is Action.WAIT
    assert d.evidence == {} and d.question is None

    # a row the older doctor classed differently is answered by its own rule
    stale = decide(
        RowFacts(
            "s9", State.MERGE_READY, Triage.STALE_BASE, age_min=5, head_merged_into_target=None, newer_row_state=None
        )
    )
    assert stale.action is not Action.CLOSE_WITH_EVIDENCE
    assert stale.reason != d.reason

    # and a NEEDS_HUMAN row still asks rather than closes
    asked = decide(
        RowFacts(
            "s10",
            State.NEEDS_HUMAN,
            Triage.SUPERSEDED_BY_MERGED,
            age_min=5,
            head_merged_into_target=None,
            newer_row_state=None,
        )
    )
    assert asked.action is Action.ASK_HUMAN and asked.question
