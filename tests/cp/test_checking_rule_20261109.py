"""The checking rule (operator 2026-11-09, 00:30Z): a row whose lifecycle state
is ``checking`` gets a rule of its own, never the "no matching rule" question.

The state is derived from a live verification child (lifecycle, 2026-11-06); the
disposition engine had no branch for it, so every aged ``checking`` row
escalated as ``decision_logic:pending_too_long`` with the deterministic
"no matching rule (unknown)" text -- ten live rows after zc-doctor (which used
to settle them) was retired. The outcomes are the order's three: close with the
merged-head proof, re-verify the delivered head, or requeue a row whose delivery
is not proven; a live build is waited on inside its gate like ``review_in_flight``.
"""

from hive.cp import matrix, runner
from hive.cp.disposition import (
    Action,
    Disposition,
    Loop,
    RowFacts,
    State,
    Tier,
    Triage,
    decide,
)

BASE = dict(job_id="c1", state=State.CHECKING, triage=Triage.UNKNOWN)

#: the four keys the rule records (order 2026-11-09: decision matrix + tests).
CHECKING_KEYS = (
    "disposition:checking:wait:automatic",
    "disposition:checking:close_with_evidence:automatic",
    "disposition:checking:requeue_elsewhere:automatic",
    "disposition:checking:submit_verification:automatic",
)


def test_checking_without_a_live_child_re_verifies_the_delivered_head():
    """A stale ``checking`` listing (no open verify child) is settled by re-verify."""
    d = decide(RowFacts(**BASE, age_min=200))
    assert d.action is Action.SUBMIT_VERIFICATION
    assert d.owner is Loop.DISPOSITION and d.tier is Tier.AUTO
    assert d.reason.startswith("checking:")
    assert d.question is None


def test_checking_with_a_live_child_waits_for_the_build_inside_the_gate():
    d = decide(RowFacts(**BASE, age_min=30, verification_in_flight=True))
    assert d.action is Action.WAIT and d.owner is Loop.VERIFIER
    assert d.waiting_for == "the running build to report"
    assert d.reason.startswith("checking:")


def test_checking_with_a_proven_merged_head_closes_with_the_proof():
    d = decide(RowFacts(**BASE, age_min=300, verification_in_flight=True, head_merged_into_target=True))
    assert d.action is Action.CLOSE_WITH_EVIDENCE and d.owner is Loop.DISPOSITION
    assert d.evidence.get("head_merged_into_target") is True
    assert d.reason.startswith("checking:")


def test_checking_past_the_gate_re_verifies_a_delivered_head_and_never_re_offers_it():
    """A delivered author is never re-offered: that is the rework chain."""
    d = decide(
        RowFacts(
            **BASE,
            age_min=300,
            verification_in_flight=True,
            verification_child="01c0ffee",
            delivered_remote_verified=True,
            bus_status="needs-review",
        )
    )
    assert d.action is Action.SUBMIT_VERIFICATION
    assert d.owner is Loop.DISPOSITION


def test_checking_past_the_gate_requeues_only_an_unproven_delivery():
    d = decide(
        RowFacts(
            **BASE,
            age_min=300,
            verification_in_flight=True,
            verification_child="01c0ffee",
            verification_child_status="claimed",
            delivered_remote_verified=False,
            bus_status="claimed",
        )
    )
    assert d.action is Action.REQUEUE_ELSEWHERE and d.owner is Loop.DISPOSITION
    assert d.tier is Tier.AUTO
    assert d.evidence.get("verification_child") == "01c0ffee"


def test_checking_past_the_gate_names_the_gate_when_requeue_is_refused():
    d = decide(
        RowFacts(
            **BASE,
            age_min=300,
            verification_in_flight=True,
            verification_child="01c0ffee",
            delivered_remote_verified=False,
            bus_status="done",
        )
    )
    assert d.action is Action.WAIT and d.owner is Loop.DISPOSITION
    assert "checking: not requeued (" in d.reason


def test_checking_lane_b_is_never_acted_on():
    d = decide(RowFacts(**BASE, age_min=300, repo="riskyeats"))
    assert d.action is Action.WAIT and d.owner is Loop.DISPOSITION
    assert d.reason.startswith("lane_b_owner")


def test_facts_for_wires_the_verification_child_like_the_review_child():
    row = {
        "job_id": "c9",
        "state": "checking",
        "triage_class": "unknown",
        "entered_at": 1_000.0,
        "verification_child": "child-1",
        "verification_child_status": "running",
    }
    f = runner.facts_for(row, now=1_000.0 + 60)
    assert f.verification_in_flight is True
    assert f.verification_child == "child-1"
    assert f.verification_child_status == "running"
    settled = runner.facts_for({**row, "verification_child_status": "done"}, now=1_000.0)
    assert settled.verification_in_flight is False
    assert decide(f).action is Action.WAIT
    assert decide(settled).action is Action.SUBMIT_VERIFICATION


def test_the_matrix_names_the_checking_decisions():
    for key in CHECKING_KEYS:
        assert matrix.row_for(key) is not None, key
    d = decide(RowFacts(**BASE, age_min=300))
    assert matrix.decision_key("disposition", d.reason, d.action.value, d.tier.value) == (
        "disposition:checking:submit_verification:automatic"
    )
    assert isinstance(d, Disposition)
