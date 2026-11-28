"""In ledger mode the row-level retry gate must not overrule the ledger (fourth review, 2026-11-13).

``decide_verifier`` ran the row's ``retry_gate`` after ``_ledger_gate``.  The gate counts the row's OWN verify children
at this head (``verification_attempts``, cumulative, never reset for the same head) and at 3 answers
``verification_exhausted`` whatever the target.  So a head whose own row made the three target-less failures stayed
``verification_exhausted`` / ``ask_human`` after the ledger had released it, and any three children -- measured ones
included -- exhausted it once the target moved.  ``submit_verification`` already skips the gate under verify-once.

The ledger speaks for every head it knows.  A head it knows nothing about (deploy day: no children recorded yet)
keeps the row-level gate, and ``HIVE_VERIFY_ONCE=0`` (no ledger) is the old behaviour exactly.
"""

from __future__ import annotations

import hive.cp.runner  # noqa: F401 - imported first: live_verifier and runner import each other

# isort: split
from hive.cp import live_verifier, verify_ledger

NOW = 1_794_066_000.0
HEAD = "b893d75571c1" + "0" * 28
OTHER = "a" * 40
TIP = "e3c946efa0" + "1" * 30
OLD = "9b4069e5e3" + "2" * 30
HOUR = 3600.0
MAX = verify_ledger.MAX_INFRA_ATTEMPTS


class FakeBus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra"}, {"host": "cerberus"}]


def _entry(child_id, *, status="failed", target="", infra=True, reason="lost", at=NOW - 10 * HOUR, head=HEAD):
    return verify_ledger.Entry(
        child_id=child_id,
        repo="fleet-ops",
        head_sha=head,
        target_sha=target,
        policy="1",
        status=status,
        infra=infra,
        failure_reason=reason,
        host="hydra",
        submitted_at=at - 600,
        finished_at=at,
    )


def _fails(n):
    return [_entry(f"f{i}", at=NOW - 20 * HOUR + i * HOUR) for i in range(n)]


def _seen(at):
    return _entry("seen", status="measured", infra=False, reason="", target=TIP, at=at, head=OTHER)


def _measured(i, target, at):
    return _entry(f"m{i}", status="measured", infra=False, reason="", target=target, at=at)


def _row(**facts):
    """A backfilled row: its own children at this head already count 3 attempts."""
    row = {
        "job_id": "r1",
        "state": "merge_ready",
        "kind": "build:zeroclaw",
        "repo": "fleet-ops",
        "head_branch": "hv/x-20261107",
        "target_branch": "main",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "target_sha": TIP,
        "verification_head": HEAD,
        "verification_attempts": MAX,
        "verification_failed": True,
        "verification_finished_at": NOW - 3 * HOUR,
    }
    row.update(facts)
    return row


def _decide(row, *entries, ledger=True):
    led = verify_ledger.Ledger(entries=list(entries), now=NOW) if ledger else None
    decisions, _ = live_verifier.decide_verifier([row], now=NOW, bus=FakeBus(), ledger=led)
    return decisions[0]


def test_a_released_ledger_submits_even_when_the_rows_own_children_count_three():
    out = _decide(_row(), *_fails(MAX), _seen(NOW - HOUR))
    assert (out["rule"], out["action"]) == ("verification_unsubmitted", "submit_verification")


def test_bare_row_facts_and_backfilled_row_facts_agree_under_the_ledger():
    entries = [*_fails(MAX), _seen(NOW - HOUR)]
    bare = {k: v for k, v in _row().items() if not k.startswith("verification_")}
    assert _decide(_row(), *entries)["action"] == _decide(bare, *entries)["action"] == "submit_verification"


def test_a_static_target_is_still_exhausted():
    out = _decide(_row(), *_fails(MAX), _seen(NOW - 30 * HOUR))
    assert (out["rule"], out["action"]) == ("verification_exhausted", "ask_human")


def test_the_lifetime_cap_is_still_exhausted():
    out = _decide(_row(), *_fails(verify_ledger.MAX_UNATTRIBUTED_INFRA), _seen(NOW - HOUR))
    assert (out["rule"], out["action"]) == ("verification_exhausted", "ask_human")


def test_three_measured_children_do_not_exhaust_a_head_once_the_target_moves():
    """Measured at the old target three times (each a real child of the row); the target is now TIP."""
    entries = [_measured(i, OLD, NOW - 20 * HOUR + i * HOUR) for i in range(MAX)]
    out = _decide(_row(verification_failed=False), *entries)
    assert (out["rule"], out["action"]) == ("verification_unsubmitted", "submit_verification")


def test_a_head_the_ledger_does_not_know_keeps_the_row_level_gate():
    """Deploy day: the ledger holds nothing for this head yet, the row's own children are all there is."""
    out = _decide(_row())
    assert (out["rule"], out["action"]) == ("verification_exhausted", "ask_human")


def test_without_a_ledger_the_row_level_gate_is_the_old_behaviour():
    out = _decide(_row(), ledger=False)
    assert (out["rule"], out["action"]) == ("verification_exhausted", "ask_human")


def test_a_backoff_on_the_row_does_not_hold_a_released_ledger_either():
    row = _row(verification_attempts=1, verification_finished_at=NOW - 10)
    out = _decide(row, *_fails(MAX), _seen(NOW - HOUR))
    assert out["action"] == "submit_verification"


def test_the_exhausted_question_names_the_residual_case():
    """A target that moved with nothing measured at the new tip yet stays blocked: the question must say so."""
    out = _decide(_row(), *_fails(MAX), _seen(NOW - 30 * HOUR))
    human = out["outcome"]["human"]
    assert "measured at the new" in human and "abandon this head" in human


def test_a_head_the_ledger_has_never_seen_keeps_the_row_gate_even_when_the_ledger_is_busy():
    """The normal live case: the ledger holds plenty of entries for OTHER heads and none for this one."""
    busy = [_entry(f"o{i}", status="measured", infra=False, reason="", target=TIP, head=OTHER) for i in range(5)]
    out = _decide(_row(), *busy)
    assert (out["rule"], out["action"]) == ("verification_exhausted", "ask_human")
