"""Verification keeps pace: first measurements first, a moved target is not a reason to re-measure every hour
(W2 drain, 2026-11-15).

Live replay (``fixtures/verify_churn_20261115.json``): one approved graeae-hive row, ONE head (003d3a7b), was
measured fifteen times in 10.4 h -- once per target tip, because the verify key includes the target sha and the lane
lands about two merges an hour -- and every run took a worker slot for about an hour (a 9,000-test suite), while 36
heads that had never been measured waited. The merge train measures the real merge candidate before it lands
anything, so a pass at the head against an older tip is not stale evidence for 4 h; it only has to be re-taken
eventually.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import hive.cp.runner  # noqa: F401  (loads the live registry first: live_verifier alone is a circular import)
from hive.cp import live_verifier, verify_ledger

DOC = json.loads((Path(__file__).parent / "fixtures" / "verify_churn_20261115.json").read_text())
ENTRIES = DOC["entries"]
HEAD = ENTRIES[0]["head_sha"]


@pytest.fixture(autouse=True)
def _verify_kind(tmp_path, monkeypatch):
    path = tmp_path / "verification.json"
    path.write_text(json.dumps({"repos": {"graeae-hive": {"kind": "python", "justification": "pytest"}}}))
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))
    monkeypatch.delenv("HIVE_VERIFY_SUBMITS_PER_HOUR", raising=False)


class Bus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra"}]


def _entry(item, *, finished=None):
    return verify_ledger.Entry(
        child_id=item["child_id"],
        repo=item["repo"],
        head_sha=item["head_sha"],
        target_sha=item["target_sha"],
        policy=verify_ledger.DEFAULT_POLICY,
        status="measured",
        infra=False,
        failure_reason="",
        host=item.get("host") or "",
        submitted_at=item["started_at"] or item["finished_at"] - 3000,
        finished_at=finished if finished is not None else item["finished_at"],
        tests_base=item["tests_base"],
        tests_head=item["tests_head"],
    )


def _row(job, head, target, state="merge_ready", branch="b"):
    return {
        "job_id": job,
        "state": state,
        "repo": "graeae-hive",
        "head_branch": branch,
        "target_branch": "deploy/integrate-20261017",
        "delivered_head": head,
        "head_sha": head,
        "target_sha": target,
        "kind": "build:zeroclaw",
    }


def _decide(rows, entries, now, merge_blocked=None):
    ledger = verify_ledger.Ledger(entries=list(entries), now=now)
    decisions, _ = live_verifier.decide_verifier(
        rows, now=now, bus=Bus(), ledger=ledger, policy=None, merge_blocked=merge_blocked
    )
    return decisions


def _replay(merge_blocked=None):
    """Each time the target tip moved (a ledger measurement at a new tip), ask the verifier about the same head."""
    heads = [e for e in ENTRIES if e["head_sha"] == HEAD]
    measured: list[verify_ledger.Entry] = []
    submitted = 0
    for item in heads:
        now = item["finished_at"] - 600  # the tick that preceded this measurement
        decisions = _decide([_row("j1", HEAD, item["target_sha"])], measured, now, merge_blocked)
        if decisions[0]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION:
            submitted += 1
            measured.append(_entry(item))
    return submitted, len(heads)


def test_the_live_head_was_measured_once_per_target_tip_on_the_old_rule():
    submitted, total = _replay()
    assert total >= 15 and submitted == total, "one submission per target tip: the churn the fixture shows"


def test_a_row_the_merge_gate_refuses_for_its_review_is_measured_once_not_per_target_tip():
    """Live: this row sat at ``review_not_at_head`` for the 10 hours the fifteen measurements ran."""
    submitted, total = _replay(lambda row: "review_not_at_head")
    # the first measurement, and one more when the first is a day old (the ledger reuses a measurement for 24 h)
    assert (submitted, total >= 15) == (2, True)


def test_a_row_the_gate_would_take_is_still_re_measured_at_a_new_tip():
    submitted, total = _replay(lambda row: "")
    assert submitted == total


def test_the_hold_names_its_owner_and_the_refusal():
    first = ENTRIES[0]
    (decision,) = _decide(
        [_row("j1", HEAD, "f" * 40)], [_entry(first)], first["finished_at"] + 600, lambda row: "review_not_at_head"
    )
    assert (decision["rule"], decision["action"]) == (live_verifier.RULE_NOT_MERGEABLE, "wait")
    assert decision["outcome"]["merge_refusal"] == "review_not_at_head"
    assert decision["outcome"]["owner"].startswith("reviewer")


def test_the_first_measurement_of_a_blocked_row_is_never_held():
    (decision,) = _decide(
        [_row("j1", "a" * 40, "f" * 40)], [], ENTRIES[0]["finished_at"], lambda row: "review_not_at_head"
    )
    assert decision["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


def test_only_merge_ready_rows_are_held():
    first = ENTRIES[0]
    row = _row("j1", HEAD, "f" * 40, state="awaiting_review")
    (decision,) = _decide([row], [_entry(first)], first["finished_at"] + 600, lambda row: "review_not_at_head")
    assert decision["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


def test_first_measurements_go_before_remeasurements():
    first = ENTRIES[0]
    measured = [_entry(first)]
    now = first["finished_at"] + 600
    rows = [_row("old", HEAD, "f" * 40, branch="old"), _row("new", "a" * 40, "f" * 40, branch="new")]
    order = [d["job_id"] for d in _decide(rows, measured, now) if d["action"] == live_verifier.ACT_SUBMIT_VERIFICATION]
    assert order == ["new", "old"], "a head never measured is verified before one that is only due again"


def test_the_hold_needs_a_ledger_and_the_old_path_without_one_is_untouched():
    """``HIVE_VERIFY_ONCE=0`` passes no ledger: the merge_blocked reading must not be consulted (review 2026-11-15)."""
    called = []

    def blocked(row):
        called.append(row)
        return "review_not_at_head"

    decisions, _ = live_verifier.decide_verifier(
        [_row("j1", HEAD, "f" * 40)], now=1.0, bus=Bus(), ledger=None, policy=None, merge_blocked=blocked
    )
    assert decisions[0]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION and not called


def test_the_hold_helper_is_safe_on_its_own_without_a_ledger():
    row = _row("j1", HEAD, "f" * 40)
    assert live_verifier._merge_blocked_hold(
        None, lambda r: "review_not_at_head", row, repo="graeae-hive", head=HEAD
    ) == ("", {})


def test_a_row_nothing_holds_keeps_the_gates_submit_facts():
    """The hold must not replace ``verify_once`` (attempt, avoid_hosts) when it holds nothing: found by
    test_verify_once's backoff-and-retry-elsewhere case in the full suite."""
    failed = verify_ledger.Entry(
        child_id="c1",
        repo="graeae-hive",
        head_sha=HEAD,
        target_sha="f" * 40,
        policy=verify_ledger.DEFAULT_POLICY,
        status="failed",
        infra=True,
        failure_reason="host_lost",
        host="hydra",
        submitted_at=1000.0,
        finished_at=1100.0,
    )
    decisions = _decide([_row("j1", HEAD, "f" * 40)], [failed], 100000.0, lambda row: "")
    assert decisions[0]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION
    assert decisions[0]["inputs"]["verify_once"]["avoid_hosts"] == ["hydra"]
