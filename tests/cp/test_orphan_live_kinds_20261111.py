"""The orphan-failure stage keeps the doctor's worker-kind skip (DOCTOR-RETIREMENT.md row 9, 2026-11-11).

``hive/cp/orphan_failures.py`` already carries the doctor's class table
(``loop_outcome.decide``) and the worker's structured causes. Two things of
``sweep_orphan_failures`` it did not carry are pinned here: the exact set of
classes the doctor requeued (a characterisation against ``loop_outcome.decide``
itself), and its ``_kinds_claimable`` skip (2026-10-29: a row only some worker
KIND can take -- ``eligible_kinds ["codex"]`` -- was requeued every pass into a
pool with no live worker of that kind; the doctor left such rows alone until
one came back). The port reads the online worker kinds from the tick's agent
listing and turns the resubmit into a named leave; an unreadable listing skips
nothing, as the doctor's ``None`` did. The doctor's other orphan class -- the
infrastructure-parked queued row -- needs no stage: the bus releases a parked
row after its TTL (``tests/test_infra_park_release_20261109.py``).
"""

from __future__ import annotations

import types

import pytest

from hive.cp import disposition, orphan_failures, runner
from hive.workers import loop_outcome

NOW = 1_794_436_800.0


def _failed(**over) -> dict:
    """A failed work row as the bus lists it: the worker named the cause (``zoder_daemon_fault``)."""
    job = {
        "id": "01a1cc70-0000-7000-8000-000000000009",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "parent_job_id": None,
        "eligible_kinds": ["codex"],
        "claimed_by": "urn:agent:codex:minos:1",
        "claimed_host": "minos",
        "claimed_model": "gpt-6-luna",
        "retry_count": 0,
        "max_retries": 2,
        "ended_at": NOW - 120,
        "result": {
            "failure_reason": "zoder_daemon_fault",
            "error": "zoder daemon socket refused",
            "driver": "zoder",
            "commits": [],
            "base_sha": "a" * 40,
            "close_reason": "worker: daemon fault",
        },
    }
    job.update(over)
    return job


# ---------------------------------------------------------------------------
# characterisation: the doctor's rules, by import
# ---------------------------------------------------------------------------


def test_the_requeue_classes_are_the_doctors_plus_the_proven_route_faults():
    doctor_requeues = {
        cls
        for cls in (
            loop_outcome.KILLED_BY_SIGNAL,
            loop_outcome.CLONE_FAILED,
            loop_outcome.AUTHOR_FAILED,
            loop_outcome.TIMEOUT,
            loop_outcome.CRASH,
            loop_outcome.REVIEWER_UNAVAILABLE,
            loop_outcome.EXHAUSTED,
            loop_outcome.NOTHING_TO_COMMIT,
            loop_outcome.EMPTY_DIFF,
            loop_outcome.APPROVED_UNMERGED,
            loop_outcome.UNKNOWN,
        )
        if loop_outcome.decide(cls, 0, reviewer_ok=lambda: True) == "requeue"
    }
    assert doctor_requeues == {
        loop_outcome.KILLED_BY_SIGNAL,
        loop_outcome.CLONE_FAILED,
        loop_outcome.AUTHOR_FAILED,
        loop_outcome.TIMEOUT,
        loop_outcome.CRASH,
        loop_outcome.REVIEWER_UNAVAILABLE,
    }
    assert doctor_requeues <= orphan_failures.REQUEUE_CLASSES
    # the classes the worker line proves by its own record (2026-11-11; provider_credits_exhausted 2026-11-12),
    # not in the doctor's loop table
    assert orphan_failures.REQUEUE_CLASSES - doctor_requeues == {
        loop_outcome.PROVIDER_FAILED,
        loop_outcome.PROVIDER_CREDITS_EXHAUSTED,
        loop_outcome.DAEMON_FAULT,
    }
    # the doctor's blind default (unknown -> requeue) is deliberately not a requeue class
    assert loop_outcome.decide(loop_outcome.UNKNOWN, 0) == "default"
    assert loop_outcome.UNKNOWN not in orphan_failures.REQUEUE_CLASSES


@pytest.mark.parametrize(
    ("kinds", "live", "expected"),
    [
        (None, {"zeroclaw"}, True),  # unset eligibility is claimable by any kind
        ([], {"zeroclaw"}, True),
        (["codex"], {"zeroclaw"}, False),
        (["codex"], {"zeroclaw", "codex"}, True),
        ('["codex"]', {"codex"}, True),  # the bus may hand the list back as JSON text
        ("not json", {"codex"}, False),  # corrupt eligibility: never looped
        ({"kind": "codex"}, {"codex"}, False),  # malformed eligibility: same
        (["opencode"], set(), False),
    ],
)
def test_kinds_claimable_is_the_doctors_rule(kinds, live, expected):
    from hive.workers import doctor

    job = {"eligible_kinds": kinds}
    assert orphan_failures.kinds_claimable(job, live) is expected
    assert doctor._kinds_claimable(job, live) is expected  # noqa: SLF001 - the rule being ported
    assert orphan_failures.WORKER_KINDS == doctor._WORKER_KINDS  # noqa: SLF001


def test_live_worker_kinds_reads_the_online_worker_agents():
    agents = [
        {"kind": "zeroclaw", "host": "achilles", "status": "online"},
        {"kind": "codex", "host": "minos", "status": "online"},
        {"kind": "system", "host": "achilles", "status": "online"},
        {"kind": "opencode", "host": "typhon", "status": "offline"},
        {"kind": "claude-code", "host": "studio", "status": "online"},
    ]
    assert orphan_failures.live_worker_kinds(agents) == {"zeroclaw", "codex"}
    # an empty or failed listing cannot say: the doctor's None, which skipped nothing
    assert orphan_failures.live_worker_kinds([]) is None
    assert orphan_failures.live_worker_kinds(None) is None
    assert orphan_failures.live_worker_kinds([{"kind": "system", "host": "x", "status": "online"}]) is None


# ---------------------------------------------------------------------------
# the port
# ---------------------------------------------------------------------------


def test_a_kinded_row_with_a_live_worker_of_its_kind_is_resubmitted():
    for live in (None, {"codex"}, {"codex", "zeroclaw"}):
        decision = orphan_failures.orphan_failure_decision(_failed(), now=NOW, live_kinds=live)
        assert decision["action"] == orphan_failures.ACT_RESUBMIT, live
        assert decision["evidence"]["loop_class"] == loop_outcome.DAEMON_FAULT
        assert decision["failed_hosts"] == ["minos"]


def test_a_kinded_row_with_no_live_worker_of_its_kind_is_left_named():
    decision = orphan_failures.orphan_failure_decision(_failed(), now=NOW, live_kinds={"zeroclaw"})
    assert decision["action"] == orphan_failures.ACT_WAIT
    assert decision["rule"] == f"orphan_failure:{loop_outcome.DAEMON_FAULT}:leave"
    assert "have no online worker" in decision["reason"]
    assert decision["evidence"]["eligible_kinds"] == ["codex"]
    assert decision["evidence"]["live_worker_kinds"] == ["zeroclaw"]


def test_an_unkinded_row_is_resubmitted_whatever_the_live_kinds():
    decision = orphan_failures.orphan_failure_decision(_failed(eligible_kinds=None), now=NOW, live_kinds={"zeroclaw"})
    assert decision["action"] == orphan_failures.ACT_RESUBMIT


def test_the_one_retry_classes_honour_the_same_skip():
    row = _failed(result={"failure_reason": "clone_transport_error", "error": "ssh: connect timed out"})
    assert orphan_failures.cause_of(row) == orphan_failures.CLONE_TRANSPORT_ERROR
    assert (
        orphan_failures.orphan_failure_decision(row, now=NOW, live_kinds={"codex"})["action"]
        == orphan_failures.ACT_RESUBMIT
    )
    left = orphan_failures.orphan_failure_decision(row, now=NOW, live_kinds={"zeroclaw"})
    assert left["action"] == orphan_failures.ACT_WAIT and left["rule"].endswith(":leave")


def test_the_runner_hands_the_live_kinds_to_the_stage():
    engine = disposition
    park = types.SimpleNamespace(action=engine.Action.WAIT, reason="terminal")
    job = _failed()
    row = {"job_id": job["id"], "status": "failed", "repo": "graeae-hive", "kind": job["kind"]}
    resubmit = runner._orphan_failure_entry(  # noqa: SLF001 - the runner's own stage entry
        row, park, {job["id"]: job}, now=NOW, v2_unmatched=True, resubmit_room=True, live_kinds={"codex"}
    )
    assert resubmit["action"] == orphan_failures.ACT_RESUBMIT
    left = runner._orphan_failure_entry(  # noqa: SLF001
        row, park, {job["id"]: job}, now=NOW, v2_unmatched=True, resubmit_room=True, live_kinds={"zeroclaw"}
    )
    assert left["action"] == orphan_failures.ACT_WAIT and left["inputs"]["loop_class"] == loop_outcome.DAEMON_FAULT
    # the default (no listing handed in) is the doctor's None: the resubmit stands
    assert (
        runner._orphan_failure_entry(  # noqa: SLF001
            row, park, {job["id"]: job}, now=NOW, v2_unmatched=True, resubmit_room=True
        )["action"]
        == orphan_failures.ACT_RESUBMIT
    )
