"""A pool worker must not be handed work it has no driver for (2026-11-05).

Orchestrator item 11: job ``01a1aa7a-7351`` (freebuff/fb23-20261029) was claimed
by ``urn:agent:zeroclaw:pool-pegasus`` and died ``exit 127 "zeroclaw binary not
found (zeroclaw)"``. The pool hosts still run the OLD driver worker (INBOX item 5
part 2 is the fix that gives them `hive_worker.py` + zoder), so handing them any
other job burns the row and the host.

The ask, in two halves:

* **placement** (``hive/bus/domain/eligibility.py``): a ``pool-*`` worker is
  eligible ONLY for a job that requires ``hard:pool:light`` -- which is exactly
  what the ``build:light`` kind routes to -- until pool onboarding lands;
* **classification** (``hive/cp/disposition.py``): a failure whose text says the
  worker's binary is missing is a WORKER fault (``requeue_elsewhere`` with that
  host in ``failed_hosts``), never an author failure: the author never ran.
"""

from __future__ import annotations

import pytest

from hive.bus.domain.eligibility import job_agent_eligible
from hive.cp.disposition import (
    Action,
    Loop,
    RowFacts,
    State,
    Triage,
    daemon_fault_evidence,
    decide,
)

POOL_CAPS = ["python", "git", "bash", "zeroclaw", "verified-git-delivery", "pool:light", "ncz-test"]


def _pool_agent(**over) -> dict:
    agent = {
        "kind": "zeroclaw",
        "runtime": "zeroclaw",
        "host": "pool-pegasus",
        "capabilities": POOL_CAPS,
        "eligible_aliases": ["zeroclaw"],
        "cost_tier": "C",
    }
    agent.update(over)
    return agent


def _job(kind: str = "build:zeroclaw", *, caps: list | None = None) -> dict:
    return {
        "kind": kind,
        "eligible_kinds": ["zeroclaw"],
        "required_capabilities": list(caps or []),
        "eligible_hosts": [],
        "max_cost_tier": "C",
        "repo": "graeae-hive",
    }


# ── placement ──────────────────────────────────────────────────────────────


def test_a_pool_worker_is_not_offered_a_gated_build():
    eligible, reason = job_agent_eligible(_job("build:zeroclaw"), _pool_agent())
    assert not eligible
    assert "pool" in reason.lower()


def test_a_pool_worker_is_not_offered_a_plain_authoring_job():
    """freebuff/fb23-20261029 (01a1aa7a-7351) was exactly this shape."""
    eligible, reason = job_agent_eligible(_job("freebuff:fb23-20261029"), _pool_agent())
    assert not eligible
    assert "kind affinity" in reason.lower()


def test_a_pool_worker_is_offered_the_light_kind():
    eligible, reason = job_agent_eligible(_job("build:light"), _pool_agent())
    assert eligible, reason


def test_a_pool_worker_is_offered_anything_that_requires_pool_light():
    eligible, reason = job_agent_eligible(
        _job("docs:note", caps=["hard:pool:light"]), _pool_agent()
    )
    assert eligible, reason


def test_a_normal_worker_is_unaffected():
    fleet = _pool_agent(host="hydra", capabilities=[*POOL_CAPS, "linux-compile"])
    for kind in ("build:zeroclaw", "build:light"):
        eligible, reason = job_agent_eligible(_job(kind), fleet)
        assert eligible, (kind, reason)


# ── classification ─────────────────────────────────────────────────────────


BINARY_MISSING = (
    "[hive-worker:zeroclaw] job 01a1aa7a-7351: failed: zeroclaw binary not found (zeroclaw)"
)


def test_a_missing_worker_binary_is_a_worker_fault():
    evidence = daemon_fault_evidence(BINARY_MISSING, total_cost=None)
    assert evidence is not None
    assert evidence["kind"] == "worker_binary_missing"


def test_a_missing_binary_still_counts_when_the_spend_is_unknown():
    """Nothing can be spent by a binary that does not exist."""
    assert daemon_fault_evidence(BINARY_MISSING, total_cost=None) is not None
    assert daemon_fault_evidence(BINARY_MISSING, total_cost=0) is not None


def test_an_author_outcome_still_vetoes_it():
    text = "finalizer=committed_pushed; zeroclaw binary not found"
    assert daemon_fault_evidence(text, total_cost=None) is None


def test_it_is_decided_as_requeue_elsewhere_naming_the_host():
    d = decide(
        RowFacts(
            "01a1aa7a",
            State.AUTHORING,
            Triage.WORKER_DAEMON_FAULT,
            age_min=5,
            bus_status="needs-review",  # item 15: only a stuck row is re-offered
            claimed_host="pool-pegasus",
            daemon_fault_evidence={"kind": "worker_binary_missing"},
        )
    )
    assert d.action is Action.REQUEUE_ELSEWHERE
    assert d.owner is Loop.WORKER
    assert d.evidence["failed_hosts"] == ["pool-pegasus"]


@pytest.mark.parametrize("exit_code", [127])
def test_the_exit_code_alone_is_not_enough(exit_code):
    """The marker is the text, not the code: other jobs exit 127 too."""
    assert daemon_fault_evidence("command not found: git", total_cost=None) is None
