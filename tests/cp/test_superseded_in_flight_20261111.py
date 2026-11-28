"""A superseded close is never proposed for an in-flight row (2026-11-12, prod 9ff44e2d).

Live: the disposition engine decided ``close_with_evidence`` (``superseded_by_merged``) for rows whose bus
status was ``claimed`` / ``running`` (a requeued failed row whose earlier head is in its target); the admin
reclassify refused them (``skipped_in_flight``, ``NotMoved``) and the tick logged 15 ``live_failed``. The
decider must not propose closing work a worker is doing: a queued, offered, claimed or running row is a
``wait`` observation (``in_flight``) in every superseded close branch, whatever the proof says.
"""

from __future__ import annotations

import pytest

from hive.cp import live_registry
from hive.cp.disposition import IN_FLIGHT_STATUSES, Action, RowFacts, State, Triage, decide

NOW_AGE = 5.0


def _facts(status, state=State.AWAITING_REVIEW, **extra):
    kw = dict(head_merged_into_target=True, newer_row_state=State.MERGED, superseded_by_job="j9")
    kw.update(extra)
    return RowFacts("j1", state, Triage.SUPERSEDED_BY_MERGED, age_min=NOW_AGE, bus_status=status, **kw)


def test_the_in_flight_vocabulary_is_the_bus_s():
    assert frozenset({"queued", "offered", "claimed", "running"}) == IN_FLIGHT_STATUSES


@pytest.mark.parametrize("status", sorted(IN_FLIGHT_STATUSES))
def test_a_proven_superseded_row_that_a_worker_holds_is_a_wait_not_a_close(status):
    d = decide(_facts(status))
    assert d.action is Action.WAIT
    assert d.reason == "superseded: in_flight; the row is queued or held by a worker, closed once it settles"
    assert d.evidence.get("in_flight") == status


@pytest.mark.parametrize("status", sorted(IN_FLIGHT_STATUSES))
def test_the_closed_state_failed_row_branch_waits_too(status):
    # the 2026-11-11 failed-row close: a lifecycle row still ``closed`` whose bus status moved to a worker
    d = decide(_facts(status, state=State.CLOSED))
    assert d.action is not Action.CLOSE_WITH_EVIDENCE


@pytest.mark.parametrize("status", ["needs-review", "failed", "done", None])
def test_a_settled_row_keeps_its_close(status):
    d = decide(_facts(status))
    assert d.action is Action.CLOSE_WITH_EVIDENCE
    assert d.evidence == {"head_merged_into_target": True, "newer_row_state": "merged", "superseded_by_job": "j9"}


@pytest.mark.parametrize("status", sorted(IN_FLIGHT_STATUSES))
def test_the_landed_series_close_waits_for_an_in_flight_row(status):
    d = decide(
        _facts(
            status,
            head_merged_into_target=None,
            newer_row_state=None,
            superseded_by_job=None,
            repo_class="kernel",
            newer_row_landed=True,
            superseded_by_landed_job="j9",
            superseded_by_sha="d" * 40,
        )
    )
    assert d.action is Action.WAIT and d.evidence.get("in_flight") == status


class Client:
    def __init__(self):
        self.calls = []

    def reclassify(self, ids, status, reason, fields=None):
        self.calls.append((ids, status))
        return {"ok": list(ids)}


@pytest.mark.parametrize("status", sorted(IN_FLIGHT_STATUSES))
def test_the_handler_refuses_an_in_flight_row_too(status):
    entry = {
        "job_id": "j1",
        "rule": "superseded_by_merged",
        "action": "close_with_evidence",
        "outcome": {"evidence": {"head_merged_into_target": True}},
    }
    row = {"job_id": "j1", "status": status, "target_branch": "main", "head_sha": "a" * 40, "head_branch": "hv/x"}
    client = Client()
    with pytest.raises(live_registry.Refused, match="in_flight"):
        live_registry.close_with_evidence(client, entry, row)
    assert client.calls == []
