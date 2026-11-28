"""The dead-letter sweep as a control-plane loop (operator 2026-11-10 01:30Z).

"Fix the sweep it was supposed to go into control plane replacing old doctor":
:func:`hive.workers.doctor.run_dead_letter_sweep` ran nowhere once zc-doctor was
retired (INBOX 2026-11-10, "nothing runs doctor.py"). This pins the move into a
``hive-cp-runner`` loop (``hive/cp/dlq_sweep.py``):

* every dead-letter row leaves one sweep ACTED (routed to an action) or
  EXPLAINED -- ``unexplained == []`` by construction, the item-4 guarantee;
* the whole queue is covered (no per-cycle cap: ``decide_disposition`` drains
  ``HIVE_CP_DLQ_PER_TICK`` = 1 row per tick, which a queue cannot wait for);
* classification keeps the doctor sweep's exact semantics and reasons;
* a protection violation routes to its deterministic remediation BEFORE the
  classifier (the 2026-11-07 disposition wiring misses that ordering for
  dead-letter rows -- pinned here for the sweep);
* kill switches: ``HIVE_CP_DLQ_SWEEP=off`` silences the sweep,
  ``HIVE_CP_DLQ_SWEEP=dry_run`` (or legacy ``DLQ_SWEEP_DRY_RUN=1``) refuses
  every live action;
* the doctor helpers stay thin wrappers whose answers are characterised here
  next to the shared implementation they delegate to.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import dlq_sweep


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient owner lists or kill switches may leak into a test."""
    monkeypatch.delenv("DLQ_PROTECT_KIND_PREFIXES", raising=False)
    monkeypatch.delenv("DLQ_PROTECT_PROJECTS", raising=False)
    monkeypatch.delenv("HIVE_CP_DLQ_SWEEP", raising=False)
    monkeypatch.delenv("DLQ_SWEEP_DRY_RUN", raising=False)


def _dl(jid, kind="build:x", **result):
    return {
        "id": jid,
        "kind": kind,
        "status": "dead-letter",
        "project": None,
        "result": {"dead_letter": True, **result},
    }


def _queue():
    # bus rows always carry a retry budget (max_retries/retry_count); j1 has
    # attempts left, so a transient failure resubmits
    j1 = _dl("j1", error="connection refused by daemon.sock")
    j1.update(max_retries=2, retry_count=0)
    return [
        j1,
        _dl("j2", last_decline_reason="no_repo_mapping"),
        _dl("j3", error="something odd"),
    ]


class _FakeConn:
    """Answers the already-decided query with pre-loaded (job_id, rule, outcome) rows."""

    def __init__(self, decided=()):
        self.decided = list(decided)
        self.queries = []

    async def execute(self, sql, params=()):
        self.queries.append((sql, tuple(params)))
        rows = [(jid, rule, outcome) for (jid, rule, outcome) in self.decided]
        params_seen = tuple(params)

        class _Cursor:
            def fetchall(self_inner):
                # the live-decision probe filters by job ids in params
                wanted = {p for p in params_seen if isinstance(p, str) and p.startswith("j")}
                return [r for r in rows if not wanted or r[0] in wanted]

        return _Cursor()


def _decide(jobs, *, conn=None, get=None, rows=None, now=1000.0):
    conn = conn if conn is not None else _FakeConn()
    if rows is None:
        rows = [j for j in jobs if j.get("status") == "dead-letter"]
    return asyncio.run(dlq_sweep.decide(conn, rows, now=now, get=get)), conn


def _by_rule(entries):
    out = {}
    for entry in entries:
        out.setdefault(entry["rule"], []).append(entry)
    return out


# ---------------------------------------------------------------------------
# Registration: the loop exists in the runner, the heartbeat and the API.
# ---------------------------------------------------------------------------


def test_the_loop_is_a_known_loop_with_a_decider_and_handlers():
    from hive.cp import live_registry, loops, runner

    assert dlq_sweep.LOOP in loops.KNOWN_LOOPS
    assert runner.DECIDERS.get(dlq_sweep.LOOP) is dlq_sweep.decide
    for action in (
        "resubmit_dead_letter",
        "remove_dead_letter",
        "dlq_needs_review",
        "remediate_protection_violation",
    ):
        assert live_registry.handler_for(dlq_sweep.LOOP, action) is not None, action


# ---------------------------------------------------------------------------
# The item-4 guarantee: one sweep, every row acted or explained.
# ---------------------------------------------------------------------------


def test_every_row_leaves_the_sweep_acted_or_explained():
    (entries, reason), _conn = _decide(_queue())
    assert reason is None
    summary = _by_rule(entries)["dlq_sweep:summary"][0]["outcome"]
    assert summary["unexplained"] == []
    assert summary["acted_or_explained"] == summary["scanned"] == 3
    assert summary["by_decision"] == {"resubmit": 1, "remove": 1, "needs-review": 1}


def test_transient_rows_route_to_requeue_and_unschedulable_to_purge():
    (entries, _reason), _conn = _decide(_queue())
    actions = {e["job_id"]: e["action"] for e in entries if e.get("job_id")}
    assert actions["j1"] == "resubmit_dead_letter"
    assert actions["j2"] == "remove_dead_letter"
    assert actions["j3"] == "dlq_needs_review"
    for entry in entries:
        if entry.get("job_id"):
            assert entry["tier"] == "automatic"
            assert entry["inputs"]["reason"]


def test_the_whole_queue_is_read_from_the_status_filtered_listing():
    """The tick's base window is the newest 500 rows; the DLQ is old rows.

    The sweep asks the bus's own filter for the queue -- the same read the
    doctor's fetch used -- so a queue older than the window is still swept.
    """
    calls = []

    def get(path):
        calls.append(path)
        return {"jobs": _queue()}

    (entries, _reason), _conn = _decide([], get=get, rows=[])
    assert calls == [dlq_sweep.DLQ_LISTING_PATH]
    summary = _by_rule(entries)["dlq_sweep:summary"][0]["outcome"]
    assert summary["scanned"] == 3
    assert summary["unexplained"] == []


# ---------------------------------------------------------------------------
# Classification semantics (the doctor sweep's, characterised).
# ---------------------------------------------------------------------------


def test_a_spent_retry_budget_never_requeues():
    job = _dl("j9", error="timeout talking to the daemon", **{})
    job["max_retries"] = 1
    job["retry_count"] = 1
    decision, reason = dlq_sweep.classify(job)
    assert (decision, reason) == ("needs-review", "retry-budget-exhausted (max_retries=1 retry_count=1)")


def test_an_unreadable_retry_budget_fails_closed():
    job = _dl("j9", error="timeout talking to the daemon")
    decision, reason = dlq_sweep.classify(job)
    assert decision == "needs-review"
    assert reason.startswith("retry-budget-exhausted")


def test_unschedulable_reasons_name_the_whole_decline_reason():
    job = _dl("j9", last_decline_reason="no_repo_mapping for build:x")
    assert dlq_sweep.classify(job) == ("remove", "unschedulable:no_repo_mapping for build:x")


def test_the_reason_vocabulary_is_the_characterised_one():
    budgeted = _dl("a", error="connection refused")
    budgeted.update(max_retries=2, retry_count=0)
    assert dlq_sweep.classify(budgeted) == ("resubmit", "transient-infra-failure")
    assert dlq_sweep.classify(_dl("b", error="something odd")) == ("needs-review", "unclassified")


# ---------------------------------------------------------------------------
# Protection violations route before the classifier.
# ---------------------------------------------------------------------------


def test_a_protection_violation_row_routes_to_remediation_not_classification():
    job = _dl("jv", failure_reason="protection_violation")
    (entries, _reason), _conn = _decide([job])
    actions = {e["job_id"]: e["action"] for e in entries if e.get("job_id")}
    assert actions["jv"] == "remediate_protection_violation"


def test_owner_protected_rows_are_explained_never_acted(monkeypatch):
    monkeypatch.setenv("DLQ_PROTECT_KIND_PREFIXES", "p3-")
    monkeypatch.setenv("DLQ_PROTECT_PROJECTS", "")
    job = _dl("jx", kind="p3-secret", error="connection refused")
    (entries, _reason), _conn = _decide([job])
    per_job = {e["job_id"]: e for e in entries if e.get("job_id")}
    assert per_job["jx"]["rule"] == "dlq_sweep:protected"
    assert per_job["jx"]["action"] == "decided"
    summary = _by_rule(entries)["dlq_sweep:summary"][0]["outcome"]
    assert summary["protected"] == 1
    assert summary["unexplained"] == []


def test_an_id_less_row_is_a_malformed_explanation():
    (entries, _reason), _conn = _decide([{"status": "dead-letter", "result": {}}])
    explained = _by_rule(entries)["dlq_sweep:malformed"]
    assert explained and explained[0]["action"] == "decided"
    summary = _by_rule(entries)["dlq_sweep:summary"][0]["outcome"]
    assert summary["malformed"] == 1
    assert summary["unexplained"] == []


# ---------------------------------------------------------------------------
# Already-decided rows: an executed live decision IS the explanation.
# ---------------------------------------------------------------------------


def test_a_row_already_decided_live_is_explained_not_redecided():
    conn = _FakeConn(decided=[("j1", "dead_letter_remediation", {"executed": True})])
    (entries, _reason), _conn = _decide(_queue(), conn=conn)
    per_job = {e["job_id"]: e for e in entries if e.get("job_id")}
    assert per_job["j1"]["rule"] == "dlq_sweep:already_decided"
    assert per_job["j1"]["action"] == "decided"
    assert per_job["j2"]["action"] == "remove_dead_letter"
    summary = _by_rule(entries)["dlq_sweep:summary"][0]["outcome"]
    assert summary["already_decided"] == 1
    assert summary["unexplained"] == []


def test_a_dry_run_record_is_not_a_decision():
    """A dry-run observation must never hide a row from a later live sweep."""
    conn = _FakeConn(decided=[("j1", "dead_letter_remediation", {"executed": False, "dry_run": True})])
    (entries, _reason), _conn = _decide([_queue()[0]], conn=conn)
    per_job = {e["job_id"]: e for e in entries if e.get("job_id")}
    assert per_job["j1"]["action"] == "resubmit_dead_letter"


# ---------------------------------------------------------------------------
# Kill switches.
# ---------------------------------------------------------------------------


def test_off_kill_switch_makes_the_sweep_silent(monkeypatch):
    monkeypatch.setenv("HIVE_CP_DLQ_SWEEP", "off")
    (entries, reason), _conn = _decide(_queue())
    assert entries == []
    assert "off" in (reason or "")


def test_dry_run_kill_switch_refuses_every_live_action(monkeypatch):
    from hive.cp import live_registry

    monkeypatch.setenv("HIVE_CP_DLQ_SWEEP", "dry_run")
    monkeypatch.setenv("DLQ_SWEEP_DRY_RUN", "1")
    handler = live_registry.handler_for(dlq_sweep.LOOP, "resubmit_dead_letter")
    with pytest.raises(live_registry.Refused):
        handler(None, {"job_id": "j1", "rule": "r", "action": "resubmit_dead_letter"}, {"job_id": "j1"})
    # the sweep still decides (dry run reports), it only refuses to act
    (entries, reason), _conn = _decide(_queue())
    assert reason is None
    assert any(e["action"] == "resubmit_dead_letter" for e in entries)


def test_without_the_env_switch_the_mode_is_the_loops_own(monkeypatch):
    from hive.cp import live_registry

    monkeypatch.delenv("HIVE_CP_DLQ_SWEEP", raising=False)
    monkeypatch.delenv("DLQ_SWEEP_DRY_RUN", raising=False)
    assert dlq_sweep.forced_mode() is None
    handler = live_registry.handler_for(dlq_sweep.LOOP, "resubmit_dead_letter")

    class _Client:
        def requeue(self, job_id, reason):
            return {"job_id": job_id}

    out = handler(
        _Client(),
        {"job_id": "j1", "rule": "r", "action": "resubmit_dead_letter"},
        {"job_id": "j1", "status": "dead-letter"},
    )
    assert out == {"job_id": "j1"}


# ---------------------------------------------------------------------------
# Doctor helpers as thin wrappers: characterised beside the shared answers.
# ---------------------------------------------------------------------------


def test_doctor_classify_wrapper_answers_exactly_the_shared_semantics():
    from hive.workers import doctor

    for job in _queue():
        assert doctor.classify_dead_letter(job) == dlq_sweep.classify(job)
    spent = _dl("j9", error="timeout talking to the daemon")
    spent["max_retries"] = 0
    spent["retry_count"] = 0
    assert doctor.classify_dead_letter(spent) == dlq_sweep.classify(spent)


def test_doctor_protection_predicate_is_the_shared_one():
    from hive.workers import doctor

    assert doctor.is_protection_violation(_dl("j", failure_reason="protection_violation"))
    assert not doctor.is_protection_violation(_dl("j", error="connection refused"))
    assert doctor.is_protection_violation(_dl("j", error="connection refused")) is False


def test_doctor_retry_budget_semantics_are_unchanged():
    from hive.workers import doctor

    job = _dl("j")
    job["max_retries"], job["retry_count"] = 1, 0
    assert doctor.retry_budget_exhausted(job) is False
    job["retry_count"] = 1
    assert doctor.retry_budget_exhausted(job) is True
    assert doctor.retry_budget_exhausted(_dl("j")) is True  # unreadable fails closed


def test_doctor_protected_reads_its_own_configuration(monkeypatch):
    """The doctor's owner lists are its module globals (the seam its tests patch)."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "DLQ_PROTECT_KIND_PREFIXES", ("p3-",))
    monkeypatch.setattr(doctor, "DLQ_PROTECT_PROJECTS", frozenset({"proj"}))
    assert doctor.dlq_protected(_dl("j", kind="p3-secret"))
    proj_job = _dl("j")
    proj_job["project"] = "proj"
    assert doctor.dlq_protected(proj_job)
    assert not doctor.dlq_protected(_dl("j"))
