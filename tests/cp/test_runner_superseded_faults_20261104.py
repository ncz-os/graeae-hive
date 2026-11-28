"""The runner supplies the new facts; the rules act on them (2026-11-04).

The disposition engine stays pure: the runner decides ``superseded_by_merged``
from a bus row using an injected ``ancestor_check`` callable (no git in
tests) plus the newer rows on the same ``head_branch`` root, and it counts
worker/daemon faults per claiming host over the last hour for the
``quarantine_candidate`` report.

Covered here, against the fake bus of ``test_runner.py``:

* ``ancestor_check`` unset -> no fact -> the superseded rule never fires and no
  git/ancestry work is attempted;
* a row whose head is an ancestor of the lane target is CLOSE_WITH_EVIDENCE;
* a row whose ancestry is unproven, with no newer terminal sibling, keeps the
  ordinary decision (negative);
* a result with ``no review chunks were generated`` and ``total_cost`` 0 is a
  daemon fault -> REQUEUE_ELSEWHERE on a different host; the same text with
  cost > 0 is not (negative);
* two such faults on one host inside the hour report ``quarantine_candidate``;
* no loop mode on -> nothing is recorded (every rule stays behind the modes).
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

from hive.cp import runner

# the fake bus and its helpers live in ``test_runner`` (not an installed
# package: add the directory the way pytest does for sibling imports).
sys.path.insert(0, str(Path(__file__).parent))
from test_runner import NOW, FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402


@pytest.fixture
def db(tmp_path):
    """The store the runner ticks against (the fixture ``test_runner`` defines)."""
    return _runner_db.__wrapped__(tmp_path)


def _tick(db_path, bus_url, *, now=NOW, ancestor_check=None):
    """One tick, with an optional ancestry check injected (no git in tests)."""
    return runner.tick(
        connection=runner.sqlite_connection(str(db_path)),
        bus_url=bus_url,
        now=now,
        ancestor_check=ancestor_check,
    )


def rows_with(extra: list[dict]) -> list[dict]:
    return bus_rows() + [dict(row) for row in extra]


def _decisions(db, loop: str) -> dict[str, dict]:
    """job_id -> {action, rule, inputs, outcome} for one loop's decisions."""
    out = {}
    for job_id, rule, action, inputs, outcome in _query(
        db,
        "SELECT job_id, rule, action, inputs_json, outcome_json FROM decisions WHERE loop = ? ORDER BY rowid",
        (loop,),
    ):
        import json

        out[job_id] = {
            "rule": rule,
            "action": action,
            "inputs": json.loads(inputs or "{}"),
            "outcome": json.loads(outcome or "{}"),
        }
    return out


SUPERSEDED_ROW = {
    "id": "sup1",
    "repo": "worker",
    "base_branch": "deploy/integrate-20261017",
    "status": "needs-review",
    "head_branch": "hv/sup1",
    "head_sha": "aaa111",
    "claimed_model": "deepseek-chat",
    "result": {"review_state": {"state": "changes_requested"}},
}

DAEMON_ROW = {
    # 2026-11-05 (item 15): a requeue rule acts only on a STUCK row, so the
    # daemon-fault fixture is a needs-review delivery, not a failed run.
    "id": "dm1",
    "repo": "worker",
    "base_branch": "deploy/integrate-20261017",
    "status": "needs-review",
    "head_branch": "hv/dm1",
    "claimed_host": "h1",
    "result": {
        "error": "loop crashed: no review chunks were generated",
        "total_cost": 0,
        "loop_result": {"teardown": {"reason": "reviewer_unavailable", "error": "no review chunks were generated"}},
    },
}

AUTHOR_FAILED_ROW = {
    **DAEMON_ROW,
    "id": "dm2",
    "head_branch": "hv/dm2",
    "result": {"error": "loop crashed: no review chunks were generated", "total_cost": 1.25},
}


def test_ancestor_check_is_inert_when_not_injected(db):
    """Default: no callable -> the fact is unknown -> the rule never fires."""
    _set_mode(db, "disposition", "dry_run")
    with FakeBus(rows_with([SUPERSEDED_ROW])) as bus:
        report = _tick(db, bus.url)
    state = dict(_query(db, "SELECT job_id, state FROM lifecycle"))["sup1"]
    assert state == "review_changes_requested"  # the row's own status, unchanged
    # the row keeps the plain awaiting_review answer; no close was recorded
    recorded = _decisions(db, "disposition")
    assert recorded.get("sup1", {}).get("action") != "close_with_evidence"
    facts = runner.facts_for(
        {"job_id": "sup1", "state": "awaiting_review", "entered_at": NOW - 60, "triage_class": "superseded_by_merged"},
        now=NOW,
    )
    assert facts.head_merged_into_target is None and facts.newer_row_state is None
    assert report["loops"]["disposition"]["mode"] == "dry_run"


def test_head_merged_into_target_closes_with_evidence(db):
    _set_mode(db, "disposition", "dry_run")
    calls: list[tuple[str, str]] = []

    def ancestor_check(sha: str, target: str) -> bool:
        calls.append((sha, target))
        return sha == "aaa111"

    with FakeBus(rows_with([SUPERSEDED_ROW])) as bus:
        _tick(db, bus.url, ancestor_check=ancestor_check)
    recorded = _decisions(db, "disposition")
    assert recorded["sup1"]["action"] == "close_with_evidence"
    assert recorded["sup1"]["outcome"]["evidence"]["head_merged_into_target"] is True
    assert ("aaa111", "deploy/integrate-20261017") in calls


def test_ancestor_check_raising_never_closes_a_branch(db):
    """An unreadable ancestry is unknown, not 'merged'."""
    _set_mode(db, "disposition", "dry_run")

    def ancestor_check(sha: str, target: str) -> bool:
        raise RuntimeError("git mirror unreachable")

    with FakeBus(rows_with([SUPERSEDED_ROW])) as bus:
        _tick(db, bus.url, ancestor_check=ancestor_check)
    assert _decisions(db, "disposition").get("sup1", {}).get("action") != "close_with_evidence"


def test_a_newer_sibling_row_alone_does_not_close_the_row_without_a_proven_merge(db):
    _set_mode(db, "disposition", "dry_run")
    newer = {
        "id": "sup2",
        "repo": "worker",
        "base_branch": "deploy/integrate-20261017",
        "status": "done",
        "head_branch": "hv/sup1-r1",
        "head_sha": "bbb222",
        "result": {"review_state": {"state": "approved_mergeable"}},
    }
    with FakeBus(rows_with([SUPERSEDED_ROW, newer])) as bus:
        _tick(db, bus.url, ancestor_check=lambda sha, target: False)
    recorded = _decisions(db, "disposition")
    assert recorded.get("sup1", {}).get("action") != "close_with_evidence"  # 2026-11-04 soak: a sibling proves nothing
    with FakeBus(rows_with([SUPERSEDED_ROW, newer])) as bus:
        _tick(db, bus.url, ancestor_check=lambda sha, target: True)
    assert _decisions(db, "disposition")["sup1"]["action"] == "close_with_evidence"


def test_daemon_fault_finds_the_host_from_the_claim_urn(db):
    """A row claimed by urn (no claimed_host column) still names its host.

    The per-host counter is what decides ``quarantine_candidate``, so a row
    whose host is only in ``claimed_by`` must be counted: two faults on the
    same urn-claimed host inside the hour report the candidate.
    """
    _set_mode(db, "disposition", "dry_run")
    urn_row = {k: v for k, v in DAEMON_ROW.items() if k != "claimed_host"}
    urn_row["claimed_by"] = "urn:agent:worker:h7:session-1"
    second = {**urn_row, "id": "dm8", "head_branch": "hv/dm8"}
    with FakeBus(rows_with([urn_row, second])) as bus:
        _tick(db, bus.url)
    recorded = _decisions(db, "disposition")
    assert recorded["dm8"]["action"] == "requeue_elsewhere"
    evidence = recorded["dm8"]["outcome"]["evidence"]
    assert evidence["failed_hosts"] == ["h7"]
    assert evidence["host_faults_1h"] == 2
    assert evidence["quarantine_candidate"] is True


def test_daemon_fault_requeues_elsewhere_and_reports_a_quarantine_candidate(db):
    _set_mode(db, "disposition", "dry_run")
    with FakeBus(rows_with([DAEMON_ROW])) as bus:
        _tick(db, bus.url)
    recorded = _decisions(db, "disposition")
    assert recorded["dm1"]["action"] == "requeue_elsewhere"
    assert recorded["dm1"]["outcome"]["evidence"]["failed_hosts"] == ["h1"]
    assert recorded["dm1"]["outcome"]["evidence"]["host_faults_1h"] == 1
    assert "quarantine_candidate" not in recorded["dm1"]["outcome"]["evidence"]

    # the same host faults a second time inside the hour: the report says so
    second = {**DAEMON_ROW, "id": "dm3", "head_branch": "hv/dm3"}
    conn = sqlite3.connect(db)
    conn.execute("DELETE FROM decisions WHERE loop = 'disposition'")
    conn.commit()
    conn.close()
    with FakeBus(rows_with([DAEMON_ROW, second])) as bus:
        _tick(db, bus.url, now=NOW + 120)
    recorded = _decisions(db, "disposition")
    assert recorded["dm3"]["action"] == "requeue_elsewhere"
    assert recorded["dm3"]["outcome"]["evidence"]["quarantine_candidate"] is True
    assert recorded["dm3"]["outcome"]["evidence"]["host_faults_1h"] == 2
    # decision only: no host row was written by the tick
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE action = 'quarantine'")[0][0] == 0


def test_failure_with_cost_is_not_a_daemon_fault(db):
    _set_mode(db, "disposition", "dry_run")
    with FakeBus(rows_with([AUTHOR_FAILED_ROW])) as bus:
        _tick(db, bus.url)
    recorded = _decisions(db, "disposition")
    # Item 15: the row is needs-review (not stuck-failed), so it may not be a
    # disposition decision at all -- what matters is that it is never requeued.
    assert recorded.get("dm2", {}).get("action") != "requeue_elsewhere", recorded.get("dm2")


def test_no_loop_mode_records_nothing(db):
    """Every new behaviour stays behind the existing loop modes."""
    with FakeBus(rows_with([SUPERSEDED_ROW, DAEMON_ROW])) as bus:
        _tick(db, bus.url, ancestor_check=lambda sha, target: True)
        assert bus.writes == []
    assert _query(db, "SELECT COUNT(*) FROM decisions")[0][0] == 0


# ── the helpers the two rules are built from ───────────────────────────────


def test_branch_root_strips_every_rework_suffix():
    assert runner.branch_root("hv/x") == "hv/x"
    assert runner.branch_root("hv/x-r1") == "hv/x"
    assert runner.branch_root("hv/x-r1-r1") == "hv/x"
    assert runner.branch_root("hv/x-r12") == "hv/x"
    # a name that merely contains "-r" is not a rework suffix
    assert runner.branch_root("hv/feature-r") == "hv/feature-r"
    assert runner.branch_root("hv/feature-rx") == "hv/feature-rx"
    assert runner.branch_root("") == ""
    assert runner.branch_root(None) == ""


def test_failure_text_reads_the_fields_the_daemon_fault_lives_in():
    row = {
        "result": {
            "error": "exit code 20",
            "loop_result": {"teardown": {"reason": "reviewer_unavailable", "error": "no review chunks were generated"}},
        }
    }
    assert "no review chunks were generated" in runner.failure_text(row)
    assert "exit code 20" in runner.failure_text(row)
    assert runner.failure_text({"result": "cancel not confirmed ... daemon did not acknowledge session/cancel"})
    assert runner.failure_text({}) == ""
    # a row that *is* the text (the bus sometimes hands the raw failure up),
    # and rows whose result is null or not text at all: no text, never a raise
    assert runner.failure_text("cancel not confirmed ... daemon did not acknowledge") == (
        "cancel not confirmed ... daemon did not acknowledge"
    )
    for empty in ({"result": None}, {"result": 0}, {"result": []}, None, []):
        assert runner.failure_text(empty) == "", empty


def test_total_cost_missing_is_unknown_so_the_empty_diff_text_proves_nothing():
    assert runner.total_cost({"result": {"total_cost": 0.5}}) == 0.5
    assert runner.total_cost({"result": {}}) is None
    assert runner.total_cost({"result": {"total_cost": "cheap"}}) is None


def test_claimed_host_falls_back_to_the_claim_urn():
    """The claim urn is ``urn:agent:<kind>:<host>:<session>``; host is the 4th part.

    Only *that* shape carries a host. The earlier version also required the
    literal prefix ``urn`` but accepted any 4+-part urn, so a 4-part claim like
    ``urn:hive:worker:h2`` read "h2" while the real 5-part shape did too - and
    two uoms disagreed about the index. Anything else is "unknown", never a
    guessed host: a wrong host quarantines the wrong machine.
    """
    assert runner.claimed_host({"claimed_host": "h1"}) == "h1"
    assert runner.claimed_host({"claimed_by": "urn:agent:worker:h2:session-7"}) == "h2"
    assert runner.claimed_host({"claimed_agent": "urn:agent:worker:H3:s"}) == "h3"
    # claimed_host wins over the urn, and blank values fall through
    assert runner.claimed_host({"claimed_host": "  ", "claimed_by": "urn:agent:w:h4:s"}) == "h4"
    # not the claim-urn shape -> unknown, never a misparsed part
    for vague in (
        "urn:host:agent:hostname",
        "urn:hive:worker:h2:agent:extra",
        "urn:agent:worker",
        "h5",
        "",
        None,
    ):
        assert runner.claimed_host({"claimed_by": vague}) == "", vague
    assert runner.claimed_host({}) == ""


def test_newer_sibling_needs_the_same_root_and_a_terminal_state():
    lifo = [
        {"job_id": "a", "head_branch": "hv/a", "state": "closed", "entered_at": 10.0},
        {"job_id": "b", "head_branch": "hv/a-r1", "state": "merged", "entered_at": 20.0},
        {"job_id": "c", "head_branch": "hv/c", "state": "queued", "entered_at": 40.0},
        {"job_id": "d", "head_branch": "hv/c-r1", "state": "merged", "entered_at": 50.0},
    ]
    by_id = {row["job_id"]: row for row in lifo}
    assert runner.newer_sibling(lifo, by_id["a"])["job_id"] == "b"
    assert runner.newer_sibling(lifo, by_id["b"]) is None
    # c and its rework sibling d share a root; only a NEWER terminal row counts
    assert runner.newer_sibling(lifo, by_id["c"])["job_id"] == "d"
    assert runner.newer_sibling(lifo, by_id["d"]) is None


def test_every_enabled_loop_dispatches_its_own_decider(db):
    """Each loop with a pure decider must reach it, not an undefined name.

    The tick resolves the decider per loop from ``DECIDERS``; a loop left on
    ``off`` never exercises that call site, so a broken dispatch hides until
    production turns a loop on. Turning every decidable loop on in dry_run
    must record without raising.
    """
    for loop in runner.DECIDERS:
        _set_mode(db, loop, "dry_run")
    with FakeBus(rows_with([SUPERSEDED_ROW, DAEMON_ROW])) as bus:
        report = _tick(db, bus.url, ancestor_check=lambda sha, target: False)
    for loop in runner.DECIDERS:
        entry = report["loops"][loop]
        assert entry["mode"] == "dry_run", (loop, entry)
        assert "skipped" not in entry or entry["skipped"] != "off", (loop, entry)
    assert report["decisions"] > 0


def test_total_cost_reads_the_cost_zoder_prints_in_the_result_text():
    from hive.cp import runner

    zero = {"result": {"error": 'exit code 20: {"task": "x", "total_cost_usd": 0.0}\n[zoder] ...'}}
    spent = {"result": {"error": 'exit code 20: {"total_cost_usd": 1.37}', "tail": "no review chunks were generated"}}
    assert runner.total_cost(zero) == 0.0
    assert runner.total_cost(spent) == 1.37
    assert (
        runner.total_cost({"result": {"tail": 'a "total_cost_usd": 0.0 b "total_cost_usd": 2.5'}}) == 2.5
    )  # last report wins


def test_total_cost_is_unknown_not_zero_when_the_row_does_not_say():
    from hive.cp import runner

    assert runner.total_cost({"result": {"error": "no commits on top of base"}}) is None
    assert runner.total_cost({"result": None}) is None
    assert runner.total_cost({}) is None


def test_a_no_review_chunks_failure_with_spend_is_not_a_daemon_fault_end_to_end():
    from hive.cp import disposition, runner

    text = '{"total_cost_usd": 0.8} zoder: error: review incomplete: no review chunks were generated'
    cost = runner.total_cost({"result": {"error": text}})
    assert disposition.daemon_fault_evidence(text, total_cost=cost) is None
    unknown = runner.total_cost({"result": {"error": "no review chunks were generated"}})
    assert disposition.daemon_fault_evidence("no review chunks were generated", total_cost=unknown) is None
