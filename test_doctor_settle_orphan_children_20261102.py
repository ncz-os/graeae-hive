"""A finished report child whose parent is gone is settled, never orphaned (2026-11-02).

Live 2026-11-02: about 25 finished ``review:`` / ``verify:`` / ``triage:`` child
rows sat in the triage queue forever. Their reports were final, but the row they
reported on had been cancelled, had already finished, or had been purged from
the bus (a 404), so nothing would ever read the child again. The doctor named
them -- ``review_job`` / ``finished_child_parent_unknown`` / ``healthy_row`` --
and left them where they were, once per sweep, indefinitely.

The rule this file pins down is fail-closed:

* a ``review:`` / ``triage:`` child -- ``needs-review`` or ``failed`` -- that
  carries a TERMINAL result is settled through the existing admin reclassify
  path (``cancelled``, a reason naming the parent state, record KEPT) when its
  parent is ``cancelled``, ``done`` or missing (404);
* a ``verify:`` child takes the same path when its record has been READ (the
  existing verify-settle rule) AND its parent is gone the same way;
* NEVER while the parent is still open (queued/offered/claimed/running) and
  waiting on this child -- that is the one case where the child is live work;
* NEVER for a lane-B (project ``riskyeats``) child or a lane-B parent;
* bounded per sweep, idempotent (a durable marker), and killed by the existing
  ``HIVE_DOCTOR_REMEDIATE`` switch like every other settlement.
"""

# ruff: noqa: F401, F811 -- `state`/`table_only` are imported fixtures used as parameters

from __future__ import annotations

import os

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend
from test_doctor_continuation_rounds_20261101 import NOW, table_only, work_row
from test_doctor_gates_provider_20261101 import BASE, REPO, verify_job, verify_result
from test_doctor_verify_settle_20261102 import TIP as VERIFY_TIP

PARENT = "01a1e000-0000-7000-8000-0000000000aa"
CHILD = "01a1e000-0000-7000-8000-0000000000bb"

#: The parent states this rule may settle over, and the word its reason must
#: carry so an operator reading the row knows WHY it was closed.
GONE = {
    "cancelled": "cancelled",
    "done": "done",
    "missing": "missing",
}
#: Still live: a child of one of these is the thing the parent is waiting for.
OPEN = ("queued", "offered", "claimed", "running")


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0)


def review_child(*, jid: str = CHILD, kind: str = "review:build:test", status: str = "needs-review", **extra):
    """A finished review/triage report: a structured verdict, nothing left to do."""
    return {
        "id": jid,
        "parent_job_id": PARENT,
        "kind": kind,
        "status": status,
        "repo": REPO,
        "project": "graeae-hive",
        "head_branch": "hv/example-branch-20261102",
        "result": {
            "verdict": {"verdict": "request-changes", "head_sha": "a" * 40},
            "reviewer": {"verdict": "request-changes", "model": "muse-spark-1.3"},
        },
        **extra,
    }


def verify_child(*, jid: str = CHILD, status: str = "needs-review", **extra):
    """The live 2026-11-02 verify row: bus-stamped, ready, parent gone."""
    return {
        **verify_job({**verify_result(), "failure_reason": "completion_evidence_missing"}, status=status, jid=jid),
        "parent_job_id": PARENT,
        "base_branch": "hv/fo-merge-pass-20261031",
        "comment": f"{dr.VERIFY_BASE_MARK}{BASE}",
        "result": {**verify_result(), "failure_reason": "completion_evidence_missing"},
        "tip": VERIFY_TIP,
        **extra,
    }


def parent(status: str | None, **extra) -> dict | None:
    """The parent row the lookup answers with; ``None`` is the bus's 404."""
    if status is None:
        return None
    return {"id": PARENT, "kind": "build:test", "status": status, "project": "graeae-hive", **extra}


def run(row, state, calls, *, lookup_state=None, **kwargs):
    """``remediate_one`` with recording side effects and a stub parent lookup.

    ``lookup_state`` is a parent status, ``None`` (404) or a callable."""
    lookup = (
        lookup_state if callable(lookup_state) else lambda _jid: parent(lookup_state)  # noqa: E731 -- a stub, not logic
    )
    return dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda *a: pytest.fail("a finished report child must never be field-patched"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [row["id"]]}),
        escalate=lambda *a: None,
        job_lookup=lookup,
        now=NOW,
        **kwargs,
    )


def settled(calls) -> bool:
    return bool(calls) and all(call[1] == "cancelled" for call in calls)


# ── review / triage children: the parent is gone (settle) ───────────────────


@pytest.mark.parametrize("status", ["needs-review", "failed"])
@pytest.mark.parametrize("kind", ["review:build:test", "triage:build:test"])
@pytest.mark.parametrize("parent_state", sorted(GONE))
def test_a_finished_child_of_a_gone_parent_is_settled(state, kind, status, parent_state):
    """cancelled / done / 404: nobody will ever read this child again."""
    row = review_child(kind=kind, status=status)
    before = {k: v for k, v in row.items()}
    calls = []
    outcome = run(row, state, calls, lookup_state=None if parent_state == "missing" else parent_state)
    assert outcome.status == dr.APPLIED, (parent_state, outcome)
    assert settled(calls) and len(calls) == 1, calls
    jid, move, reason, override, _why = calls[0]
    assert jid == CHILD and move == "cancelled" and override is False
    assert GONE[parent_state] in reason, reason
    assert row == before, "the report record must be kept, never rewritten"


def test_the_settlement_reason_names_the_parent_state(state):
    """An operator must be able to tell WHY the row was closed from the row."""
    reason_of = {}
    for n, parent_state in enumerate(sorted(GONE)):
        row = review_child(jid=f"01a1e000-0000-7000-8000-{n:012d}")
        calls = []
        run(row, state, calls, lookup_state=None if parent_state == "missing" else parent_state)
        assert calls, parent_state
        reason_of[parent_state] = calls[0][2]
    assert len(set(reason_of.values())) == len(GONE), reason_of
    for parent_state, word in GONE.items():
        assert word in reason_of[parent_state]


def test_a_settled_child_is_idempotent_across_sweeps_and_restarts():
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=0)
    calls = []
    row = review_child()
    assert run(row, state, calls, lookup_state="cancelled").status == dr.APPLIED
    assert run(row, state, calls, lookup_state="cancelled").status == dr.NO_CHANGE
    restarted = DurableStateStore(backend, refresh_secs=0)
    assert run(row, restarted, calls, lookup_state="cancelled").status == dr.NO_CHANGE
    assert len(calls) == 1


def test_the_settle_is_bounded_per_sweep():
    rows = [review_child(jid=f"01a1e000-0000-7000-8000-{n:012d}") for n in range(4)]
    calls = []
    summary = dr.sweep(
        rows,
        state=DurableStateStore(MemoryBackend(), refresh_secs=0),
        apply_fields=lambda *a: pytest.fail("never field-patched"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [a[0]]}),
        escalate=lambda *a: None,
        job_lookup=lambda _jid: parent("cancelled"),
        now=NOW,
        max_per_sweep=2,
    )
    assert summary[dr.APPLIED] == 2, summary
    assert len(calls) == 2


@pytest.mark.parametrize("switch", ["dry_run", "disabled"])
def test_the_existing_remediate_switch_kills_the_settlement(state, monkeypatch, switch):
    kwargs = {}
    if switch == "dry_run":
        kwargs["dry_run"] = True
    else:
        monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    calls = []
    outcome = run(review_child(), state, calls, lookup_state="cancelled", **kwargs)
    assert calls == []
    assert outcome.status in (dr.DRY_WOULD_APPLY, dr.SKIPPED)


def test_an_unreadable_parent_lookup_settles_nothing(state):
    def broken(_jid):
        raise RuntimeError("bus down")

    calls = []
    outcome = run(review_child(), state, calls, lookup_state=broken)
    assert calls == [] and outcome.status != dr.APPLIED


def test_a_child_with_no_terminal_result_is_settled_over_a_gone_parent(state):
    """No structured verdict, but the parent is gone: still settled, record kept.

    Preserves the pre-existing rule (``test_resolved_parent_settles_child_without_verdict``):
    a resolved parent already settled a verdict-less child. Nothing can read
    this row again, so leaving it queued forever is the bug, not the guard."""
    row = review_child()
    row["result"] = {"tail": "prose only, no structured verdict"}
    before = {k: v for k, v in row.items()}
    calls = []
    outcome = run(row, state, calls, lookup_state="cancelled")
    assert outcome.status == dr.APPLIED, outcome
    assert settled(calls) and len(calls) == 1, calls
    assert "cancelled" in calls[0][2]
    assert row == before


def test_a_child_with_no_terminal_result_and_an_open_parent_is_never_settled(state):
    """The one real guard: prose must never settle a child of a live parent."""
    row = review_child()
    row["result"] = {"tail": "prose only, no structured verdict"}
    calls = []
    outcome = run(row, state, calls, lookup_state="running")
    assert calls == [] and outcome.status != dr.APPLIED


# ── the parent is OPEN: never settle ────────────────────────────────────────


@pytest.mark.parametrize("parent_state", OPEN)
@pytest.mark.parametrize("kind", ["review:build:test", "triage:build:test"])
def test_a_child_of_an_open_parent_is_never_settled(state, kind, parent_state):
    """The parent is still waiting on this child: it is live work, not an orphan."""
    calls = []
    outcome = run(review_child(kind=kind), state, calls, lookup_state=parent_state)
    assert calls == [], (parent_state, outcome)
    assert outcome.status != dr.APPLIED


@pytest.mark.parametrize("parent_state", OPEN)
def test_a_verify_child_of_an_open_parent_is_never_settled(state, parent_state):
    calls = []
    outcome = run(verify_child(), state, calls, lookup_state=parent_state)
    assert calls == [], (parent_state, outcome)
    assert outcome.status != dr.APPLIED


@pytest.mark.parametrize("parent_state", sorted(GONE))
def test_a_verify_child_of_a_gone_parent_is_settled(state, parent_state):
    """The live verify backlog: bus-stamped, read, and no parent to read it."""
    row = verify_child()
    before = {k: v for k, v in row.items()}
    calls = []
    outcome = run(row, state, calls, lookup_state=None if parent_state == "missing" else parent_state)
    assert outcome.status == dr.APPLIED, (parent_state, outcome)
    assert settled(calls) and len(calls) == 1, calls
    assert GONE[parent_state] in calls[0][2], calls[0][2]
    assert row == before, "the verify record is gate evidence and must survive"


# ── lane B: never touched ───────────────────────────────────────────────────


def test_a_riskyeats_child_is_never_settled(state):
    calls = []
    row = review_child(project="riskyeats")
    outcome = run(row, state, calls, lookup_state="cancelled")
    assert calls == [] and outcome.status == dr.SKIPPED


def test_a_child_of_a_riskyeats_parent_is_never_settled(state):
    calls = []
    outcome = run(review_child(), state, calls, lookup_state=lambda _jid: parent("cancelled", project="riskyeats"))
    assert calls == [] and outcome.status == dr.SKIPPED


def test_a_verify_child_of_a_riskyeats_parent_is_never_settled(state):
    calls = []
    outcome = run(verify_child(), state, calls, lookup_state=lambda _jid: parent("cancelled", project="riskyeats"))
    assert calls == [] and outcome.status == dr.SKIPPED
