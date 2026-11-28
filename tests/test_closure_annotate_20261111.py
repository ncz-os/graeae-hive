"""Row 16's tail: the doctor_next annotation (standing decisions + the age rule).

``docs/control-plane/DOCTOR-RETIREMENT.md`` row 16's gap column: "SLO line and
labels for rows the lifecycle does not map". The closure loop
(``hive/cp/closure_sweep.py``) writes ``doctor_next`` only when a closure
decision runs (``updates_for``): a needs-review row the lifecycle does not map
(delivery not a closure candidate, an empty delivery, a plain wait) reads
``doctor_next: None`` past its first sweep, and a row whose label has stood
past the age limit never escalates. ``run_closure_sweep``'s own pass covers
both -- this pins the move into the loop as :func:`closure_sweep.annotate_entries`:

* the STANDING DECISIONS stamp: an unlabelled needs-review row gets the
  shared core's label (``hive.workers.doctor_closure.doctor_next_for`` with no
  lifecycle context) with ``since`` stamped -- ``report_row``/``triage_report``
  for the report kinds, ``waiting`` ("doctor sweep re-evaluates the row") for
  an ordinary work row;
* the AGE RULE on the STORED label only (``doctor_author_gap.enforce_age`` /
  ``enforce_progress`` over an empty progress ledger): a waiting label owned
  by author/doctor that stood past ``MAX_AGE_SEC`` with no doctor action
  becomes the orchestrator's one-line decision request, ``since`` kept. A
  stored label is never recomputed here -- the lifecycle owns its words;
* the doctor's own write rule: only a ``needs-review`` row is written (a PATCH
  of a terminal row stamps a new ``ended_at``), a report row only when
  ``ANNOTATE_REPORTS``; lane-B rows never;
* one key per write (``doctor_next``), compare-and-set on the six guarded
  fields, exactly the ``record_closure_state`` contract; rows the loop already
  wrote or dispatched this tick are left to the lifecycle;
* kill switch ``HIVE_CP_CLOSURE_ANNOTATE=off`` silences the pass.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import closure_sweep
from hive.workers import doctor_author_gap as dag
from hive.workers import doctor_closure as dc

TIP = "a" * 40
#: above ``doctor_closure.plausible_since``'s 1e9 floor so ``since`` persists
NOW = 1_762_000_000.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient kill switch may leak into a test."""
    monkeypatch.delenv("HIVE_CP_CLOSURE_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_CP_CLOSURE_ANNOTATE", raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_ANNOTATE_REPORTS", raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")


def _row(jid="w1", *, status="needs-review", kind="build:widget", parent="", doctor_next=None, **result_extra):
    result = {
        "head_sha": TIP,
        "remote_verified": True,
        "commits": [{"sha": TIP}],
        "models": {"author": "gpt-oss-20b"},
    }
    if doctor_next is not None:
        result["doctor_next"] = doctor_next
    result.update(result_extra)
    row = {
        "id": jid,
        "kind": kind,
        "status": status,
        "repo": "graeae-hive",
        "head_branch": f"hv/{jid}",
        "base_branch": "main",
        "result": result,
    }
    if parent:
        row["parent_job_id"] = parent
    return row


def _empty_row(jid="w2", **kw):
    """A needs-review WORK row that delivered nothing: not a closure candidate."""
    return _row(jid, commits=[], files_changed=[], base_sha=TIP, **kw)


def _annotate(rows, *, now=NOW):
    return closure_sweep.annotate_entries(rows, now=now)


def _by_rule(entries):
    out = {}
    for entry in entries:
        out.setdefault(entry["rule"], []).append(entry)
    return out


# ── The standing-decisions stamp ────────────────────────────────────────────


def test_unlabelled_work_row_gets_the_waiting_label():
    entries = _annotate([_row()])
    assert len(entries) == 1
    entry = entries[0]
    assert entry["rule"] == closure_sweep.RULE_ANNOTATE
    assert entry["action"] == closure_sweep.ACT_RECORD_CLOSURE_STATE
    assert entry["job_id"] == "w1"
    label = entry["inputs"]["updates"]["doctor_next"]
    assert label["reason"] == "waiting"
    assert label["action"] == "doctor sweep re-evaluates the row"
    assert label["owner"] == "doctor"
    assert label["since"] == NOW  # the age clock starts at the first stamp


def test_the_first_stamp_matches_the_shared_core():
    row = _row()
    entries = _annotate([row])
    want = dc.with_since(dc.doctor_next_for(row, {}), None, now=NOW)
    assert entries[0]["inputs"]["updates"]["doctor_next"] == want


def test_report_rows_are_labelled_by_the_shared_words():
    entries = _annotate([_row("r1", kind="review:build:widget-20261110", parent="w9")])
    label = entries[0]["inputs"]["updates"]["doctor_next"]
    assert label["reason"] == "report_row"
    assert label["owner"] == "doctor"


def test_triage_rows_get_the_informational_standing_label():
    entries = _annotate([_row("t1", kind="triage:test:widget")])
    label = entries[0]["inputs"]["updates"]["doctor_next"]
    assert label["reason"] == "triage_report"
    assert label["reason"] in dc.INFORMATIONAL_REASONS  # a standing policy, not a decision owed


def test_empty_delivery_names_the_rerun():
    entries = _annotate([_empty_row()])
    label = entries[0]["inputs"]["updates"]["doctor_next"]
    assert label["reason"] == "empty_delivery"
    assert label["owner"] == "doctor"


# ── The doctor's write rule ─────────────────────────────────────────────────


def test_one_key_per_write_and_the_guarded_expected_set():
    entries = _annotate([_row()])
    entry = entries[0]
    assert set(entry["inputs"]["updates"]) == {"doctor_next"}
    assert set(entry["inputs"]["expected"]) == set(closure_sweep.GUARDED_FIELDS)


def test_non_needs_review_rows_are_never_written():
    for status in ("queued", "running", "failed", "done"):
        assert _annotate([_row("x1", status=status)]) == [], status


def test_a_report_row_outside_needs_review_is_never_written():
    assert _annotate([_row("r1", kind="review:build:widget", parent="w9", status="failed")]) == []


def test_lane_b_rows_are_skipped():
    row = _row("b1")
    row["project"] = "riskyeats"  # is_lane_b_owned's own signal
    assert _annotate([row]) == []


def test_report_rows_follow_the_annotate_reports_knob(monkeypatch):
    monkeypatch.setattr(dc, "ANNOTATE_REPORTS", False)  # the knob is read at import
    assert _annotate([_row("r1", kind="review:build:widget-20261110", parent="w9")]) == []
    # the work row is still the board's diagnosis
    assert len(_annotate([_row()])) == 1


def test_existing_labels_are_left_to_the_lifecycle():
    """The lifecycle owns the words of a label it wrote (a ctx-less recompute would lie)."""
    stored = {"reason": "strong_approved", "action": "recording approved_mergeable for the merge pass",
              "owner": "doctor", "since": NOW}
    assert _annotate([_row(doctor_next=stored)]) == []


def test_the_kill_switch_silences_the_pass(monkeypatch):
    monkeypatch.setenv("HIVE_CP_CLOSURE_ANNOTATE", "off")
    assert _annotate([_row(), _empty_row()]) == []


# ── The age rule (on the stored label only) ─────────────────────────────────


def _aged(reason="waiting", owner="doctor", action="doctor sweep re-evaluates the row"):
    return {"reason": reason, "action": action, "owner": owner, "since": NOW - dag.MAX_AGE_SEC - 60}


def test_the_age_rule_upgrades_a_standing_label_to_the_orchestrator():
    stored = _aged()
    entries = _annotate([_row(doctor_next=stored)])
    assert len(entries) == 1
    got = entries[0]["inputs"]["updates"]["doctor_next"]
    want = dag.decision_needed(stored, hours=(NOW - stored["since"]) / 3600.0)
    assert got == want
    assert got["owner"] == "orchestrator"
    assert got["reason"] == "waiting"  # the reason is kept
    assert got["since"] == stored["since"]  # the age stamp is kept
    assert got["action"].endswith(f"decision: {dag._DECISIONS.get('waiting', 'decide the next step')}")


def test_the_age_rule_leaves_a_fresh_label_alone():
    stored = {**_aged(), "since": NOW}
    assert _annotate([_row(doctor_next=stored)]) == []


def test_the_age_rule_only_upgrades_waiting_owners():
    for owner in ("orchestrator", "operator", "merge_pass"):
        stored = _aged(owner=owner)
        assert _annotate([_row(doctor_next=stored)]) == [], owner


def test_the_age_rule_keeps_a_working_reason():
    """A fix or review in flight is the doctor working (WORKING_REASONS), never escalated."""
    reason = sorted(dag.WORKING_REASONS)[0]
    stored = _aged(reason=reason)
    out = dag.enforce_progress(stored, _row(), {}, now=NOW)
    assert out is stored


# ── The loop integration ────────────────────────────────────────────────────


class _FakeConn:
    def __init__(self, decided=()):
        self.decided = list(decided)
        self.queries = []

    async def execute(self, sql, params=()):
        self.queries.append((sql, tuple(params)))
        rows = list(self.decided)

        class _Cursor:
            def fetchall(self_inner):
                return rows

        return _Cursor()


def test_decide_annotates_rows_the_lifecycle_does_not_map():
    rows = [_empty_row("w2")]
    entries, reason = asyncio.run(closure_sweep.decide(_FakeConn(), rows, now=NOW))
    assert reason is None
    by = _by_rule(entries)
    assert len(by[closure_sweep.RULE_ANNOTATE]) == 1
    entry = by[closure_sweep.RULE_ANNOTATE][0]
    assert entry["job_id"] == "w2"
    assert entry["inputs"]["updates"]["doctor_next"]["reason"] == "empty_delivery"
    assert by[closure_sweep.RULE_WAIT]  # the closure loop also explained why it did not map the row


def _pick_muse(_row):
    return [{"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"}]


def test_decide_does_not_reannotate_what_the_lifecycle_wrote():
    parent = _row("w1")
    child = {
        "id": "c1",
        "kind": "review:build:widget-20261110",
        "status": "done",
        "parent_job_id": "w1",
        "claimed_model": "muse-spark-1.3",
        "ended_at": 900.0,
        "result": {"verdict": {"verdict": "approve", "head": TIP, "model": "muse-spark-1.3"}},
    }
    entries, reason = asyncio.run(
        closure_sweep.decide(_FakeConn(), [parent, child], now=NOW, pick=_pick_muse)
    )
    assert reason is None
    by = _by_rule(entries)
    wrote = [e for e in by[closure_sweep.RULE_CLOSURE] if e["action"] == closure_sweep.ACT_RECORD_CLOSURE_STATE]
    assert wrote and wrote[0]["job_id"] == "w1"  # the strong close ran
    assert not by.get(closure_sweep.RULE_ANNOTATE)  # and the lifecycle owns its label


def test_the_summary_counts_the_annotations():
    rows = [_empty_row("w2"), _empty_row("w3")]
    entries, _ = asyncio.run(closure_sweep.decide(_FakeConn(), rows, now=NOW))
    summary = [e for e in entries if e["rule"] == closure_sweep.RULE_SUMMARY][0]
    assert summary["outcome"]["annotated"] == 2
