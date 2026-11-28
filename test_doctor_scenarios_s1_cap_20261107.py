"""S1 at its cap must page once, and S17 must revisit (operator 2026-11-07).

Live rows (``tests/cp/fixtures/stranded_review_children_20261107.json``): seven
review children sat at ``triage = {S1, requeue, attempt 3}`` for 99-192 min
with no further doctor action, and one at ``{S17, defer, attempt 1}`` with no
revisit. At the cap ``_with_history`` read the row's last REQUEUE as the page
("already escalated") so the escalation was never recorded; S17 deferred to
``now`` and then never looked again.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

from hive.workers import doctor_scenarios as sc

FIXTURE = Path(__file__).parent / "tests" / "cp" / "fixtures" / "stranded_review_children_20261107.json"
NOW = 1_794_071_247.0


def _rows():
    return {r["id"][:13]: r for r in json.loads(FIXTURE.read_text())["rows"]}


def test_a_live_s1_row_at_its_cap_escalates_and_the_escalation_is_recorded():
    row = copy.deepcopy(_rows()["01a1b658-3770"])
    first = sc.detect(row, now=NOW)
    assert first.scenario == "S1" and first.action == "escalate"
    assert first.skip_reason is None, "the page must go out: the row's last decision was a requeue"
    summary = sc.sweep([{"job": row}], now=NOW, dry_run=False, persist=lambda d, r: None, keep_decisions=True)
    assert summary["recorded"] == 1
    assert sc.triage_block(row)["action"] == "escalate" and sc.triage_block(row)["attempt"] == 4
    later = sc.detect(row, now=NOW + 60)
    assert later.action == "escalate" and later.skip_reason  # once: then it waits on the owner


def test_every_stranded_s1_row_escalates_exactly_once():
    rows = [copy.deepcopy(r) for r in _rows().values() if r["result"]["triage"]["scenario"] == "S1"]
    assert len(rows) == 7
    first = sc.sweep([{"job": r} for r in rows], now=NOW, dry_run=False, keep_decisions=True)
    second = sc.sweep([{"job": r} for r in rows], now=NOW + 90, dry_run=False, keep_decisions=True)
    escalated = [d for d in first["decisions"] if d["decision"].action == "escalate" and d["recorded"]]
    assert len(escalated) == len(first["decisions"])  # S1 rows whose retries remain escalate at the cap
    assert second["recorded"] == 0


def test_the_s17_row_is_revisited_then_escalated_after_two_revisits():
    row = copy.deepcopy(_rows()["01a1b5b3-5c8d"])
    ctx = {"max_retries": 99, "retry_count": 0}  # let S1 stand aside so the window row is S17's
    row["result"]["failure_reason"] = None
    row["result"]["loop_result"] = None
    row["failure_reason"] = "provider quota window (429)"
    now = NOW
    seen = []
    for _ in range(6):
        d = sc.detect(row, context=ctx, now=now)
        seen.append((d.action, bool(d.skip_reason)))
        if not d.skip_reason:
            sc.note_attempt(row, d, now=now)
            if d.action == "defer":
                assert sc.triage_block(row)["not_before"] == now + sc.S17_REVISIT_SEC
        now += sc.S17_REVISIT_SEC / 2 + 1
    acted = [a for a, skipped in seen if not skipped]
    assert acted == ["defer", "defer", "escalate"], seen
    assert seen[-1] == ("escalate", True)


def test_a_defer_inside_its_window_is_not_rewritten():
    row = {"id": "r", "status": "needs-review", "failure_reason": "provider quota window", "result": {}}
    d = sc.detect(row, now=NOW)
    sc.note_attempt(row, d, now=NOW)
    again = sc.detect(row, now=NOW + 60)
    assert again.action == "defer" and again.skip_reason and "revisit" in again.skip_reason


def test_a_defer_always_names_a_revisit_time():
    d = sc.detect({"id": "r", "status": "queued", "failure_reason": "peak window"}, now=NOW)
    assert d.scenario == "S17" and d.not_before == NOW + sc.S17_REVISIT_SEC
    assert sc.Decision(scenario="S17", action="defer", reason="x", not_before=5.0).as_dict()["not_before"] == 5.0
