"""Header STUCK card counts work items that need intervention, not jobs (2026-11-07).

The card said "67 stuck": it added the raw failed + needs-review job lists, so it counted the 26
review/verify/triage reports and every item simply waiting in the review pipeline. It now counts
work items (one per repo + head branch) from the triage classes that need someone: failed,
owner_wait, code_change, stale_base, upstream, other. Runs the real functions of
static/dashboard.js in Node against small stubs.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

JS = (Path(__file__).resolve().parent.parent / "static" / "dashboard.js").read_text()
pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")


def _between(start: str, end: str) -> str:
    i = JS.index(start)
    return JS[i : JS.index(end, i)]


def _run(script: str) -> str:
    return subprocess.run(["node", "-e", script], capture_output=True, text=True, check=True, timeout=30).stdout


def _row(i, cat, repo="graeae-hive", branch=None, needs_human=False, owner="", status="needs-review"):
    return {
        "id": f"j{i}",
        "repo": repo,
        "head_branch": branch if branch is not None else f"hv/item-{i}",
        "project": repo,
        "status": status,
        "triage": {"category": cat, "needs_human": needs_human, "owner": owner},
    }


def _rows():
    rows, i = [], 0
    for cat, n in (("new", 20), ("reviewing", 5), ("failed", 4), ("owner_wait", 12), ("report", 26)):
        for _ in range(n):
            i += 1
            rows.append(
                _row(i, cat, needs_human=cat == "owner_wait", status="failed" if cat == "failed" else "needs-review")
            )
    return rows


HELPERS = (
    _between("function tqEscalation(", "function tqVisible(")
    + _between("const TQ_PIPELINE=", "function tqClassBoardHTML(")
    + _between("function stripModel(", "function renderStatusStrip(")
)
STUBS = "const buildFleetModel=()=>({list:[],degraded:false});const relTime=x=>String(x);\n"


def _strip(snap) -> dict:
    return json.loads(_run(STUBS + HELPERS + f"console.log(JSON.stringify(stripModel({json.dumps(snap)}).stuck));"))


def _raw(n_failed=11, n_review=56):
    return {
        "failed": [{"id": f"f{i}"} for i in range(n_failed)],
        "needsReview": [{"id": f"r{i}"} for i in range(n_review)],
    }


def test_stuck_counts_failed_and_owner_wait_items_never_reports_or_pipeline():
    snap = dict(_raw(), triage={"rows": _rows()})
    m = _strip(snap)
    assert m["value"] == "16 stuck"
    assert m["sub"].startswith("0 need you · 25 in review pipeline")
    assert m["level"] == "warn"


def test_one_work_item_with_several_jobs_counts_once():
    rows = [
        _row(1, "owner_wait", branch="hv/forgejo", needs_human=True),
        _row(2, "owner_wait", branch="hv/forgejo", needs_human=True),
        _row(3, "owner_wait", branch="hv/forgejo", needs_human=True),
        _row(4, "failed", branch="hv/fb89", status="failed"),
        _row(5, "new", branch="hv/fb89"),  # stuck wins: not also counted in the pipeline
        _row(6, "new", branch="hv/fresh"),
    ]
    m = _strip(dict(_raw(), triage={"rows": rows}))
    assert m["value"] == "2 stuck"
    assert m["sub"].startswith("0 need you · 1 in review pipeline")


def test_need_you_counts_only_escalations_not_every_stuck_row():
    rows = [_row(1, "upstream", needs_human=True, owner="operator"), _row(2, "owner_wait", needs_human=True)]
    m = _strip(dict(_raw(), triage={"rows": rows}))
    # decision logic decides the rest: with no escalated question in the feed nothing needs the operator
    assert m["value"] == "2 stuck" and m["sub"].startswith("0 need you")


def test_nothing_stuck_is_ok_and_dead_letter_stays_critical():
    ok = _strip(dict(_raw(), triage={"rows": [_row(1, "new"), _row(2, "report")]}))
    assert ok["level"] == "ok" and ok["value"] == "nothing stuck"
    dl = _strip(dict(_raw(), deadLetter=[{"id": "d1"}], triage={"rows": [_row(1, "failed", status="dead-letter")]}))
    assert dl["level"] == "crit"


def test_old_bus_without_triage_falls_back_to_job_lists():
    m = _strip(_raw(2, 3))
    assert m["value"] == "5 stuck"


def test_triage_all_chip_counts_the_same_work_items_as_the_header():
    body = _between("function renderTriage(){", "function tqSetFilter")
    assert "tqItemKey" in body
    out = _run(
        HELPERS
        + f"""
const rows={json.dumps([r for r in _rows() if r["triage"]["category"] != "report"])};
const s=tqStuckSummary(rows);console.log(JSON.stringify(s));
"""
    )
    s = json.loads(out)
    assert s == {"stuck": 16, "pipeline": 25, "human": 0, "all": 41}
