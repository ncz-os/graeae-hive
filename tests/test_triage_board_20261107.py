"""Triage board: reports are not work items, and every class names its owner (2026-11-07).

The board showed 41 "stuck" rows of which 22 were review/verify/triage reports that settle with their
parent, and every class said "owner ?" because /v1/cp/lifecycle serves phases, not the class table the
board expected. Runs the real functions of static/dashboard.js in Node against small stubs.
"""

from __future__ import annotations

import re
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


STUBS = """
const esc=x=>String(x);const tqCls=x=>String(x);const tqAge=x=>x+'s';const untilTime=x=>String(x);
const tqWho=r=>((r.triage||{}).who)||'orch';
"""


def test_every_class_names_an_owner_without_a_class_table():
    src = _between("const TQ_OWNER=", "// The question a human must answer")
    out = _run(
        STUBS
        + src
        + """
const cats=[{key:'new',label:'WAITING FOR REVIEW',icon:'+',desc:'d'},{key:'failed',label:'FAILED',icon:'!',desc:'d'}];
const rows=[{triage:{category:'new',age_sec:5}},{triage:{category:'failed',age_sec:9}}];
console.log(tqClassBoardHTML(rows,cats,null,'all'));
"""
    )
    assert "owner ?" not in out
    assert "reviewer loop" in out and "disposition loop" in out


def test_reports_stay_out_of_the_queue_total():
    body = _between("function renderTriage(){", "function tqSetFilter")
    assert "isReport" in body and "reports hidden" in body
    assert re.search(r"counts\.report\s*=\s*hiddenReports", body)
    # the REPORT filter shows them on request
    assert "_tqFilter==='report'?_tqData.rows" in body


def test_questions_attach_to_cards_by_the_job_id_the_bus_sends():
    assert "(q.job||q.job_id)" in JS
