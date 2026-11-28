"""A response job's answer is the job RESULT, never a file on a pushed branch (2026-11-12).

Live evidence: every finished ``triage:upstream-response`` row of 2026-11-12 had committed and
pushed a file (``docs/pr-triage/12220.md``, ``REVIEW_VERDICT_no-branch.json``, even
``crates/zeroclaw-runtime/src/tools/shell.rs``) although the brief said READ-ONLY: it asked for
"one JSON object" but never said WHERE the object goes, so the worker's authoring delivery policy
("commit ... push") won. The brief now requires the object as the job result -- the final message,
stored by the worker as ``result.deliverable`` -- and names what fails the job. The monitor reads that
object first; a pushed file is at most a ``response_ref`` beside it.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from hive import repos  # noqa: E402
from hive.cp import upstream  # noqa: E402
from hive.workers import upstream_monitor as mon  # noqa: E402

NOW = 1_800_000_000.0
REPO = "zeroclaw-labs/zeroclaw"
URL = f"https://github.com/{REPO}/pull/12220"
ANSWER = {
    "action": "reply",
    "why": "the maintainer asked for a rebase and a test",
    "reply_draft": "Rebased on main and added the regression test; please take another look.",
    "code_plan": "",
    "close_reason": "",
}


@pytest.fixture(autouse=True)
def _catalog(tmp_path, monkeypatch):
    path = tmp_path / "repos.json"
    path.write_text(json.dumps({"repos": [{"id": "zeroclaw", "owner": "zeroclaw-labs"}]}))
    monkeypatch.setenv("HIVE_REPO_CATALOG", str(path))
    repos.load_catalog(path, force=True)


def _row():
    return {"job_id": f"external:{REPO}#12220", "url": URL, "repo": REPO, "number": 12220}


def _spec():
    return mon.response_spec(_row(), reason="upstream_comment:m", action="respond", brief="please rebase")


# ── the brief ────────────────────────────────────────────────────────────


def test_the_brief_requires_the_answer_as_the_job_result():
    text = _spec()["description"]
    assert "READ-ONLY" in text
    assert "job result" in text and "result.deliverable" in text and "final message" in text
    for key in ("action", "why", "reply_draft", "code_plan", "close_reason"):
        assert f'"{key}"' in text


def test_the_brief_forbids_writing_the_answer_to_a_file_or_pushing_it():
    text = _spec()["description"]
    lowered = text.lower()
    assert "never write" in lowered and "file" in lowered
    assert "commit" in lowered and "push" in lowered
    assert "triage_wrote_code" in text, "the brief names the failure the worker records"


# ── the result reader: a deliverable object fills the row ────────────────


def _worker_done_result(deliverable, **extra):
    """The shape the worker reports for a clean read-only triage run: no commits, no branch, the object."""
    return {
        "via": "hive_worker",
        "driver": "zeroclaw",
        "kind": "triage:upstream-response",
        "exit_code": 0,
        "elapsed_s": 212.0,
        "commits": [],
        "files_changed": [],
        "tracked_worktree_clean": True,
        "untracked_files": [],
        "pushed": True,
        "remote_verified": True,
        "deliverable": deliverable,
        "deliverable_text": json.dumps(deliverable) if isinstance(deliverable, dict) else str(deliverable),
        "tail": 'log line\n{"action": "wait", "why": "stale tail object", "reply_draft": ""}\nmore log\n',
        **extra,
    }


def _bus_job(job_id, status, *, result):
    return {
        "id": job_id,
        "status": status,
        "kind": mon.RESPONSE_KIND,
        "repo": "zeroclaw",
        "description": f"Upstream PR {URL} ({REPO}#12220) needs attention: x.",
        "result": result,
        "ended_at": NOW - 100.0,
    }


def test_the_deliverable_object_wins_over_any_object_in_the_tail():
    result = _worker_done_result(ANSWER)
    assert mon.parse_response_answer(result) == ANSWER
    assert mon.response_ref(result) is None, "nothing was pushed, so there is no file to point at"


def test_a_deliverable_with_a_differently_cased_action_is_still_the_answer():
    result = _worker_done_result({**ANSWER, "action": " Reply "})
    assert mon.parse_response_answer(result)["reply_draft"] == ANSWER["reply_draft"]


def _record(tmp_path, jobs):
    import aiosqlite

    async def go():
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            conn.row_factory = aiosqlite.Row
            await upstream.mark_submitted(conn, job_id=_row()["job_id"], url=URL, repo=REPO, number=12220, now=NOW)
            rows = await upstream.all_rows(conn)
            written = await mon.record_responses(conn, rows, jobs, now=NOW)
            await conn.commit()
            return written, await upstream.all_rows(conn)

    return asyncio.run(go())


def test_a_worker_shaped_done_row_fills_the_panel_from_the_deliverable(tmp_path):
    job = _bus_job("j-done", "done", result=json.dumps(_worker_done_result(ANSWER)))
    written, rows = _record(tmp_path, [job])
    assert written == 1
    row = rows[0]
    assert row["response_job_id"] == "j-done"
    assert row["recommended_action"] == "reply"
    assert row["reply_draft"] == ANSWER["reply_draft"] and row["why"] == ANSWER["why"]
    assert row["response_ref"] is None
    panel = upstream.panel_rows(rows, now=NOW)[0]
    assert panel["recommended_action"] == "reply" and panel["reply_draft"] == ANSWER["reply_draft"]


def test_a_failed_triage_wrote_code_row_is_not_recorded_as_the_answer(tmp_path):
    """The worker now fails such a run; the panel keeps waiting for a clean one."""
    result = {**_worker_done_result(ANSWER), "failure_reason": "triage_wrote_code", "files_changed": ["docs/x.md"]}
    written, rows = _record(tmp_path, [_bus_job("j-failed", "failed", result=json.dumps(result))])
    assert written == 0
    assert rows[0]["response_job_id"] is None
