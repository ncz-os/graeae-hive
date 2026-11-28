"""Upstream PR actions: respond / close / ping / wait / done, and the response triage job (2026-11-11)."""

from __future__ import annotations

import asyncio
import json

import pytest

from hive import repos
from hive.cp import upstream
from hive.workers import upstream_monitor as mon

AUTHOR = "perlowja"
NOW = 1_800_000_000.0
DAY = 86400.0
URL = "https://github.com/singularityos-lab/desktop/pull/7"


@pytest.fixture(autouse=True)
def _catalog(tmp_path, monkeypatch):
    """The response job names the registered repo of the PR's project (2026-11-11): a catalog that maps it."""
    path = tmp_path / "repos.json"
    path.write_text(
        json.dumps({"repos": [{"id": "singularity-desktop", "github": {"full_name": "singularityos-lab/desktop"}}]})
    )
    monkeypatch.setenv("HIVE_REPO_CATALOG", str(path))
    repos.load_catalog(path, force=True)


def _iso(epoch):
    import datetime

    return datetime.datetime.fromtimestamp(epoch, datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _pr(**extra):
    pr = {
        "state": "open",
        "merged_at": None,
        "mergeable": True,
        "user": {"login": AUTHOR},
        "html_url": URL,
        "updated_at": _iso(NOW - DAY),
    }
    pr.update(extra)
    return pr


def _c(cid, login, body, age_days):
    return {"id": cid, "user": {"login": login, "type": "User"}, "body": body, "created_at": _iso(NOW - age_days * DAY)}


def _action(pr, comments=(), reviews=(), ci=False):
    decision = mon.evaluate(pr=pr, comments=comments, reviews=reviews, author=AUTHOR)
    return mon.next_action(decision, pr=pr, comments=comments, reviews=reviews, ci_failing=ci, author=AUTHOR, now=NOW)


def test_maintainer_with_the_last_word_needs_a_response():
    action, reason, _ = _action(_pr(), comments=[_c(1, "mirko", "please split this", 2)])
    assert action == "respond" and "mirko" in reason


def test_our_reply_after_the_maintainer_waits():
    comments = [_c(1, "mirko", "please split this", 3), _c(2, AUTHOR, "done, split in two", 1)]
    assert _action(_pr(), comments=comments)[0] == "wait"


def test_close_words_from_a_maintainer_suggest_close():
    action, reason, _ = _action(_pr(), comments=[_c(1, "mirko", "This is superseded by #12.", 1)])
    assert action == "close" and "superseded" in reason


def test_our_own_close_words_do_not_close():
    assert _action(_pr(), comments=[_c(1, AUTHOR, "superseded by #12, will rebase", 1)])[0] != "close"


def test_stale_pr_is_a_ping():
    action, reason, _ = _action(_pr(updated_at=_iso(NOW - 40 * DAY)))
    assert action == "ping" and "40 days" in reason


def test_merged_and_closed_are_done():
    assert _action(_pr(merged_at=_iso(NOW)))[0] == "done"
    assert _action(_pr(state="closed"))[0] == "done"


def test_conflict_and_ci_need_a_response():
    assert _action(_pr(mergeable=False))[0] == "respond"
    assert _action(_pr(), ci=True)[0] == "respond"


def test_approval_waits_for_merge():
    review = {"id": 5, "state": "APPROVED", "user": {"login": "mirko"}, "body": "", "submitted_at": _iso(NOW - DAY)}
    assert _action(_pr(), reviews=[review])[0] == "wait"


def test_external_pr_gets_a_read_only_triage_job_not_a_continuation():
    row = {
        "job_id": "external:singularityos-lab/desktop#7",
        "url": URL,
        "repo": "singularityos-lab/desktop",
        "number": 7,
    }
    spec = mon.response_spec(row, reason="upstream_comment:mirko", action="respond", brief="please split this")
    assert spec["kind"] == "triage:upstream-response"
    assert spec["repo"] == "singularity-desktop"
    assert "parent_job_id" not in spec
    assert mon.UNTRUSTED_PREFIX in spec["description"] and "Never comment" in spec["description"]


class _Client:
    def __init__(self, pr, comments):
        self.pr, self.comments = pr, comments

    def get(self, path, *, etag=""):
        if path.endswith("/comments"):
            return 200, "", self.comments
        if path.endswith("/reviews"):
            return 200, "", []
        if "/check-runs" in path:
            return 200, "", {"check_runs": []}
        return 200, "e1", self.pr


def test_poll_one_routes_external_rework_to_the_triage_job():
    row = {
        "job_id": "external:singularityos-lab/desktop#7",
        "url": URL,
        "repo": "singularityos-lab/desktop",
        "number": 7,
    }
    sent = []
    client = _Client(_pr(head={"sha": "abc"}), [_c(9, "mirko", "needs a test", 1)])
    out = mon.poll_one(row, client=client, now=NOW, submit=sent.append, mark_done=lambda _id: None)
    assert out["action"] == "respond"
    assert len(sent) == 1 and sent[0]["kind"] == "triage:upstream-response"


def test_poll_one_never_marks_an_external_row_done_through_the_bus():
    row = {
        "job_id": "external:singularityos-lab/desktop#7",
        "url": URL,
        "repo": "singularityos-lab/desktop",
        "number": 7,
    }
    called = []
    mon.poll_one(row, client=_Client(_pr(merged_at=_iso(NOW)), []), now=NOW, mark_done=called.append)
    assert called == []


def test_action_columns_round_trip_and_reach_the_panel(tmp_path):
    import aiosqlite

    async def go():
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            conn.row_factory = aiosqlite.Row
            await upstream.mark_submitted(
                conn, job_id="external:r#1", url=URL, repo="r", number=1, state="open", now=NOW
            )
            await upstream.update_poll(
                conn,
                job_id="external:r#1",
                last_checked=NOW,
                action="close",
                action_reason="why",
                activity_at=NOW - DAY,
            )
            await conn.commit()
            return await upstream.all_rows(conn)

    rows = asyncio.run(go())
    panel = upstream.panel_rows(rows, now=NOW)
    assert panel[0]["action"] == "close" and panel[0]["action_reason"] == "why"


def test_a_304_on_a_waiting_row_goes_stale_with_time(tmp_path):
    import aiosqlite

    async def go():
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            conn.row_factory = aiosqlite.Row
            await upstream.mark_submitted(conn, job_id="j", url=URL, repo="r", number=1, state="open", now=NOW)
            row = {"job_id": "j", "action": "wait", "activity_at": NOW - 45 * DAY}
            await mon.apply_result(conn, row, {"job_id": "j", "unchanged": True, "etag": "e"}, now=NOW)
            await conn.commit()
            return await upstream.all_rows(conn)

    assert asyncio.run(go())[0]["action"] == "ping"


def test_an_answered_thread_files_no_response_job():
    row = {
        "job_id": "external:singularityos-lab/desktop#7",
        "url": URL,
        "repo": "singularityos-lab/desktop",
        "number": 7,
    }
    sent = []
    comments = [_c(9, "mirko", "needs a test", 3), _c(10, AUTHOR, "added the test", 1)]
    out = mon.poll_one(row, client=_Client(_pr(head={"sha": "abc"}), comments), now=NOW, submit=sent.append)
    assert out["action"] == "wait" and sent == [] and "submitted" not in out
