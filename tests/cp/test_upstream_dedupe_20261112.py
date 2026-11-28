"""The upstream monitor fires once per new upstream event, never once per poll (2026-11-12).

Live evidence: twelve ``triage:upstream-response`` jobs for two PRs in one night, ``rework_count``
7 and 14, with the stored activity slot holding a REVIEW id. Two defects:

* an unchanged PR's verdict carried an EMPTY activity state, and the store wrote that empty string
  over the tokens it had (``update_poll`` only skips ``None``), so every second poll started from
  nothing and fired again;
* one ``id`` slot compared GitHub review ids with issue-comment ids, two unrelated sequences.

Now every kind has its own channel (``review_id``, ``comment_id``, ``ci``, ``conflict``), every
verdict carries the full state, a legacy single ``id`` is re-baselined without firing, response jobs
dedupe against an OPEN job for the same PR, and a finished response job's answer is recorded on the
PR row for the panel.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from test_upstream_monitor_20261105 import FakeClient, _pr  # noqa: E402

from hive import repos  # noqa: E402
from hive.cp import upstream  # noqa: E402
from hive.workers import upstream_monitor as mon  # noqa: E402

AUTHOR = "jperlow"
NOW = 1_800_000_000.0
REPO = "zeroclaw-labs/zeroclaw"
URL = f"https://github.com/{REPO}/pull/12220"
REVIEW_ID = 6623024192  # a real review id: the one the live row held
COMMENT_ID = 4000000001  # issue-comment ids are a separate, lower sequence


@pytest.fixture(autouse=True)
def _catalog(tmp_path, monkeypatch):
    path = tmp_path / "repos.json"
    path.write_text(json.dumps({"repos": [{"id": "zeroclaw", "owner": "zeroclaw-labs"}]}))
    monkeypatch.setenv("HIVE_REPO_CATALOG", str(path))
    repos.load_catalog(path, force=True)


def _review(rid, state, *, login="maintainer", when="2026-11-10T10:00:00Z"):
    return {
        "id": rid,
        "state": state,
        "user": {"login": login, "type": "User"},
        "body": "split this",
        "submitted_at": when,
    }


def _comment(cid, *, login="maintainer", body="please rebase", when="2026-11-11T10:00:00Z"):
    return {"id": cid, "user": {"login": login, "type": "User"}, "body": body, "created_at": when}


def _thread(comments, reviews):
    # the fake matches the first needle found in the path: the sub-resources go before the PR itself
    return FakeClient(
        {
            "/comments": comments,
            "/reviews": reviews,
            "/check-runs": {"check_runs": []},
            "/pulls/12220": _pr(html_url=URL),
        }
    )


def _row():
    return {"job_id": f"external:{REPO}#12220", "url": URL, "repo": REPO, "number": 12220}


# ── the verdict keeps review and comment ids apart ───────────────────────


def test_a_changes_requested_review_and_a_lower_comment_id_fire_once():
    """The live shape: a review id (6.6e9) above a maintainer comment id (4.0e9) that is NEWER in time."""
    reviews = [_review(REVIEW_ID, "CHANGES_REQUESTED")]
    comments = [_comment(COMMENT_ID)]
    first = mon.evaluate(pr=_pr(), comments=comments, reviews=reviews, author=AUTHOR)
    assert first.rework_reason is not None
    state = mon.activity_state(first.activity_state)
    assert state == {"review_id": str(REVIEW_ID), "comment_id": str(COMMENT_ID)}, state
    second = mon.evaluate(
        pr=_pr(), comments=comments, reviews=reviews, author=AUTHOR, last_activity_id=first.activity_state
    )
    assert second.rework_reason is None, second
    assert second.activity_state == first.activity_state, "an unchanged thread leaves the tokens alone"
    third = mon.evaluate(
        pr=_pr(), comments=comments, reviews=reviews, author=AUTHOR, last_activity_id=second.activity_state
    )
    assert third.rework_reason is None and third.activity_state == first.activity_state


def test_a_quiet_verdict_still_carries_the_full_state():
    """The wipe: the ``open`` verdict used to carry an empty state, and the store wrote it."""
    seen = mon.next_activity_state(None, review_id=REVIEW_ID, comment_id=COMMENT_ID)
    decision = mon.evaluate(
        pr=_pr(),
        comments=[_comment(COMMENT_ID)],
        reviews=[_review(REVIEW_ID, "CHANGES_REQUESTED")],
        author=AUTHOR,
        last_activity_id=seen,
    )
    assert decision.state == "open" and decision.rework_reason is None
    assert mon.activity_state(decision.activity_state) == mon.activity_state(seen)


def test_a_new_comment_after_the_review_fires_once_more():
    reviews = [_review(REVIEW_ID, "CHANGES_REQUESTED")]
    seen = mon.next_activity_state(None, review_id=REVIEW_ID, comment_id=COMMENT_ID)
    newer = [_comment(COMMENT_ID), _comment(COMMENT_ID + 5, body="any news?", when="2026-11-12T10:00:00Z")]
    decision = mon.evaluate(pr=_pr(), comments=newer, reviews=reviews, author=AUTHOR, last_activity_id=seen)
    assert decision.rework_reason == "upstream_comment:maintainer"
    assert decision.activity_id == str(COMMENT_ID + 5)
    assert mon.activity_state(decision.activity_state)["comment_id"] == str(COMMENT_ID + 5)
    again = mon.evaluate(
        pr=_pr(), comments=newer, reviews=reviews, author=AUTHOR, last_activity_id=decision.activity_state
    )
    assert again.rework_reason is None


def test_the_newest_maintainer_word_is_by_time_not_by_raw_id():
    """A comment id is never "older" than a review id just because the number is lower."""
    reviews = [_review(REVIEW_ID, "COMMENTED", when="2026-11-10T10:00:00Z")]
    comments = [_comment(COMMENT_ID, body="lgtm", when="2026-11-11T10:00:00Z")]
    activity = mon.newest_activity(comments, reviews, author=AUTHOR)
    assert activity is not None and activity.kind == "comment" and activity.approval is True


def test_the_channels_never_cross():
    state = mon.activity_state(mon.next_activity_state(None, review_id=REVIEW_ID))
    assert mon._new_id(state, "comment_id", COMMENT_ID) is True, "no comment seen yet: a comment is new"
    assert mon._new_id(state, "review_id", REVIEW_ID) is False
    assert mon._new_id(state, "review_id", REVIEW_ID + 1) is True
    assert mon._new_id(state, "review_id", REVIEW_ID - 1) is False


# ── the legacy single id is re-baselined, never fired ────────────────────


def test_a_legacy_id_slot_is_rebaselined_without_firing():
    legacy = json.dumps({"id": str(REVIEW_ID)})
    reviews = [_review(REVIEW_ID, "CHANGES_REQUESTED")]
    comments = [_comment(COMMENT_ID)]
    decision = mon.evaluate(pr=_pr(), comments=comments, reviews=reviews, author=AUTHOR, last_activity_id=legacy)
    assert decision.rework_reason is None and decision.rebaselined is True
    state = mon.activity_state(decision.activity_state)
    assert "id" not in state
    assert state == {"review_id": str(REVIEW_ID), "comment_id": str(COMMENT_ID)}
    after = mon.evaluate(
        pr=_pr(), comments=comments, reviews=reviews, author=AUTHOR, last_activity_id=decision.activity_state
    )
    assert after.rework_reason is None and after.rebaselined is False


def test_a_legacy_slot_keeps_its_ci_and_conflict_tokens():
    legacy = json.dumps({"id": "6184163801", "ci": "ci:abc"})
    checks = [{"name": "build", "conclusion": "failure"}]
    pr = _pr(head={"sha": "abc"})
    decision = mon.evaluate(pr=pr, checks=checks, author=AUTHOR, last_activity_id=legacy)
    assert decision.rework_reason is None, "the same failing head never fires twice, legacy slot or not"
    assert mon.activity_state(decision.activity_state).get("ci") == "ci:abc"


def test_a_bare_number_is_a_legacy_slot_too():
    decision = mon.evaluate(pr=_pr(), comments=[_comment(11)], author=AUTHOR, last_activity_id="11")
    assert decision.rework_reason is None and decision.rebaselined is True


# ── the pass: same PR twice, one job, stable tokens ──────────────────────


def _poll_twice(tmp_path, client, *, open_jobs=None):
    import aiosqlite

    submitted = []

    async def go():
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            conn.row_factory = aiosqlite.Row
            await upstream.mark_submitted(conn, job_id=_row()["job_id"], url=URL, repo=REPO, number=12220, now=NOW)
            await conn.commit()
            states = []
            for tick in (0.0, 1200.0):
                await mon.poll_all(
                    conn,
                    client=client,
                    now=NOW + tick,
                    submit=lambda spec: submitted.append(spec) or {"id": f"job-{len(submitted)}"},
                    jobs=open_jobs,
                )
                row = await upstream.get(conn, _row()["job_id"])
                states.append(row)
            return states

    return asyncio.run(go()), submitted


def test_polling_an_unchanged_pr_twice_submits_one_job_and_keeps_the_tokens(tmp_path):
    client = _thread([_comment(COMMENT_ID)], [_review(REVIEW_ID, "CHANGES_REQUESTED")])
    (first, second), submitted = _poll_twice(tmp_path, client)
    assert len(submitted) == 1, [s.get("description", "")[:80] for s in submitted]
    assert submitted[0]["kind"] == "triage:upstream-response"
    assert first["rework_count"] == 1 and second["rework_count"] == 1
    assert first["last_activity_id"] == second["last_activity_id"]
    assert mon.activity_state(second["last_activity_id"]) == {
        "review_id": str(REVIEW_ID),
        "comment_id": str(COMMENT_ID),
    }
    assert second["action"] == "respond", "the standing answer stays on the row without a second job"


def test_a_legacy_live_row_polls_without_a_new_job(tmp_path):
    """The two live rows: ``{"id": "<review id>"}`` and rework_count already in double digits."""
    import aiosqlite

    client = _thread([_comment(COMMENT_ID)], [_review(REVIEW_ID, "CHANGES_REQUESTED")])
    submitted = []

    async def go():
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            conn.row_factory = aiosqlite.Row
            await upstream.mark_submitted(conn, job_id=_row()["job_id"], url=URL, repo=REPO, number=12220, now=NOW)
            await conn.execute(
                "UPDATE upstream_prs SET last_activity_id=?, rework_count=14 WHERE job_id=?",
                (json.dumps({"id": str(REVIEW_ID)}), _row()["job_id"]),
            )
            await conn.commit()
            for tick in (0.0, 1200.0, 2400.0):
                await mon.poll_all(
                    conn, client=client, now=NOW + tick, submit=lambda s: submitted.append(s) or {"id": "x"}
                )
            return await upstream.get(conn, _row()["job_id"])

    row = asyncio.run(go())
    assert submitted == []
    assert row["rework_count"] == 14
    assert mon.activity_state(row["last_activity_id"]) == {"review_id": str(REVIEW_ID), "comment_id": str(COMMENT_ID)}


# ── response jobs dedupe against an open job for the same PR ─────────────


def _bus_job(job_id, status, *, number=12220, kind="triage:upstream-response", result=None):
    return {
        "id": job_id,
        "status": status,
        "kind": kind,
        "repo": "zeroclaw",
        "description": f"Upstream PR https://github.com/{REPO}/pull/{number} ({REPO}#{number}) needs attention: x.",
        "result": result,
        "ended_at": NOW - 100.0,
    }


def test_open_response_jobs_are_indexed_by_pr():
    jobs = [
        _bus_job("j-open", "running"),
        _bus_job("j-done", "done", number=10687),
        _bus_job("j-review", "needs-review", number=10687),
        _bus_job("j-cancelled", "cancelled", number=777),
        _bus_job("j-other-kind", "queued", number=778, kind="build:zeroclaw"),
    ]
    index = mon.open_response_index(jobs)
    assert index == {f"{REPO}#12220": "j-open", f"{REPO}#10687": "j-review"}


def test_a_pr_with_an_open_response_job_gets_no_second_job(tmp_path):
    client = _thread([_comment(COMMENT_ID)], [_review(REVIEW_ID, "CHANGES_REQUESTED")])
    (first, _second), submitted = _poll_twice(tmp_path, client, open_jobs=[_bus_job("j-open", "offered")])
    assert submitted == []
    assert first["rework_count"] == 0, "nothing was filed, so nothing was sent back"


def test_poll_one_reports_the_open_job_it_deduped_against():
    client = _thread([_comment(COMMENT_ID)], [])
    out = mon.poll_one(
        _row(), client=client, now=NOW, submit=lambda s: {"id": "new"}, open_responses={f"{REPO}#12220": "j-open"}
    )
    assert out.get("deduped") == "j-open" and "submitted" not in out


def test_the_response_spec_carries_an_idempotency_key_per_pr_and_event():
    spec = mon.response_spec(_row(), reason="upstream_comment:m", action="respond", brief="b", activity_id="42")
    assert spec["idempotency_key"] == f"upstream-response:{REPO}#12220:42"


# ── a finished response job's answer reaches the PR row and the panel ────

ANSWER = {
    "action": "reply",
    "why": "the maintainer asked for a rebase and a test",
    "reply_draft": "Rebased on main and added the regression test; please take another look.",
    "code_plan": "",
    "close_reason": "",
}

REAL_DONE_RESULT = {
    "via": "hive_worker",
    "driver": "zeroclaw",
    "kind": "triage:upstream-response",
    "exit_code": 0,
    "elapsed_s": 734.5,
    "tail": (
        '  "resolved": true,\n  "task": "Upstream PR https://github.com/zeroclaw-labs/zeroclaw/pull/12220 '
        "(zeroclaw-labs/zeroclaw#12220) needs attention. Answer with one JSON object: "
        '{\\"action\\": \\"reply\\" | \\"code_change\\" | \\"close\\" | \\"wait\\", \\"why\\": \\"...\\"}",\n'
        '  "total_cost_usd": 0.0\n}\n{"component":"zoder","level":"INFO","message":"left shared daemon running"}\n'
    ),
    "files_changed": ["docs/pr-triage/12220.md"],
    "branch": "triage/pr-12220-reply",
    "remote_ref": "refs/heads/triage/pr-12220-reply",
    "head_sha": "eb27b349e8dc7da277227f3858f6ce81fd239df7",
    "pushed": True,
    "deliverable": None,
    "loop_result": {"teardown": {"final_verdict": "approve", "iterations": 1}, "verdicts": ["approve"]},
}


def test_the_answer_is_found_in_a_deliverable_or_the_tail():
    assert mon.parse_response_answer({"deliverable": json.dumps(ANSWER)}) == ANSWER
    assert mon.parse_response_answer({"deliverable": ANSWER}) == ANSWER
    tail = 'log line\n{"action": "wait", "why": "approved, awaiting merge", "reply_draft": ""}\nmore'
    assert mon.parse_response_answer({"tail": tail})["action"] == "wait"
    assert mon.parse_response_answer(REAL_DONE_RESULT) is None, "the task text's schema sketch is not an answer"
    assert mon.parse_response_answer({"tail": '{"action": "nonsense"}'}) is None


def test_a_real_done_row_records_where_the_answer_was_written():
    ref = mon.response_ref(REAL_DONE_RESULT)
    assert ref == "refs/heads/triage/pr-12220-reply@eb27b349e8dc: docs/pr-triage/12220.md"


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


def test_a_done_response_job_with_an_answer_lands_on_the_row_and_the_panel(tmp_path):
    job = _bus_job("j-done", "done", result=json.dumps({**REAL_DONE_RESULT, "deliverable": json.dumps(ANSWER)}))
    written, rows = _record(tmp_path, [job])
    assert written == 1
    row = rows[0]
    assert row["response_job_id"] == "j-done"
    assert row["recommended_action"] == "reply"
    assert row["reply_draft"] == ANSWER["reply_draft"] and row["why"] == ANSWER["why"]
    panel = upstream.panel_rows(rows, now=NOW)[0]
    assert panel["recommended_action"] == "reply" and panel["reply_draft"] == ANSWER["reply_draft"]
    assert panel["response_job_id"] == "j-done" and panel["response_ref"] == mon.response_ref(REAL_DONE_RESULT)


def test_a_real_done_row_without_a_parseable_answer_still_points_at_the_file(tmp_path):
    written, rows = _record(tmp_path, [_bus_job("j-done", "done", result=json.dumps(REAL_DONE_RESULT))])
    assert written == 1
    row = rows[0]
    assert row["recommended_action"] is None and row["reply_draft"] is None
    assert row["response_ref"] == "refs/heads/triage/pr-12220-reply@eb27b349e8dc: docs/pr-triage/12220.md"
    assert row["response_job_id"] == "j-done"


def test_the_newest_finished_job_wins_and_an_unchanged_one_is_not_rewritten(tmp_path):
    older = _bus_job("j-old", "done", result=json.dumps({"deliverable": json.dumps({**ANSWER, "action": "wait"})}))
    older["ended_at"] = NOW - 5000.0
    newer = _bus_job("j-new", "done", result=json.dumps({"deliverable": json.dumps(ANSWER)}))
    written, rows = _record(tmp_path, [older, newer])
    assert written == 1 and rows[0]["response_job_id"] == "j-new" and rows[0]["recommended_action"] == "reply"
    import aiosqlite

    async def again():
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            conn.row_factory = aiosqlite.Row
            return await mon.record_responses(conn, await upstream.all_rows(conn), [older, newer], now=NOW + 1)

    assert asyncio.run(again()) == 0


def test_the_pass_records_responses_from_the_jobs_it_was_given(tmp_path):
    client = _thread([], [])
    job = _bus_job("j-done", "done", result=json.dumps({"deliverable": json.dumps(ANSWER)}))
    (_first, second), submitted = _poll_twice(tmp_path, client, open_jobs=[job])
    assert submitted == []
    assert second["recommended_action"] == "reply" and second["response_job_id"] == "j-done"


# ── the legacy slot re-baselines EVERY channel, ci and conflict included ────────


def test_a_legacy_slot_does_not_fire_on_a_ci_or_conflict_token_it_never_held():
    """Live, first poll after deploy (10:45Z 2026-11-12): the two legacy rows each filed one job,
    ``upstream_ci_failing`` and ``upstream_merge_conflict``, because the single-id slot held no ci/conflict
    token and the legacy guard only covered the review and comment channels. Both events were old."""
    legacy = json.dumps({"id": str(REVIEW_ID)})
    checks = [{"name": "build", "conclusion": "failure"}]
    pr = _pr(head={"sha": "abc"}, base={"sha": "def"}, mergeable=False)
    first = mon.evaluate(pr=pr, checks=checks, author=AUTHOR, last_activity_id=legacy)
    assert first.rework_reason is None and first.rebaselined is True, first
    state = mon.activity_state(first.activity_state)
    assert state["ci"] == "ci:abc" and state["conflict"] == "conflict:def" and "id" not in state
    second = mon.evaluate(pr=pr, checks=checks, author=AUTHOR, last_activity_id=first.activity_state)
    assert second.rework_reason is None and second.rebaselined is False
    moved = _pr(head={"sha": "beef"}, base={"sha": "def"}, mergeable=False)
    third = mon.evaluate(pr=moved, checks=checks, author=AUTHOR, last_activity_id=first.activity_state)
    assert third.rework_reason == "upstream_ci_failing", "a new failing head is a new event"


def test_a_legacy_live_row_with_failing_checks_and_a_conflict_files_nothing(tmp_path):
    import aiosqlite

    checks = {"check_runs": [{"name": "build", "conclusion": "failure"}]}
    client = FakeClient(
        {
            "/comments": [_comment(COMMENT_ID)],
            "/reviews": [_review(REVIEW_ID, "CHANGES_REQUESTED")],
            "/check-runs": checks,
            "/pulls/12220": _pr(html_url=URL, head={"sha": "abc"}, base={"sha": "def"}, mergeable=False),
        }
    )
    submitted = []

    async def go():
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            conn.row_factory = aiosqlite.Row
            await upstream.mark_submitted(conn, job_id=_row()["job_id"], url=URL, repo=REPO, number=12220, now=NOW)
            await conn.execute(
                "UPDATE upstream_prs SET last_activity_id=?, rework_count=14 WHERE job_id=?",
                (json.dumps({"id": str(REVIEW_ID)}), _row()["job_id"]),
            )
            await conn.commit()
            for tick in (0.0, 1200.0):
                await mon.poll_all(
                    conn, client=client, now=NOW + tick, submit=lambda s: submitted.append(s) or {"id": "x"}
                )
            return await upstream.get(conn, _row()["job_id"])

    row = asyncio.run(go())
    assert submitted == [], [s["description"][:90] for s in submitted]
    assert row["rework_count"] == 14
    state = mon.activity_state(row["last_activity_id"])
    assert state["ci"] == "ci:abc" and state["conflict"] == "conflict:def"
    assert row["action"] == "respond", "the standing answer still tells the operator what to do"
