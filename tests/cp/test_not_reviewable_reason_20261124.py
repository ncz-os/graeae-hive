"""The dispatch names WHY it made no review child; the 409 detail stays ``not_reviewable``.

Punchlist J1/J13 (2026-11-24): ``dispatch_needs_review`` has many return-None branches
(status not allowed, triage row, never-reviewed row, protected row, re-review still running,
evidence already covering the head, empty-diff closure, gate dispositions). The reviewer loop
could not tell them apart and re-submitted every row every tick. The dispatch now fills a
``block_reason`` dict with one of ``BLOCK_REASONS``, the endpoint carries it in the
``X-Review-Block-Reason`` header AND a top-level ``reason`` body field, the HTTP client reads
either, and the live handler records ``not_reviewable:<cause>``. The executor then treats an
``already_covered`` / ``rereview_running`` refusal as a cooldown: inside the refusal window the
row is NOT re-submitted (the recorded refusal is read back from the decision store).
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import tempfile
import time
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from starlette.exceptions import HTTPException as StarletteHTTPException

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus import app as bus_app
from hive.bus.domain import review_dispatch, review_intent
from hive.bus.routers import admin as admin_router
from hive.cp import bus_client, live_executor, live_reviewer  # noqa: F401  (live_reviewer registers the handlers)
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
ROUTE = "cerberus-reviewer"
AUTHOR_MODEL = "qwen38"
HEAD = "a" * 40
OLDER = "b" * 40


def _reserve_returning(value):
    async def reserve(tx, key, child_id, *, requeue=False, verification=False, base=review_intent.NO_GATE):
        return value

    return reserve


def _disposition_returning(state):
    async def disposition(tx, key, refusal):
        return {"state": state, "reason": f"gate: {state}"}

    return disposition


class DispatchReasonTests(unittest.IsolatedAsyncioTestCase):
    """One test per return-None branch: the dispatch types the refusal it makes."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "dispatch.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id="job-1", *, status="needs-review", kind="fix:test", result=None, repo=None, branch=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, head_branch, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (job_id, "urn:submitter", kind, status, time.time(), AUTHOR_MODEL, repo, branch,
                 json.dumps(result) if result is not None else None),
            )
            await tx.commit()
        return job_id

    async def _child(self, child_id, parent, *, status="running", kind="review:fix:test"):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at) VALUES (?, ?, ?, ?, ?, ?)",
                (child_id, "urn:doctor", parent, kind, status, time.time()),
            )
            await tx.commit()

    async def _dispatch(self, job_id="job-1", **kwargs):
        block: dict = {}
        async with self.repo.connection() as tx:
            child = await review_dispatch.dispatch_needs_review(
                tx, self.repo, job_id, now=time.time(), block_reason=block, **kwargs
            )
            await tx.commit()
        return child, block

    async def _result_of(self, job_id="job-1"):
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", (job_id,)) as cur:
                row = await cur.fetchone()
        return row[0], json.loads(row[1]) if row[1] else {}

    async def test_status_not_reviewable(self):
        await self._job(status="running")
        child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "status_not_reviewable")

    async def test_missing_row_is_status_not_reviewable(self):
        child, block = await self._dispatch("no-such-job")
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "status_not_reviewable")

    async def test_triage_row(self):
        await self._job(kind="triage:upstream-response")
        child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "triage_row")

    async def test_never_reviewed(self):
        await self._job(kind="review:fix:test")  # a review child is evidence, never work
        child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "never_reviewed")

    async def test_protected_row(self):
        await self._job(result={"failure_reason": "dlq_protected"})
        child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "protected_row")

    async def test_rereview_running(self):
        await self._job(result={
            "head_sha": HEAD,
            "review_evidence": {"reviewed_head": OLDER},
            "re_review_head": HEAD,
            "auto_review_job_id": "marker-1",
        })
        await self._child("marker-1", "job-1", status="running")
        child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "rereview_running")

    async def test_already_covered(self):
        await self._job(result={"head_sha": HEAD, "review_evidence": {"reviewed_head": HEAD, "verdict": "approve"}})
        child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "already_covered")

    async def test_empty_diff_closed(self):
        await self._job(result={"head_sha": HEAD, "commits": [], "files_changed": []})
        child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "empty_diff_closed")
        status, result = await self._result_of()
        self.assertEqual(status, "done")  # the closure is committed, not just the refusal
        self.assertTrue(result.get("closure_evidence"))

    async def test_head_unresolved(self):
        await self._job(result={"head_sha": "abc123"}, repo="graeae-hive", branch="hv/example-work")

        async def no_tip(project, repo, branch, result, recorded=None):
            return ""

        with mock.patch.object(review_intent, "delivery_head", no_tip):
            child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "head_unresolved")

    async def test_gate_dispositions_read_the_rows_intent_state(self):
        """The terminal gate branch reads result.review_intent.state back (and doctor_reason)."""
        cases = {
            "invalid_base": "invalid_base",
            "head_moved": "head_moved",
            "head_unresolved": "head_unresolved",
            "empty_diff": "empty_diff_closed",
            "protected_head": "protected_row",
            "pending": "pending_gate",
            "facts_unavailable": "pending_gate",
            "base_missing": "pending_gate",
            "branch_missing": "pending_gate",
            "needs_rebase": "pending_gate",
            "invalid_ref": "pending_gate",
            review_intent.EXHAUSTED: "pending_gate",
        }
        for state, expected in cases.items():
            with self.subTest(state=state):
                job_id = f"job-{state}"
                await self._job(job_id, result={"head_sha": HEAD}, repo="graeae-hive", branch="hv/example-work")
                with mock.patch.object(review_intent, "reserve", _reserve_returning(state)), mock.patch.object(
                    review_intent, "disposition", _disposition_returning(state)
                ):
                    child, block = await self._dispatch(job_id)
                self.assertIsNone(child)
                self.assertEqual(block["reason"], expected)
                self.assertIn(block["reason"], review_dispatch.BLOCK_REASONS)
                _status, result = await self._result_of(job_id)
                self.assertEqual(result["review_intent"]["state"], state)
                self.assertTrue(block.get("doctor_reason"))

    async def test_live_sibling_review_is_rereview_running(self):
        await self._job(result={"head_sha": HEAD}, repo="graeae-hive", branch="hv/example-work")

        async def reserve(tx, key, child_id, *, requeue=False, verification=False, base=review_intent.NO_GATE):
            return "live-child-9"  # another parent owns the in-flight review of this identity

        with mock.patch.object(review_intent, "reserve", reserve):
            child, block = await self._dispatch()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "rereview_running")

    async def test_a_created_child_leaves_the_block_dict_empty(self):
        await self._job(result={"head_sha": HEAD})
        child, block = await self._dispatch()
        self.assertTrue(child)
        self.assertEqual(block, {})

    async def test_no_block_dict_keeps_the_old_contract(self):
        await self._job(status="running")
        async with self.repo.connection() as tx:
            child = await review_dispatch.dispatch_needs_review(tx, self.repo, "job-1", now=time.time())
            await tx.commit()
        self.assertIsNone(child)


def test_gate_block_reason_covers_every_gate_state():
    for state in review_intent.GATE_STATES:
        assert review_dispatch.gate_block_reason(state) in review_dispatch.BLOCK_REASONS
    assert review_dispatch.gate_block_reason(None) == "pending_gate"
    assert review_dispatch.gate_block_reason("") == "pending_gate"


class EndpointCompatTests(unittest.IsolatedAsyncioTestCase):
    """Old clients still see 409 ``not_reviewable``; the cause rides in the header."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "endpoint.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id="job-1", *, status="needs-review", kind="fix:test", result=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (job_id, "urn:submitter", kind, status, time.time(), AUTHOR_MODEL, "graeae-hive",
                 json.dumps(result) if result is not None else None),
            )
            await tx.commit()

    async def _submit(self, job_id="job-1"):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id=job_id, reviewer_route=ROUTE, reason="head_match"),
                actor=ACTOR,
            )

    async def test_status_refusal_keeps_detail_and_names_the_cause(self):
        await self._job(status="failed")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "not_reviewable")  # the old client's contract
        self.assertEqual(ctx.exception.headers[admin_router.BLOCK_REASON_HEADER], "status_not_reviewable")

    async def test_already_covered_refusal_keeps_detail_and_names_the_cause(self):
        await self._job(result={"head_sha": HEAD, "review_evidence": {"reviewed_head": HEAD, "verdict": "approve"}})
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "not_reviewable")
        self.assertEqual(ctx.exception.headers[admin_router.BLOCK_REASON_HEADER], "already_covered")

    async def test_triage_refusal_comes_from_the_dispatch(self):
        await self._job(kind="triage:upstream-response")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "not_reviewable")
        self.assertEqual(ctx.exception.headers[admin_router.BLOCK_REASON_HEADER], "triage_row")


class ErrorBodyTests(unittest.TestCase):
    """The app's error handler adds ``reason`` to the body without touching ``detail``."""

    def test_body_carries_detail_and_reason(self):
        exc = StarletteHTTPException(409, "not_reviewable", headers={admin_router.BLOCK_REASON_HEADER: "invalid_base"})
        response = asyncio.run(bus_app._http_exception_handler(None, exc))
        self.assertEqual(response.status_code, 409)
        self.assertEqual(json.loads(bytes(response.body)), {"detail": "not_reviewable", "reason": "invalid_base"})
        self.assertEqual(response.headers.get("x-review-block-reason"), "invalid_base")

    def test_body_without_a_reason_is_unchanged(self):
        exc = StarletteHTTPException(409, "not_reviewable")
        response = asyncio.run(bus_app._http_exception_handler(None, exc))
        self.assertEqual(json.loads(bytes(response.body)), {"detail": "not_reviewable"})

    def test_other_errors_keep_the_framework_shape(self):
        exc = StarletteHTTPException(404, "not_found")
        response = asyncio.run(bus_app._http_exception_handler(None, exc))
        self.assertEqual(response.status_code, 404)
        self.assertEqual(json.loads(bytes(response.body)), {"detail": "not_found"})

    def test_the_wire_shape_through_a_client(self):
        mini = FastAPI()
        mini.add_exception_handler(StarletteHTTPException, bus_app._http_exception_handler)

        @mini.post("/review")
        def review():
            raise HTTPException(409, "not_reviewable", headers={admin_router.BLOCK_REASON_HEADER: "already_covered"})

        answer = TestClient(mini).post("/review")
        self.assertEqual(answer.status_code, 409)
        self.assertEqual(answer.json(), {"detail": "not_reviewable", "reason": "already_covered"})
        self.assertEqual(answer.headers.get("x-review-block-reason"), "already_covered")


def _refusing_opener(body: bytes, headers: dict):
    def opener(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 409, "Conflict", headers, io.BytesIO(body))

    return opener


class HttpClientReasonTests(unittest.TestCase):
    def _client(self, body: bytes, headers: dict):
        return bus_client.HttpBusClient(
            "http://bus.invalid", actor_urn="urn:agent:test:x:1", opener=_refusing_opener(body, headers)
        )

    def test_the_body_reason_wins_over_the_header(self):
        client = self._client(
            b'{"detail": "not_reviewable", "reason": "invalid_base"}',
            {"X-Review-Block-Reason": "pending_gate"},
        )
        with self.assertRaises(bus_client.BusCallError) as err:
            client.submit_review("job", "route", "why")
        self.assertEqual(err.exception.status, 409)
        self.assertEqual(err.exception.detail, "not_reviewable")
        self.assertEqual(err.exception.reason, "invalid_base")

    def test_an_old_bus_header_is_still_read(self):
        client = self._client(b'{"detail": "not_reviewable"}', {"X-Review-Block-Reason": "head_moved"})
        with self.assertRaises(bus_client.BusCallError) as err:
            client.submit_review("job", "route", "why")
        self.assertEqual(err.exception.detail, "not_reviewable")
        self.assertEqual(err.exception.reason, "head_moved")

    def test_no_reason_anywhere_is_empty(self):
        client = self._client(b'{"detail": "not_reviewable"}', {})
        with self.assertRaises(bus_client.BusCallError) as err:
            client.submit_review("job", "route", "why")
        self.assertEqual(err.exception.reason, "")


REVIEW_ENTRY = {
    "job_id": "job-sticky",
    "rule": "reviewer:head_match",
    "action": "submit_review",
    "tier": "automatic",
    "inputs": {"route": "cerberus-reviewer", "route_family": "openai", "authors": ["deepseek-flash"]},
}


class _CountingClient:
    def __init__(self):
        self.calls = 0

    def submit_review(self, job_id, route, reason):
        self.calls += 1
        return {"review_job_id": "child-1"}


class _RefusingBusClient:
    """The bus answers the same 409 ``not_reviewable`` with a named cause every time."""

    def __init__(self, cause):
        self.cause = cause
        self.calls = 0

    def submit_review(self, job_id, route, reason):
        self.calls += 1
        raise bus_client.BusCallError(
            "HTTP 409 /v1/admin/jobs/review: not_reviewable",
            status=409,
            detail="not_reviewable",
            reason=self.cause,
        )


class StickyReviewWindowTests(unittest.IsolatedAsyncioTestCase):
    """already_covered / rereview_running: the recorded refusal IS the no-re-submit cooldown.

    The loop used to re-submit these rows every tick and earn the same 409 (20 live rows).
    The executor now reads the sticky refusal back from the decision store and gates the
    entry before any bus call, for as long as the refusal window holds.
    """

    async def asyncSetUp(self):
        import aiosqlite

        from hive.cp import lifecycle

        env_patch = mock.patch.dict(os.environ, {"HIVE_CP_LIVE_ACTIONS_REVIEWER": "submit_review"})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.conn = await aiosqlite.connect(str(Path(self.temp.name) / "cp.db"))
        await self.conn.executescript(lifecycle.DDL)
        self.addCleanup(self.conn.close)
        self.now = 1_800_000_000.0
        self.recorded: list = []

    async def _record_refusal(self, job_id, reason, *, age_s=60.0, loop="reviewer"):
        await self.conn.execute(
            "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                f"d-{job_id}-{age_s}", job_id, loop, REVIEW_ENTRY["rule"], "submit_review", "automatic", "dry_run",
                "{}", json.dumps({live_executor.REFUSAL_KEY: reason}), self.now - age_s,
            ),
        )
        await self.conn.commit()

    async def _recorder(self, conn, loop, entries, **kwargs):
        """Write the deferred rows like ``runner.record_decisions`` does, so the next tick reads them."""
        for entry in entries:
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    f"rec-{len(self.recorded)}-{entry.get('job_id')}", entry.get("job_id"), loop,
                    entry.get("rule"), entry.get("action"), entry.get("tier"), "dry_run",
                    json.dumps(entry.get("inputs") or {}), json.dumps(entry.get("outcome") or {}), self.now,
                ),
            )
        await conn.commit()
        self.recorded.extend(entries)
        return {"recorded": len(entries), "new_decisions": len(entries)}

    async def _execute(self, client, *, loop="reviewer"):
        return await live_executor.execute(
            self.conn,
            [dict(REVIEW_ENTRY)],
            loop=loop,
            client=client,
            budget=10,
            used=0,
            window_start=self.now - 60.0,
            now=self.now,
            cooldown_s=900.0,
            record_decisions=self._recorder,
        )

    async def test_sticky_causes_are_not_resubmitted_inside_the_window(self):
        for cause in ("already_covered", "rereview_running"):
            with self.subTest(cause=cause):
                self.recorded.clear()
                await self.conn.execute("DELETE FROM decisions")
                await self.conn.commit()
                await self._record_refusal("job-sticky", f"not_reviewable:{cause}")
                client = _CountingClient()
                out = await self._execute(client)
                self.assertEqual(client.calls, 0)  # NO bus call
                self.assertEqual(out["live_executed"], 0)
                self.assertEqual(out["live_refused"], 1)
                self.assertEqual(out["live_refusals"], {f"not_reviewable:{cause}": 1})
                # the window already holds this refusal's row: no duplicate is recorded
                self.assertEqual(self.recorded, [])

    async def test_outside_the_window_the_row_is_asked_again(self):
        await self._record_refusal("job-sticky", "not_reviewable:already_covered", age_s=live_executor.REFUSAL_WINDOW_S + 10)
        client = _CountingClient()
        out = await self._execute(client)
        self.assertEqual(client.calls, 1)
        self.assertEqual(out["live_executed"], 1)

    async def test_other_causes_do_not_block_the_next_ask(self):
        await self._record_refusal("job-sticky", "not_reviewable:invalid_base")
        client = _CountingClient()
        out = await self._execute(client)
        self.assertEqual(client.calls, 1)  # the gate may rule differently next tick
        self.assertEqual(out["live_executed"], 1)

    async def test_the_sticky_refusal_is_recorded_once_per_window(self):
        """First ask: the handler's refusal is recorded. Next ticks: no call, no second row."""
        client = _RefusingBusClient("already_covered")
        out = await self._execute(client)
        self.assertEqual(client.calls, 1)
        self.assertEqual(out["live_refused"], 1)
        self.assertEqual(len(self.recorded), 1)
        self.assertEqual(
            self.recorded[0]["outcome"][live_executor.REFUSAL_KEY], "not_reviewable:already_covered"
        )
        out = await self._execute(client)  # the next tick: the recorded refusal is the cooldown
        self.assertEqual(client.calls, 1)  # still no second bus call
        self.assertEqual(out["live_refused"], 1)
        self.assertEqual(len(self.recorded), 1)  # and no duplicate decision row

    async def test_other_loops_never_read_the_review_window(self):
        await self._record_refusal("job-sticky", "not_reviewable:already_covered")
        self.assertEqual(await live_executor.sticky_review_blocks(self.conn, now=self.now, loop="disposition"), {})
        blocks = await live_executor.sticky_review_blocks(self.conn, now=self.now, loop="reviewer")
        self.assertEqual(blocks, {"job-sticky": "not_reviewable:already_covered"})

    async def test_the_gate_order_is_unchanged(self):
        """The sticky gate sits AFTER the pinned gates: a cooldown still answers ``cooldown``."""
        await self._record_refusal("job-sticky", "not_reviewable:already_covered")
        reason = live_executor.blocking_reason(
            REVIEW_ENTRY,
            loop="reviewer",
            calls=set(),
            executed={"job-sticky"},
            budget=10,
            used=0,
            row=None,
            sticky_blocks={"job-sticky": "not_reviewable:already_covered"},
        )
        self.assertEqual(reason, "cooldown")


class RefusalStateHardeningTests(unittest.IsolatedAsyncioTestCase):
    """The state read-back never crashes, and the block dict never carries a stale half-record.

    Review follow-up (2026-11-24): a row deleted mid-dispatch, a result column that is not a
    JSON object, and a ``review_intent`` that is not a dict must all fall back to the gate's
    own state token; ``reason`` and ``doctor_reason`` are always written together.
    """

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "hardening.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id="job-1", *, status="needs-review", result=None, raw_result=None, repo=None, branch=None):
        payload = raw_result if raw_result is not None else (json.dumps(result) if result is not None else None)
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, head_branch, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (job_id, "urn:submitter", "fix:test", status, time.time(), AUTHOR_MODEL, repo, branch, payload),
            )
            await tx.commit()
        return job_id

    async def _state_of(self, job_id):
        async with self.repo.connection() as tx:
            return await review_dispatch._refusal_state_of(tx, job_id)

    async def test_a_missing_row_answers_empty(self):
        self.assertEqual(await self._state_of("no-such-job"), ("", ""))

    async def test_an_unreadable_result_answers_empty(self):
        for raw in ("not-json", "[1, 2]", "null", ""):
            with self.subTest(raw=raw):
                await self._job(f"job-{raw!r}", raw_result=raw)
                self.assertEqual(await self._state_of(f"job-{raw!r}"), ("", ""))

    async def test_a_null_result_answers_empty(self):
        await self._job("job-null", raw_result=None)
        self.assertEqual(await self._state_of("job-null"), ("", ""))

    async def test_a_non_dict_intent_answers_empty_state_but_keeps_doctor_reason(self):
        await self._job(result={"review_intent": "pending", "doctor_reason": "held"})
        self.assertEqual(await self._state_of("job-1"), ("", "held"))

    async def test_a_valid_intent_is_read_back(self):
        await self._job(result={"review_intent": {"state": "invalid_base"}, "doctor_reason": "base is not an ancestor"})
        self.assertEqual(await self._state_of("job-1"), ("invalid_base", "base is not an ancestor"))

    def test_the_result_parser_never_raises(self):
        for raw in (None, "not-json", "[1, 2]", "null", 42, b"bytes"):
            with self.subTest(raw=raw):
                self.assertEqual(review_dispatch._result(raw), {})
        parsed = review_dispatch._result('{"a": 1}')
        self.assertEqual(parsed, {"a": 1})
        original = {"a": 1}
        copied = review_dispatch._result(original)
        self.assertEqual(copied, original)
        self.assertIsNot(copied, original)  # a copy, so the caller's row is never mutated

    async def test_gate_refusal_falls_back_when_the_intent_is_unreadable(self):
        """The typed-evidence write is skipped and the row's intent is not a dict: no crash."""
        await self._job(
            result={"head_sha": HEAD, "review_intent": "pending"}, repo="graeae-hive", branch="hv/example-work"
        )

        async def no_write(tx, repository, job_id, status, raw, field, evidence, *, reason=None):
            return None

        with mock.patch.object(review_intent, "reserve", _reserve_returning("invalid_base")), mock.patch.object(
            review_intent, "disposition", _disposition_returning("invalid_base")
        ), mock.patch.object(review_dispatch, "_record_gate_typed_evidence", no_write):
            block: dict = {}
            async with self.repo.connection() as tx:
                child = await review_dispatch.dispatch_needs_review(
                    tx, self.repo, "job-1", now=time.time(), block_reason=block
                )
                await tx.commit()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "invalid_base")  # the gate's own token is the fallback
        self.assertEqual(block["doctor_reason"], "")

    async def test_gate_refusal_falls_back_when_the_row_is_deleted_mid_dispatch(self):
        """fetchone() returns None after the typed-evidence write: the guard answers ("", "")."""
        await self._job(result={"head_sha": HEAD}, repo="graeae-hive", branch="hv/example-work")

        async def delete_row(tx, repository, job_id, status, raw, field, evidence, *, reason=None):
            await tx.execute("DELETE FROM jobs WHERE id=?", (job_id,))

        with mock.patch.object(review_intent, "reserve", _reserve_returning("head_moved")), mock.patch.object(
            review_intent, "disposition", _disposition_returning("head_moved")
        ), mock.patch.object(review_dispatch, "_record_gate_typed_evidence", delete_row):
            block: dict = {}
            async with self.repo.connection() as tx:
                child = await review_dispatch.dispatch_needs_review(
                    tx, self.repo, "job-1", now=time.time(), block_reason=block
                )
                await tx.commit()
        self.assertIsNone(child)
        self.assertEqual(block["reason"], "head_moved")  # fallback, not a TypeError
        self.assertEqual(block["doctor_reason"], "")

    async def test_a_reused_block_dict_never_carries_a_stale_half_record(self):
        """reason and doctor_reason are written together on EVERY refusal."""
        await self._job("job-gate", result={"head_sha": HEAD}, repo="graeae-hive", branch="hv/example-work")
        await self._job("job-status", status="running")
        block: dict = {}
        with mock.patch.object(review_intent, "reserve", _reserve_returning("invalid_base")), mock.patch.object(
            review_intent, "disposition", _disposition_returning("invalid_base")
        ):
            async with self.repo.connection() as tx:
                await review_dispatch.dispatch_needs_review(tx, self.repo, "job-gate", now=time.time(), block_reason=block)
                await tx.commit()
        self.assertTrue(block["doctor_reason"])  # the gate refusal named its wording
        async with self.repo.connection() as tx:
            await review_dispatch.dispatch_needs_review(tx, self.repo, "job-status", now=time.time(), block_reason=block)
            await tx.commit()
        self.assertEqual(block, {"reason": "status_not_reviewable", "doctor_reason": ""})  # no stale half-record


if __name__ == "__main__":
    unittest.main()
