"""Work items: "closed" must not hide aborts (operator 2026-11-09 21:20Z item 2).

Of 208 completed work items 167 were "closed" and NONE was a clean
completion: the bucket swallowed cancelled / failed / dead-letter rows. The
outcome is now split -- ``closed`` is a done-without-merge close, ``aborted``
is a cancelled/failed/dead-letter end -- and every aborted item carries the
reason (``result.close_reason.reason``, else ``failure_reason``, else
``last_decline_reason``, else the audit-log patch reason) on the row.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.routers import work_items as wi_router  # noqa: E402
from hive.cp import job_summary, work_items  # noqa: E402

T0 = 1_793_900_000.0
URN = "urn:agent:zeroclaw:{host}:s1"


def _jid(n: int) -> str:
    return f"01a3{n:04x}-0000-7000-8000-{n:012x}"


def _job(n, kind="build:zeroclaw", *, status="done", result=None, branch="hv/feature"):
    res = dict(result or {})
    return {
        "id": _jid(n),
        "kind": kind,
        "parent_job_id": None,
        "repo": "graeae-hive",
        "head_branch": branch,
        "status": status,
        "description": "d",
        "claimed_by": URN.format(host="hydra"),
        "claimed_model": "MiniMax-M3.1-Flash",
        "started_at": T0 + n * 60,
        "ended_at": T0 + n * 60 + 30,
        "result": res,
        "retry_count": 0,
    }


class BuildAbortedOutcomeTests(unittest.TestCase):
    def test_failed_item_is_aborted_with_failure_reason(self):
        item = work_items.build_work_items(
            [_job(1, status="failed", result={"failure_reason": "no commits on top of base"})], {}, now=T0
        )[0]
        self.assertEqual(item["phase"], "closed")
        self.assertEqual(item["outcome"], "aborted")
        self.assertEqual(item["outcome_reason"], "no commits on top of base")
        # aborts are a different container, not completions (operator 2026-11-09)
        self.assertFalse(item["completed"])

    def test_cancelled_item_carries_close_reason(self):
        close = {"reason": "superseded by rework", "actor": "urn:agent:opencode:studio:x", "at": T0}
        item = work_items.build_work_items(
            [_job(1, status="cancelled", result={"close_reason": close})], {}, now=T0
        )[0]
        self.assertEqual(item["outcome"], "aborted")
        self.assertEqual(item["outcome_reason"], "superseded by rework")

    def test_dead_letter_carries_last_decline_reason(self):
        item = work_items.build_work_items(
            [_job(1, status="dead-letter", result={"last_decline_reason": "job-84b2: not claimable"})], {}, now=T0
        )[0]
        self.assertEqual(item["outcome"], "aborted")
        self.assertEqual(item["outcome_reason"], "job-84b2: not claimable")

    def test_close_reason_wins_over_failure_reason(self):
        res = {
            "close_reason": {"reason": "the explicit why", "actor": "a", "at": T0},
            "failure_reason": "the fallback why",
        }
        item = work_items.build_work_items([_job(1, status="cancelled", result=res)], {}, now=T0)[0]
        self.assertEqual(item["outcome_reason"], "the explicit why")

    def test_legacy_abort_without_any_reason_is_still_aborted(self):
        item = work_items.build_work_items([_job(1, status="cancelled")], {}, now=T0)[0]
        self.assertEqual(item["outcome"], "aborted")
        self.assertIsNone(item["outcome_reason"])

    def test_done_without_merge_stays_closed(self):
        item = work_items.build_work_items([_job(1, status="done")], {_jid(1): "closed"}, now=T0)[0]
        self.assertEqual(item["phase"], "closed")
        self.assertEqual(item["outcome"], "closed")
        self.assertIsNone(item["outcome_reason"])
        self.assertTrue(item["completed"])

    def test_failed_completion_is_aborted_too(self):
        item = work_items.build_work_items(
            [_job(1, status="failed_completion", result={"failure_reason": "completion_evidence_missing"})], {}, now=T0
        )[0]
        self.assertEqual(item["outcome"], "aborted")
        self.assertEqual(item["outcome_reason"], "completion_evidence_missing")

    def test_aborted_is_not_a_completed_outcome(self):
        # operator 2026-11-09: "abort shouldn't be part of completions"
        self.assertNotIn("aborted", work_items.COMPLETED_OUTCOMES)
        self.assertIn("closed", work_items.COMPLETED_OUTCOMES)

    def test_summarize_counts_aborted_bucket(self):
        items = [
            work_items.build_work_items(
                [_job(1, status="failed", result={"failure_reason": "x"})], {}, now=T0
            )[0],
            work_items.build_work_items([_job(2, status="done")], {_jid(2): "closed"}, now=T0)[0],
            work_items.build_work_items([_job(3, status="done")], {_jid(3): "merged"}, now=T0)[0],
        ]
        out = work_items.summarize(items, now=T0)
        self.assertEqual(out["aborted"], 1)
        self.assertEqual(out["closed"], 1)
        self.assertEqual(out["merged"], 1)
        self.assertEqual(out["completed"], 2)  # aborts are not completions


class ProjectionReasonFieldsTests(unittest.TestCase):
    def test_reason_fields_survive_the_summary_projection(self):
        for field in ("close_reason", "failure_reason", "last_decline_reason"):
            self.assertIn(field, job_summary.RESULT_SUMMARY_FIELDS, field)
        self.assertIn("close_reason", job_summary.SUMMARY_OBJECT_FIELDS)
        res = {
            "close_reason": {"reason": "r", "actor": "a", "at": 1.0},
            "failure_reason": "f",
            "last_decline_reason": "d",
        }
        out = job_summary.summary_of(res)
        self.assertEqual(out["close_reason"], {"reason": "r", "actor": "a", "at": 1.0})
        self.assertEqual(out["failure_reason"], "f")
        self.assertEqual(out["last_decline_reason"], "d")


class AbortedRouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "wi.db")})
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(_deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        cache = mock.patch.dict(wi_router._cache, {}, clear=True)
        cache.start()
        self.addCleanup(cache.stop)
        await hive_repo().init()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")
        r = await self.client.post(
            "/v1/agents/register",
            json={"kind": "opencode", "runtime": "opencode", "host": "studio", "auth_method": "api"},
        )
        self.submitter = r.json()["urn"]
        now = time.time()
        self.now = now
        jobs = [
            # (id, status, result json, branch)
            (
                _jid(1),
                "cancelled",
                json.dumps({"close_reason": {"reason": "superseded by rework", "actor": "x", "at": now}}),
                "hv/ab-1",
            ),
            # legacy abort: no reason anywhere on the row, only the audit log
            (_jid(2), "cancelled", json.dumps({}), "hv/ab-2"),
            (_jid(3), "failed", json.dumps({"failure_reason": "engine fell over"}), "hv/ab-3"),
            (_jid(4), "done", json.dumps({}), "hv/ab-4"),
        ]
        async with hive_repo().connection() as tx:
            for jid, status, result, branch in jobs:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, description, status, repo, head_branch, "
                    "claimed_by, claimed_model, started_at, ended_at, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        jid,
                        self.submitter,
                        "build:zeroclaw",
                        "d",
                        status,
                        "graeae-hive",
                        branch,
                        URN.format(host="hydra"),
                        "MiniMax-M3.1-Flash",
                        now - 7200,
                        now - 7000,
                        result,
                    ),
                )
            # the legacy row's reason lives ONLY in the audit log (the 13 rows
            # the 21:10Z audit found with the reason only in the patch)
            await hive_repo().insert_job_audit(
                tx,
                job_id=_jid(2),
                ts=now - 7000,
                actor_urn=self.submitter,
                old_status="running",
                new_status="cancelled",
                patch_json=json.dumps({"status": "cancelled", "reason": "operator cleanup 04:49Z"}),
            )
            await tx.execute(
                "INSERT OR REPLACE INTO lifecycle (job_id, state, entered_at, updated_at) VALUES (?, 'closed', ?, ?)",
                (_jid(4), now, now),
            )
            await tx.commit()

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_outcome_filter_accepts_aborted(self):
        r = await self.client.get("/v1/work-items", params={"outcome": "aborted"})
        self.assertEqual(r.status_code, 200, r.text)
        titles = sorted(i["title"] for i in r.json()["items"])
        self.assertEqual(titles, ["hv/ab-1", "hv/ab-2", "hv/ab-3"])
        r = await self.client.get("/v1/work-items", params={"outcome": "closed"})
        self.assertEqual([i["title"] for i in r.json()["items"]], ["hv/ab-4"])
        r = await self.client.get("/v1/work-items", params={"outcome": "bogus"})
        self.assertEqual(r.status_code, 400)

    async def test_summary_buckets_partition_the_items(self):
        r = await self.client.get("/v1/work-items")
        s = r.json()["summary"]
        self.assertEqual(s["aborted"], 3)
        self.assertEqual(s["closed"], 1)
        self.assertEqual(s["completed"], 1)  # only the closed item is a completion
        self.assertEqual(s["aborted"] + s["closed"] + s["merged"] + s["needs_human"] + s["in_progress"], s["items"])

    async def test_reasons_come_from_row_and_audit_log(self):
        r = await self.client.get("/v1/work-items", params={"outcome": "aborted"})
        by = {i["title"]: i for i in r.json()["items"]}
        self.assertEqual(by["hv/ab-1"]["outcome_reason"], "superseded by rework")
        self.assertEqual(by["hv/ab-3"]["outcome_reason"], "engine fell over")
        # the legacy row's reason is picked up from the audit-log patch
        self.assertEqual(by["hv/ab-2"]["outcome_reason"], "operator cleanup 04:49Z")

    async def test_child_abort_reason_comes_from_the_childs_audit_rows(self):
        """nemotron review finding (disproved, pinned): the enrichment keys on
        ``delivering_job_id`` -- the rework child whose status aborted -- never
        the root's id, so a legacy child abort finds ITS OWN audit patch."""
        now = self.now
        async with hive_repo().connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, description, status, repo, head_branch, "
                "claimed_by, claimed_model, started_at, ended_at, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    _jid(5),
                    self.submitter,
                    None,
                    "build:zeroclaw",
                    "d",
                    "done",
                    "graeae-hive",
                    "hv/ab-5",
                    URN.format(host="hydra"),
                    "MiniMax-M3.1-Flash",
                    now - 7200,
                    now - 7000,
                    json.dumps({}),
                ),
            )
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, description, status, repo, head_branch, "
                "claimed_by, claimed_model, started_at, ended_at, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    _jid(6),
                    self.submitter,
                    _jid(5),
                    "fix:zeroclaw",
                    "d",
                    "cancelled",
                    "graeae-hive",
                    "hv/ab-5-r1",
                    URN.format(host="hydra"),
                    "MiniMax-M3.1-Flash",
                    now - 6200,
                    now - 6000,
                    json.dumps({}),  # legacy abort: NO reason on the row
                ),
            )
            # the reason lives ONLY in the CHILD's audit rows
            await hive_repo().insert_job_audit(
                tx,
                job_id=_jid(6),
                ts=now - 6000,
                actor_urn=self.submitter,
                old_status="running",
                new_status="cancelled",
                patch_json=json.dumps({"status": "cancelled", "reason": "rework child cancelled 04:49Z"}),
            )
            await tx.commit()
        r = await self.client.get("/v1/work-items", params={"outcome": "aborted"})
        by = {i["title"]: i for i in r.json()["items"]}
        item = by["hv/ab-5"]
        self.assertEqual(item["delivering_job_id"], _jid(6), "the speaker is the rework child")
        self.assertEqual(item["outcome_reason"], "rework child cancelled 04:49Z")

    async def test_projection_round_trip_keeps_reasons(self):
        async with hive_repo().connection() as tx:
            total, rows = await hive_repo().list_jobs(
                tx, since=self.now - 8000, limit=10, include_result=True, result_fields=job_summary.RESULT_SUMMARY_FIELDS
            )
        by = {r["id"]: r for r in rows}
        self.assertEqual(by[_jid(1)]["result"]["close_reason"], {"reason": "superseded by rework", "actor": "x", "at": self.now})
        self.assertEqual(by[_jid(3)]["result"]["failure_reason"], "engine fell over")


class DashboardAbortReasonTests(unittest.TestCase):
    def test_wi_card_shows_the_abort_reason(self):
        src = (job_summary.__file__.split("hive/")[0] + "static/dashboard.js")
        with open(src, encoding="utf-8") as fh:
            js = fh.read()
        card = js[js.index("function wiCardHTML") : js.index("function wiCardHTML") + 2500]
        self.assertIn("outcome_reason", card, "wiCardHTML must surface the abort reason on the card")
        self.assertIn("Aborted", js, "the outcome label map must know 'aborted'")
