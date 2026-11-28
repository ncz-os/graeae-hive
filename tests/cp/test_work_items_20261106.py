"""Work items: every activity on one branch consolidated under its authoring job (operator 2026-11-06).

"For completed jobs we want all activity consolidated under the same job
instead of listing build and review and re-review and re-work as separate
ledger entries." A work item is (repo, branch root) rooted at the original
authoring job (``build:``/``fix:`` with no parent); every verify, review,
re-review, rework, ``[refresh]`` and retry job on that branch is an activity
of it. ``GET /v1/jobs`` stays the raw listing.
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
from hive.cp import runner, work_items  # noqa: E402

T0 = 1_793_900_000.0
URN = "urn:agent:zeroclaw:{host}:s1"


def _jid(n: int) -> str:
    return f"01a2{n:04x}-0000-7000-8000-{n:012x}"


def _job(
    n,
    kind,
    *,
    parent=None,
    branch="hv/feature",
    repo="graeae-hive",
    status="done",
    desc="d",
    host="hydra",
    model="MiniMax-M3.1-Flash",
    cost=None,
    result=None,
    at=None,
):
    res = dict(result or {})
    if cost is not None:
        res["total_cost"] = cost
    return {
        "id": _jid(n),
        "kind": kind,
        "parent_job_id": _jid(parent) if parent else None,
        "repo": repo,
        "head_branch": branch,
        "status": status,
        "description": desc,
        "claimed_by": URN.format(host=host),
        "claimed_model": model,
        "started_at": T0 + (at if at is not None else n * 60),
        "ended_at": T0 + (at if at is not None else n * 60) + 30,
        "result": res,
        "retry_count": 0,
    }


def _review(n, parent, verdict, model="muse-spark-1.3-contributor", **kw):
    return _job(
        n,
        "review:zoder",
        parent=parent,
        branch=f"review/{_jid(parent)}",
        model=model,
        result={"verdict": {"verdict": verdict, "model": model}},
        **kw,
    )


def _chain():
    return [
        _job(1, "build:zeroclaw", cost=0.40),
        _job(2, "build:zeroclaw", parent=1, desc="[verify] verification of abc", cost=0.05, host="ultra"),
        _review(3, 1, "request_changes", cost=0.10),
        _job(4, "fix:zeroclaw", branch="hv/feature-r1", model="deepseek-flash", cost=0.20),
        _review(5, 4, "approve", cost=0.10),
        _job(6, "build:zeroclaw", desc="[refresh] rebase onto target"),
        # an unrelated item on another branch
        _job(7, "build:zeroclaw", branch="hv/other", status="running", model="qwen38"),
    ]


class BuildWorkItemsTests(unittest.TestCase):
    def test_one_item_per_branch_root_with_every_activity(self):
        items = work_items.build_work_items(_chain(), {_jid(6): "merged", _jid(7): "authoring"}, now=T0 + 3600)
        self.assertEqual(len(items), 2)
        by = {i["title"]: i for i in items}
        item = by["hv/feature"]
        self.assertEqual(item["id"], _jid(1))  # rooted at the original authoring job
        self.assertEqual(item["root_job_id"], _jid(1))
        self.assertEqual(item["repo"], "graeae-hive")
        self.assertEqual(item["author_model"], "MiniMax-M3.1-Flash")
        self.assertEqual(
            [a["activity"] for a in item["timeline"]], ["author", "verify", "review", "rework", "re-review", "refresh"]
        )
        self.assertEqual([a["id"] for a in item["timeline"]], [_jid(n) for n in range(1, 7)])
        self.assertEqual(
            item["counts"], {"author": 1, "verify": 1, "review": 1, "rework": 1, "re-review": 1, "refresh": 1}
        )
        self.assertEqual(item["attempts"], 3)  # author + rework + refresh delivered the branch
        self.assertAlmostEqual(item["total_cost"], 0.85)
        self.assertEqual(item["cost_known"], 5)
        self.assertEqual(item["phase"], "merged")
        self.assertEqual(item["outcome"], "merged")
        self.assertEqual(item["first_activity_at"], T0 + 60)
        self.assertEqual(item["last_activity_at"], T0 + 6 * 60 + 30)
        self.assertEqual(sorted(item["branches"]), ["hv/feature", "hv/feature-r1"])
        rev = item["timeline"][2]
        self.assertEqual(rev["verdict"], "request_changes")
        self.assertEqual(rev["model"], "muse-spark-1.3-contributor")
        self.assertEqual(rev["host"], "hydra")
        self.assertEqual(item["timeline"][4]["verdict"], "approve")
        self.assertEqual(item["timeline"][1]["host"], "ultra")
        self.assertIsNone(item["timeline"][0]["verdict"])
        for a in item["timeline"]:
            for key in (
                "activity",
                "kind",
                "id",
                "model",
                "host",
                "status",
                "verdict",
                "cost",
                "started_at",
                "ended_at",
                "branch",
            ):
                self.assertIn(key, a)
        other = by["hv/other"]
        self.assertEqual(other["outcome"], "in progress")
        self.assertEqual(other["phase"], "authoring")
        # newest activity first
        self.assertEqual([i["title"] for i in items], ["hv/other", "hv/feature"])

    def test_branch_root_matches_the_runner(self):
        for branch in ("hv/x", "hv/x-r1", "hv/x-r1-r2", "hv/x-rc", "hv/x-r", "", None):
            self.assertEqual(work_items.branch_root(branch), runner.branch_root(branch))

    def test_phase_derived_from_status_without_a_lifecycle_row(self):
        items = work_items.build_work_items([_job(1, "build:zeroclaw", status="failed")], {}, now=T0)
        self.assertEqual(items[0]["phase"], "closed")
        # a failed delivery is an ABORT, kept out of completions (operator 2026-11-09), with its reason
        self.assertEqual(items[0]["outcome"], "aborted")
        self.assertFalse(items[0]["completed"])
        self.assertTrue(items[0]["abort_reason"])
        merged = _job(2, "build:zeroclaw", status="cancelled")
        merged["result"] = {"closure_evidence": {"merged_into": "main"}}
        items = work_items.build_work_items([merged], {}, now=T0)
        self.assertEqual(items[0]["outcome"], "closed")  # closed because its work already landed: a completion
        self.assertTrue(items[0]["completed"])
        items = work_items.build_work_items([_job(1, "build:zeroclaw", status="queued")], {}, now=T0)
        self.assertEqual(items[0]["outcome"], "in progress")

    def test_needs_human_outcome_and_unknown_cost(self):
        items = work_items.build_work_items([_job(1, "build:zeroclaw")], {_jid(1): "needs_human"}, now=T0)
        self.assertEqual(items[0]["outcome"], "needs_human")
        self.assertIsNone(items[0]["total_cost"])  # nothing recorded: unknown, never 0
        self.assertEqual(items[0]["cost_known"], 0)

    def test_phase_follows_the_newest_delivery_not_the_root(self):
        jobs = [_job(1, "build:zeroclaw"), _job(4, "fix:zeroclaw", branch="hv/feature-r1")]
        items = work_items.build_work_items(jobs, {_jid(1): "closed", _jid(4): "merge_ready"}, now=T0)
        self.assertEqual(items[0]["phase"], "merge_ready")
        self.assertEqual(items[0]["outcome"], "in progress")

    def test_child_without_branch_joins_its_parents_item(self):
        jobs = [_job(1, "build:zeroclaw"), _job(2, "triage:investigation", parent=1, branch=None)]
        items = work_items.build_work_items(jobs, {}, now=T0)
        self.assertEqual(len(items), 1)
        self.assertEqual([a["activity"] for a in items[0]["timeline"]], ["author", "triage"])

    def test_resubmitted_same_branch_is_a_retry(self):
        jobs = [_job(1, "build:zeroclaw", status="failed"), _job(2, "build:zeroclaw")]
        items = work_items.build_work_items(jobs, {}, now=T0)
        self.assertEqual([a["activity"] for a in items[0]["timeline"]], ["author", "retry"])
        self.assertEqual(items[0]["id"], _jid(1))

    def test_root_is_first_parentless_authoring_job_even_if_a_review_came_first(self):
        # the original build fell out of the listing window: the review is older than the rework
        jobs = [_review(3, 1, "request_changes"), _job(4, "fix:zeroclaw", branch="hv/feature")]
        items = work_items.build_work_items(jobs, {}, now=T0)
        self.assertEqual(len(items), 2)  # the orphan review has no branch link to hv/feature
        jobs = [_job(2, "build:zeroclaw", parent=1, desc="[verify] x"), _job(4, "build:zeroclaw")]
        items = work_items.build_work_items(jobs, {}, now=T0)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["id"], _jid(4))

    def test_parent_cycle_does_not_hang(self):
        a = _job(1, "build:zeroclaw", parent=2, branch=None)
        b = _job(2, "build:zeroclaw", parent=1, branch=None)
        items = work_items.build_work_items([a, b], {}, now=T0)
        self.assertEqual(sum(len(i["timeline"]) for i in items), 2)

    def test_lookup_finds_an_activity_beyond_the_displayed_timeline(self):
        jobs = [_job(1, "build:zeroclaw")] + [
            _job(n, "build:zeroclaw", parent=1, desc="[verify]") for n in range(2, work_items.TIMELINE_MAX + 10)
        ]
        items = work_items.build_work_items(jobs, {}, now=T0)
        self.assertEqual(len(items[0]["timeline"]), work_items.TIMELINE_MAX)
        self.assertTrue(items[0]["timeline_truncated"])
        self.assertEqual(items[0]["activities"], work_items.TIMELINE_MAX + 9)
        last = _jid(work_items.TIMELINE_MAX + 9)
        self.assertIs(work_items.find_item(items, last), items[0])
        self.assertIsNone(work_items.find_item(items, "nope"))

    def test_cost_from_result_text_and_estimate(self):
        jobs = [
            _job(1, "build:zeroclaw", result={"tail": 'x "total_cost_usd": 0.25 y'}),
            _job(2, "build:zeroclaw", parent=1, desc="[verify]"),
        ]
        jobs[1]["estimated_cost_usd"] = 0.5
        items = work_items.build_work_items(jobs, {}, now=T0)
        self.assertEqual([a["cost"] for a in items[0]["timeline"]], [0.25, 0.5])
        self.assertAlmostEqual(items[0]["total_cost"], 0.75)


class WorkItemRouteTests(unittest.IsolatedAsyncioTestCase):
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
            "/v1/agents/register", json={"kind": "claude", "runtime": "claude", "host": "studio", "auth_method": "api"}
        )
        self.submitter = r.json()["urn"]
        now = time.time()
        async with hive_repo().connection() as tx:
            for job in _chain():
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, description, status, repo, head_branch, "
                    "claimed_by, claimed_model, started_at, ended_at, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?)",
                    (
                        job["id"],
                        self.submitter,
                        job["parent_job_id"],
                        job["kind"],
                        job["description"],
                        job["status"],
                        job["repo"],
                        job["head_branch"],
                        job["claimed_by"],
                        job["claimed_model"],
                        now - 7200 + (job["started_at"] - T0),
                        now - 7200 + (job["ended_at"] - T0),
                        json.dumps(job["result"]),
                    ),
                )
            await tx.execute(
                "INSERT OR REPLACE INTO lifecycle (job_id, state, entered_at, updated_at) VALUES (?, 'merged', ?, ?)",
                (_jid(6), now, now),
            )
            await tx.commit()

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_listing_consolidates_and_raw_jobs_unchanged(self):
        r = await self.client.get("/v1/work-items")  # anonymous read
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        self.assertEqual(body["v"], work_items.SCHEMA_VERSION)
        self.assertEqual(body["count"], 2)
        item = next(i for i in body["items"] if i["title"] == "hv/feature")
        self.assertEqual(item["id"], _jid(1))
        self.assertEqual(len(item["timeline"]), 6)
        self.assertEqual(item["outcome"], "merged")
        r = await self.client.get("/v1/jobs", params={"limit": 50})
        self.assertEqual(len(r.json()["jobs"]), 7)  # raw listing still lists every job

    async def test_filters(self):
        r = await self.client.get("/v1/work-items", params={"outcome": "in progress"})
        self.assertEqual([i["title"] for i in r.json()["items"]], ["hv/other"])
        r = await self.client.get("/v1/work-items", params={"repo": "nope"})
        self.assertEqual(r.json()["count"], 0)
        r = await self.client.get("/v1/work-items", params={"limit": 1})
        self.assertEqual(len(r.json()["items"]), 1)
        r = await self.client.get("/v1/work-items", params={"limit": 0})
        self.assertEqual(r.status_code, 200)  # pagination contract: 0 is the default

    async def test_completed_filter_and_summary(self):
        r = await self.client.get("/v1/work-items", params={"completed": "true"})
        body = r.json()
        self.assertEqual([i["title"] for i in body["items"]], ["hv/feature"])
        self.assertEqual(body["summary"]["completed"], 1)
        # the summary describes the SAME filtered subset the response returns, so its item count
        # matches `count` -- never the whole window (that mismatch reported invisible items)
        self.assertEqual(body["summary"]["items"], 1)  # the summary counts the filtered deliverable items
        self.assertEqual(body["summary"]["items"], body["count"])
        r = await self.client.get("/v1/work-items", params={"completed": "false"})
        self.assertEqual([i["title"] for i in r.json()["items"]], ["hv/other"])

    async def test_summary_matches_the_filtered_items_for_every_filter(self):
        """`summary` and `count` describe the returned subset, whatever combination of filters is sent.

        Each case is checked against an INDEPENDENT computation over the unfiltered response, so the test
        pins the contract (summary == filtered items) rather than restating the handler's own filter.
        """
        everything = (await self.client.get("/v1/work-items")).json()

        def expected(filters):
            def keep(i):
                return all(i[k] == v for k, v in filters.items())

            return [i for i in everything["items"] if keep(i)]

        for filters in (
            {},
            {"repo": "graeae-hive"},
            {"repo": "other-repo"},
            {"repo": "nope"},
            {"outcome": "merged"},
            {"outcome": "in progress"},
            {"completed": True},
            {"completed": False},
            {"repo": "graeae-hive", "completed": True},
            {"repo": "graeae-hive", "outcome": "merged"},
            {"outcome": "merged", "completed": True},
            {"outcome": "in progress", "completed": False},
            {"repo": "graeae-hive", "outcome": "merged", "completed": True},
        ):
            params = {k: ("true" if v is True else "false" if v is False else v) for k, v in filters.items()}
            body = (await self.client.get("/v1/work-items", params=params)).json()
            want = expected(filters)
            with self.subTest(filters=filters):
                self.assertEqual(body["count"], len(want))
                self.assertEqual(body["summary"]["items"], len(want))
                self.assertEqual(body["summary"]["items"], body["count"])
                self.assertEqual([i["title"] for i in body["items"]], [i["title"] for i in want])
                # the outcome buckets sum to the subset, so no excluded item is counted
                s = body["summary"]
                self.assertEqual(
                    s["completed"] + s["needs_human"] + s["in_progress"],
                    len(want),
                    "summary outcome buckets must partition the filtered items",
                )

    async def test_summary_pages_items_but_never_moves_the_counts(self):
        """`limit` pages `items`; `count` and `summary` still describe the whole filtered subset."""
        body = (await self.client.get("/v1/work-items", params={"limit": 1})).json()
        full = (await self.client.get("/v1/work-items")).json()
        self.assertEqual(len(body["items"]), 1)
        self.assertEqual(body["count"], full["count"])
        self.assertEqual(body["summary"]["items"], full["count"])

    async def test_detail_by_root_or_any_activity(self):
        for n in (1, 3, 5):
            r = await self.client.get(f"/v1/work-items/{_jid(n)}")
            self.assertEqual(r.status_code, 200, r.text)
            self.assertEqual(r.json()["item"]["id"], _jid(1))
        r = await self.client.get("/v1/work-items/01a2ffff-0000-7000-8000-00000000ffff")
        self.assertEqual(r.status_code, 404)


class StagesAndEnumerationTests(unittest.TestCase):
    """Operator 2026-11-06: "a cycle on the job completion or queue should enumerate all stages" and
    "Number of reviews and re-work should be enumerated"."""

    def _item(self, jobs, states=None):
        items = work_items.build_work_items(jobs, states or {}, now=T0 + 3600)
        self.assertEqual(len(items), 1)
        return items[0]

    def test_stages_in_order_with_ordinals_and_terminal_stage(self):
        item = self._item(_chain()[:6], {_jid(6): "merged"})
        stages = item["stages"]
        self.assertEqual(
            [s["stage"] for s in stages],
            ["authored", "verified", "reviewed", "reworked", "re-reviewed", "refreshed", "merged"],
        )
        rev = stages[2]
        self.assertEqual((rev["n"], rev["of"]), (1, 2))  # reviews numbered across first review and re-reviews
        self.assertEqual(rev["label"], "review 1 of 2: request_changes by muse-spark-1.3-contributor")
        self.assertEqual(stages[4]["label"], "review 2 of 2: approve by muse-spark-1.3-contributor")
        self.assertEqual(stages[4]["reviewer_model"], "muse-spark-1.3-contributor")
        self.assertEqual(stages[3]["label"], "rework 1 of 1")
        for s in stages[:-1]:
            for key in ("stage", "n", "of", "label", "id", "status", "host", "model", "verdict", "in_flight"):
                self.assertIn(key, s)
        self.assertEqual(stages[-1]["stage"], "merged")
        self.assertIsNone(stages[-1]["id"])
        self.assertIsNone(item["in_flight_stage"])
        self.assertTrue(item["completed"])

    def test_in_flight_stage_is_highlighted(self):
        jobs = [_job(1, "build:zeroclaw"), _review(2, 1, None, status="running")]
        item = self._item(jobs)
        self.assertEqual(item["in_flight_stage"], 1)
        self.assertTrue(item["stages"][1]["in_flight"])
        self.assertFalse(item["stages"][0]["in_flight"])
        self.assertFalse(item["completed"])
        self.assertEqual(item["stages"][-1]["stage"], "reviewed")  # no terminal stage while in progress

    def test_enumeration_counts_reviews_by_verdict_and_reworks(self):
        jobs = [
            _job(1, "build:zeroclaw"),
            _job(2, "build:zeroclaw", parent=1, desc="[verify]"),
            _job(3, "build:zeroclaw", parent=1, desc="[verify]", status="failed"),
            _review(4, 1, "request_changes"),
            _review(5, 1, "blocked"),
            _review(6, 1, None),
            _review(7, 1, None, status="failed"),
            _job(8, "fix:zeroclaw", branch="hv/feature-r1"),
            _review(9, 8, "approve"),
            _job(10, "build:zeroclaw", desc="[refresh]"),
            _job(11, "build:zeroclaw"),
        ]
        en = self._item(jobs)["enumeration"]
        self.assertEqual(
            en["reviews"], {"total": 5, "approve": 1, "request_changes": 1, "blocked": 1, "no_verdict": 1, "failed": 1}
        )
        self.assertEqual(en["re_reviews"], 4)
        self.assertEqual(en["reworks"], 1)
        self.assertEqual(en["refreshes"], 1)
        self.assertEqual(en["retries"], 1)
        self.assertEqual(en["verifies"], {"total": 2, "pass": 1, "fail": 1, "open": 0})

    def test_summary_counts_work_items_not_jobs(self):
        items = work_items.build_work_items(_chain(), {_jid(6): "merged", _jid(7): "authoring"}, now=T0 + 3600)
        summary = work_items.summarize(items, now=T0 + 6 * 60 + 30 + 600)
        self.assertEqual(summary["items"], 2)
        self.assertEqual(summary["completed"], 1)
        self.assertEqual(summary["merged"], 1)
        self.assertEqual(summary["in_progress"], 1)
        self.assertEqual(summary["completed_30m"], 1)
        self.assertEqual(summary["in_flight"], {"running": 1})
        self.assertEqual(summary["totals"]["reviews"]["total"], 2)
        self.assertEqual(summary["totals"]["reworks"], 1)
        self.assertEqual(summary["totals"]["re_reviews"], 1)

    def test_summary_skips_unknown_or_mistyped_enumeration_keys(self):
        good = self._item(_chain()[:6], {_jid(6): "merged"})
        odd = {
            "outcome": "closed",
            "completed": True,
            "enumeration": {"reviews": 3, "reworks": {"x": 1}, "mystery": 4, "retries": 2, "verifies": {"pass": 1}},
        }
        summary = work_items.summarize([good, odd, {"outcome": "in progress", "enumeration": None}], now=T0)
        self.assertEqual(summary["items"], 3)
        self.assertEqual(summary["totals"]["reviews"]["total"], 2)  # the scalar 3 is the wrong shape: skipped
        self.assertEqual(summary["totals"]["reworks"], 1)
        self.assertEqual(summary["totals"]["retries"], 2)
        self.assertEqual(summary["totals"]["verifies"]["pass"], 2)
        self.assertNotIn("mystery", summary["totals"])


if __name__ == "__main__":
    unittest.main()
