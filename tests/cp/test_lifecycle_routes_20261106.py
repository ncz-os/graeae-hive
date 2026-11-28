"""``GET /v1/cp/lifecycle`` and ``GET /v1/cp/lanes`` (operator 2026-11-06).

"What happened to the job groupings for all lifecycle phases": the control
plane keeps one ``lifecycle`` row per job in ten phases, but no route served
them, and the dashboard's merge lanes fell back to deriving from the triage
rows because ``/v1/cp/lanes`` did not exist. Both are anonymous, read-only
listings over the store; neither creates a table.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import time
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.cp import lifecycle_view  # noqa: E402
from hive.cp.lifecycle import LIFECYCLE_STATES  # noqa: E402
from hive.cp.merge_lanes import DDL as LANES_DDL  # noqa: E402


def _jid(n: int) -> str:
    # UUIDv7-like ids sort by time: a larger n is a newer job
    return f"01a1{n:04x}-0000-7000-8000-{n:012x}"


class _Store(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.db_path = os.path.join(self._td.name, "cp.db")
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": self.db_path, "HIVE_BACKEND": "sqlite"})
        env.start()
        self.addCleanup(env.stop)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        for cache in (lifecycle_view.ROUTE_CACHE,):
            patch = mock.patch.dict(cache, {}, clear=True)
            patch.start()
            self.addCleanup(patch.stop)
        asyncio.run(hive_repo().init())
        self.now = time.time()

    def _get(self, path, params=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.get(path, params=params)
                return r.status_code, r.json()

        return asyncio.run(_do())

    def _conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.executescript(LANES_DDL)
        cols = {row[1] for row in conn.execute("PRAGMA table_info(lifecycle)")}
        if "inputs_json" not in cols:
            conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL)"
        )
        return conn

    def _row(
        self,
        conn,
        n,
        state,
        *,
        age,
        repo="graeae-hive",
        branch=None,
        target="deploy/integrate-20261017",
        owner="reviewer",
        waiting_for="a review",
        **facts,
    ):
        facts.setdefault("head_branch", branch if branch is not None else f"hv/item-{n}")
        facts.setdefault("kind", "build:zeroclaw")
        # Every column is bound positionally, so the value order can never drift
        # from the column list (owner/waiting_for are the row's owner and the
        # reason it is waiting -- the lane card shows both).
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
            "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (_jid(n), state, owner, waiting_for, self.now - age, target, json.dumps(facts), self.now),
        )
        if repo:
            conn.execute("INSERT INTO lifecycle_repo (job_id, repo, updated_at) VALUES (?, ?, ?)", (_jid(n), repo, 0))

    def _lane(self, conn, name, target, *, apply=1):
        conn.execute(
            "INSERT INTO merge_lanes (name, project, repo, target, targets_json, aliases_json, kind, apply, "
            "build_hosts_json, repo_class, repo_owner, updated_at) VALUES (?, ?, ?, ?, ?, '[]', 'py', ?, '[]', "
            "'normal', 'operator', 0)",
            (name, name, name, target, json.dumps([target]), apply),
        )


class LifecycleRouteTests(_Store):
    def test_every_phase_listed_with_counts_per_repo_newest_jobs_and_oldest_age(self):
        conn = self._conn()
        for i in range(25):
            self._row(conn, i + 1, "awaiting_review", age=1000 + (25 - i) * 10)  # higher n = newer
        self._row(conn, 100, "merged", age=50, repo="tokenomics")
        self._row(conn, 101, "needs_human", age=7200, repo="tokenomics", branch="hv/<b>")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lifecycle")
        self.assertEqual(code, 200, body)
        self.assertTrue(body["store_present"])
        self.assertEqual(body["total"], 27)
        self.assertEqual([p["phase"] for p in body["phases"]], list(LIFECYCLE_STATES))
        by = {p["phase"]: p for p in body["phases"]}
        self.assertEqual(by["awaiting_review"]["count"], 25)
        self.assertEqual(by["queued"]["count"], 0)
        self.assertEqual(by["queued"]["jobs"], [])
        self.assertIsNone(by["queued"]["oldest_age_s"])
        jobs = by["awaiting_review"]["jobs"]
        self.assertEqual(len(jobs), lifecycle_view.PHASE_JOBS)
        self.assertEqual(jobs[0]["job_id"], _jid(25))  # newest first
        self.assertEqual(jobs[0]["head_branch"], "hv/item-25")
        self.assertEqual(jobs[0]["repo"], "graeae-hive")
        self.assertAlmostEqual(jobs[0]["age_s"], 1010, delta=30)
        self.assertAlmostEqual(by["awaiting_review"]["oldest_age_s"], 1250, delta=30)
        self.assertEqual(by["needs_human"]["jobs"][0]["head_branch"], "hv/<b>")  # data; the page escapes it
        self.assertEqual(body["counts"]["merged"], 1)
        self.assertEqual(body["repos"]["graeae-hive"]["awaiting_review"], 25)
        self.assertEqual(body["repos"]["graeae-hive"]["total"], 25)
        self.assertEqual(body["repos"]["tokenomics"], {"merged": 1, "needs_human": 1, "total": 2})

    def test_repo_filter(self):
        conn = self._conn()
        self._row(conn, 1, "queued", age=10)
        self._row(conn, 2, "queued", age=10, repo="tokenomics")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lifecycle", {"repo": "tokenomics"})
        self.assertEqual(code, 200)
        self.assertEqual(body["total"], 1)
        self.assertEqual(body["counts"]["queued"], 1)

    def test_store_without_inputs_column_or_repo_table_still_answers(self):
        conn = sqlite3.connect(self.db_path)
        conn.executescript("DROP TABLE IF EXISTS lifecycle_repo;")
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, updated_at) VALUES (?, 'verifying', ?, "
            "'main', ?)",
            (_jid(1), self.now - 5, self.now),
        )
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lifecycle")
        self.assertEqual(code, 200, body)
        by = {p["phase"]: p for p in body["phases"]}
        self.assertEqual(by["verifying"]["count"], 1)
        self.assertEqual(by["verifying"]["jobs"][0]["head_branch"], None)

    def test_absent_store_is_store_present_false_not_500(self):
        conn = sqlite3.connect(self.db_path)
        conn.executescript("DROP TABLE lifecycle;")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lifecycle")
        self.assertEqual(code, 200)
        self.assertFalse(body["store_present"])
        self.assertEqual([p["phase"] for p in body["phases"]], list(LIFECYCLE_STATES))
        self.assertTrue(all(p["count"] == 0 for p in body["phases"]))

    def test_unknown_state_is_reported_not_dropped(self):
        conn = self._conn()
        self._row(conn, 1, "deployed", age=10)
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lifecycle")
        self.assertEqual(body["phases"][-1]["phase"], "deployed")
        self.assertEqual(body["total"], 1)


class LanesRouteTests(_Store):
    def test_lane_objects_carry_the_shape_norm_lane_reads(self):
        conn = self._conn()
        self._lane(conn, "graeae-hive", "deploy/integrate-20261017")
        self._lane(conn, "tokenomics", "main", apply=0)
        conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
            "VALUES ('merge_train', 'live', 10, 0, ?, ?)",
            (self.now - 30, self.now),
        )
        self._row(conn, 1, "awaiting_review", age=100)
        self._row(conn, 2, "verifying", age=100)
        self._row(conn, 3, "review_changes_requested", age=100)
        self._row(conn, 4, "merge_ready", age=300)
        self._row(conn, 5, "merge_ready", age=900, target="release/old")  # not the lane target
        self._row(conn, 6, "merge_ready", age=600, verification_failed=True)
        self._row(conn, 7, "merged", age=3600 * 2 + 5)
        self._row(conn, 8, "merged", age=60)
        self._row(conn, 9, "merged", age=86400 + 600)  # older than 24 h
        self._row(conn, 10, "authoring", age=10)  # not a lane candidate
        self._row(conn, 11, "merge_ready", age=50, repo="tokenomics", target="main")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lanes")
        self.assertEqual(code, 200, body)
        self.assertTrue(body["store_present"])
        lanes = {lane["lane"]: lane for lane in body["lanes"]}
        self.assertEqual(set(lanes), {"graeae-hive", "tokenomics"})
        gh = lanes["graeae-hive"]
        self.assertEqual(gh["repo"], "graeae-hive")
        self.assertEqual(gh["target"], "deploy/integrate-20261017")
        self.assertIs(gh["apply"], True)
        self.assertEqual(gh["mode"], "live")
        self.assertAlmostEqual(gh["heartbeat_at"], self.now - 30, delta=1)
        self.assertEqual(gh["stale_after_sec"], lifecycle_view.LANE_STALE_AFTER_SEC)
        self.assertEqual(
            gh["counts"],
            {"waiting_review": 3, "blocked_tests": 1, "target_mismatch": 1, "ready": 1, "merged_24h": 2},
        )
        self.assertEqual(len(gh["throughput"]["hours"]), 24)
        self.assertEqual(sum(gh["throughput"]["hours"]), 2)
        self.assertEqual(gh["throughput"]["hours"][23], 1)  # the last hour
        self.assertEqual(gh["throughput"]["hours"][21], 1)  # two hours ago
        self.assertAlmostEqual(gh["throughput"]["merged_per_hour"], 2 / 24)
        states = {c["job"]: c["state"] for c in gh["candidates"]}
        self.assertEqual(states[_jid(5)], "target_mismatch")
        self.assertEqual(states[_jid(6)], "blocked_tests")
        self.assertEqual(states[_jid(4)], "ready")
        self.assertNotIn(_jid(10), states)
        self.assertNotIn(_jid(8), states)  # merged rows are counted, never candidates
        for cand in gh["candidates"]:
            for key in ("job", "kind", "branch", "state", "reason", "owner", "human", "since", "escalate_at"):
                self.assertIn(key, cand)
        # the oldest blocking row is the blocker
        self.assertEqual(gh["blocker"]["job"], _jid(5))
        self.assertEqual(gh["blocker"]["class"], "target_mismatch")
        self.assertIn("release/old", gh["blocker"]["reason"])
        tk = lanes["tokenomics"]
        self.assertIs(tk["apply"], False)
        self.assertEqual(tk["mode"], "dry_run")  # loop live, lane apply off
        self.assertEqual(tk["counts"]["ready"], 1)
        self.assertIsNone(tk["blocker"])
        for lane in body["lanes"]:
            for key in ("last_pass", "base_suite", "current"):
                self.assertIn(key, lane)

    def test_lane_with_empty_target_never_adopts_a_mismatched_base(self):
        conn = self._conn()
        conn.execute(
            "INSERT INTO merge_lanes (name, project, repo, target, targets_json, aliases_json, kind, apply, "
            "build_hosts_json, repo_class, repo_owner, updated_at) VALUES ('graeae-hive', 'g', 'graeae-hive', '', "
            "'[\"main\"]', '[]', 'py', 1, '[]', 'normal', 'operator', 0)"
        )
        self._row(conn, 1, "merge_ready", age=10, target="release/old")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lanes")
        lane = body["lanes"][0]
        self.assertEqual(lane["counts"]["target_mismatch"], 1)
        self.assertEqual(lane["target"], "")
        self.assertEqual(lane["blocker"]["reason"], "base release/old is not the lane target main")

    def test_loop_off_and_no_heartbeat(self):
        conn = self._conn()
        self._lane(conn, "graeae-hive", "deploy/integrate-20261017")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lanes")
        lane = body["lanes"][0]
        self.assertEqual(lane["mode"], "off")
        self.assertIsNone(lane["heartbeat_at"])
        self.assertEqual(lane["counts"]["merged_24h"], 0)

    def test_row_with_a_repo_but_no_lane_gets_its_own_lane(self):
        conn = self._conn()
        self._row(conn, 1, "awaiting_review", age=10, repo="ncz-screensavers", target="main")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lanes")
        lanes = {lane["lane"]: lane for lane in body["lanes"]}
        self.assertEqual(lanes["ncz-screensavers"]["counts"]["waiting_review"], 1)
        self.assertIs(lanes["ncz-screensavers"]["apply"], False)

    def test_row_helper_binds_every_lifecycle_column_in_order(self):
        """The helper's positional values must land in the columns they name.

        A row whose ``owner``/``waiting_for`` land in ``entered_at``/``target_branch``
        still inserts cleanly, but the lane card then shows a wrong owner, a wrong
        waiting reason and a bogus age -- so the mapping is pinned here.
        """
        conn = self._conn()
        self._row(conn, 1, "awaiting_review", age=100, owner="reviewer", waiting_for="a review")
        conn.commit()
        row = conn.execute(
            "SELECT job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, updated_at "
            "FROM lifecycle"
        ).fetchone()
        conn.close()
        self.assertEqual(row[0], _jid(1))
        self.assertEqual(row[1], "awaiting_review")
        self.assertEqual(row[2], "reviewer")
        self.assertEqual(row[3], "a review")
        self.assertAlmostEqual(row[4], self.now - 100, delta=1)  # entered_at
        self.assertEqual(row[5], "deploy/integrate-20261017")  # target_branch
        self.assertEqual(json.loads(row[6])["head_branch"], "hv/item-1")  # inputs_json
        self.assertAlmostEqual(row[7], self.now, delta=1)  # updated_at

    def test_absent_store(self):
        conn = sqlite3.connect(self.db_path)
        conn.executescript("DROP TABLE lifecycle;")
        conn.commit()
        conn.close()
        code, body = self._get("/v1/cp/lanes")
        self.assertEqual(code, 200)
        self.assertFalse(body["store_present"])
        self.assertEqual(body["lanes"], [])


class RegistrationTests(unittest.TestCase):
    def test_routes_are_registered(self):
        paths = {getattr(r, "path", "") for r in agent_bus.app.routes}
        for want in ("/v1/cp/lifecycle", "/v1/cp/lanes", "/v1/work-items", "/v1/work-items/{item_id}"):
            self.assertIn(want, paths)


if __name__ == "__main__":
    unittest.main()
