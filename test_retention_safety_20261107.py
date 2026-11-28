"""Retention safety (incident 2026-11-07): the doctor sweep must never delete
dead-letter rows, lane B rows, young rows or rows an open job still needs.

Live evidence: with RETENTION_MAX_DEAD=10 the doctor purged 216 rows between
16:00Z and the mitigation (212 ``cap-dead``), among them lane B's dead-letter
job ``01a1b72a-cc6e`` at age 2431 s, which its owner then reported as vanished.
The planner below replaces the single 10-row cap with per-class caps and hard
protections; these tests pin each protection and the doctor-side guards
(re-read, snapshot-or-refuse, per-class summary line).
"""

from __future__ import annotations

import logging
import os
import tempfile
import time
import unittest
from unittest import mock

from hive.workers import doctor, retention

NOW = time.time()
DAY = 86400.0
OLD = NOW - 3 * DAY  # past every TTL and the 24 h minimum age
YOUNG = NOW - 3600  # one hour: under the minimum age


def _job(jid, status, kind="zeroclaw", *, ended=OLD, repo=None, project=None, head_branch=None, **extra):
    row = {
        "id": jid,
        "kind": kind,
        "status": status,
        "claimed_by": None,
        "ended_at": ended,
        "last_update_at": ended,
        "result": None,
        "repo": repo,
        "project": project,
        "head_branch": head_branch,
    }
    row.update(extra)
    return row


def _plan(jobs, **kw):
    return retention.plan_retention_sweep(jobs, now=NOW, **kw)


class ProtectionTests(unittest.TestCase):
    def test_dead_letter_never_purged_even_old_and_over_cap(self):
        jobs = [_job(f"d{i:03d}", "dead-letter", ended=OLD - i) for i in range(300)]
        plan = _plan(jobs, max_failed=0, max_cancelled=0, max_report=0)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"].get("dead-letter"), 300)

    def test_lane_b_incident_row_is_never_purged(self):
        """The vanished row: lane B dead-letter, age 2431 s, beside 212 cap victims."""
        lane_b = _job("01a1b72a-cc6e", "dead-letter", ended=NOW - 2431, repo="riskyeats")
        failed = [_job(f"f{i:03d}", "failed", ended=NOW - 600 - i) for i in range(212)]
        plan = _plan([lane_b, *failed], max_dead=10)
        self.assertNotIn("01a1b72a-cc6e", plan["purge_ids"])
        # Every failed row is younger than 24 h, so nothing at all is purged.
        self.assertEqual(plan["purge_ids"], [])

    def test_lane_b_rows_by_repo_project_and_branch_are_protected(self):
        jobs = [
            _job("r1", "failed", repo="riskyeats"),
            _job("r2", "cancelled", repo="ssh://host/git/etlantis.git"),
            _job("r3", "failed", project="calliope"),
            _job("r4", "failed", head_branch="riskyeats/share-card"),
            _job("other", "failed", repo="graeae-hive"),
        ]
        plan = _plan(jobs, max_failed=0, max_cancelled=0)
        self.assertEqual(plan["purge_ids"], ["other"])
        self.assertEqual(plan["protected"].get("lane-b"), 4)

    def test_young_rows_survive_any_cap(self):
        jobs = [_job(f"y{i:03d}", "failed", ended=YOUNG - i) for i in range(250)]
        plan = _plan(jobs, max_failed=10)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"].get("min-age"), 250)
        self.assertGreater(plan["classes"]["failed"]["over_cap_after"], 0)

    def test_row_without_timestamp_is_never_purged(self):
        plan = _plan([_job("nots", "failed", ended=None)], max_failed=0)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"].get("no-timestamp"), 1)

    def test_open_dependent_and_open_child_protect_their_rows(self):
        jobs = [
            _job("dep", "failed"),
            _job("parent", "cancelled"),
            _job("free", "failed"),
            _job("waiter", "queued", ended=None, depends_on=["dep"]),
            _job("child", "running", ended=None, parent_job_id="parent"),
        ]
        plan = _plan(jobs, max_failed=0, max_cancelled=0)
        self.assertEqual(plan["purge_ids"], ["free"])
        self.assertEqual(plan["protected"].get("open-reference"), 2)

    def test_open_rows_passed_separately_also_protect(self):
        plan = _plan([_job("dep", "failed")], open_jobs=[_job("w", "claimed", depends_on='["dep"]')], max_failed=0)
        self.assertEqual(plan["purge_ids"], [])

    def test_finished_dependent_does_not_protect(self):
        jobs = [_job("dep", "failed"), _job("w", "cancelled", depends_on=["dep"])]
        plan = _plan(jobs, max_failed=0, max_cancelled=5, dead_ttl=10 * DAY)
        self.assertEqual(plan["purge_ids"], ["dep"])

    def test_active_and_non_triage_done_rows_untouched(self):
        jobs = [_job(f"active-{s}", s) for s in sorted(retention.PROTECTED_ACTIVE_STATUSES)]
        jobs.append(_job("done-work", "done"))
        jobs.append(_job("fc", "failed_completion"))
        self.assertEqual(_plan(jobs, max_failed=0, max_cancelled=0, max_report=0)["purge_ids"], [])


class CapAndTtlTests(unittest.TestCase):
    def test_classes_have_separate_caps_oldest_first(self):
        far = 30 * DAY
        failed = [_job(f"f{i:03d}", "failed", ended=OLD - i) for i in range(5)]
        cancelled = [_job(f"c{i:03d}", "cancelled", ended=OLD - i) for i in range(8)]
        reports = [_job(f"r{i:03d}", "cancelled", kind="review:delivery", ended=OLD - i) for i in range(4)]
        plan = _plan(
            failed + cancelled + reports, dead_ttl=far, triage_ttl=far, max_failed=3, max_cancelled=5, max_report=4
        )
        self.assertEqual([j for j in plan["purge_ids"] if j.startswith("f")], ["f004", "f003"])
        self.assertEqual([j for j in plan["purge_ids"] if j.startswith("c")], ["c007", "c006", "c005"])
        self.assertFalse([j for j in plan["purge_ids"] if j.startswith("r")])
        self.assertEqual(plan["reasons"]["f004"], "cap-failed")
        self.assertEqual(plan["reasons"]["c007"], "cap-cancelled")
        self.assertEqual(plan["classes"]["report"]["total"], 4)

    def test_report_class_holds_review_verify_triage_rows(self):
        self.assertEqual(retention.purge_class({"status": "failed", "kind": "verify:tests"}), "report")
        self.assertEqual(retention.purge_class({"status": "done", "kind": "triage:x"}), "report")
        self.assertEqual(retention.purge_class({"status": "done", "kind": "review:x"}), None)
        self.assertEqual(retention.purge_class({"status": "cancelled", "kind": "build"}), "cancelled")
        self.assertEqual(retention.purge_class({"status": "failed", "kind": "build"}), "failed")
        self.assertEqual(retention.purge_class({"status": "dead-letter", "kind": "build"}), None)

    def test_ttl_never_fires_before_min_age(self):
        row = _job("t", "failed", ended=NOW - 7200)  # past the 1 h dead TTL, under 24 h
        self.assertEqual(_plan([row], dead_ttl=3600)["purge_ids"], [])
        self.assertEqual(_plan([row], dead_ttl=3600, min_age=3600)["purge_ids"], ["t"])

    def test_ttl_purges_old_failed_rows(self):
        plan = _plan([_job("old", "failed")], dead_ttl=3600)
        self.assertEqual(plan["reasons"], {"old": "ttl-failed"})

    def test_second_pass_is_noop(self):
        jobs = [_job(f"c{i:03d}", "cancelled", ended=OLD - i) for i in range(20)]
        plan = _plan(jobs, dead_ttl=30 * DAY, max_cancelled=10)
        survivors = [j for j in jobs if j["id"] not in set(plan["purge_ids"])]
        self.assertEqual(len(survivors), 10)
        self.assertEqual(_plan(survivors, dead_ttl=30 * DAY, max_cancelled=10)["purge_ids"], [])


class EnvTests(unittest.TestCase):
    def test_defaults_and_old_cap_ignored(self):
        keys = (
            "RETENTION_MIN_AGE_S",
            "RETENTION_MAX_FAILED",
            "RETENTION_MAX_CANCELLED",
            "RETENTION_MAX_REPORT",
        )
        env = {k: v for k, v in os.environ.items() if k not in keys}
        env["RETENTION_MAX_DEAD"] = "10"
        with mock.patch.dict(os.environ, env, clear=True):
            got = retention.parse_env_settings()
        self.assertEqual(got["min_age"], 86400.0)
        self.assertEqual((got["max_failed"], got["max_cancelled"], got["max_report"]), (200, 500, 500))

    def test_env_overrides(self):
        with mock.patch.dict(
            os.environ,
            {"RETENTION_MIN_AGE_S": "0", "RETENTION_MAX_FAILED": "7", "RETENTION_MAX_CANCELLED": "x"},
        ):
            got = retention.parse_env_settings()
        self.assertEqual(got["min_age"], 0.0)
        self.assertEqual(got["max_failed"], 7)
        self.assertEqual(got["max_cancelled"], 500)


class _FakeBus:
    def __init__(self, rows, *, total_bump=None):
        self.rows = {r["id"]: dict(r) for r in rows}
        self.purges = []
        self.messages = []
        self.reread = {}
        self.total_bump = total_bump or {}

    def http(self, method, path, body=None, timeout=15.0):
        if method == "GET" and path.startswith("/v1/jobs?status="):
            status = path.split("status=")[1].split("&")[0]
            jobs = [r for r in self.rows.values() if r["status"] == status]
            return 200, {"count": len(jobs), "total": len(jobs) + self.total_bump.get(status, 0), "jobs": jobs}
        if method == "GET" and path.startswith("/v1/jobs/"):
            jid = path.rsplit("/", 1)[-1]
            if jid not in self.rows:
                return 404, None
            return 200, {**self.rows[jid], **self.reread.get(jid, {})}
        if method == "POST" and path == "/v1/jobs/purge":
            self.purges.append(list(body["ids"]))
            for jid in body["ids"]:
                self.rows.pop(jid, None)
            return 200, {"deleted": len(body["ids"])}
        if method == "POST" and path == "/v1/messages":
            self.messages.append((body.get("topic"), body.get("payload")))
            return 200, None
        raise AssertionError(f"unexpected {method} {path}")


class DoctorSweepTests(unittest.TestCase):
    def _sweep(self, bus, *, dry_run=False, snapshot_fails=False):
        snap = tempfile.mkdtemp(prefix="retention-safety-")
        self.addCleanup(lambda: __import__("shutil").rmtree(snap, ignore_errors=True))
        patches = [
            mock.patch.object(doctor, "_http", bus.http),
            mock.patch.object(doctor, "_urn", "urn:agent:doctor:test:1"),
            mock.patch.object(doctor, "RETENTION_DRY_RUN", dry_run),
            mock.patch.object(doctor, "RETENTION_MIN_AGE_S", DAY),
            mock.patch.object(doctor, "RETENTION_MAX_FAILED", 1),
            mock.patch.dict(os.environ, {"HIVE_RETENTION_DIR": snap}),
        ]
        if snapshot_fails:
            patches.append(mock.patch.object(retention, "write_retention_snapshot", side_effect=OSError("disk full")))
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        return doctor.run_retention_sweep()

    def test_purges_only_eligible_rows(self):
        bus = _FakeBus(
            [
                _job("old1", "failed"),
                _job("old2", "failed", ended=OLD - 10),
                _job("dl", "dead-letter"),
                _job("lb", "failed", repo="calliope"),
                _job("young", "failed", ended=YOUNG),
            ]
        )
        report = self._sweep(bus)
        self.assertEqual(len(bus.purges), 1)
        self.assertEqual(sorted(bus.purges[0]), ["old1", "old2"])
        self.assertIn("dl", bus.rows)
        self.assertIn("lb", bus.rows)
        self.assertIn("young", bus.rows)
        self.assertEqual(report["purged"], 2)

    def test_snapshot_failure_refuses_the_purge(self):
        bus = _FakeBus([_job("old1", "failed")])
        report = self._sweep(bus, snapshot_fails=True)
        self.assertEqual(bus.purges, [])
        self.assertEqual(report["error"], "snapshot failed")
        self.assertIn("doctor.sweep_error", [t for t, _ in bus.messages])

    def test_dry_run_never_purges(self):
        bus = _FakeBus([_job("old1", "failed")])
        report = self._sweep(bus, dry_run=True)
        self.assertEqual(bus.purges, [])
        self.assertEqual(report["would_purge"], 1)

    def test_reread_into_dead_letter_is_skipped(self):
        bus = _FakeBus([_job("old1", "failed")])
        bus.reread["old1"] = {"status": "dead-letter"}
        report = self._sweep(bus)
        self.assertEqual(bus.purges, [])
        self.assertEqual(report["skipped"], 1)

    def test_truncated_open_listing_aborts(self):
        bus = _FakeBus([_job("old1", "failed")], total_bump={"queued": 5})
        report = self._sweep(bus)
        self.assertEqual(bus.purges, [])
        self.assertEqual(report["error"], "incomplete listing")

    def test_one_summary_line_per_class(self):
        bus = _FakeBus([_job("old1", "failed")])
        with self.assertLogs(doctor.log, level=logging.INFO) as logs:
            self._sweep(bus, dry_run=True)
        lines = [m for m in logs.output if "retention dry-run class=" in m]
        self.assertEqual(len(lines), 3)


if __name__ == "__main__":
    unittest.main()
