"""Bus ``POST /v1/jobs/record``: record a branch pushed outside a Hive worker (2026-11-25).

Work authored off-worker (opencode on STUDIO on the provider credit, the Codex
plugin, Freebuff, agy, the muse-code seat) has no claimed job to hang its author
on. A review row reads its author from the parent job's ``claimed_model`` /
``result.models.author``; a top-level ``author_model`` on ``POST /v1/jobs`` was
silently dropped; and a record-only job pinned to a host no worker runs on is
refused ``no_eligible_worker``.

This suite drives the real router (ASGI transport, isolated SQLite) and covers
the task's own acceptance list:

* a record is accepted, stored ``done`` at creation, with ``claimed_model`` =
  ``author_model`` and ``result.models.author`` set -- no worker ever claims it;
* an unknown author model is refused 422 (never written as an author the family
  rule could not exclude);
* a top-level ``author_model`` on ordinary ``POST /v1/jobs`` is refused 422, so a
  submitter never believes an author was recorded when it was not;
* the review family rule excludes the author's own family for a recorded row;
* the merge train can read the row (it carries repo / base / head / head_sha and
  a verified push like any delivery);
* the contract refuses an unpushed branch;
* ``_sha_list`` / ``normalize_commits`` honour the commit cap (the regression
  that made the module unusable).
"""

from __future__ import annotations

import os
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("HIVE_REQUIRE_JOB_REPO", "0")

import httpx  # noqa: E402

from hive import review_queue  # noqa: E402
from hive.bus import deps  # noqa: E402
from hive.bus.domain import author_record  # noqa: E402
from hive.bus.domain import branch_admission  # noqa: E402
import agent_bus  # noqa: E402

REPO = "graeae-hive"
HEAD_SHA = "a" * 40
PARENT_SHA = "b" * 40
AUTHOR = "claude-sonnet-4-5"  # resolves to the anthropic family
REMOTE = "ssh://git@example.invalid/graeae-hive.git"


class RecordHarness:
    """One isolated SQLite DB + ASGI client, with a registered orchestrator."""

    def __init__(self, case):
        self.case = case
        self._td = tempfile.TemporaryDirectory()
        self.case.addCleanup(self._td.cleanup)
        for p in (
            mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "record.db")}),
            mock.patch.object(deps, "_HIVE_REPO", None),
            # the branch probe never leaves the process in this suite
            mock.patch.object(branch_admission, "resolve_remote_url", return_value=REMOTE),
            mock.patch.object(branch_admission, "probe_remote_branch", return_value="exists"),
        ):
            p.start()
            self.case.addCleanup(p.stop)

    async def setup(self):
        await deps.hive_repo().init()
        self.c = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")
        r = await self.c.post(
            "/v1/agents/register",
            json={"host": "studio", "status": "online", "cost_tier": "B", "auth_method": "api",
                  "kind": "opencode", "runtime": "opencode", "capabilities": ["orchestrate"]},
        )
        if r.status_code != 200:
            raise AssertionError(f"register failed: {r.status_code} {r.text}")
        self.actor = r.json()["urn"]

    def body(self, **kw):
        return {
            "project": "graeae-hive",
            "repo": REPO,
            "base_branch": "hv/lb-author-record-start-20261125",
            "head_branch": "hv/lb-author-record-probe",
            "head_sha": HEAD_SHA,
            "commits": [PARENT_SHA, HEAD_SHA],
            "author_model": AUTHOR,
            "harness": "opencode",
            "tests": {"status": "passed", "commands": ["pytest -q"], "summary": "12 passed"},
            "submitter_urn": self.actor,
            **kw,
        }

    async def record(self, **kw):
        return await self.c.post(
            "/v1/jobs/record", json=self.body(**kw), headers={"X-Hive-Actor": self.actor}
        )


class RecordAcceptTests(unittest.IsolatedAsyncioTestCase):
    """A whole record is accepted and stored as the author chain a reviewer reads."""

    async def asyncSetUp(self):
        self.h = RecordHarness(self)
        await self.h.setup()

    async def asyncTearDown(self):
        await self.h.c.aclose()

    async def _stored(self, job_id):
        r = await self.h.c.get(f"/v1/jobs/{job_id}")
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    async def test_record_is_accepted_done_with_author_chain(self):
        r = await self.h.record()
        self.assertEqual(r.status_code, 200, r.text)
        data = r.json()
        self.assertEqual(data["status"], "done")
        self.assertEqual(data["kind"], author_record.RECORD_KIND)
        self.assertEqual(data["author_model"], AUTHOR)
        self.assertEqual(data["author_family"], "anthropic")
        self.assertTrue(data["recorded"])

        stored = await self._stored(data["id"])
        self.assertEqual(stored["status"], "done")
        # the author chain every review reader already reads
        self.assertEqual(stored["claimed_model"], AUTHOR)
        result = stored.get("result") or {}
        self.assertEqual((result.get("models") or {}).get("author"), AUTHOR)
        self.assertTrue(result.get("record"))
        self.assertEqual(stored["head_branch"], "hv/lb-author-record-probe")
        self.assertEqual(stored["repo"], REPO)

    async def test_record_skips_no_eligible_worker(self):
        """A record names no eligible host, so the admission that refused a
        studio-only job never applies: the row is created done."""
        r = await self.h.record()
        self.assertEqual(r.status_code, 200, r.text)
        stored = await self._stored(r.json()["id"])
        self.assertIsNone(stored.get("eligible_hosts"))

    async def test_merge_train_can_read_the_record(self):
        """The row carries the branch fields a merge-train / review picker reads."""
        r = await self.h.record()
        self.assertEqual(r.status_code, 200, r.text)
        stored = await self._stored(r.json()["id"])
        result = stored.get("result") or {}
        self.assertEqual(stored["head_branch"], "hv/lb-author-record-probe")
        self.assertEqual(stored["base_branch"], "hv/lb-author-record-start-20261125")
        self.assertEqual(result.get("head_sha"), HEAD_SHA)
        self.assertTrue(result.get("pushed"))
        self.assertTrue(result.get("remote_verified"))
        self.assertEqual(result.get("head_sha"), HEAD_SHA)


class RecordRefuseTests(unittest.IsolatedAsyncioTestCase):
    """Every refused record says why, and nothing is stored."""

    async def asyncSetUp(self):
        self.h = RecordHarness(self)
        await self.h.setup()

    async def asyncTearDown(self):
        await self.h.c.aclose()

    async def _count(self):
        async with deps.hive_repo().connection() as tx:
            total, _rows = await deps.hive_repo().list_jobs(tx, limit=500)
        return total

    async def test_unknown_author_model_refused_422(self):
        before = await self._count()
        r = await self.h.record(author_model="totally-unknown-model-x")
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("record_author_model_unknown", r.text)
        self.assertEqual(await self._count(), before, "a refused record stores no row")

    async def test_unpushed_branch_refused(self):
        with mock.patch.object(branch_admission, "probe_remote_branch", return_value="missing"):
            r = await self.h.record()
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("record_branch_unpushed", r.text)

    async def test_probe_unavailable_is_503(self):
        with mock.patch.object(branch_admission, "probe_remote_branch", return_value="probe_unavailable"):
            r = await self.h.record()
        self.assertEqual(r.status_code, 503, r.text)

    async def test_missing_test_record_refused(self):
        r = await self.h.record(tests=None)
        self.assertEqual(r.status_code, 422, r.text)

    async def test_harness_must_be_known(self):
        r = await self.h.record(harness="not-a-harness")
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("not a record harness", r.text)

    async def test_submitter_mismatch_refused(self):
        r = await self.h.record(submitter_urn="urn:hive:other-agent")
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("submitter_mismatch", r.text)


class TopLevelAuthorModelTests(unittest.IsolatedAsyncioTestCase):
    """A top-level author_model on POST /v1/jobs is refused, never dropped."""

    async def asyncSetUp(self):
        self.h = RecordHarness(self)
        await self.h.setup()

    async def asyncTearDown(self):
        await self.h.c.aclose()

    async def test_top_level_author_model_refused_422(self):
        r = await self.h.c.post(
            "/v1/jobs",
            json={
                "kind": "build:codex",
                "description": "author probe",
                "repo": REPO,
                "submitter_urn": self.h.actor,
                "author_model": AUTHOR,
            },
            headers={"X-Hive-Actor": self.h.actor},
        )
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("author_model_requires_record", r.text)


class ReviewFamilyRuleTests(unittest.TestCase):
    """The family rule excludes the recorded author's own family."""

    def test_author_family_is_excluded_from_reviewers(self):
        roster = [
            {"id": "claude-seat", "family": "anthropic", "model_id": "claude-sonnet-4-5"},
            {"id": "codex-seat", "family": "openai", "model_id": "gpt-5.1-codex"},
            {"id": "gemini-seat", "family": "google", "model_id": "gemini-3-pro"},
        ]
        plan, problems = author_record.check_record(
            repo=REPO, base_branch="hv/lb-author-record-start-20261125", head_branch="hv/x", head_sha=HEAD_SHA,
            commits=[HEAD_SHA], author_model=AUTHOR, harness="opencode",
            tests={"status": "passed"},
            family_of=review_queue.family_of, known_family=review_queue.known_family,
        )
        self.assertEqual(problems, [])
        picked = review_queue.pick_reviewers(
            plan.author_model,
            roster=roster,
            health=lambda _r: True,
            load=lambda _r: 0,
            codex_worker_online=True,
        )
        families = {p.get("family") for p in picked}
        self.assertNotIn("anthropic", families, "the author's own family must never review its record")
        self.assertTrue(picked, "a cross-family reviewer must remain")


class ShaListCapTests(unittest.TestCase):
    """``_sha_list`` / ``normalize_commits`` honour the cap (the NameError regression)."""

    def test_sha_list_respects_cap(self):
        raw = ["%040x" % i for i in range(author_record._MAX_COMMITS + 100)]
        out = author_record._sha_list(raw)
        self.assertEqual(len(out), author_record._MAX_COMMITS)

    def test_normalize_commits_caps_even_with_appended_head(self):
        raw = ["%040x" % i for i in range(author_record._MAX_COMMITS * 2)]
        head = "f" * 40
        out = author_record.normalize_commits(raw, head)
        self.assertEqual(len(out), author_record._MAX_COMMITS)
        self.assertEqual(out[-1], head, "the head stays the last commit named")

    def test_normalize_commits_keeps_a_short_list_whole(self):
        out = author_record.normalize_commits([PARENT_SHA], HEAD_SHA)
        self.assertEqual(out, [PARENT_SHA, HEAD_SHA])


if __name__ == "__main__":
    unittest.main()
