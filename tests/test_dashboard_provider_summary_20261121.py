"""Provider summary endpoint: grouping, null-for-unknown, read-time mapping.

Covers ``GET /v1/stats/providers`` (2026-11-21): per family and per model over
**independent** 24 h and 7 d windows, with ``tokens_in`` / ``tokens_out`` /
``cost_usd`` reported as ``null`` when unknown (never ``0``).

Window independence is tested with jobs spread across both windows: recent
jobs appear in both windows; jobs started between 24 h and 7 d ago appear in
the 7 d window only.
"""

from __future__ import annotations

import time
import unittest
from pathlib import Path

from hive.bus.routers import providers as providers_router

HERE = Path(__file__).resolve().parent.parent


def _make_repo():
    import tempfile

    from hive.persistence.sqlite import SqliteHiveRepository

    path = Path(tempfile.mkdtemp(prefix="hive-psum-")) / "bus.sqlite"
    return SqliteHiveRepository(str(path)), path


def _insert_job(repo, jid, *, status="done", provider=None, model=None, runtime=None,
                tokens_in=None, tokens_out=None, cost=None, started=None):
    import asyncio

    async def run():
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, claimed_by, started_at, "
                "ended_at, claimed_runtime, claimed_model, claimed_provider, tokens_in, tokens_out, estimated_cost_usd) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    jid,
                    "urn:agent:human:studio:sess",
                    "code-edit",
                    status,
                    "urn:agent:codex:hostA:sess" if runtime == "codex" else "urn:agent:zeroclaw:hostB:sess",
                    started or time.time() - 3600,
                    time.time(),
                    runtime,
                    model,
                    provider,
                    tokens_in,
                    tokens_out,
                    cost,
                ),
            )
            await tx.commit()

    loop = asyncio.get_event_loop()
    if loop.is_running():
        return run()
    loop.run_until_complete(run())
    return None


class TestProviderSummaryEndpoint(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from unittest.mock import patch

        now = time.time()
        self.repo, self._path = _make_repo()
        await self.repo.init()
        # Recent jobs (both 24 h and 7 d windows): one hour old.
        # Old Codex row: provider 'local' (the registration placeholder), runtime 'codex'.
        await _insert_job(
            self.repo, "job-codex-old",
            status="done", provider="local", model="gpt-6-luna", runtime="codex",
            tokens_in=1000, tokens_out=200, cost=None,
        )
        # New Codex row: provider 'codex', running.
        await _insert_job(
            self.repo, "job-codex-new",
            status="running", provider="codex", model="gpt-6.2-sol", runtime="codex",
            tokens_in=500, tokens_out=None, cost=None,
        )
        # claude-code row: provider 'google' (the mis-registration), runtime 'claude-code'.
        await _insert_job(
            self.repo, "job-claude",
            status="claimed", provider="google", model="claude-sonnet-4-6", runtime="claude-code",
            tokens_in=None, tokens_out=None, cost=2.5,
        )
        # OpenAI API row (GPT API spend).
        await _insert_job(
            self.repo, "job-openai",
            status="done", provider="openai", model="gpt-5.5", runtime=None,
            tokens_in=2000, tokens_out=300, cost=1.25,
        )
        # Anthropic API row.
        await _insert_job(
            self.repo, "job-anthropic",
            status="done", provider="anthropic", model="claude-opus-4-7", runtime=None,
            tokens_in=400, tokens_out=100, cost=3.0,
        )
        # A zeroclaw/local row with no provenance at all.
        await _insert_job(
            self.repo, "job-zeroclaw",
            status="queued", provider=None, model=None, runtime=None,
            tokens_in=None, tokens_out=None, cost=None,
        )
        # Jobs started 3 days ago: visible ONLY in the 7 d window. This proves
        # the 24 h and 7 d windows are independent, not merged.
        await _insert_job(
            self.repo, "job-codex-3d",
            status="done", provider="codex", model="gpt-6-luna", runtime="codex",
            tokens_in=None, tokens_out=None, cost=None, started=now - 3 * 86400,
        )
        await _insert_job(
            self.repo, "job-zeroclaw-3d",
            status="done", provider=None, model=None, runtime=None,
            tokens_in=None, tokens_out=None, cost=None, started=now - 3 * 86400,
        )
        self._patch = patch.object(providers_router, "hive_repo", lambda: self.repo)
        self._patch.start()

    async def asyncTearDown(self):
        self._patch.stop()

    async def _summary(self):
        out = await providers_router.provider_summary()
        return out, out["families"]

    async def test_grouping_into_families(self):
        _, fams = await self._summary()
        # Recent (24 h): old 'local' + new 'codex' both read as codex tool.
        self.assertEqual(fams["codex"]["24h"]["jobs"], 2)
        self.assertEqual(fams["claude-code"]["24h"]["jobs"], 1)
        self.assertEqual(fams["openai"]["24h"]["jobs"], 1)
        self.assertEqual(fams["anthropic"]["24h"]["jobs"], 1)
        self.assertEqual(fams["other"]["24h"]["jobs"], 1)
        # In-flight counts (each window holds one).
        self.assertEqual(fams["codex"]["24h"]["in_flight"], 1)
        self.assertEqual(fams["claude-code"]["24h"]["in_flight"], 1)

    async def test_windows_are_independent(self):
        _, fams = await self._summary()
        # 7 d includes the recent jobs PLUS the 3-day-old ones.
        self.assertEqual(fams["codex"]["7d"]["jobs"], 3)
        self.assertEqual(fams["other"]["7d"]["jobs"], 2)
        # The 24 h window must NOT include the 3-day-old jobs.
        self.assertNotEqual(fams["codex"]["24h"]["jobs"], fams["codex"]["7d"]["jobs"])
        # Every family bucket carries both windows.
        for fam, data in fams.items():
            self.assertIn("24h", data, fam)
            self.assertIn("7d", data, fam)
            for window in ("24h", "7d"):
                self.assertIn("jobs", data[window])
                self.assertIn("jobs_by_status", data[window])
                self.assertIn("models", data[window])

    async def test_models_grouped_per_family(self):
        _, fams = await self._summary()
        self.assertIn("gpt-6-luna", fams["codex"]["24h"]["models"])
        self.assertIn("gpt-6.2-sol", fams["codex"]["24h"]["models"])
        self.assertIn("claude-sonnet-4-6", fams["claude-code"]["24h"]["models"])
        self.assertIn("gpt-5.5", fams["openai"]["24h"]["models"])

    async def test_null_for_unknown_tokens_and_cost(self):
        _, fams = await self._summary()
        # codex: tokens known in both windows, cost unknown (both rows cost=None).
        self.assertIsNotNone(fams["codex"]["24h"]["tokens_in"])
        self.assertEqual(fams["codex"]["24h"]["tokens_in"], 1500)
        self.assertIsNone(fams["codex"]["24h"]["cost_usd"])  # never 0 for unknown
        self.assertIsNone(fams["codex"]["7d"]["cost_usd"])
        # claude-code: tokens unknown, cost known in both windows.
        self.assertIsNone(fams["claude-code"]["24h"]["tokens_in"])
        self.assertIsNone(fams["claude-code"]["24h"]["tokens_out"])
        self.assertEqual(fams["claude-code"]["24h"]["cost_usd"], 2.5)
        # zeroclaw/other: nothing known.
        self.assertIsNone(fams["other"]["24h"]["tokens_in"])
        self.assertIsNone(fams["other"]["24h"]["cost_usd"])

    async def test_read_time_mapping_catches_google_and_local(self):
        _, fams = await self._summary()
        # provider='google' with runtime='claude-code' reads as claude-code tool.
        self.assertEqual(fams["claude-code"]["24h"]["jobs"], 1)
        # provider='local' with runtime='codex' reads as codex tool.
        self.assertEqual(fams["codex"]["24h"]["jobs_by_status"]["done"], 1)
        # Unreadable rows land in 'other', never merged into the tool families.
        self.assertEqual(fams["other"]["24h"]["jobs_by_status"]["queued"], 1)


if __name__ == "__main__":
    unittest.main()
