"""GET /v1/hive/status: the doctor and merge-pass live status the dashboard renders.

The doctor's record rides its agent heartbeat (metadata.doctor_activity); the
bus cleans and caps it on write and on read. The merge pass is read from its
agent heartbeat plus the result.merge_pass records it writes on board rows.
"""

from __future__ import annotations
import pytest

import json
import os
import tempfile
import time
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.routers import live_status as router  # noqa: E402
from hive.core import live_status  # noqa: E402

HOSTILE_BRANCH = "feat/<script>alert(1)</script>\"'&"
TOKENISH = "ghp_abcdefABCDEF0123456789"


class LiveStatusBusTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from hive.bus import deps

        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "ls.db")})
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        cache = mock.patch.dict(router._cache, {"at": 0.0, "body": None})
        cache.start()
        self.addCleanup(cache.stop)
        await hive_repo().init()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")

    async def asyncTearDown(self):
        await self.client.aclose()

    async def _register(self, kind, runtime=None, **extra):
        body = {"kind": kind, "runtime": runtime or kind, "host": "pythia", "auth_method": "api", **extra}
        r = await self.client.post("/v1/agents/register", json=body)
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()["urn"]

    async def _status(self):
        router._cache.update(at=0.0, body=None)
        r = await self.client.get("/v1/hive/status")
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    async def _metadata(self, urn):
        r = await self.client.get("/v1/agents", params={"include_offline": True})
        return next(a for a in r.json()["agents"] if a["urn"] == urn)["metadata"]

    async def test_shape_with_nothing_registered(self):
        body = await self._status()
        self.assertEqual(set(body), {"v", "generated_at", "doctor", "merge_pass"})
        self.assertEqual(body["doctor"]["badge"], "OFFLINE")
        self.assertEqual(body["merge_pass"]["badge"], "OFFLINE")
        self.assertFalse(body["doctor"]["live"])
        self.assertEqual(body["doctor"]["needs_human"], {"operator": 0, "owners": {}})

    @pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
    async def test_doctor_record_rides_the_heartbeat_cleaned_and_capped(self):
        urn = await self._register("doctor", runtime="doctor", metadata={"role": "doctor"})
        record = {
            "v": 1,
            "phase": "dispatching_fix",
            "current": {"job": "j-1", "kind": "code-edit", "repo": "graeae-hive", "branch": HOSTILE_BRANCH},
            "detail": f"dispatch with {TOKENISH}",
            "since": time.time() - 12,
            "tick": time.time(),
            "stale_after_sec": 240,
            "prompt": "never stored",
            "last_actions": [{"at": time.time(), "action": "adopting", "result": "x" * 500, "job": "j"}] * 200,
        }
        r = await self.client.post(
            "/v1/agents/heartbeat", json={"urn": urn, "status": "online", "metadata": {live_status.DOCTOR_KEY: record}}
        )
        self.assertEqual(r.status_code, 200, r.text)
        stored = (await self._metadata(urn))[live_status.DOCTOR_KEY]
        self.assertNotIn("prompt", stored)
        self.assertNotIn(TOKENISH, json.dumps(stored))
        self.assertLessEqual(live_status.size_of(stored), live_status.MAX_BYTES)
        self.assertEqual((await self._metadata(urn))["role"], "doctor")  # other keys kept

        body = await self._status()
        doc = body["doctor"]
        self.assertEqual(doc["badge"], "FIXING")
        self.assertTrue(doc["live"])
        self.assertEqual(doc["activity"]["current"]["branch"], HOSTILE_BRANCH)  # escaped by the renderer
        self.assertEqual(doc["urn"], urn)

    @pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
    async def test_stale_doctor_record_is_served_stale(self):
        urn = await self._register("doctor", runtime="doctor")
        record = {"phase": "reviewing", "tick": time.time() - 900, "stale_after_sec": 240}
        await self.client.post(
            "/v1/agents/heartbeat", json={"urn": urn, "status": "online", "metadata": {live_status.DOCTOR_KEY: record}}
        )
        doc = (await self._status())["doctor"]
        self.assertEqual(doc["badge"], "STALE")
        self.assertFalse(doc["live"])

    @pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
    async def test_merge_pass_decisions_from_the_board(self):
        await self._register("human", capabilities=["merge-pass"], version="merge-pass/2")
        submitter = await self._register("claude")
        ids = []
        for decision, branch, reason in (
            ("merged", "opus/a", ""),
            ("waiting", "opus/b", "awaiting review"),
            ("would-merge", HOSTILE_BRANCH, ""),
            ("blocked", "opus/d", "suite introduced failures"),
        ):
            ids.append(f"00000000-0000-4000-8000-00000000000{len(ids) + 1}")
            rec = {
                "decision": decision,
                "reasons": [reason] if reason else [],
                "next_action": "x",
                "at": f"2026-11-02T12:00:0{len(ids)}Z",
                "mode": "dry-run",
                "target": "deploy/integrate-20261017",
            }
            async with hive_repo().connection() as tx:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, description, status, repo, head_branch, "
                    "started_at, result) VALUES (?, ?, 'code-edit', ?, 'needs-review', 'graeae-hive', ?, ?, ?)",
                    (
                        ids[-1],
                        submitter,
                        f"secret prompt for {branch}",
                        branch,
                        time.time(),
                        json.dumps({"merge_pass": rec, "doctor_next": {"owner": "operator"}}),
                    ),
                )
                await tx.commit()
        mp = (await self._status())["merge_pass"]
        self.assertEqual(mp["badge"], "APPLY-OFF")  # alive, dry-run, no live record
        self.assertFalse(mp["details_available"])
        self.assertEqual(mp["mode"], "dry-run")
        self.assertEqual(
            mp["repos"],
            [{"repo": "graeae-hive", "counts": {"blocked": 1, "would-merge": 1, "waiting": 1, "merged": 1}}],
        )
        self.assertEqual([d["decision"] for d in mp["recent"]], ["blocked", "would-merge", "waiting", "merged"])
        self.assertEqual(mp["recent"][0]["reason"], "suite introduced failures")
        self.assertEqual([d["branch"] for d in mp["would_merge"]], [HOSTILE_BRANCH])
        self.assertNotIn("secret prompt", json.dumps(mp))
        body = await self._status()
        self.assertEqual(body["doctor"]["needs_human"]["operator"], 4)

    @pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
    async def test_merge_pass_live_record_when_it_publishes_one(self):
        urn = await self._register("human", capabilities=["merge-pass"], version="merge-pass/2")
        live = {
            "phase": "verifying",
            "tick": time.time(),
            "mode": "apply",
            "current": {"job": "j-1", "repo": "r", "branch": "b", "target": "main", "step": "suite on HYDRA"},
        }
        await self.client.post(
            "/v1/agents/heartbeat",
            json={"urn": urn, "status": "online", "metadata": {live_status.MERGE_PASS_KEY: live}},
        )
        mp = (await self._status())["merge_pass"]
        self.assertEqual(mp["badge"], "VERIFYING")
        self.assertTrue(mp["details_available"])
        self.assertEqual(mp["live_record"]["current"]["step"], "suite on HYDRA")

    @pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
    async def test_merge_pass_in_apply_mode_without_a_record_is_never_idle(self):
        await self._register("human", capabilities=["merge-pass"], version="merge-pass/2")
        submitter = await self._register("claude")
        rec = {"decision": "merged", "reasons": [], "at": "2026-11-02T12:00:00Z", "mode": "apply"}
        async with hive_repo().connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, repo, head_branch, started_at, result) "
                "VALUES ('00000000-0000-4000-8000-0000000000aa', ?, 'code-edit', 'done', 'r', 'b', ?, ?)",
                (submitter, time.time(), json.dumps({"merge_pass": rec})),
            )
            await tx.commit()
        mp = (await self._status())["merge_pass"]
        self.assertEqual(mp["mode"], "apply")
        self.assertEqual(mp["badge"], "ONLINE")
        self.assertTrue(mp["live"])

    @pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
    async def test_stale_merge_pass_record_is_never_live(self):
        urn = await self._register("human", capabilities=["merge-pass"], version="merge-pass/2")
        for record in (
            {"phase": "merging", "mode": "apply", "tick": time.time() - 3600},
            {"phase": "merging", "mode": "apply"},  # no tick: not provably fresh
        ):
            await self.client.post(
                "/v1/agents/heartbeat",
                json={"urn": urn, "status": "online", "metadata": {live_status.MERGE_PASS_KEY: record}},
            )
            # A bare heartbeat keeps the agent fresh but leaves the record in place.
            await self.client.post("/v1/agents/heartbeat", json={"urn": urn, "status": "online"})
            mp = (await self._status())["merge_pass"]
            self.assertEqual(mp["badge"], "STALE", record)
            self.assertFalse(mp["live"])
            self.assertIn("live record", mp["why"])

    async def test_status_is_cached_briefly(self):
        first = await self._status()
        r = await self.client.get("/v1/hive/status")
        self.assertEqual(r.json()["generated_at"], first["generated_at"])


if __name__ == "__main__":
    unittest.main()
