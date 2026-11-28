"""The empty claim names its gates, pool hosts fall through, verify stays on verify-only workers (2026-11-11).

Live: 26 idle pool workers got a bare 204 every 5 s while 46 jobs queued. The header blamed the role slot cap for
every hold; the actual gates (engine queue, pool share, local route cap, eligibility, placer) were silent skips in
the claim loop. These tests drive ``POST /v1/jobs/next`` through the ASGI app on sqlite with a pool-host worker.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive import placement_backoff  # noqa: E402
from hive.bus import claim_hold  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.domain import eligibility as el  # noqa: E402
from hive.bus.routers import jobs as jobs_router  # noqa: E402
from hive.core import (
    budget_gate,  # noqa: E402
    model_registry,  # noqa: E402
)
from hive.cp import gpu_pool, gpu_slots  # noqa: E402

REGISTRY = Path(__file__).resolve().parent / "role_pool_registry_test.toml"
POOL_MODEL = "test-coder"
HOSTED = "mimo-v2.6-flash,muse-spark-1.3-contributor,deepseek-flash"
POOL_CAPS = ["python", "git", "bash", "zeroclaw", "linux-compile", "pool:full", "ncz-test"]
CLEARED = (
    "MNEMOS_URL",
    "MNEMOS_TOKEN",
    "HIVE_SHARED_SECRET",
    "HIVE_BUS_ADMIN_TOKEN",
    "HIVE_GPU_SLOTS",
    "HIVE_GPU_METRICS_URL",
    "HIVE_QWEN_ENGINE_METRICS_URL",
    "HIVE_LOOP_PLACER_MODE",
    el.VERIFY_DEDICATED_ENV,
    budget_gate.ENV,
    gpu_slots.LOCAL_ROUTE_CAPS_ENV,
    gpu_slots.FALLTHROUGH_MODELS_ENV,
    gpu_slots.FALLTHROUGH_WAIT_ENV,
    gpu_pool.MODE_ENV,
    gpu_pool.ENGINES_ENV,
    gpu_pool.OVERRIDE_ENV,
    gpu_pool.TRIAGE_FRACTION_ENV,
)


def _run(coro):
    return asyncio.run(coro)


def _engine_closed():
    """The shared engine reports running + waiting at the limit (the live picture: 24 + 8 against 24)."""
    gpu_slots._ENGINE_CACHE.update({"at": time.time() + 3600, "load": (24.0, 8.0)})
    return mock.patch.object(gpu_slots, "engine_has_room", mock.AsyncMock(return_value=False))


class HoldUnitTests(unittest.TestCase):
    def test_result_and_detail_name_the_gates(self):
        hold = claim_hold.ClaimHold()
        self.assertEqual(hold.result, claim_hold.RESULT_NONE)
        hold.ineligible("agent advertises verify-only: it takes verify jobs only")
        hold.ineligible("agent cost_tier='C' exceeds job max_cost_tier='B'")
        self.assertEqual(hold.result, claim_hold.RESULT_NONE)
        hold.add(claim_hold.ENGINE_QUEUE, "running+waiting 32 >= 24", fallthrough="waiting")
        hold.add(claim_hold.ENGINE_QUEUE, "running+waiting 32 >= 24", fallthrough="eligible")
        hold.add(claim_hold.POOL_SHARE_FULL, "a: code share 23 held 28; g: host_lacks_coder_route")
        hold.flag("placer degraded (x): every candidate allowed")
        self.assertEqual(hold.result, claim_hold.RESULT_POOL)
        self.assertEqual(hold.pool_held, 3)
        text = hold.detail_text()
        self.assertIn("engine_queue=2 (running+waiting 32 >= 24)", text)
        self.assertIn("pool_share_full=1 (a: code share 23 held 28; g: host_lacks_coder_route)", text)
        self.assertIn("ineligible:verify_only=1", text)
        self.assertIn("ineligible:cost_tier=1", text)
        self.assertIn("fall-through: eligible 1, waiting 1", text)
        self.assertIn("placer degraded", text)
        held = json.loads(hold.header_json())
        self.assertEqual(held["counts"]["engine_queue"], 2)
        self.assertEqual(held["fallthrough"], {"eligible": 1, "waiting": 1})

    def test_headers_stay_ascii_and_bounded(self):
        hold = claim_hold.ClaimHold()
        hold.add(claim_hold.PLACER, "réfusé\nline two")
        self.assertTrue(hold.detail_text().isascii())
        self.assertNotIn("\n", hold.detail_text())
        self.assertLessEqual(len(hold.detail_text(limit=40)), 40)

    @mock.patch.object(claim_hold, "_RECENT", {})
    def test_recent_holds_are_kept_per_host_and_cleared_by_a_claim(self):
        hold = claim_hold.ClaimHold()
        hold.add(claim_hold.ENGINE_QUEUE)
        claim_hold.record("pool-x", "urn:agent:zeroclaw:pool-x:1", hold, now=100.0)
        got = claim_hold.recent(now=101.0)
        self.assertEqual(got["hosts"]["pool-x"]["counts"], {"engine_queue": 1})
        self.assertEqual(got["gate_totals"], {"engine_queue": 1})
        self.assertEqual(claim_hold.recent(now=100.0 + claim_hold.RECENT_MAX_AGE_S + 1)["hosts"], {})
        claim_hold.clear("pool-x", "urn:agent:zeroclaw:pool-x:1")
        self.assertNotIn("pool-x", claim_hold.recent(now=101.0)["hosts"])


class PoolHostClaimTests(unittest.TestCase):
    def setUp(self):
        off_until = mock.patch.object(model_registry, "off_until_active", return_value=None)
        off_until.start()
        self.addCleanup(off_until.stop)
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.db = os.path.join(self._td.name, "q.db")
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": self.db, "HIVE_BACKEND": "sqlite"})
        env.start()
        self.addCleanup(env.stop)
        for var in CLEARED:
            os.environ.pop(var, None)
        os.environ["HIVE_ROLE_REGISTRY"] = str(REGISTRY)
        os.environ[gpu_slots.FALLTHROUGH_MODELS_ENV] = HOSTED
        os.environ[gpu_slots.FALLTHROUGH_WAIT_ENV] = "60"
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        gpu_slots._ENGINE_CACHE.update({"at": 0.0, "load": None})
        self.addCleanup(lambda: gpu_slots._ENGINE_CACHE.update({"at": 0.0, "load": None}))
        with claim_hold._RECENT_LOCK:
            claim_hold._RECENT.clear()
        _run(hive_repo().init())
        self.orch = self._register(
            {"kind": "opencode", "host": "ctl", "runtime": "opencode", "status": "online", "capabilities": ["code"]}
        )
        self.w = self._pool_worker("pool-x", POOL_CAPS)

    def _pool_worker(self, host, caps):
        return self._register(
            {
                "kind": "zeroclaw",
                "host": host,
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": caps,
                "model": POOL_MODEL,
                "provider": "local",
                "cost_tier": "A",
            }
        )

    def _call(self, method, path, json_body=None, params=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.request(method, path, json=json_body, params=params)
                try:
                    body = r.json()
                except Exception:
                    body = None
                return r.status_code, body, r.headers

        return _run(_do())

    def _register(self, payload):
        code, data, _ = self._call("POST", "/v1/agents/register", payload)
        self.assertEqual(code, 200, data)
        return data["urn"]

    def _submit(self, kind="loop", **extra):
        self._n = getattr(self, "_n", 0) + 1
        body = {"kind": kind, "description": f"{kind} #{self._n}", "submitter_urn": self.orch, "priority": 10}
        body.update(extra)
        code, data, _ = self._call("POST", "/v1/jobs", body)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def _next(self, urn=None):
        return self._call("POST", "/v1/jobs/next", params={"agent_urn": urn or self.w})

    def _sql(self, statement, *args):
        with sqlite3.connect(self.db) as db:
            db.execute(statement, args)
            db.commit()

    def _col(self, job_id, column):
        with sqlite3.connect(self.db) as db:
            return db.execute(f"SELECT {column} FROM jobs WHERE id = ?", (job_id,)).fetchone()[0]

    def _age(self, job_id, seconds=120):
        self._sql("UPDATE jobs SET started_at = started_at - ? WHERE id = ?", seconds, job_id)

    def _held(self, headers):
        return json.loads(headers["X-Hive-Claim-Held"])

    def test_full_ladder_bounds_claims_and_releases_across_workers(self):
        workers = [self.w, *(self._pool_worker(f"worker-{n}", POOL_CAPS) for n in range(4))]
        jobs = [self._submit("review:build:loop", eligible_hosts=[urn.split(":")[3]]) for urn in workers]
        replacement = self._pool_worker("pool-x", POOL_CAPS)
        for job_id in jobs:
            self._sql("UPDATE jobs SET retry_count = 2 WHERE id = ?", job_id)
        clock = SimpleNamespace(now=100.0)
        counts = Counter()

        async def simulate():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:

                async def tick(urn, job_id, full, reason):
                    claim = await c.post("/v1/jobs/next", params={"agent_urn": urn})
                    if claim.status_code == 204:
                        self.assertIn(
                            claim.headers["X-Hive-Claim-Result"],
                            {
                                placement_backoff.ALL_RUNGS_FULL,
                                "role_pool_saturated",
                            },
                        )
                        return False
                    self.assertEqual(claim.status_code, 200, claim.text)
                    self.assertEqual(claim.json()["id"], job_id)
                    counts["claims"] += 1
                    if full:
                        release = await c.patch(
                            f"/v1/jobs/{job_id}",
                            json={
                                "status": "queued",
                                "claimed_by": urn,
                                "result": {"worker_error": reason},
                            },
                        )
                        self.assertEqual(release.status_code, 200, release.text)
                        counts["releases"] += 1
                    else:
                        done = await c.patch(
                            f"/v1/jobs/{job_id}",
                            json={
                                "status": "cancelled",
                                "claimed_by": urn,
                                "reason": "simulation complete",
                            },
                        )
                        self.assertEqual(done.status_code, 200, done.text)
                    return True

                for second in range(41):
                    clock.now = 100.0 + second
                    # GPU admission can be stale when a job is offered. Simulate a
                    # worker finding the remaining routes full at launch. Once
                    # the engine observes saturation it also refuses new offers.
                    with mock.patch.object(gpu_slots, "engine_has_room", mock.AsyncMock(return_value=second < 36)):
                        await asyncio.gather(
                            *(
                                tick(
                                    urn,
                                    job_id,
                                    True,
                                    "budget_exceeded" if n == 1 else placement_backoff.ALL_RUNGS_FULL,
                                )
                                for n, (urn, job_id) in enumerate(zip(workers, jobs))
                            )
                        )
                    if second == 4:
                        denied = await c.post(f"/v1/jobs/{jobs[0]}/claim", params={"by": replacement})
                        self.assertEqual(denied.status_code, 429, denied.text)
                        self.assertIn(int(denied.headers["Retry-After"]), range(1, 6))
                self.assertGreaterEqual(counts["releases"], len(workers))
                self.assertLessEqual(counts["releases"], 4 * len(workers))
                self.assertEqual(counts["claims"], counts["releases"])
                for job_id in jobs:
                    self.assertEqual(self._col(job_id, "retry_count"), 2)
                    self.assertEqual(self._col(job_id, "status"), "queued")
                    self.assertIsNone(self._col(job_id, "retry_backoff_until"))

                # Expiry lets every host claim again without operator action.
                clock.now += placement_backoff.CAP_SECONDS
                with mock.patch.object(gpu_slots, "engine_has_room", mock.AsyncMock(return_value=True)):
                    pending = list(zip(workers, jobs))
                    while pending:
                        outcomes = await asyncio.gather(*(tick(urn, job_id, False, "") for urn, job_id in pending))
                        self.assertTrue(any(outcomes), "capacity recovered without queue progress")
                        pending = [item for item, recovered in zip(pending, outcomes) if not recovered]
                self.assertEqual(counts["claims"] - counts["releases"], len(workers))
                self.assertTrue(all(self._col(job_id, "status") == "cancelled" for job_id in jobs))

        with (
            mock.patch.object(claim_hold, "placement_backoff", placement_backoff.PlacementBackoff()),
            mock.patch.object(placement_backoff, "time", SimpleNamespace(monotonic=lambda: clock.now)),
            mock.patch.object(placement_backoff.random, "uniform", return_value=1.0),
        ):
            _run(asyncio.wait_for(simulate(), timeout=15))

    def test_capacity_release_is_immediately_claimable_by_a_healthy_host(self):
        other = self._pool_worker("worker-peer", POOL_CAPS)
        job_id = self._submit("build:loop")
        with mock.patch.object(claim_hold, "placement_backoff", placement_backoff.PlacementBackoff()):
            self.assertEqual(self._next()[0], 200)
            self.assertEqual(
                self._call(
                    "PATCH",
                    f"/v1/jobs/{job_id}",
                    {
                        "status": "queued",
                        "claimed_by": self.w,
                        "result": {"worker_error": placement_backoff.ALL_RUNGS_FULL},
                    },
                )[0],
                200,
            )
            self.assertEqual(self._next()[0], 204)
            code, view, _ = self._call("GET", "/v1/cp/gpu-pool")
            self.assertEqual(code, 200)
            self.assertGreater(view["claims_held"]["hosts"]["pool-x"]["retry_after_s"], 0)
            code, claimed, _ = self._next(other)
            self.assertEqual((code, claimed["id"]), (200, job_id))

    # -- the 204 names its gate -------------------------------------------------------------------------------

    def test_an_unpinned_review_behind_the_engine_queue_is_reported_as_such(self):
        self._submit("review:build:loop")
        with _engine_closed():
            code, _, headers = self._next()
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "role_pool_saturated")
        detail = headers["X-Hive-Claim-Detail"]
        self.assertIn("engine_queue=1 (running+waiting 32 >=", detail)
        self.assertIn("fall-through: waiting 1", detail)
        self.assertEqual(self._held(headers)["counts"], {"engine_queue": 1})
        # the hold is readable without the worker's log
        code, body, _ = self._call("GET", "/v1/cp/gpu-pool")
        self.assertEqual(code, 200)
        self.assertEqual(body["claims_held"]["hosts"]["pool-x"]["counts"], {"engine_queue": 1})
        self.assertEqual(body["claims_held"]["gate_totals"], {"engine_queue": 1})

    def test_an_empty_queue_is_still_no_jobs_available(self):
        code, _, headers = self._next()
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "no_jobs_available")
        self.assertEqual(self._held(headers)["counts"], {})

    def test_ineligible_candidates_are_counted_by_their_eligibility_gate(self):
        # submission refuses a job no live worker matches (422 no_eligible_worker): pin the rows afterwards
        self._sql("UPDATE jobs SET eligible_hosts = '[\"elsewhere\"]' WHERE id = ?", self._submit("build:loop"))
        self._sql("UPDATE jobs SET eligible_kinds = '[\"codex\"]' WHERE id = ?", self._submit("build:loop"))
        code, _, headers = self._next()
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "no_jobs_available")
        self.assertEqual(
            self._held(headers)["counts"], {"ineligible:eligible_hosts": 1, "ineligible:eligible_kinds": 1}
        )

    def test_a_local_route_cap_hold_is_counted(self):
        for _ in range(2):
            self._submit("review:loop", preferred_models=["second-reviewer"])
        with mock.patch.dict(os.environ, {gpu_slots.LOCAL_ROUTE_CAPS_ENV: "second-reviewer=1"}):
            code, body, _ = self._next()
            self.assertEqual(code, 200, body)
            code, _, headers = self._next()
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "role_pool_saturated")
        self.assertIn("local_route_cap=1 (second-reviewer holds 1 of 1)", headers["X-Hive-Claim-Detail"])

    def test_a_pool_share_hold_names_the_engines(self):
        env = {
            gpu_pool.MODE_ENV: "live",
            gpu_pool.ENGINES_ENV: "a,g",
            "HIVE_GPU_POOL_A_SLOTS": "3",
            "HIVE_GPU_REVIEW_RESERVE_A": "1",
            "HIVE_GPU_POOL_A_CLAIM_MODELS": POOL_MODEL,
            "HIVE_GPU_POOL_G_SLOTS": "2",
            "HIVE_GPU_REVIEW_RESERVE_G": "1",
            "HIVE_GPU_POOL_G_MODEL": "muse-glimmer-30b",
            "HIVE_GPU_POOL_G_CODER_ROUTE": "second-coder",
            "HIVE_GPU_POOL_G_CODER_HOSTS": "h1,h2",  # the pool host has no coder route to the second engine
        }
        for _ in range(3):
            self._submit("build:loop")
        with mock.patch.dict(os.environ, env):
            codes = [self._next()[0] for _ in range(2)]
            self.assertEqual(codes, [200, 200])  # a: 3 slots - 1 reserve = 2 coding slots
            code, _, headers = self._next()
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "role_pool_saturated")
        detail = headers["X-Hive-Claim-Detail"]
        self.assertIn("pool_share_full=1 (a: code share 2 held 2; g: host_lacks_coder_route)", detail)
        self.assertIn("fall-through: waiting 1", detail)

    def test_an_unread_live_gpu_pool_rejects_the_claim(self):
        self._submit("review:build:loop")
        env = {
            gpu_pool.MODE_ENV: "live",
            gpu_pool.ENGINES_ENV: "a",
            "HIVE_GPU_POOL_A_SLOTS": "3",
            "HIVE_GPU_POOL_A_CLAIM_MODELS": POOL_MODEL,
        }
        with (
            mock.patch.dict(os.environ, env),
            mock.patch.object(jobs_router, "gpu_pool_read", mock.AsyncMock(side_effect=RuntimeError("boom"))),
            _engine_closed(),
        ):
            code, body, _ = self._next()
        self.assertEqual(code, 503)
        self.assertEqual(body["detail"], "GPU pool admission unavailable")

    # -- unpinned fall-through -----------------------------------------------------------------------------

    def test_an_unpinned_review_falls_through_to_the_first_hosted_model_after_the_wait(self):
        parent = self._submit("build:loop")
        code, body, _ = self._next()
        self.assertEqual((code, body["id"]), (200, parent))  # the author: test-coder
        review = self._submit("review:build:loop", parent_job_id=parent)
        with _engine_closed():
            code, _, headers = self._next()
            self.assertEqual(code, 204)
            self.assertIn("fall-through: waiting 1", headers["X-Hive-Claim-Detail"])
            self._age(review)
            code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["id"], review)
        # not MiMo (first in the list), the first fit; the worker starts its ladder there
        self.assertEqual(body["preferred_models"], ["muse-spark-1.3-contributor"])
        self.assertEqual(body["claim_fallthrough"]["to"], "muse-spark-1.3-contributor")
        self.assertEqual(body["claim_fallthrough"]["from"], POOL_MODEL)
        self.assertEqual(body["claimed_resources"]["model"], "muse-spark-1.3-contributor")
        self.assertEqual(self._col(review, "claimed_model"), "muse-spark-1.3-contributor")
        self.assertIsNone(
            json.loads(self._col(review, "preferred_models") or "null")
        )  # the row keeps the submitter's pin

    def test_an_unpinned_review_without_an_author_never_falls_through(self):
        review = self._submit("review:build:loop")
        self._age(review)
        with _engine_closed():
            code, _, headers = self._next()
        self.assertEqual(code, 204)
        self.assertIn("fall-through: eligible 1", headers["X-Hive-Claim-Detail"])

    def test_an_unpinned_review_leaves_the_authors_family(self):
        parent = self._submit("build:loop", preferred_models=["muse-spark-1.3-contributor"])
        code, body, _ = self._next()
        self.assertEqual((code, body["id"]), (200, parent))
        self.assertEqual(self._col(parent, "claimed_model"), POOL_MODEL)
        self._sql("UPDATE jobs SET claimed_model = 'muse-spark-1.3-contributor' WHERE id = ?", parent)
        review = self._submit("review:build:loop", parent_job_id=parent)
        self._age(review)
        with _engine_closed():
            code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["claim_fallthrough"]["to"], "deepseek-flash")

    def test_an_unpinned_build_falls_through_and_a_budget_blocked_model_is_skipped(self):
        job = self._submit("build:loop")
        self._age(job)
        over = os.path.join(self._td.name, "over.json")
        with open(over, "w", encoding="utf-8") as fh:
            json.dump({"schema_version": 1, "over": {"muse-spark-1.3-contributor": {"mtd_usd": 1}}}, fh)
        with mock.patch.dict(os.environ, {budget_gate.ENV: over}), _engine_closed():
            code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["claim_fallthrough"]["to"], "deepseek-flash")

    def test_a_single_pin_to_the_pool_model_stays_on_the_pool(self):
        job = self._submit("build:loop", preferred_models=[POOL_MODEL])
        self._age(job)
        with _engine_closed():
            code, _, headers = self._next()
        self.assertEqual(code, 204)
        self.assertIn("engine_queue=1", headers["X-Hive-Claim-Detail"])
        self.assertIn("fall-through: eligible 1", headers["X-Hive-Claim-Detail"])

    # -- verify-only on pool hosts ------------------------------------------------------------------------------

    def test_dedicated_verify_runs_on_verify_only_pool_workers_and_nowhere_else(self):
        verifier = self._pool_worker("pool-y", [*POOL_CAPS, el.VERIFY_ONLY_CAPABILITY])
        verify = self._submit("verify:build:loop")
        build = self._submit("build:loop")
        with mock.patch.dict(os.environ, {el.VERIFY_DEDICATED_ENV: "1"}), _engine_closed():
            # the verify-only worker takes the verify job and nothing else
            code, body, _ = self._next(verifier)
            self.assertEqual((code, body["id"]), (200, verify))
            code, _, headers = self._next(verifier)
            self.assertEqual(code, 204)
            self.assertEqual(self._held(headers)["counts"], {"ineligible:verify_only": 1})
            # the ordinary pool worker never sees verify: with the engine closed, its only hold is the build
            self._sql("UPDATE jobs SET status = 'queued', claimed_by = NULL WHERE id = ?", verify)
            code, _, headers = self._next()
            self.assertEqual(code, 204)
            self.assertEqual(self._held(headers)["counts"], {"ineligible:verify_only": 1, "engine_queue": 1})
            self.assertEqual(self._col(build, "status"), "queued")
        # verify loads no engine: the verify-only worker claims it with the engine queue full
        with mock.patch.dict(os.environ, {el.VERIFY_DEDICATED_ENV: "1"}), _engine_closed():
            code, body, _ = self._next(verifier)
        self.assertEqual((code, body["id"]), (200, verify))

    def test_verify_holders_never_count_as_pool_occupancy(self):
        held = self._submit("verify:build:loop")
        self._sql(
            "UPDATE jobs SET status = 'claimed', claimed_by = ?, claimed_model = ?, claim_lease_expires_at = ? "
            "WHERE id = ?",
            self.w,
            POOL_MODEL,
            time.time() + 3600,
            held,
        )
        build = self._submit("build:loop")

        async def _check():
            repo = hive_repo()
            async with repo.connection() as tx:
                rows = await repo.pool_occupancy(tx, provider=None, model=POOL_MODEL, now=time.time())
                rc = await repo.claim_job(
                    tx,
                    job_id=build,
                    agent_urn=self.w,
                    now=time.time(),
                    lease_expires_at=time.time() + 60,
                    runtime="zeroclaw",
                    model=POOL_MODEL,
                    provider="local",
                    cost_tier="A",
                    pool_cap=1,
                    pool_models=[POOL_MODEL],
                )
                await tx.commit()
            return rows, rc

        rows, rc = _run(_check())
        self.assertEqual(rows, [])
        self.assertEqual(rc, 1)  # the cap of one is not spent by the verify holder


if __name__ == "__main__":
    unittest.main()
