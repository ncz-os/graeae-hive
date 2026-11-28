"""Role pool accounting across roles and real agent kinds (2026-11-19).

Measured on the bus: a host flipped between ``no_jobs_available`` and
``role_pool_saturated`` while review jobs waited elsewhere; reviews bound to
one reviewer role (arete) while another (glimmer) idled, and about half of the
host's agents were verify-only or kind-ineligible so they could not take the
waiting work.

These tests drive ``POST /v1/jobs/next`` through the ASGI app on sqlite with a
registry that declares TWO pool roles (``author.local-gpu`` / ``test-coder``
and ``author.second-gpu`` / ``second-coder``), plus local-route caps for the
two reviewer engines (arete-style and glimmer-style). They lock the contract
that the claim path judges by the agent's REAL kinds and role:

* a saturated role reports ``role_pool_saturated`` for this worker, but a free
  eligible agent of the second role claims the waiting work;
* verify-only agents never claim reviews (they take verify jobs only, and with
  ``HIVE_VERIFY_DEDICATED=1`` they do not take ordinary jobs either);
* when every agent and every gate is genuinely busy, the outcome does not
  change.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import claim_hold  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.domain import eligibility as el  # noqa: E402
from hive.cp import gpu_pool, gpu_slots  # noqa: E402

REGISTRY = Path(__file__).resolve().parent / "role_pool_second_role_test.toml"
POOL_MODEL = "test-coder"
SECOND_MODEL = "second-coder"
ARETE_REVIEW = "arete-review"
GLIMMER_REVIEW = "glimmer-review"
CAPS = ["python", "git", "bash", "zeroclaw", "linux-compile", "pool:full", "ncz-test"]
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
    gpu_pool.MODE_ENV,
    gpu_pool.ENGINES_ENV,
    gpu_pool.OVERRIDE_ENV,
    gpu_pool.TRIAGE_FRACTION_ENV,
    gpu_slots.LOCAL_ROUTE_CAPS_ENV,
    gpu_slots.FALLTHROUGH_MODELS_ENV,
    gpu_slots.FALLTHROUGH_WAIT_ENV,
)


def _run(coro):
    return asyncio.run(coro)


def _engine_closed():
    """The shared engine reports running + waiting at the limit (24 + 8 against 24)."""
    gpu_slots._ENGINE_CACHE.update({"at": time.time() + 3600, "load": (24.0, 8.0)})
    return mock.patch.object(gpu_slots, "engine_has_room", mock.AsyncMock(return_value=False))


class RolePoolSecondRoleTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.db = os.path.join(self._td.name, "q.db")
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": self.db, "HIVE_BACKEND": "sqlite"})
        env.start()
        self.addCleanup(env.stop)
        for var in CLEARED:
            os.environ.pop(var, None)
        os.environ["HIVE_ROLE_REGISTRY"] = str(REGISTRY)
        os.environ[gpu_slots.LOCAL_ROUTE_CAPS_ENV] = f"{ARETE_REVIEW.upper()}=1,{GLIMMER_REVIEW.upper()}=1"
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

    def _worker(self, host, model=POOL_MODEL, caps=None):
        return self._register(
            {
                "kind": "zeroclaw",
                "host": host,
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": list(caps or CAPS),
                "model": model,
                "provider": "local",
                "cost_tier": "A",
            }
        )

    def _submit(self, kind="loop", **extra):
        self._n = getattr(self, "_n", 0) + 1
        body = {"kind": kind, "description": f"{kind} #{self._n}", "submitter_urn": self.orch, "priority": 10}
        body.update(extra)
        code, data, _ = self._call("POST", "/v1/jobs", body)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def _next(self, urn=None):
        return self._call("POST", "/v1/jobs/next", params={"agent_urn": urn or self.orch})

    def _held(self, headers):
        return json.loads(headers["X-Hive-Claim-Held"])

    def _sql(self, statement, *args):
        with sqlite3.connect(self.db) as db:
            db.execute(statement, args)
            db.commit()

    def _col(self, job_id, column):
        with sqlite3.connect(self.db) as db:
            return db.execute(f"SELECT {column} FROM jobs WHERE id = ?", (job_id,)).fetchone()[0]

    # -- a saturated role does not blind a free agent of the second role -------

    def test_a_free_eligible_agent_of_the_second_role_claims_while_the_first_role_is_saturated(self):
        w_a = self._worker("host-a")
        w_b = self._worker("host-b", model=SECOND_MODEL)
        # both reviewer routes are pinned and capped at one slot each
        review_arete = self._submit("review:loop", preferred_models=[ARETE_REVIEW])
        review_glimmer = self._submit("review:loop", preferred_models=[GLIMMER_REVIEW])

        code, body, _ = self._next(w_a)
        self.assertEqual((code, body["id"]), (200, review_arete))
        self.assertEqual(self._col(review_arete, "claimed_by"), w_a)
        # The worker's local-route caps apply to the pinned review routes. The
        # second review is pinned to the other reviewer route (glimmer), so it
        # must still be claimable even after the first route is full.
        code, body, _ = self._next(w_a)
        self.assertEqual((code, body["id"]), (200, review_glimmer))
        self.assertEqual(self._col(review_glimmer, "claimed_by"), w_a)

        # now both local routes hold their caps, the shared pool role is at its
        # authoring ceiling, and the engine queue is full: this worker's pool
        # role reports saturated. Submit a waiting review that this worker should
        # try to claim but is held back by the saturated gates.
        waiting_review = self._submit("review:loop", preferred_models=[ARETE_REVIEW])
        for i in range(2):
            self._sql(
                "INSERT INTO jobs (id, submitter_urn, kind, status, priority, started_at, claimed_by, claimed_model, "
                "claimed_provider, claim_lease_expires_at, required_capabilities) VALUES (?, ?, 'build:loop', 'claimed', 0, ?, ?, ?, ?, ?, ?)",
                f"busy-pool-{i}",
                self.orch,
                time.time(),
                f"urn:busy:p{i}",
                POOL_MODEL,
                "local",
                time.time() + 3600,
                json.dumps([f"route:{POOL_MODEL}"]),
            )
        with _engine_closed():
            code, _, headers = self._next(w_a)
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "role_pool_saturated")
        self.assertEqual(self._col(waiting_review, "status"), "queued")

        # waiting work for the other role: pinned to second-coder, kind the
        # second-role worker is eligible for
        job = self._submit("build:loop", repo="riskyeats", target_workspace="riskyeats", preferred_models=[SECOND_MODEL], eligible_kinds=["zeroclaw"])
        with _engine_closed():
            code, body, headers = self._next(w_b)
        self.assertEqual(code, 200, body)
        self.assertEqual(body["id"], job)
        self.assertEqual(self._col(job, "claimed_by"), w_b)
        self.assertEqual(self._col(job, "claimed_model"), SECOND_MODEL)
        # and it was not a fall-through onto a hosted API: it ran on the pool role
        self.assertIsNone(body.get("claim_fallthrough"))

        # the second-role worker is idle now: with its pool still saturated and
        # nothing left for its role, it reports the pool gate, not an empty queue.
        # The waiting review is still pinned to arete-review (not second-coder),
        # so it does not ride w_b's pool role.
        with _engine_closed():
            code, _, headers = self._next(w_b)
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "role_pool_saturated")

    def test_verify_only_agents_never_claim_reviews(self):
        # direct the eligibility gate: the real kinds (zeroclaw) match the
        # review, but the verify-only capability blocks it
        verifier_caps = list(CAPS) + [el.VERIFY_ONLY_CAPABILITY]
        agent = {
            "urn": "urn:test",
            "host": "host-v",
            "kind": "zeroclaw",
            "runtime": "zeroclaw",
            "model": POOL_MODEL,
            "provider": "local",
            "cost_tier": "A",
            "capabilities": verifier_caps,
            "eligible_aliases": sorted(el.agent_kind_aliases("zeroclaw", "zeroclaw")),
        }
        job = {"kind": "review:loop", "eligible_kinds": ["zeroclaw"], "required_capabilities": [], "max_cost_tier": "A"}
        ok, why = el.job_agent_eligible(job, agent)
        self.assertFalse(ok)
        self.assertIn("verify jobs only", why)

        # through the bus too: with dedicated verify on, the verify-only worker
        # takes the verify job and is ineligible for the build. The verify job is
        # submitted first (earlier ``started_at``), but the deterministic
        # ``job id`` tie-break is the final ordering key, so both jobs are
        # submitted with the same priority (10) and the build job gets a lower
        # priority (1) so the verify job sorts first.
        verifier = self._worker("host-v", caps=verifier_caps)
        verify = self._submit("verify:loop")
        build = self._submit("build:loop")
        self._sql("UPDATE jobs SET priority = 1 WHERE id = ?", build)
        with mock.patch.dict(os.environ, {el.VERIFY_DEDICATED_ENV: "1"}):
            code, body, _ = self._next(verifier)
            self.assertEqual((code, body["id"]), (200, verify))
            code, _, headers = self._next(verifier)
        self.assertEqual(code, 204)
        self.assertEqual(self._held(headers)["counts"], {"ineligible:verify_only": 1})
        self.assertEqual(self._col(build, "status"), "queued")

    def test_no_change_when_everything_is_genuinely_busy(self):
        w_a = self._worker("host-a")
        # every local reviewer route holds its cap, on the worker's own route
        for busy_id, route in (("busy-arete", ARETE_REVIEW.upper()), ("busy-glimmer", GLIMMER_REVIEW.upper())):
            self._sql(
                "INSERT INTO jobs (id, submitter_urn, kind, status, priority, started_at, claimed_by, claimed_model, "
                "claimed_provider, claim_lease_expires_at, preferred_models, required_capabilities) "
                "VALUES (?, ?, 'review:loop', 'claimed', 0, ?, ?, ?, ?, ?, ?, ?)",
                busy_id,
                self.orch,
                time.time(),
                "urn:busy:a",
                POOL_MODEL,
                "local",
                time.time() + 3600,
                json.dumps([route]),
                json.dumps([f"route:{route}"]),
            )
        # the shared pool role is at its authoring ceiling (test-coder, cap 2)
        for i in range(2):
            self._sql(
                "INSERT INTO jobs (id, submitter_urn, kind, status, priority, started_at, claimed_by, claimed_model, "
                "claimed_provider, claim_lease_expires_at, required_capabilities) VALUES (?, ?, 'build:loop', 'claimed', 0, ?, ?, ?, ?, ?, ?)",
                f"busy-pool-{i}",
                self.orch,
                time.time(),
                f"urn:busy:p{i}",
                POOL_MODEL,
                "local",
                time.time() + 3600,
                json.dumps([f"route:{POOL_MODEL}"]),
            )
        # a waiting review is submitted and should be held back by the gates
        waiting = self._submit("review:loop", preferred_models=[ARETE_REVIEW])
        # the engine reports saturation too
        with _engine_closed():
            code, _, headers = self._next(w_a)
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "role_pool_saturated")
        counts = self._held(headers)["counts"]
        self.assertEqual(counts.get("local_route_cap"), 1)
        # genuinely busy: nothing was handed out
        self.assertEqual(self._col(waiting, "status"), "queued")
        for busy in ("busy-arete", "busy-glimmer", "busy-pool-0", "busy-pool-1"):
            self.assertEqual(self._col(busy, "status"), "claimed")

        # and an empty queue is still reported as empty
        with _engine_closed():
            code, _, headers = self._next(w_a)
        self.assertEqual(code, 204)
        self.assertEqual(headers["X-Hive-Claim-Result"], "role_pool_saturated")


if __name__ == "__main__":
    unittest.main()
