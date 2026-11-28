"""Bounded-wait fall-through off a saturated GPU pool (operator 2026-11-11).

Local GPU slots first; a job whose first preferred model rides the pool and
that has waited ``HIVE_POOL_FALLTHROUGH_WAIT_S`` while the pool had no room
may be claimed on its next preferred hosted model. Tested both ways: the pure
decision in ``gpu_slots.fallthrough_model`` and the claim path through the
ASGI app (``POST /v1/jobs/next``) for the engine gate, the atomic pool cap
and the non-atomic pool block.
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.core import model_registry, role_slots  # noqa: E402
from hive.cp import gpu_slots  # noqa: E402

REGISTRY = Path(__file__).resolve().parent / "role_pool_registry_test.toml"
POOL_MODEL = "test-coder"
MUSE = "muse-spark-1.3-contributor"

ROLE = role_slots.RoleSlot(
    name="author.local-gpu",
    capabilities=frozenset({"author"}),
    cost_class="local",
    spill_rank=10,
    hard_cap_reason="gpu_slots",
    models=("qwen38",),
    providers=("local",),
    metadata={"pool_default": True, "pool_author_ceiling": 2, "pool_hard_ceiling": 3, "pool_reserve": 1},
)


def _fam(model):
    m = str(model).lower()
    for prefix, fam in (("muse", "meta"), ("deepseek", "deepseek"), ("mimo", "xiaomi"), ("qwen", "qwen")):
        if m.startswith(prefix):
            return fam
    return "model:" + m


def _ft(prefs, kind="build:zeroclaw", waited=1000.0, wait=900.0, **kw):
    with mock.patch.object(model_registry, "off_until_active", return_value=None):
        return gpu_slots.fallthrough_model(
            prefs, ROLE, kind, queued_at=0.0, now=waited, wait_s=wait, family_of=_fam, **kw
        )


class FallthroughDecisionTests(unittest.TestCase):
    def test_a_waited_pool_job_falls_onto_its_next_hosted_model(self):
        self.assertEqual(_ft(["qwen38", MUSE]), MUSE)
        self.assertEqual(_ft(["coder", "deepseek-flash"]), "deepseek-flash")

    def test_a_fresh_job_waits_for_the_pool(self):
        self.assertIsNone(_ft(["qwen38", MUSE], waited=899.0))

    def test_off_when_disabled_or_a_single_pin(self):
        self.assertIsNone(_ft(["qwen38", MUSE], wait=None))
        self.assertIsNone(_ft(["qwen38"]))
        self.assertIsNone(_ft([], wait=None))

    def test_an_unpinned_job_falls_onto_the_first_hosted_model(self):
        # 2026-11-11: an unpinned job named no next model, so it never fell through; now it takes the operator's list
        self.assertEqual(_ft([]), MUSE)
        self.assertEqual(_ft(None), MUSE)
        self.assertIsNone(_ft([], waited=10.0))

    def test_a_job_already_off_the_pool_is_not_touched(self):
        self.assertIsNone(_ft([MUSE, "deepseek-flash"]))

    def test_only_worker_routable_hosted_models_and_never_minimax(self):
        # another local engine, an unknown hosted name and MiniMax are passed over
        self.assertEqual(_ft(["qwen38", "cerberus-reviewer", "gpt-6-luna", "minimax-m3.1-flash", MUSE]), MUSE)
        self.assertIsNone(_ft(["qwen38", "minimax-m3"], allowed={"minimax-m3"}))
        self.assertIsNone(_ft(["qwen38", "gpt-oss-20b"]))

    def test_the_fallback_name_is_normalised(self):
        self.assertEqual(_ft(["qwen38", "  MUSE-Spark-1.3-Contributor "]), MUSE)

    def test_forbidden_names_are_skipped(self):
        self.assertEqual(_ft(["qwen38", "deepseek-flash", MUSE], forbidden=lambda n: n == "deepseek-flash"), MUSE)

    def test_reviews_never_fall_onto_mimo_or_the_author_family(self):
        review = "review:build:zeroclaw"
        self.assertIsNone(_ft(["qwen38", "mimo-v2.6-flash"], kind=review, author_model="deepseek-flash"))
        self.assertEqual(
            _ft(["qwen38", MUSE, "deepseek-flash"], kind=review, author_model="muse-spark-1.3"), "deepseek-flash"
        )
        self.assertEqual(_ft(["qwen38", MUSE], kind=review, author_model="qwen38"), MUSE)

    def test_a_review_without_a_known_author_does_not_fall_through(self):
        self.assertIsNone(_ft(["qwen38", MUSE], kind="review:build:zeroclaw"))
        self.assertIsNone(_ft(["qwen38", MUSE], kind="verify:build:zeroclaw", author_model=""))

    def test_wait_setting(self):
        self.assertEqual(gpu_slots.fallthrough_wait_s({}), gpu_slots.DEFAULT_FALLTHROUGH_WAIT_S)
        self.assertEqual(gpu_slots.fallthrough_wait_s({gpu_slots.FALLTHROUGH_WAIT_ENV: "60"}), 60.0)
        self.assertIsNone(gpu_slots.fallthrough_wait_s({gpu_slots.FALLTHROUGH_WAIT_ENV: "0"}))
        self.assertIsNone(gpu_slots.fallthrough_wait_s({gpu_slots.FALLTHROUGH_WAIT_ENV: "-1"}))

    def test_models_setting(self):
        self.assertNotIn(MUSE, gpu_slots.fallthrough_models({}))
        self.assertEqual(gpu_slots.fallthrough_models({})[0], "deepseek-flash")
        self.assertEqual(
            gpu_slots.fallthrough_models({gpu_slots.FALLTHROUGH_MODELS_ENV: "Deepseek-Flash, x"}),
            ("deepseek-flash", "x"),  # ordered: an unpinned job takes the first fit
        )

    def test_default_models_include_plan_and_cli_seats(self):
        with mock.patch.object(model_registry, "off_until_active", return_value=None):
            models = gpu_slots.fallthrough_models({})
        self.assertTrue(
            {
                "minimax-m3",
                "minimax-m3.1-flash",
                "glm-5.3",
                "qwen4-max",
                "muse-code",
                "gemini-3.8-flash",
                "deepseek-v4.1-flash",
                "claude-sonnet-5-5",
                "gpt-6-luna",
            }.issubset(models)
        )


def _run(coro):
    return asyncio.run(coro)


async def _no_room(*_a, **_k):
    return False


class FallthroughClaimTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.db = os.path.join(self._td.name, "q.db")
        env = mock.patch.dict(
            os.environ,
            {
                "AGENT_BUS_DB": self.db,
                "HIVE_BACKEND": "sqlite",
                "HIVE_ROLE_REGISTRY": str(REGISTRY),
                gpu_slots.FALLTHROUGH_WAIT_ENV: "900",
            },
        )
        env.start()
        self.addCleanup(env.stop)
        off_until = mock.patch.object(model_registry, "off_until_active", return_value=None)
        off_until.start()
        self.addCleanup(off_until.stop)
        for var in (
            "MNEMOS_URL",
            "MNEMOS_TOKEN",
            "HIVE_SHARED_SECRET",
            "HIVE_BUS_ADMIN_TOKEN",
            "HIVE_GPU_SLOTS",
            "HIVE_GPU_METRICS_URL",
            gpu_slots.FALLTHROUGH_MODELS_ENV,
        ):
            os.environ.pop(var, None)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        _run(hive_repo().init())
        self.orch = self._register(
            {"kind": "opencode", "host": "ctl", "runtime": "opencode", "status": "online", "capabilities": ["code"]}
        )
        self.w = self._worker("h0")

    def _call(self, method, path, json_body=None, params=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.request(method, path, json=json_body, params=params)
                try:
                    body = r.json()
                except Exception:
                    body = None
                return r.status_code, body, dict(r.headers)

        return _run(_do())

    def _register(self, payload):
        code, data, _ = self._call("POST", "/v1/agents/register", payload)
        self.assertEqual(code, 200, data)
        return data["urn"]

    def _worker(self, host, model=POOL_MODEL):
        return self._register(
            {
                "kind": "zeroclaw",
                "host": host,
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code"],
                "model": model,
                "provider": "local",
                "cost_tier": "B",
            }
        )

    def _submit(self, kind="loop", **extra):
        self._n = getattr(self, "_n", 0) + 1
        body = {"kind": kind, "description": f"{kind} #{self._n}", "submitter_urn": self.orch, "priority": 10}
        body.update(extra)
        code, data, _ = self._call("POST", "/v1/jobs", body)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def _age(self, job_id, seconds=3600):
        with sqlite3.connect(self.db) as db:
            db.execute("UPDATE jobs SET started_at = started_at - ? WHERE id = ?", (seconds, job_id))

    def _next(self, urn=None):
        return self._call("POST", "/v1/jobs/next", params={"agent_urn": urn or self.w})

    def _claimed_model(self, job_id):
        with sqlite3.connect(self.db) as db:
            return db.execute("SELECT claimed_model FROM jobs WHERE id = ?", (job_id,)).fetchone()[0]

    def _fill_pool(self):
        for _ in range(2):
            self._submit()
        for _ in range(2):
            self.assertEqual(self._next()[0], 200)

    # -- the atomic pool cap (sqlite is atomic) --------------------------------------------------
    def test_atomic_cap_waited_job_falls_through_fresh_one_waits(self):
        self._fill_pool()
        fresh = self._submit(preferred_models=[POOL_MODEL, MUSE])
        code, _b, headers = self._next()
        self.assertEqual(code, 204)
        self.assertEqual(headers.get("x-hive-claim-result"), "role_pool_saturated")
        self._age(fresh)
        code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["id"], fresh)
        self.assertEqual(body["preferred_models"], [MUSE, POOL_MODEL])
        self.assertEqual(body["claim_fallthrough"]["from"], POOL_MODEL)
        self.assertEqual(body["claim_fallthrough"]["to"], MUSE)
        self.assertEqual(body["claimed_resources"]["model"], MUSE)
        self.assertEqual(self._claimed_model(fresh), MUSE)
        # the stored row keeps the submitter's order
        code, row, _ = self._call("GET", f"/v1/jobs/{fresh}")
        self.assertEqual(row["preferred_models"], [POOL_MODEL, MUSE])

    def test_fall_through_claim_takes_no_pool_slot(self):
        self._fill_pool()
        moved = self._submit(preferred_models=[POOL_MODEL, MUSE])
        self._age(moved)
        self.assertEqual(self._next()[0], 200)
        # the pool is still full: another authoring job waits, the fall-through did not free or take a slot
        self._submit()
        self.assertEqual(self._next()[0], 204)

    def test_waited_unpinned_job_falls_onto_the_first_hosted_model(self):
        self._fill_pool()
        plain = self._submit()
        self.assertEqual(self._next()[0], 204)  # inside the bounded wait: held
        self._age(plain)
        code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["claim_fallthrough"]["to"], MUSE)
        self.assertEqual(self._claimed_model(plain), MUSE)

    def test_disabled_fall_through_keeps_the_old_hold(self):
        self._fill_pool()
        job = self._submit(preferred_models=[POOL_MODEL, MUSE])
        self._age(job)
        with mock.patch.dict(os.environ, {gpu_slots.FALLTHROUGH_WAIT_ENV: "0"}):
            self.assertEqual(self._next()[0], 204)

    def test_pool_with_room_keeps_the_job_local(self):
        job = self._submit(preferred_models=[POOL_MODEL, MUSE])
        self._age(job)
        code, body, _ = self._next()
        self.assertEqual(code, 200)
        self.assertNotIn("claim_fallthrough", body)
        self.assertEqual(body["preferred_models"], [POOL_MODEL, MUSE])
        self.assertEqual(self._claimed_model(job), POOL_MODEL)

    def test_a_mixed_case_fallback_is_handed_over_once_and_normalised(self):
        """Review round 1 claim: the rebuild could keep a case variant. fallthrough_model returns the
        normalised name and the rebuild compares normalised names, so the list has it exactly once."""
        self._fill_pool()
        job = self._submit(preferred_models=[POOL_MODEL, " Muse-Spark-1.3-Contributor "])
        self._age(job)
        code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["preferred_models"], [MUSE, POOL_MODEL])
        self.assertEqual(self._claimed_model(job), MUSE)

    # -- the engine-measured gate ----------------------------------------------------------------
    def test_engine_gate_waited_job_falls_through(self):
        job = self._submit(preferred_models=[POOL_MODEL, "minimax-m3", "deepseek-flash"])
        with mock.patch.object(gpu_slots, "engine_has_room", _no_room):
            self.assertEqual(self._next()[0], 204)
            self._age(job)
            code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["claim_fallthrough"]["to"], "deepseek-flash")  # MiniMax passed over
        self.assertEqual(body["preferred_models"][0], "deepseek-flash")

    def test_engine_gate_review_respects_the_author_family(self):
        author_worker = self._worker("h-author", model=MUSE)
        parent = self._submit(preferred_models=[MUSE])
        code, body, _ = self._next(author_worker)
        self.assertEqual((code, body["id"]), (200, parent))
        same = self._submit("review:loop", parent_job_id=parent, preferred_models=[POOL_MODEL, MUSE])
        other = self._submit(
            "review:loop", parent_job_id=parent, preferred_models=[POOL_MODEL, "mimo-v2.6-flash", "deepseek-flash"]
        )
        self._age(same)
        self._age(other)
        with mock.patch.object(gpu_slots, "engine_has_room", _no_room):
            code, body, _ = self._next()
            self.assertEqual(code, 200, body)
            self.assertEqual(body["id"], other)
            self.assertEqual(body["claim_fallthrough"]["to"], "deepseek-flash")  # not MiMo, not the author's Muse
            self.assertEqual(self._next()[0], 204)  # `same` only names the author's family: it waits

    def test_engine_gate_review_without_parent_waits(self):
        job = self._submit("review:loop", preferred_models=[POOL_MODEL, MUSE])
        self._age(job)
        with mock.patch.object(gpu_slots, "engine_has_room", _no_room):
            self.assertEqual(self._next()[0], 204)

    # -- the non-atomic pool block (oracle-era backends) -----------------------------------------
    def test_non_atomic_pool_block_falls_through(self):
        self._fill_pool()
        job = self._submit(preferred_models=[POOL_MODEL, MUSE])
        with mock.patch.object(type(hive_repo()), "supports_atomic_pool_cap", False):
            self.assertEqual(self._next()[0], 204)
            self._age(job)
            code, body, _ = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["claim_fallthrough"]["to"], MUSE)


if __name__ == "__main__":
    unittest.main()
