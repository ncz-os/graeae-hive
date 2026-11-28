"""Pooled GPU slots over the engines that both author and review (operator 2026-11-11).

The pure split (reserve floors, the proportional share, the large-backlog override, review-only and unmeasured
engines), the demand count over bus rows, the claim verdicts, and the claim path through the ASGI app both ways:
``HIVE_GPU_POOL_MODE`` off leaves the claim path as it was, live moves authoring onto a later engine's coder route
and holds a review whose engine share is held.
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
from hive.bus.routers import jobs as jobs_router  # noqa: E402
from hive.cp import (
    gpu_pool,  # noqa: E402
    gpu_slots,  # noqa: E402
)

REGISTRY = Path(__file__).resolve().parent / "role_pool_registry_test.toml"
POOL_MODEL = "test-coder"
SECOND_MODEL = "muse-glimmer-30b"  # a meta-family model in the shipped roster
SECOND_ROUTE = "second-coder"
SECOND_REVIEW = "second-reviewer"


def _engine(name, slots, reserve, **kw):
    return gpu_pool.Engine(name=name, slots=slots, reserve=reserve, slots_source="declared", **kw)


A = _engine("a", 10, 2, claim_models=("qwen38",), review_routes=("a-review",))
G = _engine("g", 8, 2, model=SECOND_MODEL, coder_route=SECOND_ROUTE, review_routes=(SECOND_REVIEW,))


def _demand(queued=0, held=None, rq=None, rh=None):
    return gpu_pool.Demand(coding_queued=queued, coding_held=held or {}, review_queued=rq or {}, review_held=rh or {})


def _shares(split):
    return {s.engine: (s.code, s.review) for s in split.shares}


class SplitTests(unittest.TestCase):
    def test_idle_pool_keeps_only_the_reserves_for_review(self):
        split = gpu_pool.split([A, G], _demand())
        self.assertEqual(_shares(split), {"a": (8, 2), "g": (6, 2)})
        self.assertFalse(split.contended)

    def test_both_backlogs_fit_so_both_get_all_they_ask(self):
        split = gpu_pool.split([A, G], _demand(queued=6, rq={"g": 5}))
        # g's reserve absorbs 2 reviews, the other 3 take g flex; coding keeps the rest
        self.assertEqual(_shares(split), {"a": (8, 2), "g": (3, 5)})

    def test_contended_pool_is_shared_by_backlog(self):
        # flex 14; coding 20, review beyond the reserves 10 -> review ceil(14*10/30)=5
        split = gpu_pool.split([A, G], _demand(queued=20, rq={"g": 12}))
        self.assertTrue(split.contended)
        self.assertEqual(split.review_total, 4 + 5)
        self.assertEqual(_shares(split), {"a": (8, 2), "g": (1, 7)})

    def test_review_share_never_exceeds_an_engines_eligible_demand(self):
        # reviews only g can take: a's flex stays coding even under contention
        split = gpu_pool.split([A, G], _demand(queued=30, rq={"g": 30}))
        self.assertEqual(_shares(split)["a"], (8, 2))
        self.assertEqual(_shares(split)["g"], (0, 8))

    def test_review_flood_leaves_default_engine_author_floor(self):
        arete = _engine("arete", 24, 3, claim_models=("qwen38",))
        demand = _demand(queued=9, rq={"arete": 79})
        split = gpu_pool.split([arete, G], demand)
        self.assertEqual(_shares(split)["arete"], (6, 18))
        for share in split.shares:
            self.assertEqual(share.code + share.review, share.slots)
            self.assertGreaterEqual(share.review, share.reserve)
        self.assertEqual(_shares(split)["g"], (6, 2))

    def test_author_floor_applies_even_with_spare_capacity_on_another_engine(self):
        arete = _engine("arete", 24, 3, claim_models=("qwen38",))
        demand = _demand(queued=1, rq={"arete": 24})
        split = gpu_pool.split([arete, G], demand)
        self.assertEqual(_shares(split)["arete"], (6, 18))
        self.assertTrue(split.contended)

    def test_reserve_is_kept_without_the_override(self):
        split = gpu_pool.split([A, G], _demand(queued=40), override=0)
        self.assertEqual(split.review_total, 4)
        self.assertFalse(split.override_active)

    def test_large_coding_backlog_borrows_unused_reserve(self):
        split = gpu_pool.split([A, G], _demand(queued=40, rq={"g": 1}), override=20)
        self.assertTrue(split.override_active)
        # g's reserve absorbed the one review; a lends both, g lends its one spare
        self.assertEqual(_shares(split), {"a": (10, 0), "g": (7, 1)})

    def test_override_threshold_is_on_the_queued_backlog(self):
        split = gpu_pool.split([A, G], _demand(queued=19, held={"a": 8}), override=20)
        self.assertFalse(split.override_active)

    def test_review_only_engine_keeps_every_slot_for_review(self):
        gemma = _engine("r", 12, 0, review_routes=("r-review",))
        split = gpu_pool.split([A, gemma], _demand(queued=40), override=1)
        self.assertEqual(_shares(split)["r"], (0, 12))

    def test_unmeasured_engine_is_left_out(self):
        split = gpu_pool.split([A, _engine("x", None, 2)], _demand(queued=3))
        self.assertEqual([s.engine for s in split.shares], ["a"])
        self.assertEqual(split.unmeasured, ("x",))

    def test_deterministic(self):
        demand = _demand(queued=13, held={"a": 5}, rq={"g": 4, "a": 2}, rh={"g": 1})
        self.assertEqual(gpu_pool.split([A, G], demand).as_dict(), gpu_pool.split([A, G], demand).as_dict())


class ConfigTests(unittest.TestCase):
    def test_off_by_default_and_engines_from_env(self):
        self.assertEqual(gpu_pool.mode({}), "off")
        self.assertEqual(gpu_pool.mode({gpu_pool.MODE_ENV: "bogus"}), "off")
        env = {
            gpu_pool.ENGINES_ENV: "a, g-2",
            "HIVE_GPU_POOL_A_SLOTS": "24",
            "HIVE_GPU_REVIEW_RESERVE_A": "3",
            "HIVE_GPU_POOL_A_CLAIM_MODELS": "Qwen38,coder",
            "HIVE_GPU_POOL_G_2_SLOTS_URL": "http://engine/slots",
            "HIVE_GPU_POOL_G_2_CODER_ROUTE": SECOND_ROUTE,
        }
        got = gpu_pool.engines(env, read=lambda url: 8 if url.endswith("/slots") else None)
        self.assertEqual(
            [(e.name, e.slots, e.reserve, e.slots_source) for e in got],
            [
                ("a", 24, 3, "declared"),
                ("g-2", 8, gpu_pool.DEFAULT_REVIEW_RESERVE, "measured"),
            ],
        )
        self.assertEqual(got[0].claim_models, ("qwen38", "coder"))

    def test_slot_bodies(self):
        self.assertEqual(gpu_pool.slots_from_body("http://x/slots", '[{"id":0},{"id":1}]'), 2)
        self.assertIsNone(gpu_pool.slots_from_body("http://x/slots", "[]"))
        self.assertIsNone(gpu_pool.slots_from_body("http://x/slots", "nope"))
        body = 'vllm:cache_config_info{block_size="16",max_num_seqs="24"} 1.0'
        self.assertEqual(gpu_pool.slots_from_body("http://x/metrics", body), 24)


class DemandAndVerdictTests(unittest.TestCase):
    def _rows(self):
        return [
            {"kind": "build:zeroclaw", "status": "queued", "preferred_models": "[]"},
            {"kind": "build:zeroclaw", "status": "queued", "preferred_models": '["deepseek-flash"]'},
            {"kind": "build:zeroclaw", "status": "claimed", "preferred_models": "[]", "claimed_model": "qwen38"},
            {"kind": "build:zeroclaw", "status": "claimed", "preferred_models": "[]", "claimed_model": SECOND_MODEL},
            {"kind": "review:loop", "status": "queued", "preferred_models": f'["{SECOND_REVIEW}"]'},
            {"kind": "review:loop", "status": "running", "preferred_models": f'["{SECOND_REVIEW}"]'},
            {"kind": "review:loop", "status": "claimed", "preferred_models": "[]", "claimed_model": "qwen38"},
            {"kind": "verify:loop", "status": "claimed", "preferred_models": f'["{SECOND_REVIEW}"]'},
            {"kind": "build:zeroclaw", "status": "claimed", "claimed_model": "qwen38", "claim_lease_expires_at": 1.0},
        ]

    def test_demand_counts(self):
        d = gpu_pool.demand_from_jobs(self._rows(), [A, G], now=100.0)
        self.assertEqual(d.coding_queued, 1)  # the API-pinned row is off the pool
        self.assertEqual(dict(d.coding_held), {"a": 1, "g": 1})  # the expired lease holds nothing
        self.assertEqual(dict(d.review_queued), {"a": 0, "g": 1})
        # verify holds no slot; the unpinned review a qwen38 worker runs holds Arete
        self.assertEqual(dict(d.review_held), {"a": 1, "g": 1})
        self.assertEqual(d.review_unrouted, 0)

    def test_bound_provider_routes_and_placeholder_occupancy(self):
        arete, glimmer = gpu_pool.engines(
            {
                **POOL_ENV,
                gpu_pool.ENGINES_ENV: "arete,g",
                "HIVE_GPU_POOL_ARETE_SLOTS": "24",
                "HIVE_GPU_REVIEW_RESERVE_ARETE": "3",
                "HIVE_GPU_POOL_ARETE_MODEL": "qwen38",
                "HIVE_GPU_POOL_ARETE_CLAIM_MODELS": "qwen38,tydeus-coder",
                "HIVE_GPU_POOL_ARETE_REVIEW_ROUTES": "tydeus-qwen38",
            }
        )
        rows = [
            ("build:x", "custom.coder", None, []),
            ("review:x", "custom.coder", None, []),
            ("review:x", "custom.reviewer", None, []),
            ("review:x", "local", None, []),
            ("review:x", "tydeus-qwen38", None, []),
            ("build:x", "tydeus-coder", None, []),
            ("review:x", "local", None, [SECOND_REVIEW]),
            ("build:x", "custom.coder", SECOND_MODEL, []),
            ("verify:x", "local", "qwen38", []),
            ("verify:x", "custom.coder", None, []),
            ("review:x", "local", "deepseek-flash", ["tydeus-qwen38", "deepseek-flash"]),
        ]
        demand = gpu_pool.demand_from_jobs(
            [
                {
                    "kind": kind,
                    "status": "running",
                    "claimed_provider": provider,
                    "claimed_model": model,
                    "preferred_models": preferred,
                }
                for kind, provider, model, preferred in rows
            ],
            [arete, glimmer],
            now=0,
        )
        self.assertEqual(demand.coding_held, {"arete": 2, "g": 1})
        self.assertEqual(demand.review_held, {"arete": 3, "g": 1})

    def test_review_provenance_and_default_providers(self):
        env = {
            gpu_pool.ENGINES_ENV: "arete,glimmer",
            "HIVE_GPU_POOL_ARETE_MODEL": "tydeus-qwen38",
            "HIVE_GPU_POOL_ARETE_CLAIM_MODELS": "qwen38",
            "HIVE_GPU_POOL_ARETE_REVIEW_ROUTES": "tydeus-reviewer",
            "HIVE_GPU_POOL_GLIMMER_MODEL": "muse-glimmer-30b",
            "HIVE_GPU_POOL_GLIMMER_REVIEW_ROUTES": "cerberus-reviewer",
        }
        engines = gpu_pool.engines(env)
        self.assertEqual([e.providers for e in engines], [("custom.coder",), ("custom.reviewer",)])
        for model, provider, expected in [
            ("cerberus-reviewer", "custom.reviewer", {"arete": 0, "glimmer": 1}),
            (None, "custom.reviewer", {"arete": 0, "glimmer": 1}),
            ("muse-glimmer-30b", "custom.coder", {"arete": 0, "glimmer": 1}),
            ("tydeus-reviewer", "custom.coder", {"arete": 1, "glimmer": 0}),
            ("tydeus-qwen38", "custom.reviewer", {"arete": 1, "glimmer": 0}),
            ("qwen38", "custom.reviewer", {"arete": 1, "glimmer": 0}),
            ("deepseek-flash", "custom.reviewer", {"arete": 0, "glimmer": 0}),
        ]:
            with self.subTest(model=model, provider=provider):
                row = {"kind": "review:x", "status": "running", "claimed_model": model, "claimed_provider": provider}
                demand = gpu_pool.demand_from_jobs([row], engines, now=0)
                self.assertEqual(demand.review_held, expected)
        overridden = gpu_pool.engines(
            {**env, "HIVE_GPU_POOL_ARETE_PROVIDERS": "custom.foo", "HIVE_GPU_POOL_GLIMMER_PROVIDERS": ""}
        )
        self.assertEqual([e.providers for e in overridden], [("custom.foo",), ()])

    def test_total_stops_both_kinds_when_opposite_share_is_overheld(self):
        for row, demand in [
            ({"kind": "build:x"}, _demand(queued=6, rh={"a": 10})),
            ({"kind": "review:x"}, _demand(held={"a": 10}, rq={"a": 6})),
        ]:
            split = gpu_pool.split([A], demand)
            verdict = gpu_pool.claim_verdict(
                [A],
                split,
                demand,
                row,
                claim_model="qwen38",
                family_of=None,
                author_ok=None,
                lane_b=lambda _: False,
            )
            self.assertEqual(verdict.action, "full")
            self.assertIn("all 10 slots held", verdict.reason)
            snapshot = gpu_pool.snapshot([A], demand, split, mode_="live", now=0)
            self.assertTrue(snapshot["engines"][0]["over"])

    def _verdict(self, row, split, demand, **kw):
        kw.setdefault("claim_model", "qwen38")
        return gpu_pool.claim_verdict(
            [A, G],
            split,
            demand,
            row,
            family_of=kw.pop("family_of", lambda m: "meta"),
            author_ok=kw.pop("author_ok", lambda m, r: True),
            lane_b=kw.pop("lane_b", lambda r: False),
            **kw,
        )

    def test_coding_fills_the_first_engine_then_moves(self):
        demand = _demand(queued=10, held={"a": 8})
        split = gpu_pool.split([A, G], demand)
        verdict = self._verdict({"kind": "build:x", "preferred_models": []}, split, demand)
        self.assertEqual(
            (verdict.action, verdict.engine, verdict.model, verdict.route), ("move", "g", SECOND_MODEL, SECOND_ROUTE)
        )
        self.assertEqual(self._verdict({"kind": "build:x"}, split, _demand(queued=10)).action, "allow")

    def test_moves_refused_keep_the_job_off_the_engine(self):
        demand = _demand(queued=10, held={"a": 8})
        split = gpu_pool.split([A, G], demand)
        row = {"kind": "build:x"}
        self.assertEqual(self._verdict(row, split, demand, author_ok=lambda m, r: False).action, "full")
        self.assertEqual(self._verdict(row, split, demand, family_of=lambda m: "model:" + m).action, "full")
        self.assertEqual(self._verdict(row, split, demand, lane_b=lambda r: True).action, "full")

    def test_not_governed(self):
        demand = _demand(held={"a": 8})
        split = gpu_pool.split([A, G], demand)
        self.assertIsNone(self._verdict({"kind": "verify:x"}, split, demand))
        self.assertIsNone(self._verdict({"kind": "build:x", "preferred_models": ["deepseek-flash"]}, split, demand))
        self.assertIsNone(self._verdict({"kind": "build:x", "required_capabilities": ["route:minimax"]}, split, demand))
        self.assertIsNone(self._verdict({"kind": "build:x"}, split, demand, claim_model="minimax-m3"))
        self.assertIsNone(self._verdict({"kind": "review:x", "preferred_models": ["deepseek-flash"]}, split, demand))

    def test_review_share(self):
        demand = _demand(rh={"g": 2})
        split = gpu_pool.split([A, G], demand)
        row = {"kind": "review:x", "preferred_models": [SECOND_REVIEW]}
        self.assertEqual(self._verdict(row, split, demand).action, "full")
        demand = _demand(rq={"g": 3}, rh={"g": 2})
        self.assertEqual(self._verdict(row, gpu_pool.split([A, G], demand), demand).action, "allow")

    def test_route_concurrency(self):
        class R:
            def __init__(self, id, in_flight):
                self.id, self.launch, self.model, self.in_flight = id, id, "", in_flight

        split = gpu_pool.split([A, G], _demand(rq={"g": 5}))
        got = gpu_pool.route_concurrency([A, G], split, [R(SECOND_REVIEW, 2), R("deepseek-flash", 1)])
        self.assertEqual(got, {SECOND_REVIEW: 5})


def _run(coro):
    return asyncio.run(coro)


POOL_ENV = {
    gpu_pool.ENGINES_ENV: "a,g",
    "HIVE_GPU_POOL_A_SLOTS": "3",
    "HIVE_GPU_REVIEW_RESERVE_A": "1",
    "HIVE_GPU_POOL_A_CLAIM_MODELS": POOL_MODEL,
    "HIVE_GPU_POOL_G_SLOTS": "2",
    "HIVE_GPU_REVIEW_RESERVE_G": "1",
    "HIVE_GPU_POOL_G_MODEL": SECOND_MODEL,
    "HIVE_GPU_POOL_G_CODER_ROUTE": SECOND_ROUTE,
    "HIVE_GPU_POOL_G_REVIEW_ROUTES": SECOND_REVIEW,
}


class PoolClaimTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.db = os.path.join(self._td.name, "q.db")
        env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": self.db, "HIVE_BACKEND": "sqlite", "HIVE_ROLE_REGISTRY": str(REGISTRY), **POOL_ENV},
        )
        env.start()
        self.addCleanup(env.stop)
        for var in (
            "MNEMOS_URL",
            "MNEMOS_TOKEN",
            "HIVE_SHARED_SECRET",
            "HIVE_BUS_ADMIN_TOKEN",
            "HIVE_GPU_SLOTS",
            "HIVE_GPU_METRICS_URL",
            "HIVE_QWEN_ENGINE_METRICS_URL",
            gpu_slots.LOCAL_ROUTE_CAPS_ENV,
            gpu_slots.FALLTHROUGH_MODELS_ENV,
            gpu_pool.MODE_ENV,
            gpu_pool.OVERRIDE_ENV,
        ):
            os.environ.pop(var, None)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        _run(hive_repo().init())
        self.orch = self._register(
            {"kind": "opencode", "host": "ctl", "runtime": "opencode", "status": "online", "capabilities": ["code"]}
        )
        self.w = self._register(
            {
                "kind": "zeroclaw",
                "host": "h0",
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code"],
                "model": POOL_MODEL,
                "provider": "local",
                "cost_tier": "B",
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
                return r.status_code, body

        return _run(_do())

    def _register(self, payload):
        code, data = self._call("POST", "/v1/agents/register", payload)
        self.assertEqual(code, 200, data)
        return data["urn"]

    def _submit(self, kind="loop", **extra):
        self._n = getattr(self, "_n", 0) + 1
        body = {"kind": kind, "description": f"{kind} #{self._n}", "submitter_urn": self.orch, "priority": 10}
        body.update(extra)
        code, data = self._call("POST", "/v1/jobs", body)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def _next(self):
        return self._call("POST", "/v1/jobs/next", params={"agent_urn": self.w})

    def _claimed_model(self, job_id):
        with sqlite3.connect(self.db) as db:
            return db.execute("SELECT claimed_model FROM jobs WHERE id = ?", (job_id,)).fetchone()[0]

    def _claims(self, n):
        out = []
        for _ in range(n):
            code, body = self._next()
            out.append((code, body))
        return out

    def test_off_keeps_the_legacy_author_ceiling(self):
        for _ in range(4):
            self._submit()
        codes = [code for code, _ in self._claims(3)]
        self.assertEqual(codes, [200, 200, 204])
        code, body = self._call("GET", "/v1/cp/gpu-pool")
        self.assertEqual((code, body["mode"]), (200, "off"))

    def test_minimax_pinned_job_skips_a_full_arete_pool(self):
        engine = _engine("arete", 24, 3, claim_models=(POOL_MODEL,))
        # A shared worker advertises its local coder route, but the job pin
        # selects MiniMax. Fill every local slot with real active claim rows.
        with mock.patch.object(jobs_router, "_live_gpu_pool_engines", return_value=[engine]):
            held = [self._submit() for _ in range(24)]
            with sqlite3.connect(self.db) as db:
                db.execute("UPDATE agents SET provider=? WHERE urn=?", (f"custom.{POOL_MODEL}", self.w))
                db.executemany(
                    "UPDATE jobs SET status='claimed', claimed_model=?, claimed_provider='local', "
                    "claim_lease_expires_at=9999999999 WHERE id=?",
                    [(POOL_MODEL, job_id) for job_id in held],
                )
            self._submit(preferred_models=[POOL_MODEL])
            self.assertEqual(self._next()[0], 204)
            fresh = self._submit(preferred_models=["MiniMax-M3.1-Flash"])
            code, body = self._next()
            self.assertEqual(code, 200, body)
            self.assertEqual(body["id"], fresh)
            self.assertNotIn("claim_fallthrough", body)
            self.assertEqual(body["claimed_resources"]["model"], "minimax-m3.1-flash")
            self.assertEqual(body["claimed_resources"]["provider"], "minimax")
            self.assertEqual(self._claimed_model(fresh), "minimax-m3.1-flash")
            self.assertEqual(self._call("GET", "/v1/slots/minimax")[1]["held"], 1)

    def test_live_moves_authoring_onto_the_next_engine(self):
        jobs = [self._submit() for _ in range(4)]
        with mock.patch.dict(os.environ, {gpu_pool.MODE_ENV: "live"}):
            claims = self._claims(4)
            code, view = self._call("GET", "/v1/cp/gpu-pool")
        self.assertEqual([c for c, _ in claims], [200, 200, 200, 204])
        moved = claims[2][1]
        self.assertEqual(
            moved["claim_gpu_pool"], {"action": "move", "engine": "g", "model": SECOND_MODEL, "route": SECOND_ROUTE}
        )
        self.assertIn(f"route:{SECOND_ROUTE}", moved["required_capabilities"])
        self.assertEqual(moved["claimed_resources"]["model"], SECOND_MODEL)
        self.assertEqual(self._claimed_model(moved["id"]), SECOND_MODEL)
        self.assertNotIn("claim_gpu_pool", claims[0][1])
        self.assertEqual({self._claimed_model(b["id"]) for _, b in claims[:2]}, {POOL_MODEL})
        self.assertEqual(len(jobs), 4)
        # the stored row is unchanged
        code, row = self._call("GET", f"/v1/jobs/{moved['id']}")
        self.assertNotIn(f"route:{SECOND_ROUTE}", row.get("required_capabilities") or [])
        self.assertEqual(code, 200)
        self.assertEqual(view["mode"], "live")
        self.assertEqual(
            {s["engine"]: (s["code"], s["review"]) for s in view["split"]["shares"]}, {"a": (2, 1), "g": (1, 1)}
        )
        self.assertEqual(view["demand"]["coding_held"], {"a": 2, "g": 1})

    def test_live_moves_when_the_first_engine_gate_refuses(self):
        async def _no_room(*_a, **_k):
            return False

        self._submit()
        with (
            mock.patch.dict(os.environ, {gpu_pool.MODE_ENV: "live"}),
            mock.patch.object(gpu_slots, "engine_has_room", _no_room),
        ):
            code, body = self._next()
        self.assertEqual(code, 200, body)
        self.assertEqual(body["claim_gpu_pool"]["engine"], "g")

    def test_live_tier_floor_keeps_the_job_off_the_weaker_engine(self):
        for _ in range(3):
            self._submit()
        with (
            mock.patch.dict(os.environ, {gpu_pool.MODE_ENV: "live"}),
            mock.patch.object(jobs_router, "_gpu_pool_author_ok", lambda m, r: False),
        ):
            codes = [c for c, _ in self._claims(3)]
        self.assertEqual(codes, [200, 200, 204])

    def test_live_move_needs_a_listed_coder_host(self):
        for _ in range(3):
            self._submit()
        with mock.patch.dict(os.environ, {gpu_pool.MODE_ENV: "live", "HIVE_GPU_POOL_G_CODER_HOSTS": "elsewhere"}):
            claims = self._claims(3)
        self.assertEqual([c for c, _ in claims], [200, 200, 204])
        self.assertFalse(any(b and b.get("claim_gpu_pool") for _, b in claims))

    def test_movable_host_list(self):
        engine = _engine("g", 8, 2, model=SECOND_MODEL, coder_route=SECOND_ROUTE, coder_hosts=("hydra",))
        ok = dict(family_of=lambda m: "meta", author_ok=lambda m, r: True)
        self.assertEqual(gpu_pool.movable(engine, {}, host="hydra", **ok), "")
        self.assertEqual(gpu_pool.movable(engine, {}, host="achilles", **ok), "host_lacks_coder_route")
        self.assertEqual(gpu_pool.movable(G, {}, host="achilles", **ok), "")

    def test_live_lane_b_is_never_moved(self):
        for _ in range(3):
            self._submit(repo="riskyeats")
        with mock.patch.dict(os.environ, {gpu_pool.MODE_ENV: "live"}):
            claims = self._claims(3)
        self.assertEqual([c for c, _ in claims], [200, 200, 204])
        self.assertFalse(any(b and b.get("claim_gpu_pool") for _, b in claims))

    def test_live_review_holds_at_the_engine_share(self):
        for _ in range(3):
            self._submit("review:loop", preferred_models=[SECOND_REVIEW])
        # off: no cap on that route at all
        with mock.patch.dict(os.environ, {gpu_pool.MODE_ENV: "live"}):
            claims = self._claims(3)
        # g: reserve 1 + its 1 flex slot (no coding demand) = 2 reviews; the third waits
        self.assertEqual([c for c, _ in claims], [200, 200, 204])

    def test_gpu_share_applies_without_a_pool_role_and_supersedes_local_route_cap(self):
        # This model is bound to the second GPU engine but has no registry pool role.
        self.w = self._register(
            {
                "kind": "zeroclaw",
                "host": "other",
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code"],
                "model": SECOND_MODEL,
                "provider": "local",
                "cost_tier": "B",
            }
        )
        for _ in range(3):
            self._submit("review:loop", preferred_models=[SECOND_REVIEW])
        with mock.patch.dict(
            os.environ,
            {
                gpu_pool.MODE_ENV: "live",
                gpu_slots.LOCAL_ROUTE_CAPS_ENV: f"{SECOND_REVIEW.upper()}=1",
            },
        ):
            claims = self._claims(3)
        # The GPU verdict permits two reviews even though the legacy route cap
        # is one, then holds the third at the GPU engine's review share.
        self.assertEqual([code for code, _ in claims], [200, 200, 204])

    def test_off_review_on_that_route_is_not_capped(self):
        for _ in range(3):
            self._submit("review:loop", preferred_models=[SECOND_REVIEW])
        self.assertEqual([c for c, _ in self._claims(3)], [200, 200, 200])


class HeldReviewTests(unittest.TestCase):
    def test_an_unpinned_review_running_on_an_engine_holds_its_review_side(self):
        rows = [
            {"kind": "review:build:zeroclaw", "status": "claimed", "preferred_models": [], "claimed_model": "qwen38"},
            {"kind": "review:build:zeroclaw", "status": "queued", "preferred_models": [], "claimed_model": None},
        ]
        demand = gpu_pool.demand_from_jobs(rows, [A, G], now=0.0)
        self.assertEqual(demand.review_held["a"], 1)
        self.assertEqual(demand.review_unrouted, 1)

    def test_an_unknown_claimed_model_stays_unrouted(self):
        rows = [{"kind": "review:x", "status": "claimed", "preferred_models": [], "claimed_model": "muse-spark-1.3"}]
        demand = gpu_pool.demand_from_jobs(rows, [A, G], now=0.0)
        self.assertEqual(demand.review_held, {"a": 0, "g": 0})
        self.assertEqual(demand.review_unrouted, 1)


class UnroutedReviewDemandTests(unittest.TestCase):
    """Live 2026-11-11: 29 queued unpinned reviews counted as nothing, so the split lent the whole pool to coding
    (review share 4 of 27) and the engine queue then held every review back."""

    def test_queued_unpinned_reviews_are_review_demand_on_the_first_engine(self):
        rows = [{"kind": "review:build:zeroclaw", "status": "queued", "preferred_models": []} for _ in range(5)]
        demand = gpu_pool.demand_from_jobs(rows, [A, G], now=0.0)
        self.assertEqual(demand.review_queued, {"a": 5, "g": 0})
        self.assertEqual(demand.review_unrouted, 5)
        self.assertEqual(demand.review_total, 5)
        # a: 2 reserve + 3 of the flex slots go to review, coding keeps the rest
        self.assertEqual(_shares(gpu_pool.split([A, G], demand)), {"a": (5, 5), "g": (6, 2)})

    def test_an_unpinned_review_claim_is_judged_against_the_workers_engine(self):
        demand = _demand(rh={"a": 2})
        split = gpu_pool.split([A, G], demand)
        row = {"kind": "review:build:zeroclaw", "preferred_models": []}
        verdict = gpu_pool.claim_verdict(
            [A, G],
            split,
            demand,
            row,
            claim_model="qwen38",
            family_of=lambda m: "meta",
            author_ok=lambda m, r: True,
            lane_b=lambda r: False,
        )
        self.assertEqual((verdict.action, verdict.engine), ("full", "a"))
        self.assertEqual(verdict.reason, "a: review share 2 held 2")
        demand = _demand(rq={"a": 3}, rh={"a": 2})
        verdict = gpu_pool.claim_verdict(
            [A, G],
            gpu_pool.split([A, G], demand),
            demand,
            row,
            claim_model="qwen38",
            family_of=lambda m: "meta",
            author_ok=lambda m, r: True,
            lane_b=lambda r: False,
        )
        self.assertEqual(verdict.action, "allow")
        # a worker off every pooled engine is not governed
        self.assertIsNone(
            gpu_pool.claim_verdict(
                [A, G],
                split,
                demand,
                row,
                claim_model="deepseek-flash",
                family_of=lambda m: "meta",
                author_ok=lambda m, r: True,
                lane_b=lambda r: False,
            )
        )


class TriageCapTests(unittest.TestCase):
    """Live 2026-11-11: 22 triage:backlog-recheck runs (2-minute jobs) held 17-43 min each, 21 of 27 slots."""

    def _verdict(self, row, demand, engines_=None, **env):
        engines_ = engines_ or [A]
        with mock.patch.dict(os.environ, env):
            return gpu_pool.claim_verdict(
                engines_,
                gpu_pool.split(engines_, demand),
                demand,
                row,
                claim_model="qwen38",
                family_of=lambda m: "meta",
                author_ok=lambda m, r: True,
                lane_b=lambda r: False,
            )

    def test_triage_is_counted_inside_the_coding_share(self):
        rows = [
            {"kind": "triage:backlog-recheck", "status": "claimed", "claimed_model": "qwen38"},
            {"kind": "triage:backlog-recheck", "status": "running", "claimed_model": "qwen38"},
            {"kind": "build:zeroclaw", "status": "claimed", "claimed_model": "qwen38"},
            {"kind": "triage:backlog-recheck", "status": "queued"},
            {"kind": "verify:build:zeroclaw", "status": "claimed", "claimed_model": "qwen38"},
        ]
        demand = gpu_pool.demand_from_jobs(rows, [A, G], now=0.0)
        self.assertEqual(demand.coding_held, {"a": 3, "g": 0})
        self.assertEqual(demand.triage_held, {"a": 2, "g": 0})
        self.assertEqual(demand.coding_queued, 1)
        self.assertEqual(demand.as_dict()["triage_held"], {"a": 2, "g": 0})

    def test_the_cap_is_a_fraction_of_the_code_share(self):
        with mock.patch.dict(os.environ, {gpu_pool.TRIAGE_FRACTION_ENV: ""}):
            self.assertEqual(gpu_pool.triage_cap(8), 4)
            self.assertEqual(gpu_pool.triage_cap(1), 1)
            self.assertEqual(gpu_pool.triage_cap(0), 0)
        self.assertEqual(gpu_pool.triage_cap(23, 0.34), 8)
        self.assertIsNone(gpu_pool.triage_cap(8, 1.0))
        with mock.patch.dict(os.environ, {gpu_pool.TRIAGE_FRACTION_ENV: "junk"}):
            self.assertEqual(gpu_pool.triage_fraction(), gpu_pool.DEFAULT_TRIAGE_FRACTION)

    def test_triage_stops_at_its_cap_while_builds_still_claim(self):
        # a: 10 slots, 2 reserve, no review demand -> code share 8 -> triage cap 4
        demand = gpu_pool.Demand(coding_queued=3, coding_held={"a": 4}, triage_held={"a": 4})
        triage = {"kind": "triage:backlog-recheck", "preferred_models": []}
        verdict = self._verdict(triage, demand)
        self.assertEqual(verdict.action, "full")
        self.assertEqual(verdict.reason, "a: triage cap 4 of code share 8 held 4")
        self.assertEqual(self._verdict({"kind": "build:zeroclaw"}, demand).action, "allow")
        self.assertEqual(self._verdict(triage, demand, **{gpu_pool.TRIAGE_FRACTION_ENV: "1"}).action, "allow")
        # below the cap, triage claims like any authoring job
        demand = gpu_pool.Demand(coding_queued=3, coding_held={"a": 4}, triage_held={"a": 3})
        self.assertEqual(self._verdict(triage, demand).action, "allow")

    def test_capped_triage_moves_to_a_later_engine_with_room(self):
        demand = gpu_pool.Demand(coding_queued=3, coding_held={"a": 4}, triage_held={"a": 4})
        verdict = self._verdict({"kind": "triage:x"}, demand, engines_=[A, G])
        self.assertEqual((verdict.action, verdict.engine), ("move", "g"))


if __name__ == "__main__":
    unittest.main()
