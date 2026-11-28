"""Bus ``POST /v1/jobs`` submit-time admission must read the multi-model
``models`` list from **active** workers only (2026-11-21 lane-a fix).

The Codex worker registers its full ladder — gpt-6-luna / gpt-6.1-terra /
gpt-6.2-sol — in ``AgentRegister.models``. The bus stores those rungs in the
registration metadata and reads them back on the job-create path
(``create_job``) so a pinned terra or sol is seen as *served* by the worker
that really runs it, rather than producing a
``preferred_model_not_served`` warning.

This suite drives the real router (ASGI transport) and verifies:

* each ladder rung (luna/terra/sol) yields **no** ``preferred_model_not_served``
  warning for an active codex worker;
* an unknown preference still warns;
* an **offline** worker's advertised rungs never satisfy admission — the merge
  in ``create_job`` skips non-active agents, so with only an offline worker
  present the pin warns again.

The worker-registration and claim-provenance coverage lives in
``test_codex_served_model_registration_20261121.py``; this file is the missing
bus router layer.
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

from hive.bus import deps  # noqa: E402
import agent_bus  # noqa: E402

LUNA = "gpt-6-luna"
TERRA = "gpt-6.1-terra"
SOL = "gpt-6.2-sol"
ASTRA = "gpt-6.2-astra"
LADDER = [LUNA, TERRA, SOL]
# A pin that exists ONLY in a worker's advertised models (not in any local /
# fleet-default catalog): the right probe for "does this worker alone serve it?"
WORKER_ONLY_PIN = "gpt-6.3-codex-only-rung"


class BusHarness:
    """One isolated SQLite DB + ASGI client, with a submitter and codex worker(s)."""

    def __init__(self, case):
        self.case = case
        self._td = tempfile.TemporaryDirectory()
        self.case.addCleanup(self._td.cleanup)
        for p in (
            mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "admission.db")}),
            mock.patch.object(deps, "_HIVE_REPO", None),
        ):
            p.start()
            self.case.addCleanup(p.stop)

    async def setup(self):
        await deps.hive_repo().init()
        self.c = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")
        self._app = agent_bus.app
        self.sub = await self._register(
            kind="opencode", runtime="opencode", capabilities=["orchestrate"]
        )

    async def _register(self, **kw):
        r = await self.c.post(
            "/v1/agents/register",
            json={"host": "studio", "status": "online", "cost_tier": "B", "auth_method": "api", **kw},
        )
        if r.status_code != 200:
            raise AssertionError(f"register failed: {r.status_code} {r.text}")
        return r.json()["urn"]

    async def register_codex(self, models=LADDER):
        return await self._register(
            kind="codex", runtime="codex", model=LUNA, provider="local", models=models,
        )

    async def heartbeat_offline(self, urn):
        """Registration forces status='online'; only the heartbeat endpoint can
        take a worker offline (preserving the metadata ladder)."""
        r = await self.c.post(
            "/v1/agents/heartbeat", json={"urn": urn, "status": "offline"}
        )
        if r.status_code != 200:
            raise AssertionError(f"heartbeat failed: {r.status_code} {r.text}")

    def body(self, **kw):
        # repo is required for build:codex (no_resolvable_workspace); a registry
        # slug clears the gate so only model-admission warnings are observable.
        return {
            "kind": "build:codex",
            "description": "lane-a admission",
            "repo": "riskyeats",
            "submitter_urn": self.sub,
            "max_retries": 0,
            "zero_retry_reason": "test terminal disposition without automatic retry",
            **kw,
        }

    async def submit(self, **kw):
        r = await self.c.post("/v1/jobs", json=self.body(**kw))
        if r.status_code != 200:
            raise AssertionError(f"submit failed: {r.status_code} {r.text}")
        return r.json()


class JobCreateAdmissionTests(unittest.IsolatedAsyncioTestCase):
    """``POST /v1/jobs``: preferred-model admission reads active worker metadata."""

    async def asyncSetUp(self):
        self.h = BusHarness(self)
        await self.h.setup()
        await self.h.register_codex()

    async def asyncTearDown(self):
        await self.h.c.aclose()

    async def test_ladder_pins_are_served_and_warn_nothing(self):
        """luna, terra and sol are each registered as served by the active worker."""
        for pin in LADDER:
            data = await self.h.submit(preferred_models=[pin])
            msgs = data.get("warnings") or []
            self.assertFalse(
                any("preferred_model_not_served" in w for w in msgs),
                f"{pin} must be seen as served; got warnings={msgs}",
            )

    async def test_unknown_pin_still_warns(self):
        data = await self.h.submit(preferred_models=["gpt-9-unknown-rung"])
        msgs = data.get("warnings") or []
        self.assertTrue(
            any("preferred_model_not_served" in w for w in msgs),
            f"unknown preference must still warn; got warnings={msgs}",
        )


class JobCreateAdmissionOfflineWorkerTests(unittest.IsolatedAsyncioTestCase):
    """Only ACTIVE workers contribute to the served set.

    An offline worker's advertised rungs must not mask a real availability
    gap: the merge in ``create_job`` filters on ``ACTIVE_AGENT_STATUSES``
    before collecting ``models``, so with only an offline worker present the
    pin warns again.
    """

    async def asyncSetUp(self):
        self.h = BusHarness(self)
        await self.h.setup()
        # An active (non-codex) worker is present so the job reaches the
        # admission block; otherwise no_eligible_worker (422) fires first.
        await self.h._register(kind="zeroclaw", runtime="zeroclaw")
        # The codex worker advertises the ladder PLUS a rung that no
        # local/default catalog serves, then goes offline. If create_job
        # wrongly included offline agents, WORKER_ONLY_PIN would be served.
        codex_urn = await self.h.register_codex(models=LADDER + [WORKER_ONLY_PIN])
        await self.h.heartbeat_offline(codex_urn)

    async def asyncTearDown(self):
        await self.h.c.aclose()

    async def test_offline_worker_models_do_not_satisfy_admission(self):
        data = await self.h.submit(preferred_models=[WORKER_ONLY_PIN])
        msgs = data.get("warnings") or []
        self.assertTrue(
            any("preferred_model_not_served" in w for w in msgs),
            f"offline worker must not advertise {WORKER_ONLY_PIN}; got warnings={msgs}",
        )

    async def test_offline_worker_does_not_mask_ladder_pin(self):
        data = await self.h.submit(preferred_models=[TERRA, WORKER_ONLY_PIN])
        msgs = data.get("warnings") or []
        self.assertTrue(
            any("preferred_model_not_served" in w and WORKER_ONLY_PIN in w for w in msgs),
            f"offline worker must not advertise {WORKER_ONLY_PIN}; got warnings={msgs}",
        )


if __name__ == "__main__":
    unittest.main()
