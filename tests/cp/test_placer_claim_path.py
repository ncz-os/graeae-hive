"""Bus-level placer tests through the ASGI app: ``POST /v1/jobs/next`` with the
placer off (legacy contract unchanged), in dry_run (records only) and live
(a job that failed on one host is re-offered to a different capable host),
plus ``GET /v1/cp/hosts``."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.cp.placer import PLACER_MODE_ENV  # noqa: E402

LEGACY_CLAIM_KEYS = {
    "codex_model_authorization",  # D8: the claim returns the stored per-job authorization
    "id",
    "submitter_urn",
    "parent_job_id",
    "kind",
    "description",
    "priority",
    "deadline",
    "required_capabilities",
    "eligible_kinds",
    "eligible_hosts",
    "project",
    "max_cost_tier",
    "preferred_providers",
    "preferred_models",
    "mnemos_refs",
    "depends_on",
    "site",
    "repo",
    "head_branch",
    "base_branch",
    "pr_number",
    "status",
    "claimed_by",
    "claimed_at",
    "claim_lease_expires_at",
    "claimed_resources",
}


def _run(coro):
    return asyncio.run(coro)


class PlacerClaimPathTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": os.path.join(self._td.name, "p.db"), "HIVE_BACKEND": "sqlite"},
        )
        env.start()
        self.addCleanup(env.stop)
        for var in (
            "MNEMOS_URL",
            "MNEMOS_TOKEN",
            "HIVE_SHARED_SECRET",
            "HIVE_BUS_ADMIN_TOKEN",
            PLACER_MODE_ENV,
            "HIVE_HOST_CAPS_FILE",
        ):
            os.environ.pop(var, None)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        _run(hive_repo().init())
        self.orch = self._register(
            {
                "kind": "opencode",
                "host": "ctl",
                "runtime": "opencode",
                "status": "online",
                "capabilities": ["code", "orchestrate"],
                "cost_tier": "C",
            }
        )
        self.w1 = self._register(
            {
                "kind": "zeroclaw",
                "host": "alpha",
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code"],
                "cost_tier": "B",
            }
        )
        self.w2 = self._register(
            {
                "kind": "zeroclaw",
                "host": "beta",
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code"],
                "cost_tier": "B",
            }
        )

    # ---- harness ----
    def _call(self, method, path, json_body=None, actor=None, params=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                headers = {"X-Hive-Actor": actor} if actor else None
                r = await c.request(method, path, json=json_body, headers=headers, params=params)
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

    def _watcher(self, host, specs):
        return self._register(
            {
                "kind": "system",
                "host": host,
                "runtime": "system",
                "status": "online",
                "capabilities": [],
                "metadata": {"specs": specs},
            }
        )

    def _submit(self, kind="loop", **extra):
        body = {"kind": kind, "description": f"placer {kind}", "submitter_urn": self.orch, "priority": 10}
        body.update(extra)
        code, data, _ = self._call("POST", "/v1/jobs", body)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def _next(self, urn):
        return self._call("POST", "/v1/jobs/next", params={"agent_urn": urn})

    def _fail(self, job_id, urn, reason="tests failed"):
        code, data, _ = self._call(
            "PATCH",
            f"/v1/jobs/{job_id}",
            {"status": "failed", "claimed_by": urn, "result": {"failure_reason": reason}},
            actor=urn,
        )
        self.assertEqual(code, 200, data)

    def _sql(self, sql, params=()):
        async def _do():
            async with hive_repo().connection() as db:
                async with db.execute(sql, params) as cur:
                    rows = await cur.fetchall()
                await db.commit()
                return rows

        return _run(_do())

    def _job_row(self, job_id):
        row = self._sql("SELECT status, failed_hosts, placement_reason, requirements FROM jobs WHERE id=?", (job_id,))[
            0
        ]
        return {
            "status": row[0],
            "failed_hosts": json.loads(row[1]) if row[1] else None,
            "placement_reason": row[2],
            "requirements": row[3],
        }

    def _decisions(self):
        if not self._sql("SELECT name FROM sqlite_master WHERE type='table' AND name='decisions'"):
            return []
        return self._sql("SELECT job_id, action, mode FROM decisions WHERE loop='placer' ORDER BY created_at")

    def _clear_backoff(self, job_id):
        self._sql("UPDATE jobs SET retry_backoff_until=NULL WHERE id=?", (job_id,))

    # ---- off: legacy contract unchanged ----
    def test_placer_off_claims_as_before_and_writes_nothing(self):
        jid = self._submit()
        code, body, _ = self._next(self.w1)
        self.assertEqual(code, 200)
        self.assertEqual(body["id"], jid)
        self.assertEqual(set(body), LEGACY_CLAIM_KEYS)
        row = self._job_row(jid)
        self.assertIsNone(row["placement_reason"])
        self.assertIsNone(row["failed_hosts"])
        self.assertEqual(self._decisions(), [])
        # a failure with the placer off leaves failed_hosts alone too
        self._fail(jid, self.w1)
        self.assertIsNone(self._job_row(jid)["failed_hosts"])
        self.assertEqual(self._decisions(), [])
        self.assertEqual(self._sql("SELECT count(*) FROM sqlite_master WHERE name='host_caps'")[0][0], 0)

    # ---- dry_run: records, never changes the outcome ----
    def test_dry_run_records_but_still_hands_the_job_to_a_failed_host(self):
        jid = self._submit()
        with mock.patch.dict(os.environ, {PLACER_MODE_ENV: "dry_run"}):
            code, body, _ = self._next(self.w1)
            self.assertEqual(code, 200)
            self._fail(jid, self.w1)
            self.assertEqual(self._job_row(jid)["status"], "queued")
            self.assertIsNone(self._job_row(jid)["failed_hosts"])  # dry run: not written
            self._clear_backoff(jid)
            code, body, _ = self._next(self.w1)  # same host gets it again
            self.assertEqual(code, 200)
            self.assertEqual(body["id"], jid)
        actions = [a for _, a, _ in self._decisions()]
        self.assertIn("would_place", actions)
        self.assertIn("would_add_failed_host", actions)
        self.assertTrue(self._job_row(jid)["placement_reason"].startswith("dry_run:placed:alpha"))
        self.assertTrue(all(mode == "dry_run" for _, _, mode in self._decisions()))

    # ---- live: re-offer to a different capable host ----
    def test_live_reoffers_a_failed_job_to_a_different_host(self):
        jid = self._submit()
        with mock.patch.dict(os.environ, {PLACER_MODE_ENV: "live"}):
            code, body, _ = self._next(self.w1)
            self.assertEqual(code, 200)
            self.assertEqual(self._job_row(jid)["placement_reason"], "live:placed:alpha")
            self._fail(jid, self.w1)
            row = self._job_row(jid)
            self.assertEqual(row["status"], "queued")
            self.assertEqual(row["failed_hosts"], ["alpha"])
            self._clear_backoff(jid)
            code, _, headers = self._next(self.w1)
            self.assertEqual(code, 204)
            self.assertEqual(headers.get("x-hive-claim-result"), "no_jobs_available")
            self.assertIn("refused_here:", self._job_row(jid)["placement_reason"])
            code, body, _ = self._next(self.w2)
            self.assertEqual(code, 200)
            self.assertEqual(body["id"], jid)
            self.assertEqual(body["claimed_by"], self.w2)
            self.assertEqual(self._job_row(jid)["placement_reason"], "live:placed:beta")
        actions = [a for _, a, _ in self._decisions()]
        self.assertEqual(actions.count("placed"), 2)
        self.assertIn("add_failed_host", actions)

    def test_live_kind_requirement_uses_watcher_arch(self):
        self._watcher("alpha", {"arch": "aarch64", "cpu_threads": 4, "ram_gb": 8})
        self._watcher("beta", {"arch": "x86_64", "cpu_threads": 16, "ram_gb": 64})
        with mock.patch.dict(os.environ, {PLACER_MODE_ENV: "live"}):
            self._call("GET", "/v1/cp/hosts", params={"refresh": "true"})  # populate host_caps from the watcher specs
            jid = self._submit(kind="image:aarch64")
            code, _, _ = self._next(self.w2)  # amd64 host: refused
            self.assertEqual(code, 204)
            reason = self._job_row(jid)["placement_reason"]
            self.assertTrue(reason.startswith("live:placeable:alpha;refused_here:no_host_matches"), reason)
            code, body, _ = self._next(self.w1)
            self.assertEqual(code, 200)
            self.assertEqual(body["id"], jid)

    def test_live_explicit_requirements_column_blocks_every_host_with_a_reason(self):
        jid = self._submit()
        self._sql("UPDATE jobs SET requirements=? WHERE id=?", (json.dumps({"needs_npu": True}), jid))
        with mock.patch.dict(os.environ, {PLACER_MODE_ENV: "live"}):
            code, _, _ = self._next(self.w1)
            self.assertEqual(code, 204)
            reason = self._job_row(jid)["placement_reason"]
            self.assertTrue(reason.startswith("live:no_host_matches_requirement"), reason)
            self.assertIn("no npu", reason)

    def test_live_legacy_pin_still_filters_and_unsatisfiable_pin_is_explained(self):
        # submit-time admission refuses a pin to a host with no worker, so the
        # stranded pin (a host that left the fleet after submit) is set directly
        jid = self._submit()
        self._sql("UPDATE jobs SET eligible_hosts=? WHERE id=?", (json.dumps(["gone-host"]), jid))
        with mock.patch.dict(os.environ, {PLACER_MODE_ENV: "live"}):
            code, _, _ = self._next(self.w1)
            self.assertEqual(code, 204)
            self.assertTrue(
                self._job_row(jid)["placement_reason"].startswith("live:legacy_eligible_hosts_pin_unsatisfiable")
            )
            pinned = self._submit(eligible_hosts=["beta"], pin_reason="test")
            code, _, _ = self._next(self.w1)
            self.assertEqual(code, 204)
            code, body, _ = self._next(self.w2)
            self.assertEqual(code, 200)
            self.assertEqual(body["id"], pinned)

    # ---- GET /v1/cp/hosts ----
    def test_cp_hosts_lists_every_fleet_host_with_capabilities(self):
        self._watcher("alpha", {"arch": "aarch64", "cpu_threads": 4, "ram_gb": 8, "gpus": [], "has_npu": True})
        caps_file = os.path.join(self._td.name, "caps.json")
        with open(caps_file, "w", encoding="utf-8") as fh:
            json.dump(
                {"hosts": {"beta": {"classes": ["test"], "temporary": True, "drain_at": 1.0, "hardware_id": "rig-b"}}},
                fh,
            )
        with mock.patch.dict(os.environ, {"HIVE_HOST_CAPS_FILE": caps_file}):
            code, body, _ = self._call("GET", "/v1/cp/hosts", params={"refresh": "true"})
        self.assertEqual(code, 200)
        self.assertEqual(body["placer_mode"], "off")
        self.assertEqual(body["caps_file"], caps_file)
        hosts = {h["host"]: h for h in body["hosts"]}
        self.assertEqual(set(hosts), {"alpha", "beta", "ctl"})
        self.assertEqual(hosts["alpha"]["arch"], "arm64")
        self.assertEqual(hosts["alpha"]["npu"], "npu")
        self.assertEqual(hosts["alpha"]["source"], "watcher")
        self.assertEqual(hosts["beta"]["classes"], ["test"])
        self.assertEqual(hosts["beta"]["state"], "draining")
        self.assertEqual(hosts["beta"]["hardware_id"], "rig-b")
        self.assertEqual(hosts["ctl"]["source"], "default")
        self.assertEqual(hosts["ctl"]["state"], "admitted")
        code, body, _ = self._call("GET", "/v1/cp/hosts", params={"refresh": "false"})
        self.assertEqual(code, 200)
        self.assertEqual(body["count"], 3)
        # the legacy endpoint is untouched
        code, legacy, _ = self._call("GET", "/v1/hosts")
        self.assertEqual(code, 200)
        self.assertEqual({h["host"] for h in legacy["hosts"]}, {"alpha"})
