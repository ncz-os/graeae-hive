"""INBOX item 42 sub-defect (c): terminal review gates must re-probe when facts change.

Symptom (2026-11-20 sweep): 8 needs-review rows stranded at doctor_reason=
invalid_base; the gate probe only revisits pending/facts_unavailable, so a
terminal gate (invalid_base, base_missing, branch_missing, head_moved,
facts_unavailable_exhausted) never re-measures even after the base branch is
pushed or the lane policy changes. Fact-dependent terminal gates now re-probe
on a slow budgeted cadence; other terminals and the ready path are unchanged.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.domain import review_intent
from hive.bus.domain.review_dispatch import dispatch_needs_review
from hive.persistence.sqlite import SqliteHiveRepository

HEAD = "a" * 40
KEY = ("graeae-hive", "graeae-hive", "hv/x", HEAD)


@pytest.mark.parametrize("value", ["-1", "abc", "", "1.5", "99999999999"])
def test_invalid_tick_limits_keep_defaults(monkeypatch, value):
    monkeypatch.setenv("HIVE_REVIEW_REPROBE_MAX_PER_TICK", value)
    monkeypatch.setenv("HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK", value)
    assert review_intent._reprobe_tick_limit() == 8
    assert review_intent._tick_limit("HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK", 2) == 2


class GateReprobeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "d.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, result, head_branch, repo) "
                "VALUES ('p1', 'urn:s', 'fix:test', 'needs-review', ?, ?, 'hv/x', 'graeae-hive')",
                (time.time(), json.dumps({"head_sha": HEAD})),
            )
            await tx.commit()

    async def _gate(self):
        async with self.repo.connection() as tx:
            async with tx.execute(
                "SELECT gate_state, probe_after, gate_evidence FROM review_intents "
                "WHERE project=? AND repo=? AND head_branch=? AND head_sha=?", KEY
            ) as cur:
                return await cur.fetchone()

    async def _force_due(self):
        async with self.repo.connection() as tx:
            await tx.execute(
                "UPDATE review_intents SET probe_after=? WHERE project=? AND repo=? AND head_branch=? AND head_sha=?",
                (time.time() - 1, *KEY),
            )
            await tx.commit()

    async def _set_parent_base(self, base):
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE jobs SET base_branch=? WHERE id='p1'", (base,))
            await tx.commit()

    async def test_invalid_base_reprobes_and_opens_when_facts_change(self):
        await self._set_parent_base("hv/lane-a-absent-base")
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "invalid_base"}):
            await review_intent.prepare(self.repo, KEY, "hv/lane-a-absent-base")
        state, probe_after, _ = await self._gate()
        self.assertEqual(state, "invalid_base")
        self.assertGreater(probe_after, time.time())  # a re-probe is scheduled
        self.assertEqual(await review_intent.due_keys(self.repo, time.time()), [])
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}):
            await self._force_due()
            self.assertEqual(await review_intent.due_keys(self.repo, time.time()), [KEY])
            await review_intent.probe(self.repo, KEY)
        state, _, _ = await self._gate()
        self.assertEqual(state, "ready")
        async with self.repo.connection() as tx:
            child = await dispatch_needs_review(tx, self.repo, "p1", now=time.time())
            await tx.commit()
        self.assertIsNotNone(child)

    async def test_base_missing_reprobes_to_ready(self):
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "base_missing"}):
            await review_intent.prepare(self.repo, KEY, "hv/lane-a-absent-base")
        await self._force_due()
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}):
            self.assertEqual(await review_intent.due_keys(self.repo, time.time()), [KEY])
            await review_intent.probe(self.repo, KEY)
        state, _, _ = await self._gate()
        self.assertEqual(state, "ready")

    async def test_non_fact_terminal_is_not_reprobed(self):
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "protected_head"}):
            await review_intent.prepare(self.repo, KEY, None)
        state, probe_after, _ = await self._gate()
        self.assertEqual(state, "protected_head")
        self.assertEqual(probe_after, 0)
        await self._force_due()  # even a forced-due timestamp must not lease it
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}) as m2:
            self.assertEqual(await review_intent.due_keys(self.repo, time.time()), [])
            await review_intent.probe(self.repo, KEY)
            m2.assert_not_called()
        state, _, _ = await self._gate()
        self.assertEqual(state, "protected_head")

    async def test_reprobe_budget_slows_to_hourly(self):
        with mock.patch.dict(os.environ, {"HIVE_REVIEW_GATE_REPROBE_MAX": "2", "HIVE_REVIEW_GATE_REPROBE_S": "60"}):
            with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "invalid_base"}):
                await review_intent.prepare(self.repo, KEY, "hv/b")  # attempts=1, scheduled
                await self._force_due()
                await review_intent.probe(self.repo, KEY)  # attempts=2 == max -> hourly
            state, probe_after, evidence = await self._gate()
            self.assertEqual(state, "invalid_base")
            self.assertGreater(probe_after, time.time() + 3500)
            self.assertEqual(json.loads(evidence)["reprobe_attempts"], 2)
            self.assertEqual(await review_intent.due_keys(self.repo, probe_after + 1), [KEY])

    async def test_legacy_terminal_gate_bootstraps_once(self):
        # Rows stranded by the old code sit at a terminal gate with probe_after=0
        # and no reprobe_attempts; they must be picked up without a migration.
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "invalid_base"}):
            await review_intent.prepare(self.repo, KEY, "hv/b")
        async with self.repo.connection() as tx:
            await tx.execute(
                "UPDATE review_intents SET probe_after=0, gate_evidence=? "
                "WHERE project=? AND repo=? AND head_branch=? AND head_sha=?",
                (json.dumps({"state": "invalid_base"}), *KEY),
            )
            await tx.commit()
        self.assertEqual(await review_intent.due_keys(self.repo, time.time()), [KEY])
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}):
            await review_intent.probe(self.repo, KEY)
        state, probe_after, _ = await self._gate()
        self.assertEqual(state, "ready")
        self.assertEqual(probe_after, 0)  # ready gates leave the probe poller

    async def test_facts_unavailable_exhausted_reprobes(self):
        with mock.patch.dict(os.environ, {"HIVE_REVIEW_INFRA_RETRY_MAX": "1", "HIVE_REVIEW_GATE_REPROBE_S": "60"}):
            with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "facts_unavailable"}):
                await review_intent.prepare(self.repo, KEY, None)
            state, probe_after, _ = await self._gate()
            self.assertEqual(state, "facts_unavailable_exhausted")
            self.assertGreater(probe_after, time.time())
            await self._force_due()
            with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}):
                await review_intent.probe(self.repo, KEY)
            state, _, _ = await self._gate()
            self.assertEqual(state, "ready")

    async def test_pending_probe_unchanged(self):
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}):
            await review_intent.prepare(self.repo, KEY, None)
        state, _, _ = await self._gate()
        self.assertEqual(state, "ready")
        async with self.repo.connection() as tx:
            child = await dispatch_needs_review(tx, self.repo, "p1", now=time.time())
            await tx.commit()
        self.assertIsNotNone(child)

    async def _seed_due_queue(self):
        keys = [(*KEY[:2], f"feature-{i}", KEY[3]) for i in range(7)]
        async with self.repo.connection() as tx:
            for key, (state, after) in zip(keys, [
                ("pending", 2), ("facts_unavailable", 1), ("base_missing", 1),
                ("invalid_base", 0), ("head_moved", 0), ("branch_missing", 0),
                ("protected_head", 0),
            ], strict=True):
                await review_intent.lock_intent(tx, key)
                await tx.execute(
                    "UPDATE review_intents SET gate_state=?,probe_after=? WHERE " + review_intent.KEY,
                    (state, after, *key),
                )
            await tx.commit()
        return keys

    async def test_active_first_and_legacy_cap(self):
        active, retry, scheduled, *legacy, _stable = await self._seed_due_queue()
        with mock.patch.dict(os.environ, {"HIVE_REVIEW_REPROBE_MAX_PER_TICK": "8"}):
            os.environ.pop("HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK", None)
            due = await review_intent.due_keys(self.repo, time.time())
            os.environ["HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK"] = "1"
            capped = await review_intent.due_keys(self.repo, time.time())
        self.assertEqual(due[:3], [retry, active, scheduled])
        self.assertEqual(len(due[3:]), 2)
        self.assertTrue(set(due[3:]) <= set(legacy))
        self.assertEqual(capped, due[:4])

    async def test_due_queries_translate_to_literal_oracle_caps(self):
        from hive.persistence.oracle import _translate_sql

        active, retry, scheduled, *_ = await self._seed_due_queue()
        translated = []
        connect = self.repo.connection

        @asynccontextmanager
        async def connection():
            async with connect() as tx:
                def execute(sql, params):
                    translated.append(_translate_sql(sql, params)[0])
                    return tx.execute(sql, params)

                yield mock.Mock(execute=execute)

        with (
            mock.patch.object(self.repo, "connection", connection),
            mock.patch.dict(os.environ, {
                "HIVE_REVIEW_REPROBE_MAX_PER_TICK": "4",
                "HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK": "2",
            }),
        ):
            due = await review_intent.due_keys(self.repo, time.time())
        self.assertEqual(due[:3], [retry, active, scheduled])
        self.assertEqual(len(due), 4)
        self.assertTrue(translated[0].endswith(" FETCH FIRST 4 ROWS ONLY"))
        self.assertTrue(translated[1].endswith(" FETCH FIRST 1 ROWS ONLY"))

    async def test_unavailable_preserves_reprobe_budget(self):
        results = ["base_missing", "facts_unavailable", "facts_unavailable", "base_missing"]
        with (
            mock.patch.dict(os.environ, {"HIVE_REVIEW_GATE_REPROBE_MAX": "2", "HIVE_REVIEW_INFRA_RETRY_MAX": "3"}),
            mock.patch("hive.bus.domain.review_preflight.measure", side_effect=[
                {"state": state} for state in results
            ]),
        ):
            await review_intent.prepare(self.repo, KEY, None)
            for expected_state, expected_reprobes, expected_retries in zip(
                results, [1, 1, 1, 2], [None, 1, 2, None], strict=True
            ):
                state, after, raw = await self._gate()
                self.assertEqual(state, expected_state)
                evidence = json.loads(raw)
                self.assertEqual(evidence["reprobe_attempts"], expected_reprobes)
                self.assertEqual(evidence.get("probe_attempts"), expected_retries)
                if expected_reprobes < 2:
                    self.assertGreater(after, time.time())
                    await self._force_due()
                    await review_intent.probe(self.repo, KEY)
            self.assertGreater(after, time.time() + 3500)

    async def test_poll_limit_and_kill_switch(self):
        pending, retry, scheduled, legacy, *_ = await self._seed_due_queue()
        env = "HIVE_REVIEW_REPROBE_MAX_PER_TICK"
        with mock.patch.dict(os.environ, {env: "0"}):
            os.environ.pop("HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK", None)
            self.assertEqual(await review_intent.due_keys(self.repo, time.time()), [])
            with mock.patch("hive.bus.domain.review_preflight.measure") as measure:
                for key in (pending, retry, scheduled, legacy):
                    await review_intent.probe(self.repo, key)
                measure.assert_not_called()
            with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}) as measure:
                await review_intent.prepare(self.repo, pending, None)
                measure.assert_called_once()
            os.environ[env] = "1"
            self.assertEqual(await review_intent.due_keys(self.repo, time.time()), [retry])
            del os.environ[env]
            self.assertEqual(len(await review_intent.due_keys(self.repo, time.time())), 4)
