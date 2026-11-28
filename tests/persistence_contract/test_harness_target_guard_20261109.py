"""The contract harness refuses to run against a non-test bus (2026-11-09 21:20Z item 3).

A contract run resolved the production backend from the environment and wrote
five ``urn:agent:zeroclaw:contract:*`` agents and ``e2e:contract`` fixture rows
into the LIVE registry: ``get_hive_repository()`` falls back to
``/srv/agent-bus/agents.db`` and the DSN envs name production servers. The
pytest fixtures refuse those targets already; this pins the HARNESS itself --
``assert_test_target`` is what every driver calls (``run_workload`` calls it
first), so a non-pytest driver cannot bypass the refusal.
"""

from __future__ import annotations

import asyncio
import os
import unittest
from unittest import mock

import contract_support as cs

import bus_guard_20261109 as bus_guard


def _run(coro):
    return asyncio.run(coro)


class AssertTestTargetTests(unittest.TestCase):
    def test_refuses_a_remote_bus_url(self):
        env = {"HIVE_URL": "http://192.168.207.67:5005"}
        with self.assertRaises(RuntimeError) as ctx:
            cs.assert_test_target(env=env)
        self.assertIn("HIVE_URL", str(ctx.exception))

    def test_refuses_a_remote_backend_dsn(self):
        env = {"ORACLE_DSN": "oracle://mnemos:pw@192.168.207.67:1521/ORCLPDB1"}
        with self.assertRaises(RuntimeError) as ctx:
            cs.assert_test_target(env=env)
        self.assertIn("ORACLE_DSN", str(ctx.exception))

    def test_refuses_the_production_sqlite_default(self):
        with self.assertRaises(RuntimeError) as ctx:
            cs.assert_test_target(env={"AGENT_BUS_DB": bus_guard.PRODUCTION_SQLITE_DEFAULT})
        self.assertIn("agents.db", str(ctx.exception))

    def test_refuses_the_production_sqlite_default_as_explicit_path(self):
        with self.assertRaises(RuntimeError):
            cs.assert_test_target(env={}, db_path=bus_guard.PRODUCTION_SQLITE_DEFAULT)

    def test_allows_loopback_targets(self):
        cs.assert_test_target(
            env={
                "HIVE_URL": "http://127.0.0.1:5005",
                "ORACLE_DSN": "oracle://mnemos:pw@127.0.0.1:1521/ORCLPDB1",
                "AGENT_BUS_DB": "/tmp/contract-target.db",
            },
            db_path="/tmp/contract-target.db",
        )

    def test_absent_env_is_allowed(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            cs.assert_test_target()

    def test_refuses_the_postgres_dsn_env_too(self):
        env = {"POSTGRES_DSN": "postgresql://user:pw@db.internal:5432/hive"}
        with self.assertRaises(RuntimeError) as ctx:
            cs.assert_test_target(env=env)
        self.assertIn("POSTGRES_DSN", str(ctx.exception))


class RunWorkloadGuardsTests(unittest.TestCase):
    def test_run_workload_enforces_the_repo_target_not_the_ambient_env(self):
        """The write path is the repo target. A leaked ambient HIVE_URL is the
        driver's construction-time contract (assert_test_target with no env
        override) and the pytest socket guard's layer -- a tmp-target workload
        runs, a production-target one is refused either way."""
        import types

        tmp_repo = types.SimpleNamespace(db_path="/tmp/contract-target.db")
        prod_repo = types.SimpleNamespace(db_path=bus_guard.PRODUCTION_SQLITE_DEFAULT)
        with mock.patch.dict(os.environ, {"HIVE_URL": "http://192.168.207.67:5005"}, clear=False):
            # past the guard (the workload itself fails on the bare stub's
            # missing methods -- an AttributeError, never the refusal)
            with self.assertRaises(AttributeError):
                _run(cs.run_workload(tmp_repo, "uid"))
            with self.assertRaises(RuntimeError):
                _run(cs.run_workload(prod_repo, "uid"))
        # the driver-facing contract DOES refuse the leaked env
        with mock.patch.dict(os.environ, {"HIVE_URL": "http://192.168.207.67:5005"}, clear=False):
            with self.assertRaises(RuntimeError):
                cs.assert_test_target()

    def test_run_workload_checks_the_repo_target_itself(self):
        class FakeRepo:
            db_path = bus_guard.PRODUCTION_SQLITE_DEFAULT

        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(RuntimeError) as ctx:
                _run(cs.run_workload(FakeRepo(), "uid"))
        self.assertIn("agents.db", str(ctx.exception))

    def test_guard_is_exported_for_non_pytest_drivers(self):
        self.assertTrue(callable(cs.assert_test_target))
        self.assertEqual(cs.PRODUCTION_SQLITE_DEFAULT, "/srv/agent-bus/agents.db")
