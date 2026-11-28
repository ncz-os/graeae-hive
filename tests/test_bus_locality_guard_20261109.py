"""Tests must refuse to run against the production bus (2026-11-09 12:10Z order).

A contract/characterisation test registered phantom agents against the LIVE bus
(HIVE_URL leaked; the persistence-contract suite also wrote fixture-NOW rows
through whatever ``ORACLE_DSN`` named -- the production Oracle schema). The
guard in tests/conftest.py refuses any non-local ``HIVE_URL`` outright and any
non-local database DSN unless the caller sets ``HIVE_TEST_ALLOW_REMOTE=1`` (the
deliberate escape hatch for an intentional live READ-ONLY run, e.g. the Oracle
deploy-bar parity test).

These tests pin the guard by running pytest in a subprocess with the offending
environment: on the pre-fix tree the run simply proceeds (refusal missing -> the
test goes red), on the fix tree pytest aborts at configure time with a refusal.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

#: every environment variable the conftest guard watches
GUARDED_ENVS = (
    "HIVE_URL",
    "ORACLE_DSN",
    "POSTGRES_DSN",
    "HIVE_PG_DSN",
    "MYSQL_DSN",
    "MARIADB_DSN",
    "DB2_DSN",
    "HIVE_DB2_DSN",
    "HIVE_TEST_ALLOW_REMOTE",
)

#: a collection-only target: never executes tests, so no recursion
COLLECT_TARGET = "tests/test_agent_freshness_guards_20261109.py"


def _pytest_env(**extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in GUARDED_ENVS}
    env.setdefault("PYTHONPATH", str(ROOT))
    env.update(extra)
    return env


def _run_collection(env: dict[str, str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", COLLECT_TARGET],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )


def test_tests_refuse_a_non_local_hive_url():
    proc = _run_collection(_pytest_env(HIVE_URL="http://192.168.207.67:5005"))
    out = proc.stdout + proc.stderr
    assert proc.returncode != 0, f"pytest ran with a non-local HIVE_URL instead of refusing:\n{out[-500:]}"
    assert "refuse" in out.lower() or "not local" in out.lower(), f"refusal message missing:\n{out[-500:]}"


def test_a_local_hive_url_is_allowed():
    proc = _run_collection(_pytest_env(HIVE_URL="http://127.0.0.1:5005"))
    out = proc.stdout + proc.stderr
    assert proc.returncode == 0, f"a local HIVE_URL must not be refused:\n{out[-500:]}"


def test_the_dead_invalid_bus_name_is_allowed():
    """The suite's dead-bus convention (RFC 6761 .invalid, never resolves) is
    the one non-local name the guard accepts -- it cannot dial anything."""
    proc = _run_collection(_pytest_env(HIVE_URL="http://hive-test-bus.invalid:5005"))
    out = proc.stdout + proc.stderr
    assert proc.returncode == 0, f"a .invalid dead-bus name must not be refused:\n{out[-500:]}"


def test_a_remote_database_dsn_needs_the_explicit_opt_in():
    proc = _run_collection(_pytest_env(ORACLE_DSN="oracle://mnemos:x@192.168.207.67:1521/ORCLPDB1"))
    out = proc.stdout + proc.stderr
    assert proc.returncode != 0, f"pytest ran with a non-local ORACLE_DSN instead of refusing:\n{out[-500:]}"

    proc2 = _run_collection(
        _pytest_env(
            ORACLE_DSN="oracle://mnemos:x@192.168.207.67:1521/ORCLPDB1",
            HIVE_TEST_ALLOW_REMOTE="1",
        )
    )
    out2 = proc2.stdout + proc2.stderr
    assert proc2.returncode == 0, f"the documented opt-in must permit the run:\n{out2[-500:]}"


def test_no_guarded_env_means_no_refusal():
    proc = _run_collection(_pytest_env())
    out = proc.stdout + proc.stderr
    assert proc.returncode == 0, f"a plain local run must collect cleanly:\n{out[-500:]}"
