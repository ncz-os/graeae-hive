"""The runner's default for the doctor's durable state (2026-11-11).

The doctor's store is built once, at import, from ``DOCTOR_STATE_PATH`` or a
home-relative default. The runner is a service with a read-only home, so that
default raised ``PermissionError: [Errno 13] Permission denied:
'/home/<svc>/.local'`` on the bus host and triage, continuation_sweep and
author_gap refused every action for a day ("refused: durable state
unavailable"). Pinned here:

* :mod:`hive.cp.doctor_state_path` resolves the default next to the
  control-plane store (``HIVE_CP_DB``, ``AGENT_BUS_DB``'s directory, or
  ``--db``), keeps an explicit ``DOCTOR_STATE_PATH``, and ``prepare`` reports
  an unwritable directory as text;
* ``python -m hive.cp.runner`` installs that default BEFORE the doctor is
  imported (a subprocess: the install is under ``__name__ == "__main__"``), so
  the store the process builds is the control-plane one even with an
  unwritable home;
* ``main()`` logs the path in force at startup, and the cause when it cannot be
  written.
"""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import types
from pathlib import Path

import pytest

from hive.cp import doctor_state_path as dsp
from hive.cp import runner

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def _no_installed(monkeypatch):
    monkeypatch.setattr(dsp, "INSTALLED", None)


# ---------------------------------------------------------------------------
# Resolution.
# ---------------------------------------------------------------------------


def test_the_default_sits_next_to_hive_cp_db(tmp_path):
    env = {"HIVE_CP_DB": str(tmp_path / "store" / "cp.db")}
    assert dsp.default_path(env, []) == str(tmp_path / "store" / "hive-doctor" / "state.json")


def test_the_default_sits_next_to_agent_bus_db_when_no_cp_db(tmp_path):
    env = {"AGENT_BUS_DB": str(tmp_path / "bus" / "hive.db")}
    assert dsp.default_path(env, []) == str(tmp_path / "bus" / "hive-doctor" / "state.json")


def test_the_default_never_reads_home(tmp_path):
    env = {"HIVE_CP_DB": str(tmp_path / "store" / "cp.db"), "HOME": "/nonexistent-home"}
    assert "/nonexistent-home" not in dsp.default_path(env, [])


@pytest.mark.parametrize("argv", [["--once", "--db", "{db}"], ["--db={db}", "--once"]])
def test_the_db_argument_wins_as_it_does_for_the_store(tmp_path, argv):
    db = tmp_path / "cli" / "cp.db"
    env = {"HIVE_CP_DB": str(tmp_path / "env" / "cp.db")}
    args = [a.format(db=db) for a in argv]
    assert dsp.default_path(env, args) == str(tmp_path / "cli" / "hive-doctor" / "state.json")


def test_install_sets_the_default_and_keeps_an_explicit_path(tmp_path):
    env = {"HIVE_CP_DB": str(tmp_path / "store" / "cp.db")}
    path = dsp.install(env, [])
    assert env[dsp.ENV] == path == str(tmp_path / "store" / "hive-doctor" / "state.json")
    assert path == dsp.INSTALLED
    explicit = {"DOCTOR_STATE_PATH": "/elsewhere/state.json", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    assert dsp.install(explicit, []) == "/elsewhere/state.json"
    assert explicit[dsp.ENV] == "/elsewhere/state.json"


def test_install_does_not_touch_the_filesystem(tmp_path):
    env = {"HIVE_CP_DB": str(tmp_path / "store" / "cp.db")}
    dsp.install(env, [])
    assert not (tmp_path / "store").exists()


def test_source_names_why_the_path_is_in_force(tmp_path):
    env = {"HIVE_CP_DB": str(tmp_path / "cp.db")}
    path = dsp.install(env, [])
    assert dsp.source(path, env) == dsp.SOURCE_CONTROL_PLANE
    assert dsp.source("/x/state.json", {"DOCTOR_STATE_PATH": "/x/state.json"}) == dsp.SOURCE_EXPLICIT
    assert dsp.source("/home/u/.local/state/hive-doctor/state.json", {}) == dsp.SOURCE_DOCTOR


def test_prepare_creates_the_directory_and_reports_an_unwritable_one(tmp_path):
    target = tmp_path / "store" / "hive-doctor" / "state.json"
    assert dsp.prepare(str(target)) is None
    assert target.parent.is_dir()
    if os.geteuid() == 0:  # pragma: no cover - root ignores modes
        pytest.skip("root can write anywhere")
    sealed = tmp_path / "sealed"
    sealed.mkdir()
    sealed.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        problem = dsp.prepare(str(sealed / ".local" / "state.json"))
    finally:
        sealed.chmod(stat.S_IRWXU)
    assert problem and "PermissionError" in problem and str(sealed / ".local") in problem
    assert dsp.prepare("") == "no state path is in force"


def test_in_force_reads_the_stores_backend_path():
    state = types.SimpleNamespace(backend=types.SimpleNamespace(path="/var/lib/x/state.json"))
    assert dsp.in_force(state) == "/var/lib/x/state.json"
    assert dsp.in_force(types.SimpleNamespace()) == ""


# ---------------------------------------------------------------------------
# The runner process: the default is in force before the doctor is imported.
# ---------------------------------------------------------------------------


def _runner_env(tmp_path: Path) -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in {"DOCTOR_STATE_PATH", "HIVE_CP_DB", "AGENT_BUS_DB", "XDG_STATE_HOME", "HIVE_URL"}
    }
    home = tmp_path / "home"
    home.mkdir()
    home.chmod(stat.S_IRUSR | stat.S_IXUSR)  # a home the process cannot write (the service's shape)
    env["HOME"] = str(home)
    env["HIVE_BACKEND"] = "sqlite"
    env["PYTHONPATH"] = str(REPO_ROOT)
    return env


def _run_runner(tmp_path: Path, *args: str, env: dict[str, str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "hive.cp.runner", "--once", "--bus-url", "http://127.0.0.1:9", *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_the_runner_process_builds_the_doctor_store_next_to_the_cp_db(tmp_path):
    env = _runner_env(tmp_path)
    env["HIVE_CP_DB"] = str(tmp_path / "store" / "cp.db")
    proc = _run_runner(tmp_path, "--db", str(tmp_path / "store" / "cp.db"), env=env)
    expected = tmp_path / "store" / "hive-doctor" / "state.json"
    assert f"doctor durable state: {expected} ({dsp.SOURCE_CONTROL_PLANE})" in proc.stdout, proc.stdout + proc.stderr
    assert "cannot be written" not in proc.stdout
    assert expected.parent.is_dir()
    assert "Permission denied" not in proc.stdout + proc.stderr


def test_the_runner_process_follows_the_db_argument(tmp_path):
    env = _runner_env(tmp_path)
    proc = _run_runner(tmp_path, "--db", str(tmp_path / "cli" / "cp.db"), env=env)
    expected = tmp_path / "cli" / "hive-doctor" / "state.json"
    assert f"doctor durable state: {expected} ({dsp.SOURCE_CONTROL_PLANE})" in proc.stdout, proc.stdout + proc.stderr
    assert expected.parent.is_dir()


def test_the_runner_process_keeps_an_explicit_doctor_state_path(tmp_path):
    env = _runner_env(tmp_path)
    explicit = tmp_path / "explicit" / "state.json"
    env["DOCTOR_STATE_PATH"] = str(explicit)
    proc = _run_runner(tmp_path, "--db", str(tmp_path / "store" / "cp.db"), env=env)
    assert f"doctor durable state: {explicit} ({dsp.SOURCE_EXPLICIT})" in proc.stdout, proc.stdout + proc.stderr
    assert explicit.parent.is_dir()
    assert not (tmp_path / "store" / "hive-doctor").exists()


# ---------------------------------------------------------------------------
# main(): the startup line and the cause.
# ---------------------------------------------------------------------------


def _stub_tick(monkeypatch):
    monkeypatch.setattr(runner, "tick", lambda **kwargs: {"tick_at": 0.0, "decisions": 0, "backfill": {}, "loops": {}})


def test_main_logs_the_doctor_state_path_in_force(tmp_path, monkeypatch, capsys):
    from hive.core import doctor_core  # the store moved to doctor_core (doctor.STATE is the same object)

    _stub_tick(monkeypatch)
    target = tmp_path / "store" / "hive-doctor" / "state.json"
    monkeypatch.setattr(doctor_core, "STATE", types.SimpleNamespace(backend=types.SimpleNamespace(path=str(target))))
    monkeypatch.setenv(dsp.ENV, str(target))
    code = runner.main(["--bus-url", "http://127.0.0.1:9", "--once"])
    out = capsys.readouterr().out
    assert code == 0
    assert f"doctor durable state: {target} ({dsp.SOURCE_EXPLICIT})" in out
    assert "cannot be written" not in out
    assert target.parent.is_dir()


def test_main_names_the_cause_when_the_state_cannot_be_written(tmp_path, monkeypatch, capsys):
    from hive.core import doctor_core  # the store moved to doctor_core (doctor.STATE is the same object)

    if os.geteuid() == 0:  # pragma: no cover - root ignores modes
        pytest.skip("root can write anywhere")
    _stub_tick(monkeypatch)
    sealed = tmp_path / "home"
    sealed.mkdir()
    sealed.chmod(stat.S_IRUSR | stat.S_IXUSR)
    target = sealed / ".local" / "state" / "hive-doctor" / "state.json"
    monkeypatch.setattr(doctor_core, "STATE", types.SimpleNamespace(backend=types.SimpleNamespace(path=str(target))))
    monkeypatch.delenv(dsp.ENV, raising=False)
    try:
        code = runner.main(["--bus-url", "http://127.0.0.1:9", "--once"])
    finally:
        sealed.chmod(stat.S_IRWXU)
    out = capsys.readouterr().out
    assert code == 0  # the other loops still run; the cause is stated, not fatal
    assert f"doctor durable state: {target} ({dsp.SOURCE_DOCTOR})" in out
    assert "cannot be written: PermissionError" in out
    assert "DOCTOR_STATE_PATH names a writable file" in out
