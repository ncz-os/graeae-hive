"""The verifier interpreter for a repo can come from a runtime file, so a provisioned venv needs no worker restart (2026-11-24).

A re-exec keeps the old environment and a unit restart kills running jobs, so the environment variable alone cannot
roll a venv out to live workers. The file is read on every use; the variable still wins.
"""

import os
import stat

from test_worker_claim_renewal_grace_20261124 import worker


def _exe(path):
    path.write_text("#!/bin/sh\nexit 0\n")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)


def test_the_file_names_the_interpreter(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE", raising=False)
    py = _exe(tmp_path / "python")
    (tmp_path / "dir").mkdir()
    (tmp_path / "dir" / "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE").write_text(py + "\n")
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_DIR", str(tmp_path / "dir"))
    assert worker._verify_python("graeae-hive") == py


def test_the_variable_wins_over_the_file(tmp_path, monkeypatch):
    py = _exe(tmp_path / "python")
    (tmp_path / "dir").mkdir()
    (tmp_path / "dir" / "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE").write_text(py + "\n")
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_DIR", str(tmp_path / "dir"))
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE", "/opt/other/python")
    assert worker._verify_python("graeae-hive") == "/opt/other/python"


def test_a_file_naming_a_missing_or_non_executable_path_is_ignored(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE", raising=False)
    (tmp_path / "dir").mkdir()
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_DIR", str(tmp_path / "dir"))
    f = tmp_path / "dir" / "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE"
    f.write_text(str(tmp_path / "gone") + "\n")
    assert worker._verify_python("graeae-hive") is None  # missing
    plain = tmp_path / "plain"
    plain.write_text("x")
    f.write_text(str(plain) + "\n")
    assert worker._verify_python("graeae-hive") is None  # not executable
    f.write_text("relative/python\n")
    assert worker._verify_python("graeae-hive") is None  # not absolute


def test_no_file_and_no_variable_keeps_the_system_python(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE", raising=False)
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_DIR", str(tmp_path / "nothing"))
    assert worker._verify_python("graeae-hive") is None
    assert worker._verify_suites("graeae-hive")[0][1][0] == "python3"


def test_the_suite_table_swaps_python3_for_the_venv(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE", raising=False)
    py = _exe(tmp_path / "python")
    (tmp_path / "dir").mkdir()
    (tmp_path / "dir" / "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE").write_text(py + "\n")
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_DIR", str(tmp_path / "dir"))
    suites = worker._verify_suites("graeae-hive")
    assert suites and all(argv[0] == py for _name, argv in suites)
    # the base-cache key follows the interpreter: counts measured under another python are never reused
    with_venv = worker._suites_fingerprint()
    (tmp_path / "dir" / "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE").unlink()
    assert worker._suites_fingerprint() != with_venv


def test_a_corrupt_file_is_ignored_not_an_error(tmp_path, monkeypatch):
    # non-UTF-8 bytes and a NUL byte raise ValueError, not OSError: the verify path must fall back quietly
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE", raising=False)
    (tmp_path / "dir").mkdir()
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_DIR", str(tmp_path / "dir"))
    f = tmp_path / "dir" / "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE"
    f.write_bytes(b"/usr/bin/\xff\xfe\n")
    assert worker._verify_python("graeae-hive") is None
    f.write_bytes(b"/usr/bin/python3\x00junk\n")
    assert worker._verify_python("graeae-hive") is None
    f.write_bytes(b"/" + b"a" * 100000)  # an absurdly long first line is bounded, then rejected as a missing path
    assert worker._verify_python("graeae-hive") is None
    (tmp_path / "dir" / "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE").unlink()
    f.mkdir()  # a directory in place of the file
    assert worker._verify_python("graeae-hive") is None
