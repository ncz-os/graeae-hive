"""A base whose suite has a COLLECTION error is a measurement, not "base run incomplete" (2026-11-02).

Live 2026-11-02: three verify rows for mnemos (01a19e97, 01a19e98, 01a19e99)
answered ``returncode -1, "base run incomplete"`` ("base suite on e80fbc43ff1b
did not complete (exit 2, 0 passed, 1 failed)"). Measured on HYDRA with the
verifier's own interpreter and argv: mnemos master collects 6017 tests and ONE
module (tests/test_live_e2e.py) fails to import; pytest then aborts the whole
session ("Interrupted: 1 error during collection", exit 2). The verifier read
exit 2 as "did not complete", so every mnemos row's gates stayed unknown
forever (three re-requests, then one escalation).

``--continue-on-collection-errors`` makes a collection error one failing id
and lets the run complete (exit 1): a module that is broken on the base is a
known base failure, and a module the head breaks is a NEW failure.
"""

from __future__ import annotations

import os
import sys

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import hive_verifier as hv
from test_hive_verifier_20261101 import BASE, PASSING_TEST, FakeRepo, git

BROKEN_IMPORT = "import module_that_does_not_exist  # noqa: F401\n\n\ndef test_live():\n    assert True\n"


@pytest.fixture
def repo(tmp_path):
    return FakeRepo(tmp_path)


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)

    def _run(spec, fake):
        return hv.verify(
            spec,
            job_id="01a1d000-0000-7000-8000-00000000c011",
            git_base=str(fake.git_base),
            root=tmp_path / "hive-verify",
            cache=tmp_path / "cache",
            host="hydra",
            timeout=120,
        )

    return _run


def broken_base(fake: FakeRepo) -> FakeRepo:
    """The base carries one module that cannot be imported (mnemos master, live)."""
    fake.commit({"test_live_e2e.py": BROKEN_IMPORT, "test_ok.py": PASSING_TEST}, "broken module", branch=BASE)
    git(fake.work, "checkout", "-q", "hv/feature-20261101")
    return fake


def test_the_suite_command_continues_past_collection_errors(tmp_path):
    argv = hv.pytest_argv("/usr/bin/python3", tmp_path / "tree", tmp_path / "r.xml")
    assert "--continue-on-collection-errors" in argv


def test_a_base_collection_error_is_a_known_failure_not_an_incomplete_run(repo, run):
    repo = broken_base(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch="hv/feature-20261101")
    out = run(repo.spec(), repo)
    assert out.get("summary") != "base run incomplete", out
    assert out["returncode"] == 0, out
    assert out["base_failing_count"] == 1, out
    assert out["new_failing"] == [], out


def test_a_collection_error_the_head_introduces_is_a_new_failure(repo, run):
    repo = broken_base(repo)
    repo.commit({"test_head_broken.py": BROKEN_IMPORT}, "break", branch="hv/feature-20261101")
    out = run(repo.spec(), repo)
    assert out["returncode"] == 1, out
    assert len(out["new_failing"]) == 1 and "test_head_broken" in out["new_failing"][0], out


def test_a_kind_none_repo_is_answered_not_applicable(tmp_path):
    from hive.core import verification

    spec = {"repo": "amd64-kernel-t2", "head_branch": "hv/x", "base": "kb/y", "tip": "a" * 40}
    assert verification.kind_for("amd64-kernel-t2")[0] == "none"
    out = hv.verify(spec, job_id="j", git_base=str(tmp_path), root=tmp_path / "w", cache=tmp_path / "c", host="h")
    assert out["summary"] == "verification not applicable" and "kernel" in out["detail"]
