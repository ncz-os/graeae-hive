"""No tracked path is scratch (INBOX 2026-11-09 15:00Z).

A review stage's scratch tree (``.work/review/*``: prompts, base copies,
model dumps) was swept onto the deploy line by ``a28c9a59``; a second WIP
commit on a work branch carried the same class (``.run_tests.sh`` suite
state).  Scratch belongs in the job workspace or ``TMPDIR``, never in the
repository: this guard fails the suite for any tracked ``.work/`` path or
scratch artifact suffix, and pins the ``.gitignore`` rule that keeps them
out.  Red on ``a28c9a59`` (22 tracked ``.work/`` files), green after the
cleanup commit ``3898af1f``.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

#: Scratch artifacts that must never be tracked (merge-train precheck list).
SCRATCH_SUFFIXES = (".bak", ".orig")


def _tracked_paths() -> list[str]:
    proc = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=False
    )
    if proc.returncode != 0:
        pytest.skip("not a git checkout")
    return [p for p in proc.stdout.decode("utf-8", "replace").split("\0") if p]


def test_no_tracked_path_starts_with_work_scratch():
    bad = sorted(p for p in _tracked_paths() if p == ".work" or p.startswith(".work/"))
    assert bad == [], f"scratch staging tracked in the repo (write to the job workspace or TMPDIR): {bad}"


def test_no_tracked_path_is_a_scratch_artifact():
    bad = sorted(p for p in _tracked_paths() if p.endswith(SCRATCH_SUFFIXES))
    assert bad == [], f"scratch artifacts tracked in the repo: {bad}"


def test_gitignore_keeps_work_scratch_out():
    # semantic check, not a literal-entry check: any ignore pattern that
    # actually excludes .work/ scratch satisfies the guard (review finding:
    # an equivalent pattern like /.work/ must not fail this test)
    proc = subprocess.run(
        ["git", "check-ignore", "-q", ".work/anywhere/probe.txt"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0, (
        ".work/ scratch is not ignored; review/fix-loop staging would track again "
        "(add a .work/ rule to .gitignore)"
    )
