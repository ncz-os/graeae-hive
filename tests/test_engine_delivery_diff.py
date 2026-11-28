"""Tests for delivery diff gate: empty diff detection and envelope diff fields."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

from hive.engine import delivery as delivery_mod
from hive.engine import gitfacts


def _git(args, cwd):
    import subprocess
    subprocess.run(["git", "-C", str(cwd), *args], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def test_empty_delivery_add_then_revert():
    with tempfile.TemporaryDirectory() as td:
        repo = Path(td)
        _git(["init"], repo)
        _git(["config", "user.email", "jperlow@gmail.com"], repo)
        _git(["config", "user.name", "Jason Perlow"], repo)
        (repo / "f.txt").write_text("a")
        _git(["add", "f.txt"], repo)
        _git(["commit", "-m", "init"], repo)
        base = gitfacts.head_sha(str(repo))
        # add change
        (repo / "f.txt").write_text("b")
        _git(["add", "f.txt"], repo)
        _git(["commit", "-m", "change"], repo)
        # revert
        _git(["revert", "--no-edit", "HEAD"], repo)
        head = gitfacts.head_sha(str(repo))
        facts = delivery_mod.delivery_facts(str(repo), base_sha=base, branch=None)
        # Expect empty_delivery because net diff is empty
        assert facts["outcome"] == "empty_delivery", f"got {facts['outcome']}, detail={facts.get('detail')}"
        # diff fields should be present
        assert "diff_sha256" in facts
        assert facts["diff_sha256"] != ""
        # diff_stats should be empty
        assert facts["diff_stats"]["file_count"] == 0


def test_empty_delivery_allow_empty():
    with tempfile.TemporaryDirectory() as td:
        repo = Path(td)
        _git(["init"], repo)
        _git(["config", "user.email", "jperlow@gmail.com"], repo)
        _git(["config", "user.name", "Jason Perlow"], repo)
        (repo / "f.txt").write_text("a")
        _git(["add", "f.txt"], repo)
        _git(["commit", "-m", "init"], repo)
        base = gitfacts.head_sha(str(repo))
        # allow-empty commit
        _git(["commit", "--allow-empty", "-m", "empty"], repo)
        facts = delivery_mod.delivery_facts(str(repo), base_sha=base, branch=None)
        assert facts["outcome"] == "empty_delivery"
        assert facts["diff_stats"]["file_count"] == 0


def test_normal_delivery_has_diff_sha256():
    with tempfile.TemporaryDirectory() as td:
        repo = Path(td)
        _git(["init"], repo)
        _git(["config", "user.email", "jperlow@gmail.com"], repo)
        _git(["config", "user.name", "Jason Perlow"], repo)
        (repo / "f.txt").write_text("a")
        _git(["add", "f.txt"], repo)
        _git(["commit", "-m", "init"], repo)
        base = gitfacts.head_sha(str(repo))
        (repo / "f.txt").write_text("b")
        _git(["add", "f.txt"], repo)
        _git(["commit", "-m", "change"], repo)
        facts = delivery_mod.delivery_facts(str(repo), base_sha=base, branch=None)
        assert facts["outcome"] == "delivered"
        # diff_sha256 should match git diff
        step = gitfacts.diff_bytes(str(repo), base, facts["head_sha"])
        expected = gitfacts.diff_sha256(step.out)
        assert facts["diff_sha256"] == expected
        assert facts["diff_stats"]["file_count"] == 1
        assert facts["files_changed"] == ["f.txt"]


def test_unpushed_branch_still_reports_remote_missing():
    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        repo = td_path / "repo"
        repo.mkdir()
        bare = td_path / "bare.git"
        _git(["init", "--bare", str(bare)], td_path)
        _git(["init"], repo)
        _git(["config", "user.email", "jperlow@gmail.com"], repo)
        _git(["config", "user.name", "Jason Perlow"], repo)
        _git(["remote", "add", "origin", str(bare)], repo)
        _git(["checkout", "-b", "feat"], repo)
        (repo / "f.txt").write_text("a")
        _git(["add", "f.txt"], repo)
        _git(["commit", "-m", "init"], repo)
        base = gitfacts.head_sha(str(repo))
        (repo / "f.txt").write_text("b")
        _git(["add", "f.txt"], repo)
        _git(["commit", "-m", "change"], repo)
        facts = delivery_mod.delivery_facts(str(repo), base_sha=base, branch="feat", remote="origin")
        assert facts["outcome"] == "remote_branch_missing"
