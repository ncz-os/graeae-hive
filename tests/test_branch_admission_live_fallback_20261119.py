"""A bare repo created on ARGONAS after the catalog build is admissible at submit."""

import os
import subprocess
from pathlib import Path

import pytest

from hive import repos as repo_catalog
from hive.bus.domain import branch_admission as ba


@pytest.fixture()
def argonas_root(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_ARGONAS_GIT_ROOT", str(tmp_path))
    repo_catalog.clear_fallback_cache()
    yield tmp_path
    repo_catalog.clear_fallback_cache()


def _bare(root, slug):
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(root / f"{slug}.git")], check=True)


def test_new_bare_repo_resolves_through_the_live_fallback(argonas_root):
    _bare(argonas_root, "brand-new-repo-20261119")
    url = ba.resolve_remote_url("brand-new-repo-20261119")
    assert url and url.endswith("/brand-new-repo-20261119.git")
    assert ba.valid_remote_url(url)


def test_absent_repo_still_does_not_resolve(argonas_root):
    assert ba.resolve_remote_url("no-such-repo-20261119") is None


def test_fallback_is_exact_slug_only(argonas_root):
    _bare(argonas_root, "exact-repo")
    assert ba.resolve_remote_url("exact") is None
    assert ba.resolve_remote_url("exact-repo-extra") is None


def test_unsafe_slug_never_reaches_the_fallback(argonas_root):
    _bare(argonas_root, "ok-repo")
    for bad in ("../ok-repo", "ok-repo/..", "ok repo;ls", "ext::sh -c id"):
        assert ba.resolve_remote_url(bad) is None


def test_catalog_hits_never_touch_the_live_fallback(argonas_root, monkeypatch):
    catalog = repo_catalog.load_catalog()
    entry = next(e for e in catalog.values() if e.get("clone_ssh") and ba.valid_remote_url(e["clone_ssh"]))

    def boom(_slug):
        raise AssertionError("fallback used on a catalog hit")

    monkeypatch.setattr(repo_catalog, "_fallback_entry", boom)
    assert ba.resolve_remote_url(entry["id"]) == entry["clone_ssh"]


def test_ambiguous_alias_does_not_fall_back(argonas_root, monkeypatch):
    fake = {
        "a": {"id": "a", "aliases": ["shared"], "clone_ssh": "ssh://u@h/p/a.git"},
        "b": {"id": "b", "aliases": ["shared"], "clone_ssh": "ssh://u@h/p/b.git"},
    }
    monkeypatch.setattr(repo_catalog, "load_catalog", lambda *a, **k: fake)
    _bare(argonas_root, "shared")
    assert ba.resolve_remote_url("shared") is None


def test_fallback_errors_are_swallowed(argonas_root, monkeypatch):
    def boom(_slug):
        raise OSError("mount stalled")

    monkeypatch.setattr(repo_catalog, "_fallback_entry", boom)
    assert ba.resolve_remote_url("anything-not-in-catalog") is None


@pytest.fixture()
def branch_remote(tmp_path, monkeypatch):
    _bare(tmp_path, "catalog-repo")
    remote = str(tmp_path / "catalog-repo.git")
    env = dict(
        os.environ,
        GIT_AUTHOR_NAME="Fixture",
        GIT_AUTHOR_EMAIL="fixture@example.test",
        GIT_COMMITTER_NAME="Fixture",
        GIT_COMMITTER_EMAIL="fixture@example.test",
    )
    tree = subprocess.check_output(["git", "-C", remote, "mktree"], input="", text=True).strip()
    commit = subprocess.check_output(
        ["git", "-C", remote, "commit-tree", tree, "-m", "fixture"], text=True, env=env
    ).strip()
    subprocess.run(["git", "-C", remote, "update-ref", "refs/heads/base", commit], check=True)
    monkeypatch.setattr(ba, "_NFS_BARE_ROOTS", (str(tmp_path) + "/",))
    monkeypatch.setattr(ba, "PROBE_CACHE_TTL", 0)
    monkeypatch.setenv("GIT_PROTOCOL_FROM_USER", "0")
    monkeypatch.setenv("GIT_ALLOW_PROTOCOL", "ssh")
    monkeypatch.setenv("GIT_SSH_COMMAND", "/usr/bin/false")
    return remote


def test_bare_probe_uses_file_only_for_the_local_call(branch_remote):
    assert ba.probe_remote_branch(branch_remote, "base") == "exists"
    assert ba.probe_remote_branch(branch_remote, "missing") == "missing"
    assert os.environ["GIT_ALLOW_PROTOCOL"] == "ssh"


@pytest.mark.parametrize("key", ["clone_nfs", "argonas_bare"])
def test_flat_catalog_falls_back_when_ssh_is_unavailable(branch_remote, monkeypatch, key):
    ssh_url = "git@example.test:catalog-repo.git"
    row = {"id": "catalog-repo", "clone_ssh": ssh_url, key: branch_remote}
    monkeypatch.setattr(repo_catalog, "load_catalog", lambda: {"catalog-repo": row})
    assert ba.resolve_remote_url("catalog-repo") == ssh_url
    result = ba.branch_admission(repo="catalog-repo", head_branch="fresh", base_branch="base")
    assert (result["head_state"], result["base_state"]) == ("missing", "exists")
    assert result["branch_created_from"] == "base"


@pytest.mark.parametrize("remote", ["ext::fixture", "fd::3", "file:///tmp/fixture.git"])
def test_untrusted_transports_never_reach_git(monkeypatch, remote):
    def unexpected_probe(*args, **kwargs):
        pytest.fail("refused remote reached git")

    monkeypatch.setattr(ba.subprocess, "run", unexpected_probe)
    assert ba.probe_remote_branch(remote, "base") == "probe_unavailable"


def test_bus_unit_exposes_only_the_ssh_directory():
    unit = Path(__file__).resolve().parents[1] / "deploy/systemd/graeae-hive@.service"
    lines = unit.read_text().splitlines()
    assert "ProtectHome=tmpfs" in lines
    assert "BindReadOnlyPaths=-/home/graeae-hive/.ssh" in lines
