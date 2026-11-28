"""Head-match through a read-only mirror of the authoritative git host (live 2026-11-01).

Every review of a descendant commit (the verdict-artifact commit a review job
pushes) was discarded as 'not in any reachable workspace': the descendant rule
asked git in a LOCAL workspace, but review workspaces live on the worker hosts,
never on the bus host the doctor runs on. 17 rows sat in review_head_mismatch.
The authoritative copy of both commits is the git host, so the doctor keeps a
bare mirror cache per repo and fetches into it (read-only, bounded, fail closed).
"""

from __future__ import annotations

import subprocess

import pytest

from hive.workers import doctor, doctor_head_match

ENV = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@example.invalid",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@example.invalid",
}


def git(cwd, *args):
    import os

    out = subprocess.run(
        ["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True, env={**os.environ, **ENV}
    )
    return out.stdout.strip()


@pytest.fixture
def origin(tmp_path):
    """<base>/demo.git with a work branch (tip) and a review/ branch descending from it."""
    base = tmp_path / "base"
    base.mkdir()
    work = tmp_path / "work"
    subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
    (work / "a.py").write_text("print(1)\n")
    git(work, "add", "a.py")
    git(work, "commit", "-q", "-m", "base")
    git(work, "checkout", "-q", "-b", "hv/demo-work")
    (work / "b.py").write_text("print(2)\n")
    git(work, "add", "b.py")
    git(work, "commit", "-q", "-m", "delivered work")
    tip = git(work, "rev-parse", "HEAD")
    # a verdict-only descendant
    git(work, "checkout", "-q", "-b", "review/hv-demo-work-01a1")
    (work / "REVIEW_VERDICT_hv-demo-work.json").write_text('{"verdict": "approve"}\n')
    git(work, "add", "REVIEW_VERDICT_hv-demo-work.json")
    git(work, "commit", "-q", "-m", "review verdict")
    verdict_only = git(work, "rev-parse", "HEAD")
    # a descendant that CHANGES CODE
    git(work, "checkout", "-q", "hv/demo-work")
    git(work, "checkout", "-q", "-b", "review/hv-demo-work-overreach")
    (work / "b.py").write_text("print('changed by the reviewer')\n")
    git(work, "add", "b.py")
    git(work, "commit", "-q", "-m", "reviewer edits code")
    overreach = git(work, "rev-parse", "HEAD")
    bare = base / "demo.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(work), str(bare)], check=True)
    return {"base": str(base), "bare": str(bare), "tip": tip, "verdict_only": verdict_only, "overreach": overreach}


@pytest.fixture
def mirror(tmp_path, monkeypatch, origin):
    monkeypatch.setattr(doctor, "GIT_BASE", origin["base"])
    monkeypatch.setattr(doctor, "GIT_CACHE_ROOT", str(tmp_path / "cache"))
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(tmp_path / "no-workspaces"))
    doctor_head_match.reset_mirror_throttle()
    return origin


def job():
    return {
        "id": "01a1b000-0000-7000-8000-000000000001",
        "repo": "demo",
        "head_branch": "hv/demo-work",
        "kind": "build:zeroclaw",
    }


def test_a_verdict_only_descendant_counts_through_the_mirror(mirror):
    match = doctor.classify_review_head(job(), mirror["tip"], mirror["verdict_only"], child={})
    assert match.verdict == doctor_head_match.VERDICT_ONLY, match
    assert match.ok_for_tip is True


def test_a_descendant_that_changed_code_is_never_counted(mirror):
    match = doctor.classify_review_head(job(), mirror["tip"], mirror["overreach"], child={})
    assert match.ok_for_tip is False
    assert match.verdict == doctor_head_match.CODE_DESCENDANT, match  # newer work, never an approval of the tip


def test_the_exact_delivered_head_still_matches(mirror):
    match = doctor.classify_review_head(job(), mirror["tip"], mirror["tip"], child={})
    assert match.ok_for_tip is True


def test_without_a_git_base_the_old_behaviour_is_kept(mirror, monkeypatch):
    monkeypatch.setattr(doctor, "GIT_BASE", "")
    match = doctor.classify_review_head(job(), mirror["tip"], mirror["verdict_only"], child={})
    assert match.verdict == doctor_head_match.NOT_DESCENDANT and match.ok_for_tip is False


def test_an_unreachable_git_host_fails_closed_and_never_raises(mirror, monkeypatch, tmp_path):
    monkeypatch.setattr(doctor, "GIT_BASE", str(tmp_path / "does-not-exist"))
    match = doctor.classify_review_head(job(), mirror["tip"], mirror["verdict_only"], child={})
    assert match.verdict == doctor_head_match.NOT_DESCENDANT and match.ok_for_tip is False


def test_the_mirror_is_reused_without_another_fetch(mirror, monkeypatch, tmp_path):
    first = doctor.classify_review_head(job(), mirror["tip"], mirror["verdict_only"], child={})
    assert first.ok_for_tip is True
    # the git host disappears: both commits are already in the cache, so no fetch is needed
    monkeypatch.setattr(doctor, "GIT_BASE", str(tmp_path / "gone"))
    again = doctor.classify_review_head(job(), mirror["tip"], mirror["verdict_only"], child={})
    assert again.ok_for_tip is True


@pytest.mark.parametrize("name", ["../etc", "a/b", "", "demo.git; rm", ".hidden/x", "x y"])
def test_a_repo_name_is_a_name_never_a_path(mirror, name):
    assert (
        doctor_head_match.mirror_checkout(
            name, mirror["tip"], mirror["verdict_only"], base=mirror["base"], cache_root=doctor.GIT_CACHE_ROOT
        )
        is None
    )


def test_the_fetch_is_throttled_per_repo(mirror, monkeypatch):
    calls = []
    real = doctor_head_match._fetch_into_mirror

    def counting(*a, **k):
        calls.append(a)
        return real(*a, **k)

    monkeypatch.setattr(doctor_head_match, "_fetch_into_mirror", counting)
    missing = "0" * 40
    for _ in range(3):
        doctor_head_match.mirror_checkout(
            "demo", mirror["tip"], missing, base=mirror["base"], cache_root=doctor.GIT_CACHE_ROOT
        )
    assert len(calls) == 1  # an unknown commit does not make the doctor re-fetch on every sweep
