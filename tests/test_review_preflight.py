import subprocess

import pytest

from hive.bus.domain import review_preflight


@pytest.fixture
def delivery(tmp_path, monkeypatch):
    def git(*args):
        return subprocess.check_output(
            [
                "git",
                "-c",
                "user.name=test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "-C",
                str(tmp_path),
                *args,
            ],
            text=True,
        ).strip()

    git("init", "-q", "-b", "main")
    path = tmp_path / "code"
    path.write_text("base\n")
    git("add", "code")
    git("commit", "-qm", "base")
    git("switch", "-qc", "feature")
    path.write_text("feature\n")
    git("commit", "-qam", "feature")
    head = git("rev-parse", "HEAD")
    monkeypatch.setattr(
        review_preflight.repos,
        "load_catalog",
        lambda: {
            "repo": {"default_branch": "main", "clone_nfs": str(tmp_path / ".git")},
        },
    )
    return git, path, head


def test_size_and_empty_diff(delivery, monkeypatch):
    git, _, head = delivery
    measure = review_preflight.measure
    result = measure("repo", "feature", head, "main")
    assert result["state"] == "ready"
    assert result["diff_bytes"] == len(git("diff", "main", head).encode()) + 1
    monkeypatch.setenv("HIVE_REVIEW_MAX_DIFF_BYTES", "1")
    assert measure("repo", "feature", head, "main")["state"] == "too_large"
    base = git("rev-parse", "main")
    assert measure("repo", "feature", base, "main")["state"] == "head_moved"
    git("branch", "empty", base)
    assert measure("repo", "empty", base, "main")["state"] == "empty_diff"


def test_divergence_conflict_and_branch_policy(delivery, monkeypatch):
    git, path, head = delivery
    git("switch", "-q", "main")
    path.write_text("conflicting change\n")
    git("commit", "-qam", "advance")
    measure = review_preflight.measure
    result = measure("repo", "feature", head, "main")
    assert result["state"] == "needs_rebase" and result["merge_conflicts"]
    assert result["commits_behind"] == 1
    monkeypatch.setenv("HIVE_REVIEW_MAX_BEHIND", "0")
    assert measure("repo", "feature", head, "main")["max_commits_behind"] == 0
    assert measure("repo", "main", head, "main")["state"] == "protected_head"
    assert measure("repo", "feature", head, "unconfigured")["state"] == "invalid_base"


@pytest.mark.parametrize(
    ("branch", "base", "missing"),
    [
        ("absent", "main", "branch_missing"),
        ("feature", "main", "base_missing"),
    ],
)
def test_measure_distinguishes_missing_refs(delivery, branch, base, missing):
    git, _, head = delivery
    if missing == "base_missing":
        git("branch", "-D", base)
    result = review_preflight.measure("repo", branch, head, base)
    assert result["state"] == missing
    assert result["head_sha"] == head
    assert result["base_branch"] == base
    assert result["missing_ref"] == f"refs/heads/{branch if missing == 'branch_missing' else base}"


def test_broken_mirror_ref_is_a_probe_error(delivery):
    _, path, head = delivery
    (path.parent / ".git" / "refs" / "heads" / "feature").write_text("f" * 40 + "\n")
    with pytest.raises(subprocess.CalledProcessError):
        review_preflight.measure("repo", "feature", head, "main")
