"""Chunked strong review for a diff that used to be ``too_large`` (operator 2026-11-02, part B).

Live 2026-11-02: two amd64-kernel-t2 rows sat ``too_large`` (owner author)
for a day: ``patches/7.4/4001-asahi-trackpad.patch alone is over 120000
bytes`` (k74b, 182 KB in 10 files) and the k74 port (1.6 MB, three vendored
patch files of 160 KB, 449 KB and 932 KB). A new file's diff is ONE hunk, so
packing whole files never fits it. The chunked plan slices a file at hunk and
then line boundaries into parts under the per-call cap; every part is
reviewed and the verdicts merge with the existing rule (worst wins: one
request_changes is the verdict, every part must approve). Above the hard cap
the diff is ``split_required`` with a split proposal, never reviewed in part.
"""

from __future__ import annotations

import os
import subprocess

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import doctor_closure as dc
from hive.workers import doctor_review as rv


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


@pytest.fixture
def big_mirror(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.email", "t@example.invalid")
    git(repo, "config", "user.name", "t")
    (repo / "README").write_text("base\n")
    git(repo, "add", "README")
    git(repo, "commit", "-q", "-m", "base")
    git(repo, "checkout", "-q", "-b", "hv/big")
    # A NEW file (one hunk) of ~3000 bytes and a small edit elsewhere.
    (repo / "patches").mkdir()
    (repo / "patches" / "4001-big.patch").write_text(
        "".join(f"line {i:04d} of the vendored patch\n" for i in range(100))
    )
    (repo / "small.py").write_text("x = 2\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "big")
    return str(repo / ".git"), git(repo, "rev-parse", "HEAD")


def _hunk_lines(text: str) -> list[str]:
    """The diff lines that carry content (not the file header, not hunk headers)."""
    out, in_hunk = [], False
    for line in text.splitlines():
        if line.startswith("@@"):
            in_hunk = True
            continue
        if in_hunk and not line.startswith(rv.CONTINUED_MARK):
            out.append(line)
    return out


def test_a_file_over_the_cap_is_sliced_and_every_line_is_covered(big_mirror):
    git_dir, head = big_mirror
    whole = rv.diff_plan(git_dir, "main", head, chunked=False, cap=1200)
    assert whole.failure == rv.TOO_LARGE  # the old rule: one file over the cap
    plan = rv.diff_plan(git_dir, "main", head, chunked=True, cap=1200, max_groups=8, hard_cap=100_000)
    assert plan.failure == "", plan
    assert len(plan.groups) >= 3
    assert all(sum(len(t.encode()) for _p, t in g) <= 1200 for g in plan.groups)
    # Every content line of the original file diff appears exactly once, in order.
    full = subprocess.run(
        ["git", "-C", git_dir, "diff", "--no-color", f"main...{head}", "--", "patches/4001-big.patch"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    parts = [t for g in plan.groups for p, t in g if p.startswith("patches/4001-big.patch")]
    assert len(parts) >= 3
    assert sum((_hunk_lines(t) for t in parts), []) == _hunk_lines(full)
    labels = [p for g in plan.groups for p, _t in g]
    assert any("[part 1/" in p for p in labels) and "small.py" in labels
    assert sorted(plan.files) == ["patches/4001-big.patch", "small.py"]


def test_a_diff_over_the_hard_cap_is_split_required_with_a_proposal(big_mirror):
    git_dir, head = big_mirror
    plan = rv.diff_plan(git_dir, "main", head, chunked=True, cap=1200, max_groups=8, hard_cap=2000)
    assert plan.failure == rv.TOO_LARGE
    assert plan.detail.startswith(rv.SPLIT_REQUIRED)
    assert plan.sizes and plan.sizes["patches/4001-big.patch"] > 2000


def test_more_parts_than_the_group_ceiling_is_split_required(big_mirror):
    git_dir, head = big_mirror
    plan = rv.diff_plan(git_dir, "main", head, chunked=True, cap=400, max_groups=2, hard_cap=100_000)
    assert plan.failure == rv.TOO_LARGE and plan.detail.startswith(rv.SPLIT_REQUIRED)


def test_the_existing_whole_file_contract_is_unchanged_when_explicit(big_mirror):
    git_dir, head = big_mirror
    assert rv.diff_plan(git_dir, "main", head, chunked=True, cap=10).failure == rv.TOO_LARGE


def test_a_too_large_record_from_the_unchunked_plan_is_replanned_once():
    """A row parked ``too_large`` before chunking existed is reviewed again (once per plan version)."""
    head = "a" * 40
    row = {
        "id": "01a19c7e-3ffe-75f4-b8d2-ea401d97b617",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "amd64-kernel-t2",
        "head_branch": "hv/k74b-port-4xxx-20261031",
        "base_branch": "kb/amd64-74-20261102",
        "result": {
            "head_sha": head,
            "commits": [head],
            "files_changed": ["x"],
            "review_state": {
                "strong_review": {"state": dc.SR_TOO_LARGE, "head": head, "mode": dc.MODE_DIRECT, "attempt": 1}
            },
        },
    }
    assert dc.too_large_is_current(dc.review_state_of(row)["strong_review"]) is False
    stamped = {"state": dc.SR_TOO_LARGE, "head": head, "plan_version": rv.DIFF_PLAN_VERSION}
    assert dc.too_large_is_current(stamped) is True


def test_chunk_verdicts_merge_worst_wins():
    """The existing merge rule: every part must approve; one request_changes is the verdict."""
    assert rv.merge_verdicts([{"verdict": "approve", "findings": []}] * 3)["verdict"] == "approve"
    mixed = [
        {"verdict": "approve", "findings": []},
        {"verdict": "request_changes", "findings": [{"severity": "high", "title": "x"}]},
    ]
    merged = rv.merge_verdicts(mixed)
    assert merged["verdict"] == "request_changes" and len(merged["findings"]) == 1
