"""Merge-train precheck: scratch paths and unflagged bulk diffs refuse (INBOX 2026-11-09 15:00Z).

The precheck runs before a candidate enters the ready queue.  A diff that
touches scratch staging (``.work/``) or a scratch artifact (``*.bak``,
``*.orig``) is refused unconditionally -- the review stage that wrote
``.work/review/*`` inside a clone must stage under the job workspace or
``TMPDIR`` instead.  A diff that adds more than 2,000 lines of non-test
files is refused unless its candidate id or branch is named in the allow
flag (``HIVE_MERGE_TRAIN_PRECHECK_ALLOW``, comma-separated globs): a bulk
diff may merge on a click, never silently on an ``auto`` lane.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from fakes import FakeClock, FakeForge, FakeVerifier  # noqa: E402

from hive.cp import merge_precheck  # noqa: E402
from hive.cp.merge_precheck import (  # noqa: E402
    DEFAULT_MAX_NONTEST_ADDED,
    allow_from_env,
    precheck,
    scratch_reason,
    size_reason,
)
from hive.cp.merge_train import Candidate, Lane, LaneRunner, Mode  # noqa: E402

REPO = "graeae-hive"
TARGET = "deploy/integrate-20261017"
LANE = Lane(repo=REPO, target=TARGET, owner="hive-owner")


# ------------------------------------------------------------ scratch paths


def test_work_scratch_paths_are_refused():
    for path in (".work", ".work/", ".work/review/prompt.txt", ".work/cp-baseline.json"):
        assert scratch_reason(path) is not None, path


def test_scratch_artifact_suffixes_are_refused():
    for path in ("notes.bak", "hive/cp/runner.py.orig", "a/b/c.orig", "x.bak"):
        assert scratch_reason(path) is not None, path


def test_clean_paths_pass():
    for path in ("hive/cp/merge_train.py", "tests/cp/test_merge_train.py", "docs/README.md", ".gitignore"):
        assert scratch_reason(path) is None, path


def test_scratch_matches_are_order_independent_and_prefix_exact():
    # ".workshop/x" is a real directory, not .work scratch
    assert scratch_reason(".workshop/x") is None
    assert scratch_reason("src/.work/x") is None  # only the repository root


# ------------------------------------------------------------- size clause


def test_bulk_non_test_diff_is_refused_without_the_flag():
    added = {"src/big.py": DEFAULT_MAX_NONTEST_ADDED + 1}
    reason = size_reason(added.keys(), added, allow=())
    assert reason is not None and "2001" in reason and "HIVE_MERGE_TRAIN_PRECHECK_ALLOW" in reason


def test_size_boundary_is_inclusive_at_the_cap():
    added = {"src/big.py": DEFAULT_MAX_NONTEST_ADDED}
    assert size_reason(added.keys(), added, allow=()) is None


def test_test_files_do_not_count_toward_the_cap():
    added = {"tests/cp/test_huge.py": 9_999, "src/small.py": 10}
    assert size_reason(added.keys(), added, allow=()) is None


def test_the_allow_flag_names_the_candidate_or_branch():
    added = {"src/big.py": 5_000}
    # the flag names the candidate id or branch -- a file path is not the shape
    assert size_reason(added.keys(), added, allow=("src/big.py",)) is not None
    assert size_reason(added.keys(), added, allow=("c7",), names=("c7", "review/c7")) is None
    assert size_reason(added.keys(), added, allow=("review/*",), names=("c7", "review/c7")) is None
    assert size_reason(added.keys(), added, allow=("other",), names=("c7", "review/c7")) is not None


def test_absent_line_counts_leave_the_size_clause_inert_but_never_the_scratch_clause():
    assert precheck({"src/anything.py", ".work/evil.txt"}, None, allow=()) is not None
    assert precheck({"src/anything.py"}, None, allow=()) is None


def test_the_allow_flag_never_overrides_the_scratch_clause():
    assert precheck({"notes.bak"}, {"notes.bak": 1}, allow=("c9", "*")) is not None


# ------------------------------------------------------------------ env map


def test_allow_from_env_parses_comma_separated_globs():
    assert allow_from_env({}) == frozenset()
    assert allow_from_env({"HIVE_MERGE_TRAIN_PRECHECK_ALLOW": " c7 , review/* "}) == frozenset({"c7", "review/*"})


# ------------------------------------------------------------- runner wiring


def _cand(cid: str, files: set[str], added: dict[str, int] | None = None, branch: str | None = None) -> Candidate:
    return Candidate(
        id=cid,
        repo=REPO,
        branch=branch or f"review/{cid}",
        head_sha=f"h{cid}",
        base_sha="T0",
        files=frozenset(files),
        submitter=f"{cid}-author",
        added_lines=dict(added or {}),
    )


def test_the_runner_refuses_precheck_failures_before_the_ready_queue():
    scratch = _cand("s1", {".work/review/prompt.txt"})
    bulk = _cand("b1", {"src/big.py"}, {"src/big.py": 5_000})
    clean = _cand("k1", {"src/small.py"}, {"src/small.py": 40})
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: [scratch, bulk, clean]})
    runner = LaneRunner(forge, FakeVerifier(), clock=FakeClock())
    report = runner.run_lane(LANE, Mode.DRY_RUN)

    refusals = {d.job_id: d for d in report.decisions if d.rule == "precheck"}
    assert set(refusals) == {"s1", "b1"}
    assert refusals["s1"].action == "refuse" and refusals["b1"].action == "refuse"
    assert ".work" in str(refusals["s1"].outcome) and "2001" not in str(refusals["s1"].outcome)
    assert "5000" in str(refusals["b1"].outcome)
    assert report.would_merge == ["k1"]
    assert sorted(report.skipped) == ["b1", "s1"]


def test_the_flagged_bulk_candidate_still_merges():
    bulk = _cand("b2", {"src/big.py"}, {"src/big.py": 5_000}, branch="review/bulk-ok")
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: [bulk]})
    runner = LaneRunner(forge, FakeVerifier(), clock=FakeClock())
    report = runner.run_lane(LANE, Mode.DRY_RUN, precheck_allow=frozenset({"review/*"}))
    assert report.would_merge == ["b2"]
    assert [d for d in report.decisions if d.rule == "precheck"] == []
